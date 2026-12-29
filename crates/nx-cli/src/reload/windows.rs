use std::{
    ffi::{CStr, CString, c_void},
    fs, io,
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    path::{Path, PathBuf},
    ptr::{self, null_mut},
    time::Duration,
};
use tokio::net::windows::named_pipe::{
    ClientOptions, NamedPipeClient, NamedPipeServer, ServerOptions,
};
use windows_sys::Win32::{
    Foundation::{ERROR_BROKEN_PIPE, ERROR_NO_DATA, ERROR_PIPE_BUSY, LocalFree},
    Security::{
        Authorization::{
            ConvertSidToStringSidA, ConvertStringSecurityDescriptorToSecurityDescriptorA,
            GetSecurityInfo, SDDL_REVISION_1, SE_KERNEL_OBJECT,
        },
        EqualSid, GetTokenInformation, OWNER_SECURITY_INFORMATION, PSID, SECURITY_ATTRIBUTES,
        SECURITY_MAX_SID_SIZE, TOKEN_QUERY, TOKEN_USER, TokenUser,
    },
    System::Threading::{GetCurrentProcess, OpenProcessToken},
};

fn validate_name(path: &Path) -> io::Result<()> {
    let name = path
        .to_str()
        .and_then(|path| path.strip_prefix(r"\\.\pipe\"));
    if !name.is_some_and(|name| {
        !name.is_empty()
            && name.len() <= 246
            && name != "."
            && name != ".."
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    }) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            r"expected a local pipe name such as \\.\pipe\numax-demo",
        ));
    }
    Ok(())
}

struct LocalAllocation(*mut c_void);

impl Drop for LocalAllocation {
    fn drop(&mut self) {
        // SAFETY: only owns buffers returned by Win32 APIs specifying LocalFree.
        unsafe {
            LocalFree(self.0);
        }
    }
}

fn with_user_sid<T>(use_sid: impl FnOnce(PSID) -> io::Result<T>) -> io::Result<T> {
    let mut token = null_mut();
    // SAFETY: the output becomes an owned process token handle only on success.
    let token = unsafe {
        if OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) == 0 {
            return Err(io::Error::last_os_error());
        }
        OwnedHandle::from_raw_handle(token)
    };
    #[repr(C)]
    struct User {
        info: TOKEN_USER,
        sid: [u8; SECURITY_MAX_SID_SIZE as usize],
    }
    let mut user = std::mem::MaybeUninit::<User>::uninit();
    let mut size = 0;
    // SAFETY: the aligned buffer includes space for the variable SID. Only read
    // the initialized TokenUser field; its SID stays in this buffer during use.
    let sid = unsafe {
        if GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            user.as_mut_ptr().cast(),
            size_of::<User>() as u32,
            &mut size,
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        (*user.as_ptr()).info.User.Sid
    };
    use_sid(sid)
}

fn private_pipe(path: &Path, first: bool) -> io::Result<NamedPipeServer> {
    with_user_sid(|sid| {
        let mut text = null_mut();
        // SAFETY: sid belongs to the live process token buffer; on success
        // ConvertSidToStringSidA returns a NUL-terminated ASCII SID.
        let sddl = unsafe {
            if ConvertSidToStringSidA(sid, &mut text) == 0 {
                return Err(io::Error::last_os_error());
            }
            let _text = LocalAllocation(text.cast());
            let user = CStr::from_ptr(text.cast())
                .to_str()
                .map_err(io::Error::other)?;
            CString::new(format!("O:{user}D:P(A;;GA;;;{user})")).map_err(io::Error::other)?
        };
        let mut descriptor = null_mut();
        // SAFETY: sddl is terminated and the descriptor and attributes remain
        // valid until CreateNamedPipe returns. The handle is not inheritable.
        unsafe {
            if ConvertStringSecurityDescriptorToSecurityDescriptorA(
                sddl.as_ptr().cast(),
                SDDL_REVISION_1,
                &mut descriptor,
                null_mut(),
            ) == 0
            {
                return Err(io::Error::last_os_error());
            }
            let _descriptor = LocalAllocation(descriptor);
            let mut attrs = SECURITY_ATTRIBUTES {
                nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
                lpSecurityDescriptor: descriptor,
                bInheritHandle: 0,
            };
            ServerOptions::new()
                .first_pipe_instance(first)
                .reject_remote_clients(true)
                .create_with_security_attributes_raw(path, ptr::from_mut(&mut attrs).cast())
        }
    })
}

pub(super) struct Listener {
    path: PathBuf,
    next: NamedPipeServer,
}

impl Listener {
    pub(super) fn bind(path: &Path) -> io::Result<Self> {
        validate_name(path)?;
        Ok(Self {
            path: path.to_owned(),
            next: private_pipe(path, true)?,
        })
    }

    pub(super) async fn accept(&mut self) -> io::Result<NamedPipeServer> {
        if let Err(error) = self.next.connect().await {
            // The client may close its handle before ConnectNamedPipe observes it.
            match error.raw_os_error().map(|code| code as u32) {
                Some(ERROR_NO_DATA | ERROR_BROKEN_PIPE) => {
                    self.next = private_pipe(&self.path, false)?;
                    return Err(io::ErrorKind::ConnectionAborted.into());
                }
                _ => return Err(error),
            }
        }
        // Keep the name continuously owned between connections.
        let next = private_pipe(&self.path, false)?;
        Ok(std::mem::replace(&mut self.next, next))
    }
}

fn verify_owner(pipe: &NamedPipeClient) -> io::Result<()> {
    with_user_sid(|sid| {
        let mut owner = null_mut();
        let mut descriptor = null_mut();
        // SAFETY: the pipe handle is borrowed; owner points into the returned
        // descriptor, which is freed only after the SID comparison.
        unsafe {
            let error = GetSecurityInfo(
                pipe.as_raw_handle(),
                SE_KERNEL_OBJECT,
                OWNER_SECURITY_INFORMATION,
                &mut owner,
                null_mut(),
                null_mut(),
                null_mut(),
                &mut descriptor,
            );
            if error != 0 {
                return Err(io::Error::from_raw_os_error(error as i32));
            }
            let _descriptor = LocalAllocation(descriptor);
            if owner.is_null() || EqualSid(owner, sid) == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "reload pipe belongs to another user",
                ));
            }
        }
        Ok(())
    })
}

pub(super) async fn connect(path: &Path) -> io::Result<NamedPipeClient> {
    validate_name(path)?;
    loop {
        match ClientOptions::new().open(path) {
            Ok(pipe) => {
                verify_owner(&pipe)?;
                return Ok(pipe);
            }
            Err(error) if error.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(error) => return Err(error),
        }
    }
}

pub(super) fn open_artifact(path: &Path) -> io::Result<fs::File> {
    fs::File::open(path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use windows_sys::Win32::Security::{ACCESS_ALLOWED_ACE, DACL_SECURITY_INFORMATION, GetAce};

    #[test]
    fn windows_reload_rejects_remote_and_nested_pipe_names() {
        for name in [
            r"\\host\pipe\numax",
            r"\\.\pipe\",
            r"\\.\pipe\a\b",
            r"\\.\pipe\..\node",
        ] {
            assert!(validate_name(Path::new(name)).is_err());
        }
    }

    #[tokio::test]
    async fn windows_reload_pipe_is_private_exclusive_and_reusable() {
        let path = PathBuf::from(format!(r"\\.\pipe\numax-test-{}", std::process::id()));
        let mut listener = Listener::bind(&path).unwrap();
        assert!(Listener::bind(&path).is_err());
        let client = connect(&path).await.unwrap();
        let server = listener.accept().await.unwrap();
        with_user_sid(|sid| {
            let mut acl = null_mut();
            let mut descriptor = null_mut();
            let mut ace = null_mut();
            // SAFETY: the pipe and descriptor outlive both the DACL and its
            // single access-allowed ACE, whose inline SID starts at SidStart.
            unsafe {
                assert_eq!(
                    GetSecurityInfo(
                        client.as_raw_handle(),
                        SE_KERNEL_OBJECT,
                        DACL_SECURITY_INFORMATION,
                        null_mut(),
                        null_mut(),
                        &mut acl,
                        null_mut(),
                        &mut descriptor
                    ),
                    0
                );
                let _descriptor = LocalAllocation(descriptor);
                assert!(!acl.is_null());
                let count = (*acl).AceCount;
                assert_eq!(count, 1);
                assert_ne!(GetAce(acl, 0, &mut ace), 0);
                let entry = ace.cast::<ACCESS_ALLOWED_ACE>();
                assert_eq!((*entry).Header.AceType, 0);
                assert_ne!(
                    EqualSid(ptr::addr_of_mut!((*entry).SidStart).cast(), sid),
                    0
                );
            }
            Ok(())
        })
        .unwrap();
        drop((client, server, listener));
        // Tokio may still be processing cancellation of overlapped I/O.
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match Listener::bind(&path) {
                    Ok(listener) => break listener,
                    Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
                        tokio::task::yield_now().await;
                    }
                    Err(error) => panic!("cannot rebind pipe: {error}"),
                }
            }
        })
        .await
        .expect("pipe name was not released");
    }
}
