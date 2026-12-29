use anyhow::{Context, Result, ensure};
use rustix::process::geteuid;
use std::{
    fs, io,
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};
use tokio::net::{UnixListener, UnixStream};

pub(super) struct Listener {
    socket: UnixListener,
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl Listener {
    pub(super) fn bind(path: &Path) -> Result<Self> {
        let path = std::path::absolute(path)?;
        let parent = path
            .parent()
            .context("reload socket needs a parent directory")?;
        ensure!(
            parent.canonicalize()? == parent,
            "reload socket parent must be a canonical path without symlinks"
        );
        let metadata = fs::metadata(parent)?;
        ensure!(
            metadata.is_dir()
                && metadata.uid() == geteuid().as_raw()
                && metadata.mode() & 0o077 == 0,
            "reload socket must be in a private directory owned by the node user"
        );
        for ancestor in parent.ancestors().skip(1) {
            let metadata = fs::metadata(ancestor)?;
            ensure!(
                (metadata.uid() == 0 || metadata.uid() == geteuid().as_raw())
                    && (metadata.mode() & 0o022 == 0 || metadata.mode() & 0o1000 != 0),
                "reload socket has an untrusted ancestor directory: {}",
                ancestor.display()
            );
        }
        let socket = UnixListener::bind(&path)
            .with_context(|| format!("cannot bind reload socket {}", path.display()))?;
        let metadata = fs::symlink_metadata(&path)?;
        let listener = Self {
            socket,
            path,
            device: metadata.dev(),
            inode: metadata.ino(),
        };
        fs::set_permissions(&listener.path, fs::Permissions::from_mode(0o600))
            .context("restrict reload socket permissions")?;
        Ok(listener)
    }

    pub(super) async fn accept(&mut self) -> io::Result<UnixStream> {
        loop {
            let (stream, _) = self.socket.accept().await?;
            match verify_user(&stream) {
                Ok(()) => return Ok(stream),
                Err(error) => tracing::warn!(%error, "reload connection denied"),
            }
        }
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        match fs::symlink_metadata(&self.path) {
            Ok(metadata)
                if metadata.file_type().is_socket()
                    && metadata.dev() == self.device
                    && metadata.ino() == self.inode =>
            {
                if let Err(error) = fs::remove_file(&self.path) {
                    tracing::warn!(%error, "cannot remove reload socket");
                }
            }
            Ok(_) => tracing::warn!("reload socket path changed; leaving it untouched"),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => tracing::warn!(%error, "cannot inspect reload socket during shutdown"),
        }
    }
}

fn verify_user(stream: &UnixStream) -> io::Result<()> {
    if stream.peer_cred()?.uid() != geteuid().as_raw() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "reload socket peer is not the current OS user",
        ));
    }
    Ok(())
}

pub(super) async fn connect(path: &Path) -> io::Result<UnixStream> {
    let stream = UnixStream::connect(path).await?;
    verify_user(&stream)?;
    Ok(stream)
}

pub(super) fn open_artifact(path: &Path) -> io::Result<fs::File> {
    use rustix::fs::{Mode, OFlags, open};
    Ok(open(
        path,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    )?
    .into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::DirBuilderExt;

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn linux_reload_checks_permissions_and_peer_credentials() {
        let dir = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("nx-uid-{}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let path = dir.join("node.sock");
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o750)).unwrap();
        assert!(Listener::bind(&path).is_err());
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        let mut listener = Listener::bind(&path).unwrap();
        let client = connect(&path).await.unwrap();
        let server = listener.accept().await.unwrap();
        for stream in [client, server] {
            assert_eq!(stream.peer_cred().unwrap().uid(), geteuid().as_raw());
        }
        drop(listener);
        fs::remove_dir(dir).unwrap();
    }

    #[tokio::test]
    #[cfg(target_os = "macos")]
    async fn macos_reload_uses_canonical_socket_and_preserves_replaced_path() {
        let dir = PathBuf::from(format!("/private/tmp/nx-path-{}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let path = dir.join("node.sock");
        let alias = Path::new("/tmp")
            .join(dir.file_name().unwrap())
            .join("node.sock");
        assert!(Listener::bind(&alias).is_err());
        let mut listener = Listener::bind(&path).unwrap();
        let client = connect(&path).await.unwrap();
        let server = listener.accept().await.unwrap();
        drop((client, server));
        fs::remove_file(&path).unwrap();
        fs::write(&path, b"other owner").unwrap();
        drop(listener);
        assert_eq!(fs::read(&path).unwrap(), b"other owner");
        fs::remove_file(path).unwrap();
        fs::remove_dir(dir).unwrap();
    }
}
