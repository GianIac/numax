use crate::__alloc::vec::Vec;

pub struct Request<'a> {
    method: &'a str,
    target: &'a str,
    headers: Vec<(&'a str, &'a [u8])>,
    body: &'a [u8],
}

fn field<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = u32::from_le_bytes(input.split_off(..4)?.try_into().ok()?);
    input.split_off(..len as usize)
}

impl<'a> Request<'a> {
    fn decode(mut input: &'a [u8]) -> Option<Self> {
        if input.split_off_first()? != &1 {
            return None;
        }
        let method = core::str::from_utf8(field(&mut input)?).ok()?;
        let target = core::str::from_utf8(field(&mut input)?).ok()?;
        let count = u16::from_le_bytes(input.split_off(..2)?.try_into().ok()?);
        if count > 100 || method.len() > 32 || target.len() > 8192 {
            return None;
        }
        let mut headers = Vec::new();
        let mut remaining = 16384usize;
        for _ in 0..count {
            let name = core::str::from_utf8(field(&mut input)?).ok()?;
            let value = field(&mut input)?;
            remaining = remaining.checked_sub(name.len() + value.len() + 4)?;
            headers.push((name, value));
        }
        let body = field(&mut input)?;
        (input.is_empty() && body.len() <= 1 << 20).then_some(Self {
            method,
            target,
            headers,
            body,
        })
    }

    pub fn method(&self) -> &str {
        self.method
    }
    pub fn path(&self) -> &str {
        self.target
            .split_once('?')
            .map_or(self.target, |pair| pair.0)
    }
    pub fn query(&self) -> Option<&str> {
        self.target.split_once('?').map(|pair| pair.1)
    }
    pub fn headers(&self) -> &[(&str, &[u8])] {
        &self.headers
    }
    pub fn body(&self) -> &[u8] {
        self.body
    }
}

pub struct Response {
    status: u16,
    headers: Vec<(Vec<u8>, Vec<u8>)>,
    body: Vec<u8>,
}

impl Response {
    pub fn new(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: body.into(),
        }
    }

    pub fn header(mut self, name: &str, value: impl AsRef<[u8]>) -> Self {
        self.headers.push((
            name.as_bytes().to_ascii_lowercase(),
            value.as_ref().to_vec(),
        ));
        self
    }

    pub fn text(body: impl Into<Vec<u8>>) -> Self {
        Self::new(200, body).header("content-type", "text/plain; charset=utf-8")
    }

    pub fn html(body: impl Into<Vec<u8>>) -> Self {
        Self::new(200, body).header("content-type", "text/html; charset=utf-8")
    }

    pub fn not_found() -> Self {
        Self::new(404, Vec::new())
    }

    fn encode(self) -> Option<Vec<u8>> {
        if self.headers.len() > 100 || self.body.len() > 4 << 20 {
            return None;
        }
        let mut output = crate::__alloc::vec![1];
        output.extend(self.status.to_le_bytes());
        output.extend((self.headers.len() as u16).to_le_bytes());
        let mut remaining = 16384usize;
        for (name, value) in self.headers {
            for bytes in [name, value] {
                remaining = remaining.checked_sub(bytes.len() + 2)?;
                output.extend((bytes.len() as u32).to_le_bytes());
                output.extend(bytes);
            }
        }
        output.extend((self.body.len() as u32).to_le_bytes());
        output.extend(self.body);
        Some(output)
    }
}

#[doc(hidden)]
pub fn dispatch(len: u32, handler: fn(Request<'_>) -> Response) {
    if len > (1 << 20) + 32 + 8192 + 16384 + 400 + 15 {
        return;
    }
    let mut input = crate::__alloc::vec![0; len as usize];
    if unsafe { crate::ffi::event_read(input.as_mut_ptr() as u32, len) } != len as i32 {
        return;
    }
    if let Some(request) = Request::decode(&input)
        && let Some(output) = handler(request).encode()
    {
        unsafe { crate::ffi::http_respond(output.as_ptr() as u32, output.len() as u32) };
    }
}

#[macro_export]
macro_rules! on_request {
    ($handler:path) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn on_request(len: u32) {
            $crate::http::dispatch(len, $handler);
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_revision_one() {
        let input = b"\x01\x03\0\0\0GET\x03\0\0\0/a?\0\0\x01\0\0\0\xff";
        let request = Request::decode(input).unwrap();
        assert_eq!(
            (request.method(), request.path(), request.query()),
            ("GET", "/a", Some(""))
        );
        assert_eq!(request.body(), &[255]);
        for end in 0..input.len() {
            assert!(Request::decode(&input[..end]).is_none());
        }
        assert_eq!(
            Response::new(200, "OK").encode().unwrap(),
            b"\x01\xc8\0\0\0\x02\0\0\0OK"
        );
    }
}
