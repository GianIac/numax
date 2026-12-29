use axum::http::{HeaderName, Method, StatusCode, uri::Authority};
use nx_core::runtime::http::{self, Admission, Dispatcher, Reply};
use std::{io, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};

const DEADLINE: Duration = Duration::from_secs(5);
const RAW_HEAD: usize = 32768;
const CONNECTIONS: usize = 128;

pub struct Application {
    guest: Dispatcher,
    connections: Semaphore,
}

impl Application {
    pub fn new(guest: Dispatcher) -> Self {
        Self {
            guest,
            connections: Semaphore::new(CONNECTIONS),
        }
    }

    /// Serve only guest traffic. Stop accepting and cancel socket I/O before guest shutdown.
    pub async fn serve_until(self, listener: TcpListener, shutdown: impl Future) -> io::Result<()> {
        let app = Arc::new(self);
        let mut connections = JoinSet::new();
        tokio::pin!(shutdown);
        let result = loop {
            tokio::select! {
                biased;
                _ = &mut shutdown => break Ok(()),
                Some(joined) = connections.join_next(), if !connections.is_empty() => {
                    if let Err(error) = joined {
                        break Err(io::Error::other(error));
                    }
                }
                accepted = listener.accept() => {
                    let (socket, _) = match accepted {
                        Ok(pair) => pair,
                        Err(error) if error.kind() == io::ErrorKind::ConnectionAborted => continue,
                        Err(error) => break Err(error),
                    };
                    if connections.len() == CONNECTIONS {
                        tracing::debug!("application HTTP connection limit reached");
                        continue;
                    }
                    let app = Arc::clone(&app);
                    connections.spawn(async move {
                        if let Err(error) = app.serve_connection(socket).await {
                            tracing::debug!(%error, "application HTTP connection failed");
                        }
                    });
                }
            }
        };
        drop(listener);
        connections.shutdown().await;
        result
    }

    pub async fn serve_connection(&self, socket: TcpStream) -> io::Result<()> {
        let Ok(_connection) = self.connections.try_acquire() else {
            return Ok(());
        };
        let mut reader = BufReader::new(socket);
        if timeout(DEADLINE, reader.fill_buf())
            .await
            .map_or(true, |bytes| bytes.map_or(true, |buffer| buffer.is_empty()))
        {
            return Ok(());
        }
        let deadline = Instant::now() + DEADLINE;
        let result = timeout_at(deadline, read_request(&mut reader, &self.guest, deadline))
            .await
            .unwrap_or(Err(408));
        let mut socket = reader.into_inner();
        let (head, result) = match result {
            Ok((head, admission)) => {
                let mut probe = [0];
                let dispatch = admission.dispatch();
                tokio::pin!(dispatch);
                let result = tokio::select! {
                    biased;
                    read = socket.peek(&mut probe) => {
                        // EOF after a complete request can be a valid TCP write half-close.
                        read?;
                        dispatch.await
                    },
                    result = &mut dispatch => result,
                };
                (head, result)
            }
            Err(code) => (false, Err(code)),
        };
        if let Err(code) = result.as_ref() {
            tracing::debug!(status = code, "application HTTP request failed");
        }
        timeout_at(deadline, write_response(&mut socket, head, result))
            .await
            .map_err(|_| io::ErrorKind::TimedOut)?
    }
}

async fn line(
    reader: &mut BufReader<TcpStream>,
    output: &mut Vec<u8>,
    limit: usize,
) -> Result<(), u16> {
    let start = output.len();
    if start >= limit {
        return Err(431);
    }
    let read = reader
        .take((limit - start) as u64)
        .read_until(b'\n', output)
        .await
        .map_err(|_| 400u16)?;
    if output.len() == limit && !output.ends_with(b"\r\n") {
        return Err(431);
    }
    if read < 2 || !output.ends_with(b"\r\n") {
        return Err(400);
    }
    Ok(())
}

enum Body {
    Fixed(usize),
    Chunked,
}

fn parse_head(
    bytes: &[u8],
    guest: &Dispatcher,
    deadline: Instant,
) -> Result<(bool, Admission, Body), u16> {
    let mut fields = [httparse::EMPTY_HEADER; http::HEADER_COUNT];
    let mut request = httparse::Request::new(&mut fields);
    match request.parse(bytes) {
        Ok(httparse::Status::Complete(len)) if len == bytes.len() => (),
        Err(httparse::Error::TooManyHeaders) => return Err(431),
        _ => return Err(400),
    }
    let method = request.method.ok_or(400u16)?;
    let target = request.path.ok_or(400u16)?;
    if request.version != Some(1)
        || method == "CONNECT"
        || !target.starts_with('/')
        || !target.is_ascii()
        || target.contains('#')
    {
        return Err(400);
    }
    if method.len() > 32 || Method::from_bytes(method.as_bytes()).is_err() {
        return Err(400);
    }
    if target.len() > 8192 {
        return Err(414);
    }
    let mut headers = Vec::new();
    let mut excluded = Vec::new();
    let mut remaining = http::HEADER_BYTES;
    let mut host = false;
    let mut length = None;
    let mut chunked = false;
    for field in request.headers.iter() {
        remaining = remaining
            .checked_sub(field.name.len() + field.value.len() + 4)
            .ok_or(431u16)?;
        let name = field.name.to_ascii_lowercase();
        let text = || std::str::from_utf8(field.value).map_err(|_| 400u16);
        match name.as_str() {
            "host" => {
                let authority = text()?.parse::<Authority>().map_err(|_| 400u16)?;
                if host || authority.host().is_empty() || text()?.contains('@') {
                    return Err(400);
                }
                host = true;
            }
            "content-length" => {
                if length.is_some() || !field.value.iter().all(u8::is_ascii_digit) {
                    return Err(400);
                }
                length = Some(text()?.parse::<usize>().map_err(|_| 400u16)?);
            }
            "transfer-encoding" if !chunked && field.value.eq_ignore_ascii_case(b"chunked") => {
                chunked = true
            }
            "transfer-encoding" | "upgrade" | "trailer" | "expect" => return Err(400),
            "connection" => {
                for token in text()?.split(',') {
                    let token =
                        HeaderName::from_bytes(token.trim().as_bytes()).map_err(|_| 400u16)?;
                    if matches!(
                        token.as_str(),
                        "host" | "content-length" | "transfer-encoding" | "upgrade"
                    ) {
                        return Err(400);
                    }
                    excluded.push(token);
                }
            }
            _ => (),
        }
        if !http::connection_field(&name) {
            headers.push((name, field.value));
        }
    }
    if !host || (chunked && length.is_some()) {
        return Err(400);
    }
    let length = length.unwrap_or_default();
    if length > http::REQUEST_BODY {
        return Err(413);
    }
    let headers: Vec<_> = headers
        .iter()
        .filter(|(name, _)| !excluded.iter().any(|token| token.as_str() == name))
        .map(|(name, value)| (name.as_str(), *value))
        .collect();
    let admission = guest.admit(method, target, &headers, deadline)?;
    Ok((
        method == "HEAD",
        admission,
        if chunked {
            Body::Chunked
        } else {
            Body::Fixed(length)
        },
    ))
}

async fn read_request(
    reader: &mut BufReader<TcpStream>,
    guest: &Dispatcher,
    deadline: Instant,
) -> Result<(bool, Admission), u16> {
    let mut raw = Vec::with_capacity(RAW_HEAD);
    while !raw.ends_with(b"\r\n\r\n") {
        line(reader, &mut raw, RAW_HEAD).await?;
    }
    let (head, mut admission, body) = parse_head(&raw, guest, deadline)?;
    let mut remaining = http::REQUEST_BODY;
    loop {
        let mut len = match body {
            Body::Fixed(len) => len,
            Body::Chunked => {
                raw.clear();
                line(reader, &mut raw, 1024).await?;
                let Ok(httparse::Status::Complete((used, size))) = httparse::parse_chunk_size(&raw)
                else {
                    return Err(400);
                };
                if used != raw.len() {
                    return Err(400);
                }
                usize::try_from(size).map_err(|_| 413u16)?
            }
        };
        remaining = remaining.checked_sub(len).ok_or(413u16)?;
        let last = len == 0;
        while len > 0 {
            let bytes = reader.fill_buf().await.map_err(|_| 400u16)?;
            if bytes.is_empty() {
                return Err(400);
            }
            let count = len.min(bytes.len());
            admission.append(&bytes[..count])?;
            reader.consume(count);
            len -= count;
        }
        if matches!(body, Body::Fixed(_)) {
            break;
        }
        let mut end = [0; 2];
        reader.read_exact(&mut end).await.map_err(|_| 400u16)?;
        if &end != b"\r\n" {
            return Err(400);
        }
        if last {
            break;
        }
    }
    Ok((head, admission))
}

async fn write_response(
    socket: &mut TcpStream,
    head: bool,
    result: Result<Reply, u16>,
) -> io::Result<()> {
    let code = result
        .as_ref()
        .map_or_else(|code| *code, |reply| reply.response.status);
    let status = StatusCode::from_u16(code).map_err(io::Error::other)?;
    let mut output = format!(
        "HTTP/1.1 {code} {}\r\nConnection: close\r\n",
        status.canonical_reason().unwrap_or("")
    )
    .into_bytes();
    let mut body = &[][..];
    if let Ok(reply) = &result {
        for (name, value) in &reply.response.headers {
            output.extend(name.as_bytes());
            output.extend(b": ");
            output.extend(value);
            output.extend(b"\r\n");
        }
        body = &reply.response.body;
    }
    if !matches!(code, 204 | 304) {
        output.extend(format!("Content-Length: {}\r\n", body.len()).bytes());
    }
    output.extend(b"\r\n");
    socket.write_all(&output).await?;
    if !head {
        socket.write_all(body).await?;
    }
    socket.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use nx_core::runtime::{Runtime, RuntimeConfig};
    use tokio::net::TcpListener;

    async fn exchange(app: &Application, request: &[u8]) -> Vec<u8> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut socket = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (connection, _) = listener.accept().await.unwrap();
        let client = async {
            socket.write_all(request).await.unwrap();
            let mut response = Vec::new();
            socket.read_to_end(&mut response).await.unwrap();
            response
        };
        let (server, response) = tokio::join!(app.serve_connection(connection), client);
        server.unwrap();
        response
    }

    fn runtime() -> (tempfile::TempDir, Runtime) {
        let directory = tempfile::tempdir().unwrap();
        let runtime = Runtime::new(RuntimeConfig {
            datastore_path: directory.path().into(),
            enable_wasi: false,
            ..Default::default()
        })
        .unwrap();
        (directory, runtime)
    }

    #[tokio::test]
    async fn http_guest_binary_and_limits() {
        let (_directory, mut runtime) = runtime();
        let guest = br#"(module
            (import "nx" "event_read" (func $read (param i32 i32) (result i32)))
            (import "nx" "http_respond" (func $reply (param i32 i32) (result i32)))
            (memory (export "memory") 18)
            (func (export "init")) (func (export "shutdown"))
            (data (i32.const 0) "\01\c9\00\02\00\0a\00\00\00set-cookie\03\00\00\00a=1\0a\00\00\00set-cookie\03\00\00\00b=2")
            (func (export "on_request") (param $len i32)
                (i32.store (i32.const 47) (call $read (i32.const 51) (local.get $len)))
                (drop (call $reply (i32.const 0) (i32.add (i32.const 51) (local.get $len))))))"#;
        let app = Application::new(runtime.start_http_guest(guest).await.unwrap());
        let response = exchange(&app, b"POST /a%2Fb?x=1&x=2 HTTP/1.1\r\nHost: local\r\nX: a\r\nX: b\r\nConnection: secret\r\nSecret: hidden\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n\x00\xff\r\n0\r\n\r\n").await;
        assert!(response.starts_with(b"HTTP/1.1 201 "));
        let contains = |part: &[u8]| response.windows(part.len()).any(|slice| slice == part);
        assert!(contains(b"set-cookie: a=1\r\nset-cookie: b=2\r\n"));
        assert!(contains(b"/a%2Fb?x=1&x=2\x03\0"));
        assert!(!contains(b"hidden"));
        assert!(
            response.ends_with(b"\x01\0\0\0x\x01\0\0\0a\x01\0\0\0x\x01\0\0\0b\x02\0\0\0\0\xff")
        );
        let head = exchange(&app, b"HEAD / HTTP/1.1\r\nHost: local\r\n\r\n").await;
        assert!(head.starts_with(b"HTTP/1.1 201 ") && head.ends_with(b"\r\n\r\n"));
        for (fields, code) in [
            ("Content-Length: 1048577\r\n\r\n", 413),
            ("Transfer-Encoding: chunked\r\n\r\n100001\r\n", 413),
            (
                "Transfer-Encoding: chunked\r\nContent-Length: 0\r\n\r\n",
                400,
            ),
            ("Content-Length: 0\r\nContent-Length: 0\r\n\r\n", 400),
            ("Transfer-Encoding: chunked\r\n\r\n0\r\nX: 1\r\n\r\n", 400),
        ] {
            let request = format!("POST / HTTP/1.1\r\nHost: local\r\n{fields}");
            assert!(
                exchange(&app, request.as_bytes())
                    .await
                    .starts_with(format!("HTTP/1.1 {code} ").as_bytes())
            );
        }
        for (size, code) in [(16366, 201), (16367, 431)] {
            let request = format!(
                "GET / HTTP/1.1\r\nHost: local\r\nX: {}\r\n\r\n",
                "a".repeat(size)
            );
            assert!(
                exchange(&app, request.as_bytes())
                    .await
                    .starts_with(format!("HTTP/1.1 {code} ").as_bytes())
            );
        }
        let mut request =
            b"POST / HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\n\r\n100000\r\n"
                .to_vec();
        request.resize(request.len() + http::REQUEST_BODY, 255);
        request.extend(b"\r\n0\r\n\r\n");
        let response = exchange(&app, &request).await;
        assert!(
            response.starts_with(b"HTTP/1.1 201 ")
                && response.ends_with(&vec![255; http::REQUEST_BODY])
        );
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn http_guest_half_close_preserves_complete_requests() {
        let (_directory, mut runtime) = runtime();
        let guest = br#"(module
            (import "nx" "http_respond" (func $reply (param i32 i32) (result i32)))
            (memory (export "memory") 1)
            (func (export "init")) (func (export "shutdown"))
            (data (i32.const 0) "\01\c8\00\00\00\01\00\00\000")
            (func (export "on_request") (param i32)
                (i32.store8 (i32.const 9) (i32.add (i32.load8_u (i32.const 9)) (i32.const 1)))
                (drop (call $reply (i32.const 0) (i32.const 10)))))"#;
        let app = Application::new(runtime.start_http_guest(guest).await.unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let request = b"GET / HTTP/1.1\r\nHost: local\r\n\r\n";
        let post = b"POST / HTTP/1.1\r\nHost: local\r\nContent-Length: 2\r\n\r\nab";
        let connect = async |bytes: &[u8]| {
            let mut client = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (server, _) = listener.accept().await.unwrap();
            client.write_all(bytes).await.unwrap();
            server.readable().await.unwrap();
            (client, server)
        };
        let read = async |mut client: TcpStream| {
            let mut response = Vec::new();
            timeout(DEADLINE, client.read_to_end(&mut response))
                .await
                .unwrap()
                .unwrap();
            response
        };
        let (mut client, server) = connect(request).await;
        client.shutdown().await.unwrap();
        app.serve_connection(server).await.unwrap();
        let response = read(client).await;
        assert!(response.starts_with(b"HTTP/1.1 200 ") && response.ends_with(b"\r\n\r\n1"));

        let (mut client, server) = connect(&post[..post.len() - 1]).await;
        client.shutdown().await.unwrap();
        app.serve_connection(server).await.unwrap();
        assert!(read(client).await.starts_with(b"HTTP/1.1 400 "));

        let (mut client, server) = connect(post).await;
        client.shutdown().await.unwrap();
        // Queue a predecessor without yielding to the single-threaded guest worker.
        let mut first = Box::pin(
            app.guest
                .admit("GET", "/", &[], Instant::now() + DEADLINE)
                .unwrap()
                .dispatch(),
        );
        let mut queued = Box::pin(app.serve_connection(server));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(queued.as_mut().poll(&mut cx).is_pending());
        let (first, served) = tokio::join!(first, queued);
        assert_eq!(first.unwrap().response.body, b"2");
        served.unwrap();
        let response = read(client).await;
        assert!(response.starts_with(b"HTTP/1.1 200 ") && response.ends_with(b"\r\n\r\n3"));

        // The body read belongs to the old generation, even if it finishes after reload.
        let (mut client, server) = connect(&post[..post.len() - 1]).await;
        let mut reading = Box::pin(app.serve_connection(server));
        assert!(reading.as_mut().poll(&mut cx).is_pending());
        runtime.reload_reactive_guest(guest).await.unwrap();
        client.write_all(b"b").await.unwrap();
        client.shutdown().await.unwrap();
        reading.await.unwrap();
        assert!(read(client).await.starts_with(b"HTTP/1.1 503 "));
        assert!(exchange(&app, request).await.ends_with(b"\r\n\r\n1"));
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn http_guest_cancelled_waiter_and_reply_pressure() {
        let (_directory, mut runtime) = runtime();
        let guest = br#"(module
            (import "nx" "http_respond" (func $reply (param i32 i32) (result i32)))
            (memory (export "memory") 65)
            (func (export "init")) (func (export "shutdown"))
            (data (i32.const 0) "\01\c8\00\00\00\00\00\40\00")
            (func (export "on_request") (param i32)
                (i32.store8 (i32.const 9) (i32.add (i32.load8_u (i32.const 9)) (i32.const 1)))
                (drop (call $reply (i32.const 0) (i32.const 4194313)))))"#;
        let app = Application::new(runtime.start_http_guest(guest).await.unwrap());
        let send = || {
            app.guest
                .admit("GET", "/", &[], Instant::now() + DEADLINE)
                .unwrap()
                .dispatch()
        };
        let mut cancelled = Box::pin(send());
        assert!(
            cancelled
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        drop(cancelled);
        let first = send().await.unwrap();
        assert_eq!(first.response.body.len(), http::RESPONSE_BODY);
        assert_eq!(first.response.body[0], 1);
        let second = send().await.unwrap();
        assert_eq!(second.response.body[0], 2);
        let request = b"GET / HTTP/1.1\r\nHost: local\r\n\r\n";
        assert!(exchange(&app, request).await.starts_with(b"HTTP/1.1 503 "));
        drop(first);
        let response = exchange(&app, request).await;
        assert!(response.starts_with(b"HTTP/1.1 200 "));
        assert_eq!(response[response.len() - http::RESPONSE_BODY], 3);
        runtime.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn http_guest_execution_failure() {
        for (body, expected) in [("unreachable", 500), ("(loop br 0)", 504), ("", 502)] {
            let (_directory, mut runtime) = runtime();
            let guest = format!(
                r#"(module (memory (export "memory") 1)
                (func (export "init")) (func (export "shutdown"))
                (func (export "on_request") (param i32) {body}))"#
            );
            let app = Application::new(runtime.start_http_guest(guest.as_bytes()).await.unwrap());
            let request = b"GET / HTTP/1.1\r\nHost: local\r\n\r\n";
            assert!(
                exchange(&app, request)
                    .await
                    .starts_with(format!("HTTP/1.1 {expected} ").as_bytes())
            );
            let next = if expected == 502 { 502 } else { 503 };
            assert!(
                exchange(&app, request)
                    .await
                    .starts_with(format!("HTTP/1.1 {next} ").as_bytes())
            );
            assert_eq!(runtime.shutdown().await.is_err(), expected != 502);
        }
    }

    #[tokio::test]
    async fn http_guest_routing() {
        let (_directory, mut runtime) = runtime();
        let guest = br#"(module
            (import "nx" "event_read" (func $read (param i32 i32) (result i32)))
            (import "nx" "http_respond" (func $reply (param i32 i32) (result i32)))
            (memory (export "memory") 1)
            (func (export "init")) (func (export "shutdown"))
            (data (i32.const 0) "\01\c8\00\00\00\02\00\00\00OK")
            (data (i32.const 16) "\01\94\01\00\00\00\00\00\00")
            (func (export "on_request") (param $len i32)
                (drop (call $read (i32.const 32) (local.get $len)))
                (if (i32.eq (i32.load8_u (i32.const 45)) (i32.const 104))
                    (then (drop (call $reply (i32.const 0) (i32.const 11))))
                    (else (drop (call $reply (i32.const 16) (i32.const 9)))))))"#;
        let app = Application::new(runtime.start_http_guest(guest).await.unwrap());
        let response = exchange(&app, b"GET /health HTTP/1.1\r\nHost: local\r\n\r\n").await;
        assert!(response.starts_with(b"HTTP/1.1 200 ") && response.ends_with(b"\r\n\r\nOK"));
        assert!(
            exchange(&app, b"GET /api/v1/modules HTTP/1.1\r\nHost: local\r\n\r\n")
                .await
                .starts_with(b"HTTP/1.1 404 ")
        );
        runtime.shutdown().await.unwrap();
    }
}
