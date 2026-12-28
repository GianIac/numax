#[cfg(any(unix, windows))]
use std::io::{Read, Write};
use std::net::TcpListener;
#[cfg(any(unix, windows))]
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

const COUNTER_KEY: &str = "counter:visits";

#[cfg(unix)]
#[path = "support/discovery_lan.rs"]
mod discovery_lan;

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("nx-cli should live under crates/nx-cli")
        .to_path_buf()
}

fn free_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().to_string()
}

fn temp_path(name: &str) -> PathBuf {
    let mut path = std::env::temp_dir();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    path.push(format!("numax-{name}-{nanos}"));
    path
}

fn nx_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_nx"))
}

fn previous_nx_bin() -> PathBuf {
    let path = std::env::var_os("NUMAX_PREVIOUS_NX_BIN")
        .map(PathBuf::from)
        .expect("NUMAX_PREVIOUS_NX_BIN must point to the previous release binary");
    assert!(
        path.is_file(),
        "NUMAX_PREVIOUS_NX_BIN does not point to a file: {path:?}"
    );
    path
}

fn distributed_counter_wasm() -> PathBuf {
    workspace_root().join(
        "examples/distributed_counter/target/wasm32-unknown-unknown/release/distributed_counter.wasm",
    )
}

fn assert_success(output: &Output, label: &str) {
    assert!(
        output.status.success(),
        "{label} failed\nstatus: {}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(unix)]
fn wait_for_http(addr: SocketAddr, authorization: Option<&str>) -> String {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        match TcpStream::connect_timeout(&addr, std::time::Duration::from_millis(100)) {
            Ok(mut stream) => {
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(1)))
                    .unwrap();
                let authorization = authorization
                    .map(|value| format!("Authorization: {value}\r\n"))
                    .unwrap_or_default();
                let request = format!(
                    "GET /api/v1/health HTTP/1.1\r\nHost: {addr}\r\n{authorization}Connection: close\r\n\r\n"
                );
                stream.write_all(request.as_bytes()).unwrap();
                let mut response = String::new();
                stream.read_to_string(&mut response).unwrap();
                return response;
            }
            Err(error) if std::time::Instant::now() < deadline => {
                let _ = error;
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            Err(error) => panic!("management API did not start on {addr}: {error}"),
        }
    }
}

#[cfg(any(unix, windows))]
fn management_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    authorization: Option<&str>,
    content_type: Option<&str>,
    body: &[u8],
) -> String {
    let authorization = authorization
        .map(|value| format!("Authorization: {value}\r\n"))
        .unwrap_or_default();
    let content_type = content_type
        .map(|value| format!("Content-Type: {value}\r\n"))
        .unwrap_or_default();
    http_request(
        addr,
        method,
        path,
        &format!("{authorization}{content_type}"),
        body,
    )
}

#[cfg(any(unix, windows))]
fn http_request(addr: SocketAddr, method: &str, path: &str, headers: &str, body: &[u8]) -> String {
    let timeout = std::time::Duration::from_secs(3);
    let mut stream = TcpStream::connect_timeout(&addr, std::time::Duration::from_secs(1))
        .expect("connect to HTTP listener");
    stream.set_read_timeout(Some(timeout)).unwrap();
    stream.set_write_timeout(Some(timeout)).unwrap();
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(body);
    stream.write_all(&request).unwrap();

    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    String::from_utf8(response).expect("HTTP response should be UTF-8 in this test")
}

#[cfg(any(unix, windows))]
fn response_body(response: &str) -> &str {
    response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .expect("HTTP response should contain a header terminator")
}

#[cfg(unix)]
fn minimal_run_module() -> Vec<u8> {
    vec![
        0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, // header
        0x01, 0x04, 0x01, 0x60, 0x00, 0x00, // type: () -> ()
        0x03, 0x02, 0x01, 0x00, // function section
        0x07, 0x07, 0x01, 0x03, b'r', b'u', b'n', 0x00, 0x00, // export run
        0x0a, 0x04, 0x01, 0x02, 0x00, 0x0b, // body
    ]
}

fn assert_printed_counter(output: &Output, label: &str, expected: u64) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let needle = format!("{COUNTER_KEY} = {expected}");
    assert!(
        stdout.contains(&needle),
        "{label} did not print final converged value {expected}\nstdout:\n{stdout}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(unix)]
fn printed_counter_value(output: &Output, label: &str) -> u64 {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let prefix = format!("{COUNTER_KEY} = ");
    stdout
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or_else(|| {
            panic!(
                "{label} did not print a final counter value\nstdout:\n{stdout}\nstderr:\n{}",
                String::from_utf8_lossy(&output.stderr)
            )
        })
}

fn assert_counter_wasm_exists() -> PathBuf {
    let wasm = distributed_counter_wasm();
    assert!(
        wasm.exists(),
        "missing {wasm:?}; build it with: cargo build --release --target wasm32-unknown-unknown --manifest-path examples/distributed_counter/Cargo.toml"
    );
    wasm
}

#[cfg(unix)]
fn send_signal(pid: u32, signal: &str) {
    let status = Command::new("kill")
        .arg(format!("-{signal}"))
        .arg(pid.to_string())
        .status()
        .expect("send signal with kill");
    assert!(status.success(), "kill -{signal} {pid} failed: {status}");
}

#[cfg(unix)]
fn restart_and_print_counter(nx: &Path, wasm: &Path, data_dir: &Path, label: &str) -> Output {
    let output = Command::new(nx)
        .arg("run")
        .arg(wasm)
        .arg("--listen")
        .arg("127.0.0.1:0")
        .arg("--datastore-path")
        .arg(data_dir)
        .arg("--settle-for")
        .arg("200ms")
        .arg("--print-gcounter")
        .arg(COUNTER_KEY)
        .output()
        .unwrap_or_else(|e| panic!("restart {label}: {e}"));

    assert_success(&output, label);
    output
}

#[cfg(any(unix, windows))]
#[test]
fn reactive_reload_replaces_guest_at_the_same_address() {
    #[cfg(unix)]
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

    #[cfg(target_os = "macos")]
    let directory =
        PathBuf::from("/private/tmp").join(temp_path("reactive-reload").file_name().unwrap());
    #[cfg(not(target_os = "macos"))]
    let directory = temp_path("reactive-reload");
    #[cfg(unix)]
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&directory)
        .unwrap();
    #[cfg(windows)]
    std::fs::create_dir(&directory).unwrap();
    let directory = directory.canonicalize().unwrap();
    #[cfg(unix)]
    let socket = directory.join("node.sock");
    #[cfg(windows)]
    let socket = PathBuf::from(format!(r"\\.\pipe\numax-reload-{}", std::process::id()));
    let old = directory.join("old.wat");
    let replacement = directory.join("new.wat");
    let invalid = directory.join("invalid.wat");
    let malformed = directory.join("malformed.wat");
    let failed = directory.join("failed.wat");
    let guest = |init: &str, shutdown: &str, value: char| {
        format!(
            r#"(module
        (import "nx" "http_respond" (func $reply (param i32 i32) (result i32)))
        (import "nx" "event_read" (func $read (param i32 i32) (result i32)))
        (import "nx" "host_log" (func $log (param i32 i32)))
        (import "nx" "crdt_gcounter_inc" (func $inc (param i32 i32 i64) (result i32)))
        (import "nx" "crdt_gcounter_value" (func $value (param i32 i32 i32 i32) (result i32)))
        (memory (export "memory") 1)
        (data (i32.const 0) "\01\c8\00\00\00\04\00\00\00{value}000")
        (data (i32.const 32) "reload")
        (data (i32.const 48) "remote callback {value}")
        (global $requests (mut i32) (i32.const 0))
        (func (export "init") {init}) (func (export "shutdown") {shutdown})
        (func (export "nx_remote_op_key") (result i64) (i64.const 137438953478))
        (func (export "on_remote_op") (param i32) (call $log (i32.const 48) (i32.const 17)))
        (func (export "on_request") (param $len i32)
            (if (i32.ne (call $read (i32.const 128) (local.get $len)) (local.get $len))
                (then unreachable))
            (if (i32.eq (i32.load8_u (i32.const 133)) (i32.const 80))
                (then (if (call $inc (i32.const 32) (i32.const 6) (i64.const 1))
                    (then unreachable))))
            (if (i32.ne (call $value (i32.const 32) (i32.const 6) (i32.const 80) (i32.const 8)) (i32.const 8))
                (then unreachable))
            (global.set $requests (i32.add (global.get $requests) (i32.const 1)))
            (i32.store8 (i32.const 10) (i32.add (i32.load8_u (i32.const 10)) (i32.const 1)))
            (i32.store8 (i32.const 11) (i32.add (global.get $requests) (i32.const 48)))
            (i32.store8 (i32.const 12) (i32.add (i32.load8_u (i32.const 80)) (i32.const 48)))
            (drop (call $reply (i32.const 0) (i32.const 13)))))"#
        )
    };
    std::fs::write(&old, guest("", "unreachable", '0')).unwrap();
    std::fs::write(&replacement, guest("", "", 'a')).unwrap();
    std::fs::write(&failed, guest("unreachable", "", 'x')).unwrap();
    std::fs::write(&invalid, "(module (func (export \"init\")))").unwrap();
    std::fs::write(&malformed, "(module").unwrap();
    let spawn = |name: &str, guest: &Path, extra: &[&std::ffi::OsStr]| {
        let log_path = directory.join(format!("{name}.log"));
        let log = std::fs::File::create(&log_path).unwrap();
        let node = NodeGuard(
            Command::new(nx_bin())
                .args([
                    "run",
                    "--serve-http",
                    "--http-listen",
                    "127.0.0.1:0",
                    "--listen",
                    "127.0.0.1:0",
                    "--observability-listen",
                    "127.0.0.1:0",
                    "--log-format",
                    "json",
                ])
                .args(extra)
                .arg(guest)
                .arg("--datastore-path")
                .arg(directory.join(format!("{name}-db")))
                .env("RUST_LOG", "info")
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .unwrap(),
        );
        (node, log_path)
    };
    let (mut node, log_path) = spawn(
        "node",
        &old,
        &["--reload-socket".as_ref(), socket.as_os_str()],
    );
    wait_for_node_log(&mut node, &log_path, "reactive reload socket listening");
    let addr = logged_address(
        &mut node,
        &log_path,
        "application HTTP listening",
        "address",
    );
    let transport = logged_address(&mut node, &log_path, "listening", "addr").to_string();
    let metrics = logged_address(
        &mut node,
        &log_path,
        "observability endpoint started",
        "addr",
    );
    let (mut peer, peer_log) = spawn(
        "peer",
        &replacement,
        &["--peer".as_ref(), transport.as_ref()],
    );
    let peer_addr = logged_address(
        &mut peer,
        &peer_log,
        "application HTTP listening",
        "address",
    );
    let peer_metrics = logged_address(
        &mut peer,
        &peer_log,
        "observability endpoint started",
        "addr",
    );
    for (process, log) in [(&mut node, &log_path), (&mut peer, &peer_log)] {
        wait_for_node_log(process, log, "\"message\":\"peer connected\"");
    }
    #[cfg(unix)]
    assert_eq!(
        std::fs::metadata(&socket).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let reload = |module: &Path| {
        Command::new(nx_bin())
            .args(["reload", "--socket"])
            .arg(&socket)
            .arg(module)
            .output()
            .unwrap()
    };
    let http = |addr, method, path| {
        let response = management_request(addr, method, path, None, None, b"");
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        response_body(&response).to_owned()
    };
    let peer_counts = |addr| {
        let body = http(addr, "GET", "/metrics");
        [
            "numax_peers_connected",
            "numax_peer_connects_total",
            "numax_peer_disconnects_total",
        ]
        .map(|metric| {
            body.lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(' ')?;
                    (name == metric).then(|| value.parse::<u64>().unwrap())
                })
                .unwrap_or_else(|| panic!("missing metric {metric}"))
        })
    };
    let count_handshakes = |log: &Path, marker| {
        std::fs::read_to_string(log)
            .unwrap()
            .matches(marker)
            .count()
    };
    let before = [peer_counts(metrics), peer_counts(peer_metrics)];
    assert_eq!(before, [[1, 1, 0]; 2]);
    assert_eq!(
        count_handshakes(&log_path, "\"message\":\"incoming peer connected\""),
        1
    );
    assert_eq!(
        count_handshakes(&peer_log, "\"message\":\"handshake complete\""),
        1
    );

    assert_eq!(http(peer_addr, "POST", "/"), "a111");
    wait_for_node_log(&mut node, &log_path, "[guest] remote callback 0");
    let get = |expected| assert_eq!(http(addr, "GET", "/"), expected);
    get("0111");
    assert!(!reload(&malformed).status.success());
    get("0221");
    let error = reload(&invalid);
    assert!(!error.status.success());
    assert!(String::from_utf8_lossy(&error.stderr).contains("export validation failed"));
    get("0331");
    let error = reload(&failed);
    assert!(!error.status.success());
    assert!(String::from_utf8_lossy(&error.stderr).contains("not rolled back"));
    get("0441");
    let success = reload(&replacement);
    assert_success(&success, "reload valid guest");
    assert!(String::from_utf8_lossy(&success.stderr).contains("completed with a warning"));
    get("a111");
    assert_eq!(http(peer_addr, "POST", "/"), "a222");
    wait_for_node_log(&mut node, &log_path, "[guest] remote callback a");
    get("a222");
    assert_eq!(http(addr, "POST", "/"), "a333");
    wait_for_node_log(&mut peer, &peer_log, "[guest] remote callback a");
    assert_eq!(http(peer_addr, "GET", "/"), "a333");
    assert_eq!([peer_counts(metrics), peer_counts(peer_metrics)], before);
    assert_eq!(
        count_handshakes(&log_path, "\"message\":\"incoming peer connected\""),
        1
    );
    assert_eq!(
        count_handshakes(&peer_log, "\"message\":\"handshake complete\""),
        1
    );
    #[cfg(unix)]
    send_signal(node.0.id(), "TERM");
    #[cfg(unix)]
    assert!(wait_for_http_node_exit(&mut node).success());
    #[cfg(unix)]
    assert!(!socket.exists());
    #[cfg(unix)]
    send_signal(peer.0.id(), "TERM");
    #[cfg(unix)]
    assert!(wait_for_http_node_exit(&mut peer).success());
    drop(node);
    drop(peer);
    #[cfg(windows)]
    assert!(
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&socket)
            .is_err()
    );
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(unix)]
#[test]
fn reactive_http_interrupt_during_init_never_opens_listener() {
    let directory = temp_path("reactive-http-init");
    std::fs::create_dir(&directory).unwrap();
    let guest = directory.join("guest.wat");
    std::fs::write(
        &guest,
        br#"(module
            (import "nx" "host_log" (func $log (param i32 i32)))
            (memory (export "memory") 1) (data (i32.const 0) "starting")
            (func (export "init") (call $log (i32.const 0) (i32.const 8)) (loop br 0))
            (func (export "shutdown") unreachable)
            (func (export "on_request") (param i32)))"#,
    )
    .unwrap();
    let addr = free_addr();
    let log_path = directory.join("node.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let mut node = NodeGuard(
        Command::new(nx_bin())
            .args(["run", "--serve-http", "--http-listen", &addr])
            .arg(guest)
            .arg("--datastore-path")
            .arg(directory.join("db"))
            .env("RUST_LOG", "info")
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap(),
    );
    wait_for_node_log(&mut node, &log_path, "[guest] starting");
    let reserved = TcpListener::bind(addr).expect("listener exposed before init completed");
    send_signal(node.0.id(), "INT");
    assert!(wait_for_http_node_exit(&mut node).success());
    drop(reserved);
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(unix)]
#[test]
fn reactive_http_serves_guest_not_management_and_releases_listener() {
    let directory = temp_path("reactive-http");
    std::fs::create_dir(&directory).unwrap();
    let guest = directory.join("guest.wat");
    std::fs::write(
        &guest,
        br#"(module
            (import "nx" "http_respond" (func $reply (param i32 i32) (result i32)))
            (memory (export "memory") 1)
            (data (i32.const 0) "\01\c8\00\00\00\05\00\00\00guest")
            (func (export "init")) (func (export "shutdown"))
            (func (export "on_request") (param i32)
                (drop (call $reply (i32.const 0) (i32.const 14)))))"#,
    )
    .unwrap();
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = occupied.local_addr().unwrap();
    let mut command = Command::new(nx_bin());
    command
        .args(["run", "--serve-http", "--http-listen"])
        .arg(addr.to_string())
        .arg(&guest)
        .arg("--datastore-path")
        .arg(directory.join("db"));
    let errors = directory.join("bind.log");
    let mut failed = NodeGuard(
        command
            .stderr(std::fs::File::create(&errors).unwrap())
            .spawn()
            .unwrap(),
    );
    assert!(!wait_for_http_node_exit(&mut failed).success());
    assert!(
        std::fs::read_to_string(errors)
            .unwrap()
            .contains("cannot bind application HTTP")
    );
    drop(occupied);

    let mut node = NodeGuard(command.stderr(Stdio::inherit()).spawn().unwrap());
    assert_eq!(response_body(&wait_for_http(addr, None)), "guest");
    let response = management_request(addr, "POST", "/api/v1/modules", None, None, b"");
    assert_eq!(response_body(&response), "guest");
    let mut pending = TcpStream::connect(addr).unwrap();
    pending.write_all(b"GET / HTTP/1.1\r\n").unwrap();
    send_signal(node.0.id(), "TERM");
    assert!(wait_for_http_node_exit(&mut node).success());
    drop(pending);
    TcpListener::bind(addr).expect("HTTP listener must be released");
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(unix)]
fn wait_for_http_node_exit(node: &mut NodeGuard) -> std::process::ExitStatus {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Some(status) = node.0.try_wait().unwrap() {
            return status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "HTTP shutdown timed out"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

#[cfg(unix)]
#[test]
fn reactive_guest_without_sync_stops_on_sigint() {
    let directory = temp_path("reactive-sigint");
    std::fs::create_dir(&directory).unwrap();
    let guest = directory.join("guest.wat");
    std::fs::write(
        &guest,
        br#"(module
        (import "nx" "host_log" (func $log (param i32 i32)))
        (memory (export "memory") 1) (data (i32.const 0) "stopped")
        (func (export "run") unreachable) (func (export "init"))
        (func (export "shutdown") (call $log (i32.const 0) (i32.const 7))))"#,
    )
    .unwrap();
    let log_path = directory.join("node.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let mut node = Command::new(nx_bin())
        .args(["run", "--reactive"])
        .arg(guest)
        .arg("--datastore-path")
        .arg(directory.join("db"))
        .env("RUST_LOG", "nx_core=info")
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut signalled = false;
    loop {
        let output = std::fs::read_to_string(&log_path).unwrap();
        if let Some(status) = node.try_wait().unwrap() {
            let output = std::fs::read_to_string(&log_path).unwrap();
            assert!(signalled && status.success(), "{status}: {output}");
            assert_eq!(output.matches("[guest] stopped").count(), 1, "{output}");
            break;
        }
        if !signalled && output.contains("reactive module ready") {
            send_signal(node.id(), "INT");
            signalled = true;
        }
        if std::time::Instant::now() >= deadline {
            let _ = node.kill();
            let _ = node.wait();
            panic!("reactive lifecycle timed out: {output}");
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(unix)]
#[test]
fn serve_without_module_waits_for_sigterm_and_shuts_down_cleanly() {
    let data_dir = temp_path("serve-no-module");
    let log_path = temp_path("serve-no-module.log");
    let nx = nx_bin();
    let mut node = Command::new(&nx)
        .arg("serve")
        .env("RUST_LOG", "nx_core=debug")
        .arg("--datastore-path")
        .arg(&data_dir)
        .stdout(std::fs::File::create(&log_path).unwrap())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn nx serve");

    // Wait for installed handlers rather than assuming startup takes less than 150 ms.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let log = std::fs::read_to_string(&log_path).unwrap();
        if log.contains("shutdown signal handlers installed") {
            break;
        }
        if std::time::Instant::now() >= deadline {
            let _ = node.kill();
            let _ = node.wait();
            panic!("nx serve did not install signal handlers: {log}");
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(
        node.try_wait().expect("poll nx serve").is_none(),
        "nx serve exited before receiving a shutdown signal"
    );

    send_signal(node.id(), "TERM");
    let output = node.wait_with_output().expect("wait for nx serve");
    assert_success(&output, "nx serve");
    assert!(
        data_dir.is_dir(),
        "nx serve did not initialize the datastore"
    );
}

#[cfg(unix)]
#[test]
fn serve_starts_authenticated_management_listener_and_stops_it_on_sigterm() {
    let data_dir = temp_path("serve-management-data");
    let config_path = temp_path("serve-management-config.toml");
    let token_path = temp_path("serve-management-token");
    let listen: SocketAddr = free_addr().parse().unwrap();
    std::fs::write(&token_path, "top-secret\n").unwrap();
    std::fs::write(
        &config_path,
        format!(
            "[management]\nlisten = \"{listen}\"\ntoken_file = \"{}\"\n",
            token_path.display()
        ),
    )
    .unwrap();

    let nx = nx_bin();
    let node = Command::new(&nx)
        .arg("serve")
        .arg("--config")
        .arg(&config_path)
        .arg("--datastore-path")
        .arg(&data_dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn nx serve with management API");

    let unauthorized = wait_for_http(listen, None);
    assert!(unauthorized.starts_with("HTTP/1.1 401 Unauthorized"));
    let authenticated = wait_for_http(listen, Some("Bearer top-secret"));
    assert!(authenticated.starts_with("HTTP/1.1 200 OK"));
    assert_eq!(response_body(&authenticated), r#"{"status":"healthy"}"#);

    let ready = management_request(
        listen,
        "GET",
        "/api/v1/ready",
        Some("Bearer top-secret"),
        None,
        &[],
    );
    assert!(ready.starts_with("HTTP/1.1 200 OK"));

    let peers = management_request(
        listen,
        "GET",
        "/api/v1/peers",
        Some("Bearer top-secret"),
        None,
        &[],
    );
    assert!(peers.starts_with("HTTP/1.1 200 OK"));
    assert_eq!(response_body(&peers), r#"{"items":[],"next_cursor":null}"#);

    let wasm = minimal_run_module();
    let registered = management_request(
        listen,
        "POST",
        "/api/v1/modules",
        Some("Bearer top-secret"),
        Some("application/wasm"),
        &wasm,
    );
    assert!(registered.starts_with("HTTP/1.1 201 Created"));
    let module: serde_json::Value = serde_json::from_str(response_body(&registered)).unwrap();
    let module_id = module["id"].as_str().unwrap();
    assert_eq!(module_id.len(), 64);
    assert!(registered.contains(&format!("location: /api/v1/modules/{module_id}\r\n")));

    let duplicate = management_request(
        listen,
        "POST",
        "/api/v1/modules",
        Some("Bearer top-secret"),
        Some("application/wasm"),
        &wasm,
    );
    assert!(duplicate.starts_with("HTTP/1.1 200 OK"));
    assert_eq!(response_body(&duplicate), response_body(&registered));

    let modules = management_request(
        listen,
        "GET",
        "/api/v1/modules",
        Some("Bearer top-secret"),
        None,
        &[],
    );
    assert!(modules.starts_with("HTTP/1.1 200 OK"));
    assert!(response_body(&modules).contains(module_id));

    let inspected = management_request(
        listen,
        "GET",
        &format!("/api/v1/modules/{module_id}"),
        Some("Bearer top-secret"),
        None,
        &[],
    );
    assert!(inspected.starts_with("HTTP/1.1 200 OK"));
    assert_eq!(response_body(&inspected), response_body(&registered));

    let run = management_request(
        listen,
        "POST",
        &format!("/api/v1/modules/{module_id}/runs"),
        Some("Bearer top-secret"),
        None,
        &[],
    );
    assert!(run.starts_with("HTTP/1.1 204 No Content"));

    let keys = management_request(
        listen,
        "GET",
        "/api/v1/keys",
        Some("Bearer top-secret"),
        None,
        &[],
    );
    assert!(keys.starts_with("HTTP/1.1 200 OK"));
    assert_eq!(response_body(&keys), r#"{"items":[],"next_cursor":null}"#);

    let missing_key = management_request(
        listen,
        "GET",
        "/api/v1/keys/bWlzc2luZw",
        Some("Bearer top-secret"),
        None,
        &[],
    );
    assert!(missing_key.starts_with("HTTP/1.1 404 Not Found"));

    for _ in 0..2 {
        let deleted = management_request(
            listen,
            "DELETE",
            &format!("/api/v1/modules/{module_id}"),
            Some("Bearer top-secret"),
            None,
            &[],
        );
        assert!(deleted.starts_with("HTTP/1.1 204 No Content"));
    }
    let missing_module = management_request(
        listen,
        "GET",
        &format!("/api/v1/modules/{module_id}"),
        Some("Bearer top-secret"),
        None,
        &[],
    );
    assert!(missing_module.starts_with("HTTP/1.1 404 Not Found"));

    send_signal(node.id(), "TERM");
    let output = node.wait_with_output().expect("wait for nx serve");
    assert_success(&output, "nx serve with management API");
    assert!(TcpStream::connect(listen).is_err());
}

#[cfg(any(unix, windows))]
struct NodeGuard(std::process::Child);

#[cfg(any(unix, windows))]
impl Drop for NodeGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(any(unix, windows))]
fn wait_for_node_log(node: &mut NodeGuard, log_path: &Path, marker: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let log = std::fs::read_to_string(log_path).unwrap();
        assert!(node.0.try_wait().unwrap().is_none(), "{log}");
        if log.contains(marker) {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "missing {marker} in {}: {log}",
            log_path.display()
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

#[cfg(any(unix, windows))]
fn logged_address(node: &mut NodeGuard, log: &Path, message: &str, field: &str) -> SocketAddr {
    wait_for_node_log(node, log, &format!("\"message\":\"{message}\""));
    std::fs::read_to_string(log)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|entry| entry["fields"]["message"] == message)
        .unwrap()["fields"][field]
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}

#[cfg(any(unix, windows))]
#[test]
#[ignore = "requires both compiled examples/collaborative_todo WASM builds"]
fn collaborative_todo_converges_during_three_node_reload() {
    use std::collections::BTreeMap;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    };
    use std::time::{Duration, Instant};

    let v1 = workspace_root().join(
        "examples/collaborative_todo/target/wasm32-unknown-unknown/release/collaborative_todo.wasm",
    );
    let v2 = workspace_root().join(
        "target/collaborative-todo-v2/wasm32-unknown-unknown/release/collaborative_todo.wasm",
    );
    for artifact in [&v1, &v2] {
        assert!(artifact.is_file(), "build {} first", artifact.display());
    }
    #[cfg(target_os = "macos")]
    let directory = PathBuf::from("/private/tmp").join(temp_path("nx-todo").file_name().unwrap());
    #[cfg(not(target_os = "macos"))]
    let directory = temp_path("nx-todo");
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .unwrap();
    }
    #[cfg(windows)]
    std::fs::create_dir(&directory).unwrap();
    let directory = directory.canonicalize().unwrap();
    #[cfg(unix)]
    let socket = directory.join("reload.sock");
    #[cfg(windows)]
    let socket = PathBuf::from(format!(
        r"\\.\pipe\nx-todo-{}-{}",
        std::process::id(),
        directory.file_name().unwrap().to_string_lossy()
    ));
    let mut nodes = Vec::new();
    let mut transport: Vec<SocketAddr> = Vec::new();
    for index in 0..3 {
        let log_path = directory.join(format!("{index}.log"));
        let log = std::fs::File::create(&log_path).unwrap();
        let mut command = Command::new(nx_bin());
        command
            .args([
                "run",
                "--serve-http",
                "--http-listen",
                "127.0.0.1:0",
                "--listen",
                "127.0.0.1:0",
                "--observability-listen",
                "127.0.0.1:0",
                "--log-format",
                "json",
            ])
            .arg("--datastore-path")
            .arg(directory.join(format!("{index}-db")));
        for peer in &transport {
            command.arg("--peer").arg(peer.to_string());
        }
        if index == 0 {
            command.arg("--reload-socket").arg(&socket);
        }
        let mut node = NodeGuard(
            command
                .arg(&v1)
                .env("RUST_LOG", "info")
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .unwrap(),
        );
        transport.push(logged_address(&mut node, &log_path, "listening", "addr"));
        let app = logged_address(
            &mut node,
            &log_path,
            "application HTTP listening",
            "address",
        );
        let metrics = logged_address(
            &mut node,
            &log_path,
            "observability endpoint started",
            "addr",
        );
        if index == 0 {
            wait_for_node_log(&mut node, &log_path, "reactive reload socket listening");
        }
        nodes.push((node, log_path, app, metrics));
    }
    let get = |addr, path| {
        let response = http_request(addr, "GET", path, "", &[]);
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        response_body(&response).to_owned()
    };
    let observations = || {
        nodes
            .iter()
            .map(|(_, log, _, metrics)| {
                let body = get(*metrics, "/metrics");
                let counters = [
                    "numax_peers_connected",
                    "numax_peer_connects_total",
                    "numax_peer_disconnects_total",
                ]
                .map(|name| {
                    body.lines()
                        .find_map(|line| {
                            let (metric, value) = line.split_once(' ')?;
                            (metric == name).then(|| value.parse::<usize>().unwrap())
                        })
                        .unwrap_or_else(|| panic!("missing metric {name}"))
                });
                let log = std::fs::read_to_string(log).unwrap();
                let handshakes = ["handshake complete", "incoming peer connected"]
                    .map(|marker| log.matches(&format!("\"message\":\"{marker}\"")).count());
                (counters, handshakes)
            })
            .collect::<Vec<_>>()
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    let before = loop {
        let snapshot = observations();
        if snapshot
            .iter()
            .all(|(counts, handshakes)| counts[0] == 2 && handshakes.iter().sum::<usize>() >= 2)
        {
            break snapshot;
        }
        assert!(
            Instant::now() < deadline,
            "mesh did not become healthy: {snapshot:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    for (_, _, app, _) in &nodes {
        assert!(get(*app, "/").contains("data-build=\"v1\""));
        assert!(get(*app, "/todos").is_empty());
    }

    let (startup, ready) = mpsc::channel();
    let finished = AtomicBool::new(false);
    let (started, ended, writes) = std::thread::scope(|scope| {
        let writers: Vec<_> = nodes
            .iter()
            .enumerate()
            .map(|(index, &(_, _, app, _))| {
                let startup = startup.clone();
                let finished = &finished;
                scope.spawn(move || {
                    let mut writes = Vec::new();
                    let deadline = Instant::now() + Duration::from_secs(20);
                    for sequence in 0.. {
                        let title = format!("node-{index} todo-{sequence}");
                        let response = http_request(
                            app,
                            "POST",
                            "/todos",
                            "x-numax-demo: 1\r\n",
                            title.as_bytes(),
                        );
                        let end = Instant::now();
                        if response.starts_with("HTTP/1.1 201 ") {
                            let id = response_body(&response).to_owned();
                            assert!(
                                id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit()),
                                "{response}"
                            );
                            writes.push((end, id, title));
                        } else {
                            assert!(
                                index == 0
                                    && sequence != 0
                                    && response.starts_with("HTTP/1.1 503 "),
                                "node {index}: {response}"
                            );
                        }
                        if sequence == 0 {
                            startup.send(()).unwrap();
                        }
                        if finished.load(Ordering::Acquire) {
                            break;
                        }
                        assert!(Instant::now() < deadline, "reload did not finish");
                        std::thread::sleep(Duration::from_millis(15));
                    }
                    writes
                })
            })
            .collect();
        drop(startup);
        for _ in 0..3 {
            if let Err(error) = ready.recv_timeout(Duration::from_secs(5)) {
                finished.store(true, Ordering::Release);
                panic!("writers did not start: {error}");
            }
        }
        let started = Instant::now();
        let output = Command::new(nx_bin())
            .arg("reload")
            .arg("--socket")
            .arg(&socket)
            .arg(&v2)
            .output();
        let ended = Instant::now();
        finished.store(true, Ordering::Release);
        assert_success(&output.unwrap(), "reload collaborative todo");
        (
            started,
            ended,
            writers
                .into_iter()
                .map(|writer| writer.join().unwrap())
                .collect::<Vec<_>>(),
        )
    });
    let mut expected = BTreeMap::new();
    for (index, writes) in writes.into_iter().enumerate() {
        assert!(!writes.is_empty(), "no confirmed writes on node {index}");
        if index != 0 {
            assert!(
                writes
                    .iter()
                    .any(|(confirmed, _, _)| { started < *confirmed && *confirmed < ended }),
                "no confirmed write overlapped the reload on node {index}"
            );
        }
        for (_, id, title) in writes {
            assert!(
                expected.insert(id, title).is_none(),
                "duplicate confirmed ID"
            );
        }
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    for (index, (_, _, app, _)) in nodes.iter().enumerate() {
        let build = if index == 0 { "v2" } else { "v1" };
        assert!(get(*app, "/").contains(&format!("data-build=\"{build}\"")));
        loop {
            let received: BTreeMap<_, _> = get(*app, "/todos")
                .lines()
                .map(|line| {
                    let (id, title) = line.split_once('\t').unwrap();
                    (id.to_owned(), title.to_owned())
                })
                .collect();
            if expected
                .iter()
                .all(|(id, title)| received.get(id) == Some(title))
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {index} is missing confirmed creations: expected {expected:?}, received {received:?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    assert_eq!(
        observations(),
        before,
        "peer connectivity changed during the run"
    );
    eprintln!(
        "{} confirmed todos converged on all 3 nodes; connection and handshake counts unchanged",
        expected.len()
    );
    drop(nodes);
    std::fs::remove_dir_all(directory).unwrap();
}

#[cfg(unix)]
#[test]
#[ignore = "requires compiled examples/reactive_dashboard WASM"]
fn reactive_dashboard_reads_remote_counter_on_second_node() {
    let guest = workspace_root().join(
        "examples/reactive_dashboard/target/wasm32-unknown-unknown/release/reactive_dashboard.wasm",
    );
    assert!(guest.is_file(), "build the reactive_dashboard WASM first");
    let root = temp_path("reactive-counter");
    std::fs::create_dir(&root).unwrap();
    let listen = free_addr();
    let spawn = |name: &str, args: &[&str]| {
        let log = std::fs::File::create(root.join(name)).unwrap();
        NodeGuard(
            Command::new(nx_bin())
                .arg("run")
                .arg(&guest)
                .args(args)
                .arg("--datastore-path")
                .arg(root.join(format!("{name}-db")))
                .env("RUST_LOG", "nx_core=info")
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .unwrap(),
        )
    };
    let mut subscriber = spawn("subscriber", &["--reactive", "--listen", &listen]);
    let wait = |node: &mut NodeGuard, name: &str, marker: &str| {
        wait_for_node_log(node, &root.join(name), marker);
    };
    wait(&mut subscriber, "subscriber", "reactive module ready");
    let writer = spawn("writer", &["--listen", &free_addr(), "--peer", &listen]);
    wait(
        &mut subscriber,
        "subscriber",
        "[guest] dashboard:visits = 1",
    );
    drop(writer);
    wait(
        &mut subscriber,
        "subscriber",
        "[guest] dashboard disconnected:",
    );
    wait(&mut subscriber, "subscriber", "[guest] dashboard tick:");
    let sender = spawn(
        "sender",
        &["--reactive", "--listen", &free_addr(), "--peer", &listen],
    );
    wait(
        &mut subscriber,
        "subscriber",
        "[guest] dashboard received binary probe",
    );
    drop(sender);
    drop(subscriber);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
#[ignore = "requires compiled distributed_inventory and inventory_watch WASM"]
fn reactive_inventory_opens_and_clears_one_reorder_alert_for_two_shops() {
    use std::time::{Duration, Instant};

    let workspace = workspace_root();
    let inventory = workspace.join(
        "examples/distributed_inventory/target/wasm32-unknown-unknown/release/distributed_inventory.wasm",
    );
    let watch = workspace.join(
        "examples/reactive_dashboard/target/wasm32-unknown-unknown/release/examples/inventory_watch.wasm",
    );
    for guest in [&inventory, &watch] {
        assert!(guest.is_file(), "build the guest at {}", guest.display());
    }
    let root = temp_path("reactive-inventory");
    std::fs::create_dir(&root).unwrap();
    let listen = free_addr();
    let spawn = |guest: &Path, store: &str, log_path: &Path, args: &[&str], action: &str| {
        let log = std::fs::File::create(log_path).unwrap();
        NodeGuard(
            Command::new(nx_bin())
                .arg("run")
                .arg(guest)
                .args(args)
                .arg("--datastore-path")
                .arg(root.join(store))
                .env("NX_INVENTORY_ACTION", action)
                .env("RUST_LOG", "nx_core::runtime=debug")
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .unwrap(),
        )
    };
    let warehouse_log = root.join("warehouse.log");
    let mut warehouse = spawn(
        &watch,
        "warehouse",
        &warehouse_log,
        &["--reactive", "--listen", &listen],
        "",
    );
    wait_for_node_log(&mut warehouse, &warehouse_log, "reactive module ready");
    let steps = [
        ("north", "restock", "stock=10 OK"),
        ("north", "sale", "stock=6 OK"),
        ("south", "sale", "stock=2 REORDER"),
        ("north", "return", "stock=4 BELOW THRESHOLD"),
        ("south", "restock", "stock=14 STOCK RESTORED"),
    ];
    let stop = |mut writer: NodeGuard, log_path: &Path| {
        send_signal(writer.0.id(), "TERM");
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = writer.0.try_wait().unwrap() {
                assert!(
                    status.success(),
                    "{} exited with {status}",
                    log_path.display()
                );
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{} did not exit",
                log_path.display()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    let mut north_sale = None;
    for (index, (shop, action, expected)) in steps.iter().enumerate() {
        let writer_log = root.join(format!("{index}-{shop}-{action}.log"));
        let mut writer = spawn(
            &inventory,
            shop,
            &writer_log,
            &["--listen", "127.0.0.1:0", "--peer", &listen],
            action,
        );
        wait_for_node_log(
            &mut writer,
            &writer_log,
            "shutdown signal handlers installed",
        );
        wait_for_node_log(
            &mut warehouse,
            &warehouse_log,
            &format!("[guest] inventory:sku-1 {expected}"),
        );
        match (*shop, *action) {
            ("north", "sale") => north_sale = Some((writer, writer_log)),
            ("south", "sale") => {
                let (north, log_path) = north_sale.take().expect("North sale node is running");
                stop(north, &log_path);
                stop(writer, &writer_log);
            }
            _ => stop(writer, &writer_log),
        }
    }
    let log = std::fs::read_to_string(&warehouse_log).unwrap();
    let observed: Vec<_> = log
        .lines()
        .filter_map(|line| {
            line.split_once("[guest] inventory:sku-1 ")
                .map(|(_, state)| state)
        })
        .collect();
    assert_eq!(observed, steps.map(|(_, _, state)| state));
    drop(warehouse);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn management_cancels_looping_guests_on_timeout_and_shutdown() {
    let data_dir = temp_path("management-loop-data");
    let config_path = temp_path("management-loop.toml");
    let token_path = temp_path("management-loop-token");
    let listen: SocketAddr = free_addr().parse().unwrap();
    std::fs::write(&token_path, "top-secret").unwrap();
    std::fs::write(
        &config_path,
        format!(
            "[management]\nlisten = \"{listen}\"\ntoken_file = \"{}\"\nrequest_timeout_secs = 1\n",
            token_path.display(),
        ),
    )
    .unwrap();
    let log_path = temp_path("management-loop.log");
    let spawn_node = || {
        let log = std::fs::File::create(&log_path).unwrap();
        NodeGuard(
            Command::new(nx_bin())
                .args(["serve", "--shutdown-timeout", "100ms"])
                .arg("--config")
                .arg(&config_path)
                .arg("--datastore-path")
                .arg(&data_dir)
                .env("TOKIO_WORKER_THREADS", "1")
                .env("RUST_LOG", "nx_core=debug,nx_api=debug")
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .unwrap(),
        )
    };
    let mut node = spawn_node();
    wait_for_http(listen, Some("Bearer top-secret"));

    let mut run_path = String::new();
    for loop_in_start_function in [false, true] {
        let mut wasm = minimal_run_module();
        wasm.truncate(wasm.len() - 6); // Replace the original code section.
        if loop_in_start_function {
            wasm.extend([8, 1, 0]); // Start section: invoke function 0 during instantiation.
        }
        wasm.extend([10, 9, 1, 7, 0, 3, 0x40, 0x0c, 0, 0x0b, 0x0b]);
        let registered = management_request(
            listen,
            "POST",
            "/api/v1/modules",
            Some("Bearer top-secret"),
            Some("application/wasm"),
            &wasm,
        );
        assert!(
            registered.starts_with("HTTP/1.1 201 Created"),
            "{registered}"
        );
        let module: serde_json::Value = serde_json::from_str(response_body(&registered)).unwrap();
        run_path = format!("/api/v1/modules/{}/runs", module["id"].as_str().unwrap());
        let response = management_request(
            listen,
            "POST",
            &run_path,
            Some("Bearer top-secret"),
            None,
            &[],
        );
        assert!(
            response.starts_with("HTTP/1.1 504 Gateway Timeout"),
            "{response}"
        );
        assert!(response_body(&response).contains("request_timeout"));
        let health = management_request(
            listen,
            "GET",
            "/api/v1/health",
            Some("Bearer top-secret"),
            None,
            &[],
        );
        assert!(health.starts_with("HTTP/1.1 200 OK"));
    }

    // Use a separate, long HTTP deadline for the shutdown check. With the one-second
    // deadline above, a descheduled CI test process can send SIGTERM only after the
    // request has already timed out, incorrectly reporting a cancellation failure.
    node.0.kill().unwrap();
    node.0.wait().unwrap();
    let config = std::fs::read_to_string(&config_path).unwrap();
    std::fs::write(
        &config_path,
        config.replace("request_timeout_secs = 1", "request_timeout_secs = 30"),
    )
    .unwrap();
    node = spawn_node();
    wait_for_http(listen, Some("Bearer top-secret"));

    // Wait for actual startup and compilation instead of assuming that a fixed
    // sleep is enough on all CI platforms. The log is truncated on each spawn.
    let wait_for_log = |message: &str| {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let log = std::fs::read_to_string(&log_path).unwrap();
            if log.contains(message) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "daemon did not reach {message}:\n{log}"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    };
    wait_for_log("shutdown signal handlers installed");

    // Run the persisted looping start function. Shutdown must complete well
    // before the thirty-second HTTP deadline, even on a loaded CI runner.
    let mut stream = TcpStream::connect(listen).unwrap();
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(3)))
        .unwrap();
    write!(stream, "POST {run_path} HTTP/1.1\r\nHost: {listen}\r\nAuthorization: Bearer top-secret\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
    wait_for_log("instantiating guest module");
    let health = management_request(
        listen,
        "GET",
        "/api/v1/health",
        Some("Bearer top-secret"),
        None,
        &[],
    );
    assert!(health.starts_with("HTTP/1.1 200 OK"));
    send_signal(node.0.id(), "TERM");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Some(status) = node.0.try_wait().unwrap() {
            // A bounded forced shutdown reports an error; graceful completion is also valid.
            assert!(
                matches!(status.code(), Some(0 | 1)),
                "unexpected exit: {status}"
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "daemon did not stop after cancelling the guest:\n{}",
            std::fs::read_to_string(&log_path).unwrap()
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let mut response = String::new();
    let _ = stream.read_to_string(&mut response);
    assert!(
        !response.contains("504 Gateway Timeout"),
        "shutdown waited for the longer HTTP timeout instead of cancelling the guest"
    );
    assert!(TcpStream::connect(listen).is_err());
}

#[cfg(unix)]
#[test]
fn management_bind_failure_rolls_back_started_observability_service() {
    let data_dir = temp_path("serve-management-rollback-data");
    let config_path = temp_path("serve-management-rollback-config.toml");
    let token_path = temp_path("serve-management-rollback-token");
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let management_addr = occupied.local_addr().unwrap();
    let observability_addr = free_addr();
    std::fs::write(&token_path, "top-secret\n").unwrap();
    std::fs::write(
        &config_path,
        format!(
            "[observability]\nlisten = \"{observability_addr}\"\n\n[management]\nlisten = \"{management_addr}\"\ntoken_file = \"{}\"\n",
            token_path.display()
        ),
    )
    .unwrap();

    let output = Command::new(nx_bin())
        .arg("serve")
        .arg("--config")
        .arg(&config_path)
        .arg("--datastore-path")
        .arg(&data_dir)
        .output()
        .expect("run nx serve with occupied management port");

    assert!(!output.status.success());
    assert!(
        TcpStream::connect(&observability_addr).is_err(),
        "observability listener remained open after management startup failed"
    );
    assert!(data_dir.is_dir());
}

#[test]
#[ignore = "requires built distributed_counter.wasm and local TCP sockets"]
fn two_nx_run_processes_converge_distributed_counter() {
    let wasm = assert_counter_wasm_exists();

    let addr_a = free_addr();
    let addr_b = free_addr();
    let data_a = temp_path("cli-smoke-a");
    let data_b = temp_path("cli-smoke-b");
    let nx = nx_bin();

    let node_a = Command::new(&nx)
        .arg("run")
        .arg(&wasm)
        .arg("--listen")
        .arg(&addr_a)
        .arg("--peer")
        .arg(&addr_b)
        .arg("--datastore-path")
        .arg(&data_a)
        .arg("--wait-before-run")
        .arg("1500ms")
        .arg("--settle-for")
        .arg("1800ms")
        .arg("--print-gcounter")
        .arg(COUNTER_KEY)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn node A");

    std::thread::sleep(std::time::Duration::from_millis(200));

    let output_b = Command::new(&nx)
        .arg("run")
        .arg(&wasm)
        .arg("--listen")
        .arg(&addr_b)
        .arg("--peer")
        .arg(&addr_a)
        .arg("--datastore-path")
        .arg(&data_b)
        .arg("--wait-before-run")
        .arg("1500ms")
        .arg("--settle-for")
        .arg("1800ms")
        .arg("--print-gcounter")
        .arg(COUNTER_KEY)
        .output()
        .expect("run node B");

    let output_a = node_a.wait_with_output().expect("wait node A");

    assert_success(&output_a, "node A");
    assert_success(&output_b, "node B");
    assert_printed_counter(&output_a, "node A", 2);
    assert_printed_counter(&output_b, "node B", 2);
}

#[test]
#[ignore = "requires v0.1.5 nx binary, built distributed_counter.wasm and local TCP sockets"]
fn different_protocol_versions_reject_connection_without_exchanging_ops() {
    for format in ["json", "bincode"] {
        reject_previous_protocol(format, nx_bin(), previous_nx_bin(), true);
    }
}

#[test]
#[ignore = "requires v0.1.6 binary and compiled counter guest"]
fn protocol_ten_rejects_released_protocol_nine() {
    let binary = PathBuf::from(
        std::env::var_os("NUMAX_PROTOCOL_9_BIN")
            .expect("set NUMAX_PROTOCOL_9_BIN to the v0.1.6 binary"),
    );
    for format in ["json", "bincode"] {
        reject_previous_protocol(format, nx_bin(), binary.clone(), false);
        reject_previous_protocol(format, binary.clone(), nx_bin(), false);
    }
}

fn reject_previous_protocol(
    format: &str,
    current_nx: PathBuf,
    previous_nx: PathBuf,
    check_migration: bool,
) {
    let wasm = assert_counter_wasm_exists();

    let current_addr = free_addr();
    let previous_addr = free_addr();
    let current_data = temp_path("protocol-current");
    let previous_data = temp_path("protocol-previous");
    let mut listener = Command::new(&current_nx);
    if check_migration {
        listener
            .args(["run"])
            .arg(&wasm)
            .arg("--peer")
            .arg(&previous_addr);
    } else {
        listener.arg("run").arg(&wasm);
    }
    let current_node = listener
        .env("RUST_LOG", "nx_net=error")
        .env("NX_SERIALIZATION_FORMAT", format)
        .arg("--listen")
        .arg(&current_addr)
        .arg("--datastore-path")
        .arg(&current_data)
        .arg("--wait-before-run")
        .arg("1500ms")
        .arg("--settle-for")
        .arg("1800ms")
        .arg("--print-gcounter")
        .arg(COUNTER_KEY)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn current protocol node");

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while std::net::TcpStream::connect(&current_addr).is_err() {
        assert!(
            std::time::Instant::now() < deadline,
            "protocol listener did not start"
        );
        std::thread::yield_now();
    }

    let previous_output = Command::new(&previous_nx)
        .env("RUST_LOG", "nx_net=error")
        .env("NX_SERIALIZATION_FORMAT", format)
        .arg("run")
        .arg(&wasm)
        .arg("--listen")
        .arg(&previous_addr)
        .arg("--peer")
        .arg(&current_addr)
        .arg("--datastore-path")
        .arg(&previous_data)
        .arg("--wait-before-run")
        .arg("1500ms")
        .arg("--settle-for")
        .arg("1800ms")
        .arg("--print-gcounter")
        .arg(COUNTER_KEY)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("run previous protocol node");

    let current_output = current_node
        .wait_with_output()
        .expect("wait current protocol node");

    assert_success(&current_output, "current protocol node");
    assert_success(&previous_output, "previous protocol node");
    assert_printed_counter(&current_output, "current protocol node", 1);
    assert_printed_counter(&previous_output, "previous protocol node", 1);

    let current_stdout = String::from_utf8_lossy(&current_output.stdout);
    let current_stderr = String::from_utf8_lossy(&current_output.stderr);
    let previous_stdout = String::from_utf8_lossy(&previous_output.stdout);
    let previous_stderr = String::from_utf8_lossy(&previous_output.stderr);
    let current_reported_mismatch = current_stdout.contains("protocol version mismatch:")
        || current_stderr.contains("protocol version mismatch:");
    let previous_reported_mismatch = previous_stdout.contains("protocol version mismatch:")
        || previous_stderr.contains("protocol version mismatch:");
    assert!(
        current_reported_mismatch || previous_reported_mismatch,
        "neither node reported the protocol mismatch\ncurrent stdout:\n{current_stdout}\ncurrent stderr:\n{current_stderr}\nprevious stdout:\n{previous_stdout}\nprevious stderr:\n{previous_stderr}"
    );
    // The current schema prevents the old runtime from bypassing sequence tracking on downgrade.
    if !check_migration {
        std::fs::remove_dir_all(current_data).unwrap();
        std::fs::remove_dir_all(previous_data).unwrap();
        return;
    }
    let downgraded = Command::new(&previous_nx)
        .arg("run")
        .arg(&wasm)
        .arg("--listen")
        .arg(free_addr())
        .arg("--datastore-path")
        .arg(&current_data)
        .output()
        .expect("run old binary on upgraded store");
    assert!(!downgraded.status.success());
    assert!(
        String::from_utf8_lossy(&downgraded.stderr)
            .contains("unsupported future schema for op-log"),
        "unexpected downgrade result: {downgraded:?}"
    );

    // Reopen with the new runtime after the rejected old writer. The guest
    // adds exactly one increment: any old-runtime mutation would be visible
    // as a value above two or inconsistent sequence metadata on startup.
    let after_downgrade = Command::new(&current_nx)
        .arg("run")
        .arg(&wasm)
        .arg("--listen")
        .arg(free_addr())
        .arg("--datastore-path")
        .arg(&current_data)
        .arg("--settle-for")
        .arg("200ms")
        .arg("--print-gcounter")
        .arg(COUNTER_KEY)
        .output()
        .expect("reopen current store after rejected downgrade");
    assert_success(&after_downgrade, "store after rejected downgrade");
    assert_printed_counter(&after_downgrade, "store after rejected downgrade", 2);

    let unmigrated = Command::new(&current_nx)
        .arg("run")
        .arg(&wasm)
        .arg("--listen")
        .arg(free_addr())
        .arg("--datastore-path")
        .arg(&previous_data)
        .output()
        .expect("open v0.1.5 store before migration");
    assert!(!unmigrated.status.success());
    assert!(
        String::from_utf8_lossy(&unmigrated.stderr)
            .contains("schema migration required for op-log"),
        "unexpected upgrade result: {unmigrated:?}"
    );
    let migrated = Command::new(&current_nx)
        .arg("migrate")
        .arg("--datastore-path")
        .arg(&previous_data)
        .output()
        .expect("migrate v0.1.5 store");
    assert_success(&migrated, "v0.1.5 store migration");
    let upgraded = Command::new(&current_nx)
        .arg("run")
        .arg(&wasm)
        .arg("--listen")
        .arg(free_addr())
        .arg("--datastore-path")
        .arg(&previous_data)
        .arg("--settle-for")
        .arg("200ms")
        .arg("--print-gcounter")
        .arg(COUNTER_KEY)
        .output()
        .expect("run current binary on migrated v0.1.5 store");
    assert_success(&upgraded, "migrated v0.1.5 node");
    assert_printed_counter(&upgraded, "migrated v0.1.5 node", 2);
}

#[cfg(unix)]
#[test]
#[ignore = "requires built distributed_counter.wasm, local TCP sockets and Unix signals"]
fn sigterm_shutdown_preserves_counter_state() {
    use std::time::{Duration, Instant};

    let wasm = assert_counter_wasm_exists();
    let data = temp_path("cli-sigterm-data");
    let nx = nx_bin();
    let log_path = temp_path("cli-sigterm.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let mut node = NodeGuard(
        Command::new(&nx)
            .arg("run")
            .arg(&wasm)
            .arg("--listen")
            .arg("127.0.0.1:0")
            .arg("--datastore-path")
            .arg(&data)
            .arg("--shutdown-timeout")
            .arg("3s")
            .env("RUST_LOG", "nx_core::runtime=debug")
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .expect("spawn SIGTERM node"),
    );

    let read_log = || std::fs::read_to_string(&log_path).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = node.0.try_wait().unwrap() {
            panic!(
                "SIGTERM node exited before readiness: {status}\n{}",
                read_log()
            );
        }
        let output = read_log();
        if output.contains("shutdown signal handlers installed") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "handlers not installed: {output}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    send_signal(node.0.id(), "TERM");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = node.0.try_wait().unwrap() {
            assert!(
                status.success(),
                "SIGTERM node exited with {status}: {}",
                read_log()
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "SIGTERM node did not exit: {}",
            read_log()
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    let restart = restart_and_print_counter(&nx, &wasm, &data, "restart after SIGTERM");
    assert_printed_counter(&restart, "restart after SIGTERM", 2);
    std::fs::remove_file(log_path).unwrap();
    std::fs::remove_dir_all(data).unwrap();
}

#[cfg(unix)]
#[test]
#[ignore = "requires built distributed_counter.wasm, local TCP sockets and Unix signals"]
fn crash_restart_keeps_counter_state_consistent() {
    let wasm = assert_counter_wasm_exists();
    let data = temp_path("cli-crash-data");
    let nx = nx_bin();

    let child = Command::new(&nx)
        .arg("run")
        .arg(&wasm)
        .arg("--listen")
        .arg("127.0.0.1:0")
        .arg("--datastore-path")
        .arg(&data)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn crash node");

    std::thread::sleep(std::time::Duration::from_millis(1500));
    send_signal(child.id(), "KILL");
    let output = child.wait_with_output().expect("wait crash node");
    assert!(
        !output.status.success(),
        "crash node should not exit successfully after SIGKILL"
    );

    let restart = restart_and_print_counter(&nx, &wasm, &data, "restart after crash");
    let value = printed_counter_value(&restart, "restart after crash");
    assert!(
        (1..=2).contains(&value),
        "restart after crash produced inconsistent value {value}"
    );
}
