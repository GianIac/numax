use nx_sdk::{crdt::gcounter, events::RemoteOpKind, log};

const KEY: &str = "dashboard:visits";

#[unsafe(no_mangle)]
pub extern "C" fn run() {
    if let Err(error) = gcounter::inc(KEY, 1) {
        log(&format!("counter increment failed: {error}"));
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn init() {}

#[unsafe(no_mangle)]
pub extern "C" fn shutdown() {}

fn report(key: &str, kind: RemoteOpKind) {
    if kind == RemoteOpKind::GCounterIncrement {
        match gcounter::value(key) {
            Ok(value) => log(&format!("{key} = {value}")),
            Err(error) => log(&format!("counter read failed: {error}")),
        }
    }
}

nx_sdk::on_remote_op!(KEY, report);

const TOPIC: &str = "dashboard:probe";
const PROBE: &[u8] = &[0, 0xff, 42];

fn connected(peer: &str) {
    log(&format!("dashboard connected: {peer}"));
}

fn disconnected(peer: &str) {
    log(&format!("dashboard disconnected: {peer}"));
}
fn message(topic: &str, payload: &[u8]) {
    if topic == TOPIC && payload == PROBE {
        log("dashboard received binary probe");
    }
}
fn tick(elapsed: u64) {
    static FIRST: core::sync::atomic::AtomicBool = core::sync::atomic::AtomicBool::new(true);
    if FIRST.swap(false, core::sync::atomic::Ordering::Relaxed) {
        log(&format!("dashboard tick: {elapsed}"));
    }
    static SENT: core::sync::atomic::AtomicBool = core::sync::atomic::AtomicBool::new(false);
    if !SENT.load(core::sync::atomic::Ordering::Relaxed)
        && let Ok(peers) = nx_sdk::net::peers()
        && let Some(peer) = peers.first()
        && nx_sdk::net::send_to(&peer.node_id, TOPIC, PROBE).is_ok()
    {
        SENT.store(true, core::sync::atomic::Ordering::Relaxed);
    }
}

nx_sdk::on_peer_connected!(connected);
nx_sdk::on_peer_disconnected!(disconnected);
nx_sdk::on_message!(TOPIC, message);
nx_sdk::on_tick!(100, tick);
