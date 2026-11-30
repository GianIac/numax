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
