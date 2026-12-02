use core::cell::Cell;
use nx_sdk::{crdt::pncounter, events::RemoteOpKind, log};

const SKU: &str = "inventory:sku-1";
const REORDER_THRESHOLD: i64 = 5;

thread_local! {
    static REORDER_OPEN: Cell<bool> = const { Cell::new(false) };
}

#[unsafe(no_mangle)]
pub extern "C" fn init() {}

#[unsafe(no_mangle)]
pub extern "C" fn shutdown() {}

fn update_stock(key: &str, kind: RemoteOpKind) {
    if !matches!(
        kind,
        RemoteOpKind::PNCounterIncrement | RemoteOpKind::PNCounterDecrement
    ) {
        return;
    }

    let stock = match pncounter::value(key) {
        Ok(stock) => stock,
        Err(error) => {
            log(&format!("stock read failed for {key}: {error}"));
            return;
        }
    };

    let reorder = stock < REORDER_THRESHOLD;
    let status = match (REORDER_OPEN.replace(reorder), reorder) {
        (false, true) => "REORDER",
        (true, false) => "STOCK RESTORED",
        (false, false) => "OK",
        (true, true) => "BELOW THRESHOLD",
    };
    log(&format!("{key} stock={stock} {status}"));
}

nx_sdk::on_remote_op!(SKU, update_stock);
