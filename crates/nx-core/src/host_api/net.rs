use anyhow::Result;
use nx_sync::NodeId;
use wasmtime::{Caller, Linker, Memory};

use crate::runtime::HostState;

const ERR_BUF_TOO_SMALL: i32 = -2;
const ERR_INTERNAL: i32 = -3;
const ERR_SYNC_DISABLED: i32 = -5;

const MAX_OUT_CAP: u32 = 1024 * 1024;

fn get_memory(caller: &mut Caller<'_, HostState>) -> Option<Memory> {
    match caller.get_export("memory") {
        Some(wasmtime::Extern::Memory(mem)) => Some(mem),
        _ => None,
    }
}

fn write_bytes(
    caller: &mut Caller<'_, HostState>,
    memory: &Memory,
    out_ptr: u32,
    out_cap: u32,
    bytes: &[u8],
    api_name: &str,
) -> i32 {
    if out_cap > MAX_OUT_CAP {
        eprintln!("[nx-core] {api_name}: output capacity too large: {out_cap} (max {MAX_OUT_CAP})");
        return ERR_INTERNAL;
    }
    if bytes.len() > out_cap as usize {
        return ERR_BUF_TOO_SMALL;
    }
    if let Err(e) = memory.write(caller, out_ptr as usize, bytes) {
        eprintln!("[nx-core] {api_name}: failed to write output: {e}");
        return ERR_INTERNAL;
    }

    bytes.len() as i32
}

fn encode_peers(peers: &[(String, NodeId)]) -> std::result::Result<Vec<u8>, i32> {
    let peer_count = u32::try_from(peers.len()).map_err(|_| ERR_INTERNAL)?;
    let mut out = Vec::new();
    out.extend_from_slice(&peer_count.to_le_bytes());

    for (addr, node_id) in peers {
        let addr = addr.as_bytes();
        let node_id = node_id.as_str().as_bytes();
        let addr_len = u32::try_from(addr.len()).map_err(|_| ERR_INTERNAL)?;
        let node_id_len = u32::try_from(node_id.len()).map_err(|_| ERR_INTERNAL)?;

        out.extend_from_slice(&addr_len.to_le_bytes());
        out.extend_from_slice(&node_id_len.to_le_bytes());
        out.extend_from_slice(addr);
        out.extend_from_slice(node_id);
    }

    Ok(out)
}

fn net_node_id_impl(mut caller: Caller<'_, HostState>, out_ptr: u32, out_cap: u32) -> i32 {
    let memory = match get_memory(&mut caller) {
        Some(m) => m,
        None => {
            eprintln!("[nx-core] net_node_id: no `memory` export on guest");
            return ERR_INTERNAL;
        }
    };
    let Some(handle) = caller.data().sync_handle.as_ref() else {
        return ERR_SYNC_DISABLED;
    };
    let node_id = handle.node_id().as_str().as_bytes().to_vec();

    write_bytes(
        &mut caller,
        &memory,
        out_ptr,
        out_cap,
        &node_id,
        "net_node_id",
    )
}

async fn net_peers_impl(mut caller: Caller<'_, HostState>, out_ptr: u32, out_cap: u32) -> i32 {
    let memory = match get_memory(&mut caller) {
        Some(m) => m,
        None => {
            eprintln!("[nx-core] net_peers: no `memory` export on guest");
            return ERR_INTERNAL;
        }
    };
    let Some(handle) = caller.data().sync_handle.as_ref().cloned() else {
        return ERR_SYNC_DISABLED;
    };

    let peers = handle.connected_peers().await;
    let encoded = match encode_peers(&peers) {
        Ok(encoded) => encoded,
        Err(code) => return code,
    };

    write_bytes(
        &mut caller,
        &memory,
        out_ptr,
        out_cap,
        &encoded,
        "net_peers",
    )
}

pub fn add_to_linker(linker: &mut Linker<HostState>) -> Result<()> {
    linker.func_wrap_async(
        "nx",
        "net_send_to",
        |mut caller: Caller<'_, HostState>,
         (peer_ptr, peer_len, topic_ptr, topic_len, data_ptr, data_len): (
            u32,
            u32,
            u32,
            u32,
            u32,
            u32,
        )| {
            Box::new(async move {
                let Some(handle) = caller.data().sync_handle.clone() else {
                    return ERR_SYNC_DISABLED;
                };
                if !(1..=8192).contains(&peer_len)
                    || !(1..=nx_net::MAX_GUEST_TOPIC as u32).contains(&topic_len)
                    || data_len > nx_net::MAX_GUEST_PAYLOAD as u32
                {
                    return -3;
                }
                let Some(memory) = get_memory(&mut caller) else {
                    return -3;
                };
                let data = memory.data(&caller);
                let slice = |ptr: u32, len: u32| data.get(ptr as usize..)?.get(..len as usize);
                let text = |ptr, len| std::str::from_utf8(slice(ptr, len)?).ok();
                let (Some(peer), Some(topic), Some(payload)) = (
                    text(peer_ptr, peer_len),
                    text(topic_ptr, topic_len),
                    slice(data_ptr, data_len),
                ) else {
                    return -3;
                };
                handle
                    .enqueue_message(NodeId::new(peer), topic.to_owned(), payload.to_vec())
                    .await
                    .err()
                    .unwrap_or(0)
            })
        },
    )?;
    linker.func_wrap(
        "nx",
        "event_read",
        |mut caller: Caller<'_, HostState>, ptr: u32, capacity: u32| -> i32 {
            let Some(memory) = get_memory(&mut caller) else {
                return ERR_INTERNAL;
            };
            let (memory, state) = memory.data_and_store_mut(&mut caller);
            let Some(bytes) = state.callback_bytes.as_deref() else {
                return ERR_INTERNAL;
            };
            if bytes.len() > capacity as usize {
                return ERR_BUF_TOO_SMALL;
            }
            let Some(output) = memory
                .get_mut(ptr as usize..)
                .and_then(|tail| tail.get_mut(..bytes.len()))
            else {
                return ERR_INTERNAL;
            };
            output.copy_from_slice(bytes);
            bytes.len() as i32
        },
    )?;
    linker.func_wrap(
        "nx",
        "net_node_id",
        |caller: Caller<'_, HostState>, out_ptr: u32, out_cap: u32| -> i32 {
            net_node_id_impl(caller, out_ptr, out_cap)
        },
    )?;

    linker.func_wrap_async(
        "nx",
        "net_peers",
        |caller: Caller<'_, HostState>, (out_ptr, out_cap): (u32, u32)| {
            Box::new(net_peers_impl(caller, out_ptr, out_cap))
        },
    )?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_peers_includes_addr_and_node_id() {
        let bytes = encode_peers(&[("127.0.0.1:9000".to_string(), NodeId::new("node-a"))]).unwrap();

        assert_eq!(u32::from_le_bytes(bytes[0..4].try_into().unwrap()), 1);
        assert!(bytes.ends_with(b"127.0.0.1:9000node-a"));
    }
}
