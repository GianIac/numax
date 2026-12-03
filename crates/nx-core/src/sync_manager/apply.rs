use std::collections::HashMap;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Instant;

use anyhow::Context;
use nx_sync::{GCounter, LwwMap, LwwRegister, ORSet, Op, OpKind, PNCounter, Rga};
use tracing::debug;

use super::replication::{
    apply_seen_insertions, plan_op_log_evictions, plan_seen_evictions,
    prune_op_log_and_return_evicted,
};
use super::storage::{persist_remote_ops_batch, remote_sequence_sets};
use super::types::*;

#[cfg(test)]
static REMOTE_REPLAY_TRACE_ENABLED: AtomicBool = AtomicBool::new(false);

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
pub(super) fn set_remote_replay_trace_enabled(enabled: bool) {
    REMOTE_REPLAY_TRACE_ENABLED.store(enabled, Ordering::Relaxed);
}

#[derive(Debug)]
pub(super) struct RemoteBatchPreparation;

impl std::fmt::Display for RemoteBatchPreparation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("remote batch preparation failed before CRDT persistence")
    }
}

#[cfg(test)]
fn record_remote_apply_timing(stage: &'static str, started: Instant, success: bool) {
    tracing::debug!(
        target: "nx_core::sync_manager::apply",
        message = stage,
        elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
        success,
        "bounded remote apply diagnostic"
    );
}

#[cfg(test)]
fn trace_remote_apply_work(
    input: usize,
    applied: usize,
    duplicates: usize,
    applied_ids: &[String],
    duplicate_ids: &[String],
    success: bool,
) {
    let applied_ids = serde_json::to_string(applied_ids).ok();
    let duplicate_ids = serde_json::to_string(duplicate_ids).ok();
    tracing::debug!(
        target: "nx_core::sync_manager::apply",
        remote_apply_input_ops = input as u64,
        remote_apply_applied_ops = applied as u64,
        remote_apply_duplicate_ops = duplicates as u64,
        remote_apply_applied_ids = applied_ids.as_deref().unwrap_or(""),
        remote_apply_duplicate_ids = duplicate_ids.as_deref().unwrap_or(""),
        remote_apply_trace_complete = applied_ids.is_some() && duplicate_ids.is_some(),
        remote_apply_success = success,
        "bounded remote apply work"
    );
}

#[cfg(test)]
pub(super) fn trace_remote_apply_batch(ops: &[nx_sync::SequencedOp]) {
    if ops.is_empty() || !REMOTE_REPLAY_TRACE_ENABLED.load(Ordering::Relaxed) {
        return;
    }
    let entries = ops
        .iter()
        .map(|entry| {
            let size = super::delivery::entry_bytes(&entry.op, &entry.position)?;
            Some(serde_json::json!({
                "id": entry.op.id.as_str(),
                "origin": entry.op.origin.as_str(),
                "generation": entry.position.generation,
                "sequence": entry.position.sequence,
                "size": size,
                "expected_workload": matches!(
                    &entry.op.kind,
                    OpKind::GCounterIncrement { key, increment }
                        if key == "detector-nominal" && *increment == 1
                ),
            }))
        })
        .collect::<Option<Vec<_>>>();
    let encoded_entries = entries
        .as_ref()
        .filter(|entries| entries.len() == ops.len())
        .and_then(|entries| serde_json::to_string(entries).ok());
    tracing::debug!(
        target: "nx_core::sync_manager::apply",
        remote_apply_batch_operations = ops.len() as u64,
        remote_apply_batch_entries = encoded_entries.as_deref().unwrap_or(""),
        remote_apply_batch_trace_complete = encoded_entries.is_some(),
        "bounded sequenced remote apply batch"
    );
}

#[cfg(test)]
pub(super) async fn apply_remote_ops(
    ops: &[Op],
    context: &RemoteOpApplyContext<'_>,
) -> anyhow::Result<()> {
    apply_ops(ops.to_vec(), None, context).await.map(drop)
}

#[cfg(test)]
pub(super) async fn apply_sequenced_ops(
    ops: &[nx_sync::SequencedOp],
    context: &RemoteOpApplyContext<'_>,
) -> anyhow::Result<()> {
    apply_sequenced_ops_and_collect(ops, context)
        .await
        .map(drop)
}

pub(super) async fn apply_sequenced_ops_and_collect(
    ops: &[nx_sync::SequencedOp],
    context: &RemoteOpApplyContext<'_>,
) -> anyhow::Result<Vec<nx_sync::SequencedOp>> {
    anyhow::ensure!(
        ops.len() <= 1024,
        "sequenced batch exceeds operation budget"
    );
    #[cfg(test)]
    trace_remote_apply_batch(ops);
    let raw = ops.iter().map(|entry| entry.op.clone()).collect::<Vec<_>>();
    apply_ops(raw, Some(ops.to_vec()), context).await
}

async fn apply_ops(
    input: Vec<Op>,
    sequenced: Option<Vec<nx_sync::SequencedOp>>,
    context: &RemoteOpApplyContext<'_>,
) -> anyhow::Result<Vec<nx_sync::SequencedOp>> {
    if input.is_empty() {
        return Ok(Vec::new());
    }

    let apply_started = Instant::now();
    #[cfg(test)]
    let trace = super::storage::critical_trace::Job::new("remote")?;
    #[cfg(test)]
    let trace_sequenced_batch = sequenced.is_some();

    #[cfg(test)]
    let registry_wait_started = Instant::now();
    #[cfg(test)]
    let wait = trace.span("wait", "seen");
    let mut seen = Arc::clone(context.seen_ops).write_owned().await;
    #[cfg(test)]
    trace.acquired("seen", wait);
    #[cfg(test)]
    let wait = trace.span("wait", "log");
    let mut log = Arc::clone(context.op_log).write_owned().await;
    #[cfg(test)]
    trace.acquired("log", wait);
    #[cfg(test)]
    let wait = trace.span("wait", "gcounter");
    let mut counters = Arc::clone(context.counters).write_owned().await;
    #[cfg(test)]
    trace.acquired("gcounter", wait);
    #[cfg(test)]
    let wait = trace.span("wait", "pncounter");
    let mut pncounters = Arc::clone(context.pncounters).write_owned().await;
    #[cfg(test)]
    trace.acquired("pncounter", wait);
    #[cfg(test)]
    let wait = trace.span("wait", "lww_register");
    let mut lww_registers = Arc::clone(context.lww_registers).write_owned().await;
    #[cfg(test)]
    trace.acquired("lww_register", wait);
    #[cfg(test)]
    let wait = trace.span("wait", "lww_map");
    let mut lww_maps = Arc::clone(context.lww_maps).write_owned().await;
    #[cfg(test)]
    trace.acquired("lww_map", wait);
    #[cfg(test)]
    let wait = trace.span("wait", "orset");
    let mut orsets = Arc::clone(context.orsets).write_owned().await;
    #[cfg(test)]
    trace.acquired("orset", wait);
    #[cfg(test)]
    let wait = trace.span("wait", "rga");
    let mut rgas = Arc::clone(context.rgas).write_owned().await;
    #[cfg(test)]
    trace.acquired("rga", wait);
    #[cfg(test)]
    record_remote_apply_timing(
        "remote registry locks acquired",
        registry_wait_started,
        true,
    );

    let store = Arc::clone(context.store);
    let metrics = Arc::clone(context.metrics);
    let remote_events = context.remote_events.clone();
    let seen_ops_next_sequence = Arc::clone(context.seen_ops_next_sequence);
    let op_log_next_sequence = Arc::clone(context.op_log_next_sequence);
    let op_log_limit = context.op_log_limit;
    // Owned guards serialize this batch with local writes even if its caller is
    // cancelled. The worker must finish persistence and publication together;
    // the synchronous storage lease is acquired and dropped only inside it.
    #[cfg(test)]
    let storage_dispatch_started = Instant::now();
    #[cfg(test)]
    let dispatch_wait = trace.span("wait", "dispatch");
    #[cfg(test)]
    let marker_job = trace.clone();
    let work = move || {
        #[cfg(test)]
        let _release = marker_job.release_marker();
        #[cfg(test)]
        record_remote_apply_timing("remote storage job started", storage_dispatch_started, true);
        #[cfg(test)]
        let preparation_started = Instant::now();
        let ops = input.as_slice();
        let sequenced = sequenced.as_deref();
        let sequence_lease = if sequenced.is_some() {
            #[cfg(test)]
            let lease_wait = super::storage::critical_trace::phase("lease_wait");
            let lease = store.acquire_write_lease();
            #[cfg(test)]
            lease_wait.finish_result(&lease);
            Some(lease?)
        } else {
            None
        };
        let (accepted_entries, sequence_sets) = match (sequenced, sequence_lease.as_ref()) {
            (Some(entries), Some(lease)) => {
                remote_sequence_sets(lease, entries).context(RemoteBatchPreparation)?
            }
            _ => (Vec::new(), Vec::new()),
        };
        let accepted_ops = accepted_entries
            .iter()
            .map(|entry| entry.op.clone())
            .collect::<Vec<_>>();
        let ops = if sequenced.is_some() {
            accepted_ops.as_slice()
        } else {
            ops
        };
        let mut next_seen_sequence = seen_ops_next_sequence.load(Ordering::Relaxed);
        let mut next_op_log_sequence = op_log_next_sequence.load(Ordering::Relaxed);
        let mut inserted_ids = Vec::new();
        let mut inserted_ops = Vec::new();
        let mut duplicate_ids = Vec::new();
        let mut plans = Vec::new();
        let mut counter_updates = HashMap::new();
        let mut pncounter_updates = HashMap::new();
        let mut lww_register_updates = HashMap::new();
        let mut lww_map_updates = HashMap::new();
        let mut orset_updates = HashMap::new();
        let mut rga_updates = HashMap::new();

        for op in ops {
            let op_id = op.id.as_str();
            if sequenced.is_some() {
                anyhow::ensure!(
                    !seen.ids.contains(op_id) && !inserted_ids.iter().any(|id| id == op_id),
                    "operation UUID reused at another sequence"
                );
            }
            if seen.ids.contains(op_id) || inserted_ids.iter().any(|id| id == op_id) {
                debug!(op_id = %op.id, "skipping duplicate op");
                duplicate_ids.push(op_id.to_owned());
                continue;
            }

            let registries = RemoteCrdtRegistries {
                counters: &counters,
                pncounters: &pncounters,
                lww_registers: &lww_registers,
                lww_maps: &lww_maps,
                orsets: &orsets,
                rgas: &rgas,
            };
            let mut updates = RemoteCrdtUpdates {
                counters: &mut counter_updates,
                pncounters: &mut pncounter_updates,
                lww_registers: &mut lww_register_updates,
                lww_maps: &mut lww_map_updates,
                orsets: &mut orset_updates,
                rgas: &mut rga_updates,
            };
            apply_remote_op_to_crdt_updates(op, &registries, &mut updates);

            inserted_ids.push(op_id.to_string());
            inserted_ops.push(op.clone());
        }

        let seen_evicted = plan_seen_evictions(&seen, &inserted_ids);
        let op_log_evicted = plan_op_log_evictions(&log, &inserted_ops, op_log_limit);
        let last_insert_index = inserted_ops.len().saturating_sub(1);

        for (index, op) in inserted_ops.iter().enumerate() {
            plans.push(OpPersistencePlan {
                local_generation: None,
                op: op.clone(),
                seen_sequence: next_seen_sequence,
                op_log_sequence: next_op_log_sequence,
                seen_evicted: if index == last_insert_index {
                    seen_evicted.clone()
                } else {
                    Vec::new()
                },
                op_log_evicted: if index == last_insert_index {
                    op_log_evicted.clone()
                } else {
                    Vec::new()
                },
            });
            next_seen_sequence = next_seen_sequence.saturating_add(1);
            next_op_log_sequence = next_op_log_sequence.saturating_add(1);
        }

        let duplicate_count = input.len().saturating_sub(inserted_ops.len());
        #[cfg(test)]
        record_remote_apply_timing("remote batch prepared", preparation_started, true);
        if let Err(error) = persist_remote_ops_batch(
            &store,
            &plans,
            RemoteCrdtUpdateBatch {
                counters: &counter_updates,
                pncounters: &pncounter_updates,
                lww_registers: &lww_register_updates,
                lww_maps: &lww_map_updates,
                orsets: &orset_updates,
                rgas: &rga_updates,
            },
            sequence_lease.as_ref(),
            &sequence_sets,
        ) {
            metrics.record_remote_op_batch(
                ops.len(),
                0,
                duplicate_count,
                apply_started.elapsed(),
                true,
            );
            #[cfg(test)]
            if trace_sequenced_batch {
                trace_remote_apply_work(
                    input.len(),
                    0,
                    duplicate_count,
                    &[],
                    &duplicate_ids,
                    false,
                );
            }
            return Err(error);
        }

        #[cfg(test)]
        let trace_duplicate_ids = if let Some(entries) = sequenced.as_ref() {
            let mut remaining_applied = inserted_ids
                .iter()
                .cloned()
                .collect::<std::collections::HashSet<_>>();
            entries
                .iter()
                .filter_map(|entry| {
                    if remaining_applied.remove(entry.op.id.as_str()) {
                        None
                    } else {
                        Some(entry.op.id.as_str().to_owned())
                    }
                })
                .collect::<Vec<_>>()
        } else {
            duplicate_ids.clone()
        };
        let forward_entries = sequenced
            .into_iter()
            .flatten()
            .filter(|entry| inserted_ids.iter().any(|id| id == entry.op.id.as_str()))
            .cloned()
            .collect::<Vec<_>>();

        #[cfg(test)]
        let publication_started = Instant::now();
        let applied_count = plans.len();
        apply_seen_insertions(&mut seen, &inserted_ids, &seen_evicted);
        log.extend(inserted_ops);
        prune_op_log_and_return_evicted(&mut log, op_log_limit);
        for (key, counter) in counter_updates {
            counters.insert(key, counter);
        }
        for (key, counter) in pncounter_updates {
            pncounters.insert(key, counter);
        }
        for (key, register) in lww_register_updates {
            lww_registers.insert(key, register);
        }
        for (key, map) in lww_map_updates {
            lww_maps.insert(key, map);
        }
        for (key, set) in orset_updates {
            orsets.insert(key, set);
        }
        for (key, rga) in rga_updates {
            rgas.insert(key, rga);
        }
        seen_ops_next_sequence.store(next_seen_sequence, Ordering::Relaxed);
        op_log_next_sequence.store(next_op_log_sequence, Ordering::Relaxed);
        #[cfg(test)]
        record_remote_apply_timing("remote registries published", publication_started, true);

        if applied_count > 0 {
            metrics.record_ops(applied_count as u64);
            debug!(count = applied_count, "applied remote ops batch");
        }
        metrics.record_remote_op_batch(
            ops.len(),
            applied_count,
            duplicate_count,
            apply_started.elapsed(),
            false,
        );
        #[cfg(test)]
        if trace_sequenced_batch {
            trace_remote_apply_work(
                input.len(),
                applied_count,
                duplicate_count,
                &inserted_ids,
                &trace_duplicate_ids,
                true,
            );
        }

        let subscription = remote_events.current();
        drop((
            sequence_lease,
            seen,
            log,
            counters,
            pncounters,
            lww_registers,
            lww_maps,
            orsets,
            rgas,
        ));
        if let Some(subscription) = subscription {
            let dropped = plans
                .iter()
                .filter_map(|plan| subscription.matching_kind(&plan.op.kind))
                .filter(|kind| subscription.enqueue(*kind))
                .count();
            metrics.record_remote_event_drops(dropped);
        }
        Ok(forward_entries)
    };
    #[cfg(test)]
    let work = move || {
        dispatch_wait.finish("started");
        trace.run(work)
    };
    context.storage_executor.execute(work).await
}

trait OpApplier {
    fn apply(op: &Op, registries: &RemoteCrdtRegistries<'_>, updates: &mut RemoteCrdtUpdates<'_>);
}

struct GCounterApplier;
struct PNCounterApplier;
struct LwwRegisterApplier;
struct LwwMapApplier;
struct ORSetApplier;
struct RgaApplier;

impl OpApplier for GCounterApplier {
    fn apply(op: &Op, registries: &RemoteCrdtRegistries<'_>, updates: &mut RemoteCrdtUpdates<'_>) {
        if let OpKind::GCounterIncrement { key, increment } = &op.kind {
            apply_remote_gcounter_increment(
                op,
                key,
                *increment,
                registries.counters,
                updates.counters,
            );
        }
    }
}

impl OpApplier for PNCounterApplier {
    fn apply(op: &Op, registries: &RemoteCrdtRegistries<'_>, updates: &mut RemoteCrdtUpdates<'_>) {
        match &op.kind {
            OpKind::PNCounterIncrement { key, .. } | OpKind::PNCounterDecrement { key, .. } => {
                apply_remote_pncounter_op(op, key, registries.pncounters, updates.pncounters);
            }
            _ => {}
        }
    }
}

impl OpApplier for LwwRegisterApplier {
    fn apply(op: &Op, registries: &RemoteCrdtRegistries<'_>, updates: &mut RemoteCrdtUpdates<'_>) {
        if let OpKind::LwwRegisterSet {
            key,
            value,
            timestamp_ms,
        } = &op.kind
        {
            apply_remote_lww_register_set(
                op,
                key,
                value,
                *timestamp_ms,
                registries.lww_registers,
                updates.lww_registers,
            );
        }
    }
}

impl OpApplier for LwwMapApplier {
    fn apply(op: &Op, registries: &RemoteCrdtRegistries<'_>, updates: &mut RemoteCrdtUpdates<'_>) {
        match &op.kind {
            OpKind::LwwMapSet {
                key,
                field,
                value,
                timestamp_ms,
            } => {
                apply_remote_lww_map_set(
                    op,
                    key,
                    field,
                    value,
                    *timestamp_ms,
                    registries.lww_maps,
                    updates.lww_maps,
                );
            }
            OpKind::LwwMapRemove {
                key,
                field,
                timestamp_ms,
            } => {
                apply_remote_lww_map_remove(
                    op,
                    key,
                    field,
                    *timestamp_ms,
                    registries.lww_maps,
                    updates.lww_maps,
                );
            }
            _ => {}
        }
    }
}

impl OpApplier for ORSetApplier {
    fn apply(op: &Op, registries: &RemoteCrdtRegistries<'_>, updates: &mut RemoteCrdtUpdates<'_>) {
        match &op.kind {
            OpKind::ORSetAdd { key, element, tag } => {
                apply_remote_orset_add(key, element, tag, registries.orsets, updates.orsets);
            }
            OpKind::ORSetRemove {
                key,
                element,
                observed_tags,
            } => {
                apply_remote_orset_remove(
                    key,
                    element,
                    observed_tags,
                    registries.orsets,
                    updates.orsets,
                );
            }
            _ => {}
        }
    }
}

impl OpApplier for RgaApplier {
    fn apply(op: &Op, registries: &RemoteCrdtRegistries<'_>, updates: &mut RemoteCrdtUpdates<'_>) {
        match &op.kind {
            OpKind::RgaInsert {
                key,
                id,
                parent,
                value,
            } => {
                apply_remote_rga_insert(
                    key,
                    id,
                    parent.as_deref(),
                    value,
                    registries.rgas,
                    updates.rgas,
                );
            }
            OpKind::RgaDelete { key, id } => {
                apply_remote_rga_delete(key, id, registries.rgas, updates.rgas);
            }
            _ => {}
        }
    }
}

pub(super) fn apply_remote_op_to_crdt_updates(
    op: &Op,
    registries: &RemoteCrdtRegistries<'_>,
    updates: &mut RemoteCrdtUpdates<'_>,
) {
    match &op.kind {
        OpKind::GCounterIncrement { .. } => GCounterApplier::apply(op, registries, updates),
        OpKind::PNCounterIncrement { .. } | OpKind::PNCounterDecrement { .. } => {
            PNCounterApplier::apply(op, registries, updates);
        }
        OpKind::LwwRegisterSet { .. } => LwwRegisterApplier::apply(op, registries, updates),
        OpKind::LwwMapSet { .. } | OpKind::LwwMapRemove { .. } => {
            LwwMapApplier::apply(op, registries, updates);
        }
        OpKind::ORSetAdd { .. } | OpKind::ORSetRemove { .. } => {
            ORSetApplier::apply(op, registries, updates);
        }
        OpKind::RgaInsert { .. } | OpKind::RgaDelete { .. } => {
            RgaApplier::apply(op, registries, updates);
        }
    }
}

pub(super) fn apply_remote_gcounter_increment(
    op: &Op,
    key: &str,
    increment: u64,
    counters: &HashMap<String, GCounter>,
    counter_updates: &mut HashMap<String, GCounter>,
) {
    let counter = counter_updates
        .entry(key.to_string())
        .or_insert_with(|| counters.get(key).cloned().unwrap_or_else(GCounter::new));
    counter.increment(&op.origin, increment);
}

pub(super) fn apply_remote_pncounter_op(
    op: &Op,
    key: &str,
    counters: &HashMap<String, PNCounter>,
    counter_updates: &mut HashMap<String, PNCounter>,
) {
    let counter = counter_updates
        .entry(key.to_string())
        .or_insert_with(|| counters.get(key).cloned().unwrap_or_else(PNCounter::new));
    let _ = counter.apply_op(op);
}

pub(super) fn apply_remote_lww_register_set(
    op: &Op,
    key: &str,
    value: &[u8],
    timestamp_ms: u64,
    registers: &HashMap<String, LwwRegister>,
    register_updates: &mut HashMap<String, LwwRegister>,
) {
    if let Some(register) = register_updates.get_mut(key) {
        register.assign(value.to_vec(), timestamp_ms, op.origin.clone());
        return;
    }

    let Some(existing) = registers.get(key) else {
        register_updates.insert(
            key.to_string(),
            LwwRegister::new(value.to_vec(), timestamp_ms, op.origin.clone()),
        );
        return;
    };

    let mut register = existing.clone();
    if register.assign(value.to_vec(), timestamp_ms, op.origin.clone()) {
        register_updates.insert(key.to_string(), register);
    }
}

pub(super) fn apply_remote_lww_map_set(
    op: &Op,
    key: &str,
    field: &str,
    value: &[u8],
    timestamp_ms: u64,
    maps: &HashMap<String, LwwMap>,
    map_updates: &mut HashMap<String, LwwMap>,
) {
    let map = map_updates
        .entry(key.to_string())
        .or_insert_with(|| maps.get(key).cloned().unwrap_or_else(LwwMap::new));
    map.set(
        field.to_string(),
        value.to_vec(),
        timestamp_ms,
        op.origin.clone(),
    );
}

pub(super) fn apply_remote_lww_map_remove(
    op: &Op,
    key: &str,
    field: &str,
    timestamp_ms: u64,
    maps: &HashMap<String, LwwMap>,
    map_updates: &mut HashMap<String, LwwMap>,
) {
    let map = map_updates
        .entry(key.to_string())
        .or_insert_with(|| maps.get(key).cloned().unwrap_or_else(LwwMap::new));
    map.remove(field.to_string(), timestamp_ms, op.origin.clone());
}

pub(super) fn apply_remote_orset_add(
    key: &str,
    element: &str,
    tag: &str,
    sets: &HashMap<String, ORSet>,
    set_updates: &mut HashMap<String, ORSet>,
) {
    let set = set_updates
        .entry(key.to_string())
        .or_insert_with(|| sets.get(key).cloned().unwrap_or_else(ORSet::new));
    set.apply_add(element, tag);
}

pub(super) fn apply_remote_orset_remove(
    key: &str,
    element: &str,
    observed_tags: &[String],
    sets: &HashMap<String, ORSet>,
    set_updates: &mut HashMap<String, ORSet>,
) {
    let set = set_updates
        .entry(key.to_string())
        .or_insert_with(|| sets.get(key).cloned().unwrap_or_else(ORSet::new));
    set.apply_remove(element, observed_tags.iter().cloned());
}

pub(super) fn apply_remote_rga_insert(
    key: &str,
    id: &str,
    parent: Option<&str>,
    value: &[u8],
    rgas: &HashMap<String, Rga>,
    rga_updates: &mut HashMap<String, Rga>,
) {
    let rga = rga_updates
        .entry(key.to_string())
        .or_insert_with(|| rgas.get(key).cloned().unwrap_or_else(Rga::new));
    rga.apply_insert(id.to_string(), parent.map(str::to_string), value.to_vec());
}

pub(super) fn apply_remote_rga_delete(
    key: &str,
    id: &str,
    rgas: &HashMap<String, Rga>,
    rga_updates: &mut HashMap<String, Rga>,
) {
    let rga = rga_updates
        .entry(key.to_string())
        .or_insert_with(|| rgas.get(key).cloned().unwrap_or_else(Rga::new));
    rga.apply_delete(id.to_string());
}

// End of main code. Test below:
#[cfg(test)]
mod tests {
    use super::*;
    use crate::observability::RuntimeMetrics;
    use crate::sync_manager::storage::{
        durable_gcounter_state_key, materialized_gcounter_key, parse_durable_gcounter_state,
    };
    use nx_store::Store as NxStore;
    use nx_sync::NodeId;
    use std::sync::{Arc, atomic::AtomicU64};
    use std::time::{SystemTime, UNIX_EPOCH};
    use tokio::sync::RwLock;

    fn temp_store() -> Arc<NxStore> {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);

        let mut path = std::env::temp_dir();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        path.push(format!("numax-core-sync-apply-test-{nanos}-{seq}"));
        Arc::new(NxStore::open(path).unwrap())
    }

    fn metrics() -> Arc<RuntimeMetrics> {
        Arc::new(RuntimeMetrics::default())
    }

    async fn apply_remote_gcounter_op_for_test(
        op: &Op,
        counters: &Arc<RwLock<HashMap<String, GCounter>>>,
        seen_ops: &Arc<RwLock<SeenOps>>,
        seen_ops_next_sequence: &Arc<AtomicU64>,
        op_log: &Arc<RwLock<Vec<Op>>>,
        op_log_next_sequence: &Arc<AtomicU64>,
        store: &Arc<NxStore>,
    ) -> Arc<RuntimeMetrics> {
        let pncounters = Arc::new(RwLock::new(HashMap::new()));
        let lww_registers = Arc::new(RwLock::new(HashMap::new()));
        let lww_maps = Arc::new(RwLock::new(HashMap::new()));
        let orsets = Arc::new(RwLock::new(HashMap::new()));
        let rgas = Arc::new(RwLock::new(HashMap::new()));
        let metrics = metrics();
        let context = RemoteOpApplyContext {
            remote_events: Default::default(),
            storage_executor: crate::peer_io::StorageExecutor::Blocking,
            counters,
            pncounters: &pncounters,
            lww_registers: &lww_registers,
            lww_maps: &lww_maps,
            orsets: &orsets,
            rgas: &rgas,
            seen_ops,
            seen_ops_next_sequence,
            op_log,
            op_log_next_sequence,
            op_log_limit: 1024,
            store,
            metrics: &metrics,
        };
        apply_remote_ops(std::slice::from_ref(op), &context)
            .await
            .unwrap();
        metrics
    }

    #[tokio::test]
    async fn apply_remote_op_materializes_counter_value() {
        let store = temp_store();
        let counters = Arc::new(RwLock::new(HashMap::new()));
        let seen_ops = Arc::new(RwLock::new(SeenOps::new(1024)));
        let seen_ops_next_sequence = Arc::new(AtomicU64::new(0));
        let op_log = Arc::new(RwLock::new(Vec::new()));
        let op_log_next_sequence = Arc::new(AtomicU64::new(0));
        let origin = NodeId::new("remote-a");
        let op = Op::gcounter_increment(origin, "counter:visits", 3);

        apply_remote_gcounter_op_for_test(
            &op,
            &counters,
            &seen_ops,
            &seen_ops_next_sequence,
            &op_log,
            &op_log_next_sequence,
            &store,
        )
        .await;

        let key = materialized_gcounter_key("counter:visits");
        let bytes = store.get(&key).unwrap().unwrap();
        let mut buf = [0u8; 8];
        buf.copy_from_slice(&bytes);

        assert_eq!(u64::from_le_bytes(buf), 3);
        let state_key = durable_gcounter_state_key("counter:visits");
        let state_bytes = store.get(&state_key).unwrap().unwrap();
        let state = parse_durable_gcounter_state(&state_bytes).unwrap();
        assert_eq!(state.value_for(&NodeId::new("remote-a")), 3);
    }

    #[tokio::test]
    async fn apply_remote_op_duplicate_does_not_double_materialize() {
        let store = temp_store();
        let counters = Arc::new(RwLock::new(HashMap::new()));
        let seen_ops = Arc::new(RwLock::new(SeenOps::new(1024)));
        let seen_ops_next_sequence = Arc::new(AtomicU64::new(0));
        let op_log = Arc::new(RwLock::new(Vec::new()));
        let op_log_next_sequence = Arc::new(AtomicU64::new(0));
        let origin = NodeId::new("remote-a");
        let op = Op::gcounter_increment(origin, "counter:visits", 3);

        apply_remote_gcounter_op_for_test(
            &op,
            &counters,
            &seen_ops,
            &seen_ops_next_sequence,
            &op_log,
            &op_log_next_sequence,
            &store,
        )
        .await;
        let duplicate_metrics = apply_remote_gcounter_op_for_test(
            &op,
            &counters,
            &seen_ops,
            &seen_ops_next_sequence,
            &op_log,
            &op_log_next_sequence,
            &store,
        )
        .await;

        let key = materialized_gcounter_key("counter:visits");
        let bytes = store.get(&key).unwrap().unwrap();
        let mut buf = [0u8; 8];
        buf.copy_from_slice(&bytes);

        assert_eq!(u64::from_le_bytes(buf), 3);
        let rendered = duplicate_metrics.render_for_test(&store);
        assert!(rendered.contains("numax_remote_ops_received_total 1"));
        assert!(rendered.contains("numax_remote_ops_applied_total 0"));
        assert!(rendered.contains("numax_remote_ops_duplicate_total 1"));
        assert!(rendered.contains("numax_remote_op_batches_total 1"));
        assert!(rendered.contains("numax_remote_op_apply_errors_total 0"));
        assert!(rendered.contains("numax_remote_op_batch_apply_duration_seconds_count 1"));
    }
}
