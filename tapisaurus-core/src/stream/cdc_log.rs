//! Durable Change Data Capture (CDC) Log & Consumer Group Offset Tracking.
//!
//! Persists every mutation (`Insert`, `Update`, `Delete`) with a strictly monotonic
//! Log Sequence Number (LSN) into `StorageEngine` under `cdc:log:<20-digit-lsn>`
//! and persists per-consumer-group acknowledged offsets under
//! `cdc:group:<group>:<collection>`.
//!
//! Supports cold-restart recovery, deterministic replay (`from_lsn`), consumer-group
//! checkpoint resume, lag telemetry, and retention compaction.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use chrono::Utc;
use dashmap::DashMap;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::document::model::Document;
use crate::storage::engine::{StorageEngine, WriteBatchOp};
use crate::stream::event::OperationType;

const CDC_LOG_PREFIX: &str = "cdc:log:";
const CDC_GROUP_PREFIX: &str = "cdc:group:";
const DEFAULT_MAX_IN_MEMORY_RECORDS: usize = 100_000;

/// Durable, strictly ordered Change Data Capture record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DurableCdcRecord {
    /// Strictly monotonic Log Sequence Number (starts at 1).
    pub lsn: u64,
    /// UTC epoch milliseconds when the mutation was committed.
    pub timestamp_ms: i64,
    /// Target collection/table name.
    pub collection: String,
    /// Mutation operation (`insert`, `update`, `delete`, etc.).
    pub operation: OperationType,
    /// Document identifier affected by this mutation.
    pub document_id: String,
    /// Previous document state (populated for `Update` and `Delete`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<Document>,
    /// New document state (populated for `Insert` and `Update`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<Document>,
}

/// Persistent consumer group checkpoint state.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerGroupState {
    pub group: String,
    pub collection: String,
    pub last_acked_lsn: u64,
    pub updated_at_ms: i64,
}

/// Consumer group lag summary for monitoring & SRE dashboards.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerGroupLag {
    pub group: String,
    pub collection: String,
    pub last_acked_lsn: u64,
    pub latest_lsn: u64,
    pub pending_events: u64,
}

/// Crash-safe, LSM/WAL-backed CDC log with persistent consumer group offsets.
pub struct DurableCdcLog {
    next_lsn: AtomicU64,
    records: RwLock<BTreeMap<u64, DurableCdcRecord>>,
    groups: DashMap<(String, String), ConsumerGroupState>,
    storage: Option<Arc<StorageEngine>>,
    max_in_memory: usize,
}

impl DurableCdcLog {
    /// Create a new durable CDC log optionally backed by `StorageEngine`.
    pub fn new(storage: Option<Arc<StorageEngine>>) -> Self {
        Self {
            next_lsn: AtomicU64::new(1),
            records: RwLock::new(BTreeMap::new()),
            groups: DashMap::new(),
            storage,
            max_in_memory: DEFAULT_MAX_IN_MEMORY_RECORDS,
        }
    }

    #[inline]
    fn log_key(lsn: u64) -> Vec<u8> {
        format!("{CDC_LOG_PREFIX}{lsn:020}").into_bytes()
    }

    #[inline]
    fn group_key(group: &str, collection: &str) -> Vec<u8> {
        format!("{CDC_GROUP_PREFIX}{group}:{collection}").into_bytes()
    }

    /// Recover all persisted CDC records and consumer group offsets after cold restart.
    pub fn recover_from_storage(&self) -> Result<(usize, usize), String> {
        let Some(storage) = &self.storage else {
            return Ok((0, 0));
        };

        let log_entries = storage
            .prefix_scan(CDC_LOG_PREFIX.as_bytes())
            .map_err(|e| format!("Failed to scan CDC log entries: {e}"))?;

        let mut max_lsn = 0u64;
        let mut recovered_logs = 0usize;
        {
            let mut records = self.records.write();
            for (_key, val) in log_entries {
                if let Ok(rec) = serde_json::from_slice::<DurableCdcRecord>(&val) {
                    if rec.lsn > max_lsn {
                        max_lsn = rec.lsn;
                    }
                    records.insert(rec.lsn, rec);
                    recovered_logs += 1;
                }
            }
            while records.len() > self.max_in_memory {
                if let Some((&oldest_lsn, _)) = records.iter().next() {
                    records.remove(&oldest_lsn);
                } else {
                    break;
                }
            }
        }
        self.next_lsn.store(max_lsn + 1, Ordering::SeqCst);

        let group_entries = storage
            .prefix_scan(CDC_GROUP_PREFIX.as_bytes())
            .map_err(|e| format!("Failed to scan CDC consumer groups: {e}"))?;
        let mut recovered_groups = 0usize;
        for (_key, val) in group_entries {
            if let Ok(state) = serde_json::from_slice::<ConsumerGroupState>(&val) {
                self.groups
                    .insert((state.group.clone(), state.collection.clone()), state);
                recovered_groups += 1;
            }
        }

        Ok((recovered_logs, recovered_groups))
    }

    /// Append a single mutation to the durable CDC log.
    pub fn append(
        &self,
        collection: &str,
        operation: OperationType,
        document_id: &str,
        mut before: Option<Document>,
        mut after: Option<Document>,
    ) -> DurableCdcRecord {
        if let Some(ref mut d) = before {
            d.fields.remove("_id");
        }
        if let Some(ref mut d) = after {
            d.fields.remove("_id");
        }
        let lsn = self.next_lsn.fetch_add(1, Ordering::SeqCst);
        let rec = DurableCdcRecord {
            lsn,
            timestamp_ms: Utc::now().timestamp_millis(),
            collection: collection.to_string(),
            operation,
            document_id: document_id.to_string(),
            before,
            after,
        };

        if let Some(storage) = &self.storage {
            if let Ok(bytes) = serde_json::to_vec(&rec) {
                let _ = storage.put(&Self::log_key(lsn), &bytes);
            }
        }

        let mut records = self.records.write();
        records.insert(lsn, rec.clone());
        while records.len() > self.max_in_memory {
            if let Some((&oldest_lsn, _)) = records.iter().next() {
                records.remove(&oldest_lsn);
            } else {
                break;
            }
        }

        rec
    }

    /// Append a batch of mutations atomically in a single `StorageEngine::write_batch`.
    pub fn append_batch(
        &self,
        collection: &str,
        operation: OperationType,
        entries: Vec<(String, Option<Document>, Option<Document>)>,
    ) -> Vec<DurableCdcRecord> {
        if entries.is_empty() {
            return Vec::new();
        }
        let now_ms = Utc::now().timestamp_millis();
        let count = entries.len() as u64;
        let start_lsn = self.next_lsn.fetch_add(count, Ordering::SeqCst);

        let mut out = Vec::with_capacity(entries.len());
        let mut batch_ops = Vec::with_capacity(entries.len());

        for (idx, (doc_id, mut before, mut after)) in entries.into_iter().enumerate() {
            if let Some(ref mut d) = before {
                d.fields.remove("_id");
            }
            if let Some(ref mut d) = after {
                d.fields.remove("_id");
            }
            let lsn = start_lsn + idx as u64;
            let rec = DurableCdcRecord {
                lsn,
                timestamp_ms: now_ms,
                collection: collection.to_string(),
                operation: operation.clone(),
                document_id: doc_id,
                before,
                after,
            };
            if self.storage.is_some() {
                if let Ok(bytes) = serde_json::to_vec(&rec) {
                    batch_ops.push(WriteBatchOp::Put(Self::log_key(lsn), bytes));
                }
            }
            out.push(rec);
        }

        if let Some(storage) = &self.storage {
            if !batch_ops.is_empty() {
                let _ = storage.write_batch(&batch_ops);
            }
        }

        let mut records = self.records.write();
        for rec in &out {
            records.insert(rec.lsn, rec.clone());
        }
        while records.len() > self.max_in_memory {
            if let Some((&oldest_lsn, _)) = records.iter().next() {
                records.remove(&oldest_lsn);
            } else {
                break;
            }
        }

        out
    }

    /// Poll ordered CDC records starting from an explicit LSN or from a consumer group's
    /// last acknowledged checkpoint (`last_acked_lsn + 1`).
    pub fn poll(
        &self,
        group: Option<&str>,
        collection: Option<&str>,
        from_lsn: Option<u64>,
        limit: usize,
    ) -> Vec<DurableCdcRecord> {
        let col_filter = collection.filter(|c| !c.is_empty() && *c != "*");
        let group_col_key = col_filter.unwrap_or("*");

        let effective_start = match from_lsn {
            Some(lsn) => lsn,
            None => {
                if let Some(grp) = group {
                    self.groups
                        .get(&(grp.to_string(), group_col_key.to_string()))
                        .map(|g| g.last_acked_lsn.saturating_add(1))
                        .unwrap_or(1)
                } else {
                    1
                }
            }
        };

        let cap = limit.clamp(1, 10_000);
        let records = self.records.read();
        let mut results = Vec::with_capacity(cap.min(records.len()));
        for (_lsn, rec) in records.range(effective_start..) {
            if let Some(target_col) = col_filter {
                if rec.collection != target_col {
                    continue;
                }
            }
            results.push(rec.clone());
            if results.len() >= cap {
                break;
            }
        }
        results
    }

    /// Acknowledge processing up to `lsn` for a consumer group (monotonic & crash-safe).
    pub fn ack(&self, group: &str, collection: &str, lsn: u64) -> ConsumerGroupState {
        let col_key = if collection.is_empty() {
            "*"
        } else {
            collection
        };
        let key = (group.to_string(), col_key.to_string());
        let now_ms = Utc::now().timestamp_millis();

        let state = {
            let mut entry = self
                .groups
                .entry(key)
                .or_insert_with(|| ConsumerGroupState {
                    group: group.to_string(),
                    collection: col_key.to_string(),
                    last_acked_lsn: 0,
                    updated_at_ms: now_ms,
                });
            if lsn > entry.last_acked_lsn {
                entry.last_acked_lsn = lsn;
            }
            entry.updated_at_ms = now_ms;
            entry.clone()
        };

        if let Some(storage) = &self.storage {
            if let Ok(bytes) = serde_json::to_vec(&state) {
                let _ = storage.put(&Self::group_key(group, col_key), &bytes);
            }
        }

        state
    }

    /// Return lag telemetry for a consumer group.
    pub fn group_lag(&self, group: &str, collection: &str) -> ConsumerGroupLag {
        let col_key = if collection.is_empty() {
            "*"
        } else {
            collection
        };
        let last_acked_lsn = self
            .groups
            .get(&(group.to_string(), col_key.to_string()))
            .map(|g| g.last_acked_lsn)
            .unwrap_or(0);
        let latest_lsn = self.latest_lsn();
        let records = self.records.read();
        let pending_events = records
            .range(last_acked_lsn.saturating_add(1)..)
            .filter(|(_, rec)| col_key == "*" || rec.collection == col_key)
            .count() as u64;

        ConsumerGroupLag {
            group: group.to_string(),
            collection: col_key.to_string(),
            last_acked_lsn,
            latest_lsn,
            pending_events,
        }
    }

    /// List all registered consumer groups and their durable offsets.
    pub fn list_groups(&self) -> Vec<ConsumerGroupState> {
        let mut out: Vec<ConsumerGroupState> =
            self.groups.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.group.cmp(&b.group).then(a.collection.cmp(&b.collection)));
        out
    }

    /// Highest committed LSN so far (0 if no records exist).
    pub fn latest_lsn(&self) -> u64 {
        self.next_lsn.load(Ordering::SeqCst).saturating_sub(1)
    }

    /// Number of CDC records retained in memory.
    pub fn len(&self) -> usize {
        self.records.read().len()
    }

    /// Whether the CDC log is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Purge CDC records older than `up_to_lsn` (inclusive) from both memory and disk.
    pub fn compact_before(&self, up_to_lsn: u64) -> usize {
        let mut to_remove = Vec::new();
        {
            let mut records = self.records.write();
            let keys: Vec<u64> = records.range(..=up_to_lsn).map(|(&k, _)| k).collect();
            for k in keys {
                records.remove(&k);
                to_remove.push(k);
            }
        }
        if let Some(storage) = &self.storage {
            if !to_remove.is_empty() {
                let ops: Vec<WriteBatchOp> = to_remove
                    .iter()
                    .map(|&lsn| WriteBatchOp::Delete(Self::log_key(lsn)))
                    .collect();
                let _ = storage.write_batch(&ops);
            }
        }
        to_remove.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::document::model::Value;

    #[test]
    fn test_durable_cdc_consumer_group_replay_and_cold_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(StorageEngine::open_default(dir.path()).unwrap());

        {
            let cdc = DurableCdcLog::new(Some(storage.clone()));
            let mut d1 = Document::with_id("ord-1");
            d1.set("total", Value::Integer(100));
            let r1 = cdc.append(
                "orders",
                OperationType::Insert,
                "ord-1",
                None,
                Some(d1.clone()),
            );
            assert_eq!(r1.lsn, 1);

            let mut d2 = d1.clone();
            d2.set("total", Value::Integer(250));
            let r2 = cdc.append("orders", OperationType::Update, "ord-1", Some(d1), Some(d2));
            assert_eq!(r2.lsn, 2);

            let r3 = cdc.append("payments", OperationType::Insert, "pay-1", None, None);
            assert_eq!(r3.lsn, 3);

            // Consumer group reads orders and ACKs LSN 1
            let batch1 = cdc.poll(Some("analytics-svc"), Some("orders"), None, 10);
            assert_eq!(batch1.len(), 2);
            cdc.ack("analytics-svc", "orders", 1);

            let lag = cdc.group_lag("analytics-svc", "orders");
            assert_eq!(lag.last_acked_lsn, 1);
            assert_eq!(lag.pending_events, 1);
        }

        // Simulate cold restart from disk
        drop(storage);
        let storage2 = Arc::new(StorageEngine::open_default(dir.path()).unwrap());
        let cdc2 = DurableCdcLog::new(Some(storage2));
        let (logs, groups) = cdc2.recover_from_storage().unwrap();
        assert_eq!(logs, 3);
        assert_eq!(groups, 1);
        assert_eq!(cdc2.latest_lsn(), 3);

        // Consumer resumes strictly at LSN 2 (without redelivering LSN 1)
        let resumed = cdc2.poll(Some("analytics-svc"), Some("orders"), None, 10);
        assert_eq!(resumed.len(), 1);
        assert_eq!(resumed[0].lsn, 2);
        assert_eq!(resumed[0].operation, OperationType::Update);

        // Next write gets LSN 4
        let r4 = cdc2.append("orders", OperationType::Delete, "ord-1", None, None);
        assert_eq!(r4.lsn, 4);
    }
}
