//! SQL:2011 Bitemporal Versioning Engine (System Time + Valid Time).
//!
//! Tracks two orthogonal timelines for every versioned record:
//! - **System Time (`sys_from` .. `sys_to`)**: Immutable transaction/audit timeline recording
//!   when the database knew a version of the fact (`FOR SYSTEM_TIME AS OF / BETWEEN / ALL`).
//! - **Valid Time (`valid_from` .. `valid_to`)**: Application/business timeline recording
//!   when the fact is valid in the real world (`FOR VALID_TIME AS OF / BETWEEN / ALL`).
//!
//! All version transitions (`UPDATE` closing the prior version's `sys_to` + appending the
//! new version, or `DELETE` closing + writing a tombstone audit record) are persisted
//! atomically via `StorageEngine::write_batch` under `bitemp:<collection>:<doc_id>:<version:010>`.

use std::sync::Arc;

use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};
use dashmap::{DashMap, DashSet};
use serde::{Deserialize, Serialize};

use crate::document::model::{Document, Value};
use crate::storage::engine::{StorageEngine, WriteBatchOp};

/// Sentinel upper bound representing "currently active / until changed".
pub const BITEMPORAL_INFINITY: i64 = i64::MAX;

const BITEMP_DATA_PREFIX: &str = "bitemp:";
const BITEMP_META_PREFIX: &str = "meta:bitemp:";

/// SQL:2011 temporal predicate along either System Time or Valid Time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TemporalPredicate {
    /// Point-in-time slice: `from <= ts && ts < to`.
    AsOf(i64),
    /// Overlapping interval slice: `from <= end && to > start`.
    Between(i64, i64),
    /// Full version history along this axis (includes audit trail).
    All,
}

impl TemporalPredicate {
    /// Evaluate whether `[from, to)` satisfies this predicate.
    #[inline]
    pub fn matches(&self, from: i64, to: i64) -> bool {
        match *self {
            TemporalPredicate::AsOf(ts) => from <= ts && ts < to,
            TemporalPredicate::Between(start, end) => from <= end && to > start,
            TemporalPredicate::All => true,
        }
    }
}

/// Immutable bitemporal version record for a document.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BitemporalVersion {
    pub collection: String,
    pub doc_id: String,
    pub version: u64,
    /// System/transaction time start (epoch ms, inclusive).
    pub sys_from: i64,
    /// System/transaction time end (epoch ms, exclusive; `BITEMPORAL_INFINITY` if current).
    pub sys_to: i64,
    /// Valid/application time start (epoch ms, inclusive).
    pub valid_from: i64,
    /// Valid/application time end (epoch ms, exclusive; `BITEMPORAL_INFINITY` if open-ended).
    pub valid_to: i64,
    /// True if this version marks a logical deletion in system time.
    pub deleted: bool,
    /// Document snapshot at this bitemporal coordinate.
    pub document: Document,
}

impl BitemporalVersion {
    /// Convert this version into a `Document` enriched with SQL:2011 temporal metadata fields.
    pub fn to_annotated_document(&self) -> Document {
        let mut doc = self.document.clone();
        doc.set("_version", Value::Integer(self.version as i64));
        doc.set("_sys_from", Value::Integer(self.sys_from));
        doc.set("_sys_to", Value::Integer(self.sys_to));
        doc.set("_valid_from", Value::Integer(self.valid_from));
        doc.set("_valid_to", Value::Integer(self.valid_to));
        doc.set("_deleted", Value::Boolean(self.deleted));
        doc
    }
}

/// Parse an ISO-8601 / RFC3339 timestamp, `YYYY-MM-DD`, `YYYY-MM-DD HH:MM:SS`,
/// or raw epoch milliseconds into UTC epoch milliseconds.
pub fn parse_temporal_timestamp(input: &str) -> Result<i64, String> {
    let trimmed = input
        .trim()
        .trim_matches(|c| c == '\'' || c == '"' || c == ';');
    if trimmed.is_empty() {
        return Err("Empty temporal timestamp".to_string());
    }
    if trimmed.eq_ignore_ascii_case("NOW") || trimmed.eq_ignore_ascii_case("CURRENT_TIMESTAMP") {
        return Ok(Utc::now().timestamp_millis());
    }
    if trimmed.eq_ignore_ascii_case("INFINITY") || trimmed.eq_ignore_ascii_case("MAX") {
        return Ok(BITEMPORAL_INFINITY);
    }
    if let Ok(ms) = trimmed.parse::<i64>() {
        return Ok(ms);
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(dt.timestamp_millis());
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S%.f") {
        return Ok(Utc.from_utc_datetime(&ndt).timestamp_millis());
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%dT%H:%M:%S%.f") {
        return Ok(Utc.from_utc_datetime(&ndt).timestamp_millis());
    }
    if let Ok(nd) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        if let Some(ndt) = nd.and_hms_opt(0, 0, 0) {
            return Ok(Utc.from_utc_datetime(&ndt).timestamp_millis());
        }
    }
    Err(format!(
        "Invalid temporal timestamp '{trimmed}' (expected RFC3339, YYYY-MM-DD, or epoch ms)"
    ))
}

/// Extract optional `(valid_from, valid_to)` business-time overrides from a document.
pub fn extract_valid_time_bounds(doc: &Document, default_from: i64) -> (i64, i64) {
    let parse_field = |names: &[&str]| -> Option<i64> {
        for &name in names {
            if let Some(val) = doc.get(name) {
                match val {
                    Value::Integer(ms) => return Some(*ms),
                    Value::String(s) => {
                        if let Ok(ms) = parse_temporal_timestamp(s) {
                            return Some(ms);
                        }
                    }
                    _ => {}
                }
            }
        }
        None
    };

    let valid_from = parse_field(&["_valid_from", "valid_from"]).unwrap_or(default_from);
    let valid_to = parse_field(&["_valid_to", "valid_to"]).unwrap_or(BITEMPORAL_INFINITY);
    (valid_from, valid_to)
}

/// Crash-safe SQL:2011 Bitemporal version store backed by `StorageEngine`.
pub struct BitemporalStore {
    /// Keyed by `"{collection}:{doc_id}"` -> ordered version chain (`version = 1, 2, ...`).
    chains: DashMap<String, Vec<BitemporalVersion>>,
    /// Collections explicitly enabled for `WITH SYSTEM VERSIONING`.
    enabled_collections: DashSet<String>,
    storage: Option<Arc<StorageEngine>>,
}

impl BitemporalStore {
    /// Create a new bitemporal store optionally backed by persistent `StorageEngine`.
    pub fn new(storage: Option<Arc<StorageEngine>>) -> Self {
        Self {
            chains: DashMap::new(),
            enabled_collections: DashSet::new(),
            storage,
        }
    }

    #[inline]
    fn chain_key(collection: &str, doc_id: &str) -> String {
        format!("{collection}:{doc_id}")
    }

    #[inline]
    fn storage_key(collection: &str, doc_id: &str, version: u64) -> Vec<u8> {
        format!("{BITEMP_DATA_PREFIX}{collection}:{doc_id}:{version:010}").into_bytes()
    }

    #[inline]
    fn meta_key(collection: &str) -> Vec<u8> {
        format!("{BITEMP_META_PREFIX}{collection}").into_bytes()
    }

    /// Explicitly enable system+valid temporal versioning for a collection (persisted).
    pub fn enable_collection(&self, collection: &str) {
        self.enabled_collections.insert(collection.to_string());
        if let Some(storage) = &self.storage {
            let _ = storage.put(&Self::meta_key(collection), b"1");
        }
    }

    /// Check whether a collection has explicit `WITH SYSTEM VERSIONING` enabled.
    pub fn is_collection_enabled(&self, collection: &str) -> bool {
        self.enabled_collections.contains(collection)
    }

    /// Recover all persisted bitemporal versions and enabled table flags on cold restart.
    pub fn recover_from_storage(&self) -> Result<(usize, usize), String> {
        let Some(storage) = &self.storage else {
            return Ok((0, 0));
        };

        let meta_entries = storage
            .prefix_scan(BITEMP_META_PREFIX.as_bytes())
            .map_err(|e| format!("Failed to scan bitemporal metadata: {e}"))?;
        let mut recovered_tables = 0usize;
        for (key_bytes, _) in meta_entries {
            if let Ok(key_str) = std::str::from_utf8(&key_bytes) {
                if let Some(col) = key_str.strip_prefix(BITEMP_META_PREFIX) {
                    self.enabled_collections.insert(col.to_string());
                    recovered_tables += 1;
                }
            }
        }

        let data_entries = storage
            .prefix_scan(BITEMP_DATA_PREFIX.as_bytes())
            .map_err(|e| format!("Failed to scan bitemporal versions: {e}"))?;
        let mut recovered_versions = 0usize;
        for (_key_bytes, val_bytes) in data_entries {
            if let Ok(ver) = serde_json::from_slice::<BitemporalVersion>(&val_bytes) {
                let ckey = Self::chain_key(&ver.collection, &ver.doc_id);
                let mut entry = self.chains.entry(ckey).or_default();
                entry.push(ver);
                recovered_versions += 1;
            }
        }

        for mut entry in self.chains.iter_mut() {
            entry.value_mut().sort_by_key(|v| v.version);
        }

        Ok((recovered_versions, recovered_tables))
    }

    /// Record an insert or update version transition atomically.
    ///
    /// Closes the previous open system-time version (`sys_to = sys_ts`) and appends the new
    /// version (`sys_from = sys_ts, sys_to = BITEMPORAL_INFINITY`) in a single `WriteBatch`.
    pub fn record_upsert(
        &self,
        collection: &str,
        mut doc: Document,
        sys_ts_override: Option<i64>,
        valid_from_override: Option<i64>,
        valid_to_override: Option<i64>,
    ) -> BitemporalVersion {
        doc.fields.remove("_id");
        let doc_id = doc.id.as_str().to_string();
        let ckey = Self::chain_key(collection, &doc_id);
        let raw_now = sys_ts_override.unwrap_or_else(|| Utc::now().timestamp_millis());
        let (doc_vf, doc_vt) = extract_valid_time_bounds(&doc, raw_now);

        let mut batch_ops: Vec<WriteBatchOp> = Vec::with_capacity(2);
        let new_version = {
            let mut chain = self.chains.entry(ckey).or_default();
            // Ensure strictly monotonic sys_from within a single document chain
            let sys_ts = match chain.last() {
                Some(prev) if raw_now <= prev.sys_from => prev.sys_from.saturating_add(1),
                _ => raw_now,
            };
            let valid_from = valid_from_override.unwrap_or(doc_vf);
            let valid_to = valid_to_override.unwrap_or(doc_vt);

            if let Some(prev) = chain.last_mut() {
                if prev.sys_to == BITEMPORAL_INFINITY {
                    prev.sys_to = sys_ts;
                    if self.storage.is_some() {
                        if let Ok(bytes) = serde_json::to_vec(prev) {
                            batch_ops.push(WriteBatchOp::Put(
                                Self::storage_key(collection, &doc_id, prev.version),
                                bytes,
                            ));
                        }
                    }
                }
            }

            let next_ver = chain.last().map(|v| v.version + 1).unwrap_or(1);
            let ver = BitemporalVersion {
                collection: collection.to_string(),
                doc_id: doc_id.clone(),
                version: next_ver,
                sys_from: sys_ts,
                sys_to: BITEMPORAL_INFINITY,
                valid_from,
                valid_to,
                deleted: false,
                document: doc,
            };

            if self.storage.is_some() {
                if let Ok(bytes) = serde_json::to_vec(&ver) {
                    batch_ops.push(WriteBatchOp::Put(
                        Self::storage_key(collection, &doc_id, ver.version),
                        bytes,
                    ));
                }
            }

            chain.push(ver.clone());
            ver
        };

        if let Some(storage) = &self.storage {
            if !batch_ops.is_empty() {
                let _ = storage.write_batch(&batch_ops);
            }
        }

        new_version
    }

    /// Record a logical deletion in system time, closing the prior active version and
    /// writing an immutable audit tombstone in a single `WriteBatch`.
    pub fn record_delete(
        &self,
        collection: &str,
        doc_id: &str,
        previous_doc: Option<Document>,
        sys_ts_override: Option<i64>,
    ) -> BitemporalVersion {
        let ckey = Self::chain_key(collection, doc_id);
        let raw_now = sys_ts_override.unwrap_or_else(|| Utc::now().timestamp_millis());
        let mut batch_ops: Vec<WriteBatchOp> = Vec::with_capacity(2);

        let tombstone = {
            let mut chain = self.chains.entry(ckey).or_default();
            let sys_ts = match chain.last() {
                Some(prev) if raw_now <= prev.sys_from => prev.sys_from.saturating_add(1),
                _ => raw_now,
            };

            let mut inherited_valid = (sys_ts, sys_ts);
            let mut fallback_doc = previous_doc.unwrap_or_else(|| Document::with_id(doc_id));
            fallback_doc.fields.remove("_id");

            if let Some(prev) = chain.last_mut() {
                inherited_valid = (prev.valid_from, prev.valid_to);
                fallback_doc = prev.document.clone();
                if prev.sys_to == BITEMPORAL_INFINITY {
                    prev.sys_to = sys_ts;
                    if self.storage.is_some() {
                        if let Ok(bytes) = serde_json::to_vec(prev) {
                            batch_ops.push(WriteBatchOp::Put(
                                Self::storage_key(collection, doc_id, prev.version),
                                bytes,
                            ));
                        }
                    }
                }
            }

            let next_ver = chain.last().map(|v| v.version + 1).unwrap_or(1);
            let ver = BitemporalVersion {
                collection: collection.to_string(),
                doc_id: doc_id.to_string(),
                version: next_ver,
                sys_from: sys_ts,
                sys_to: BITEMPORAL_INFINITY,
                valid_from: inherited_valid.0,
                valid_to: inherited_valid.1,
                deleted: true,
                document: fallback_doc,
            };

            if self.storage.is_some() {
                if let Ok(bytes) = serde_json::to_vec(&ver) {
                    batch_ops.push(WriteBatchOp::Put(
                        Self::storage_key(collection, doc_id, ver.version),
                        bytes,
                    ));
                }
            }

            chain.push(ver.clone());
            ver
        };

        if let Some(storage) = &self.storage {
            if !batch_ops.is_empty() {
                let _ = storage.write_batch(&batch_ops);
            }
        }

        tombstone
    }

    /// Execute a SQL:2011 temporal or bitemporal slice over a collection.
    ///
    /// - When `system_time` is `None`, defaults to current system state (`sys_to == INFINITY`).
    /// - When `valid_time` is `None`, matches all valid intervals (`TemporalPredicate::All`).
    /// - Tombstones (`deleted == true`) are excluded unless `system_time == Some(TemporalPredicate::All)`.
    pub fn query(
        &self,
        collection: &str,
        system_time: Option<TemporalPredicate>,
        valid_time: Option<TemporalPredicate>,
    ) -> Vec<BitemporalVersion> {
        let include_tombstones = matches!(system_time, Some(TemporalPredicate::All));
        let prefix = format!("{collection}:");
        let mut results = Vec::new();

        for entry in self.chains.iter() {
            if !entry.key().starts_with(&prefix) {
                continue;
            }
            for ver in entry.value() {
                if ver.deleted && !include_tombstones {
                    continue;
                }
                let sys_ok = match system_time {
                    Some(pred) => pred.matches(ver.sys_from, ver.sys_to),
                    None => ver.sys_to == BITEMPORAL_INFINITY,
                };
                if !sys_ok {
                    continue;
                }
                let valid_ok = match valid_time {
                    Some(pred) => pred.matches(ver.valid_from, ver.valid_to),
                    None => true,
                };
                if valid_ok {
                    results.push(ver.clone());
                }
            }
        }

        results.sort_by(|a, b| {
            a.doc_id
                .cmp(&b.doc_id)
                .then_with(|| a.version.cmp(&b.version))
        });
        results
    }

    /// Return the full immutable audit version chain for a single document.
    pub fn history(&self, collection: &str, doc_id: &str) -> Vec<BitemporalVersion> {
        let ckey = Self::chain_key(collection, doc_id);
        self.chains
            .get(&ckey)
            .map(|c| c.value().clone())
            .unwrap_or_default()
    }

    /// Total number of stored bitemporal versions across all collections.
    pub fn total_versions(&self) -> usize {
        self.chains.iter().map(|e| e.value().len()).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bitemporal_2d_slice_and_cold_recovery() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(StorageEngine::open_default(dir.path()).unwrap());

        let t_jan01 = parse_temporal_timestamp("2026-01-01T00:00:00Z").unwrap();
        let t_feb01 = parse_temporal_timestamp("2026-02-01T00:00:00Z").unwrap();
        let t_mar01 = parse_temporal_timestamp("2026-03-01T00:00:00Z").unwrap();
        let t_apr01 = parse_temporal_timestamp("2026-04-01T00:00:00Z").unwrap();

        {
            let store = BitemporalStore::new(Some(storage.clone()));
            store.enable_collection("policies");

            // On Jan 1 (sys), record policy #1 with rate=100 valid Jan 1 .. Apr 1
            let mut d1 = Document::with_id("pol-1");
            d1.set("rate", Value::Integer(100));
            store.record_upsert("policies", d1, Some(t_jan01), Some(t_jan01), Some(t_apr01));

            // On Mar 1 (sys), retroactively correct policy #1 to rate=125 valid Feb 1 .. Apr 1
            let mut d2 = Document::with_id("pol-1");
            d2.set("rate", Value::Integer(125));
            store.record_upsert("policies", d2, Some(t_mar01), Some(t_feb01), Some(t_apr01));

            // Query 1: What did the system believe on Feb 15 about validity on Feb 15? -> rate=100
            let t_feb15 = parse_temporal_timestamp("2026-02-15T00:00:00Z").unwrap();
            let q1 = store.query(
                "policies",
                Some(TemporalPredicate::AsOf(t_feb15)),
                Some(TemporalPredicate::AsOf(t_feb15)),
            );
            assert_eq!(q1.len(), 1);
            assert_eq!(q1[0].document.get("rate"), Some(&Value::Integer(100)));

            // Query 2: What does the system believe on Mar 15 about validity on Feb 15? -> rate=125
            let t_mar15 = parse_temporal_timestamp("2026-03-15T00:00:00Z").unwrap();
            let q2 = store.query(
                "policies",
                Some(TemporalPredicate::AsOf(t_mar15)),
                Some(TemporalPredicate::AsOf(t_feb15)),
            );
            assert_eq!(q2.len(), 1);
            assert_eq!(q2[0].document.get("rate"), Some(&Value::Integer(125)));

            // Query 3: What does the system believe on Mar 15 about validity on Jan 15? -> empty (v2 starts Feb 1)
            let t_jan15 = parse_temporal_timestamp("2026-01-15T00:00:00Z").unwrap();
            let q3 = store.query(
                "policies",
                Some(TemporalPredicate::AsOf(t_mar15)),
                Some(TemporalPredicate::AsOf(t_jan15)),
            );
            assert!(q3.is_empty());
        }

        // Cold restart verification
        drop(storage);
        let storage2 = Arc::new(StorageEngine::open_default(dir.path()).unwrap());
        let store2 = BitemporalStore::new(Some(storage2));
        let (versions, tables) = store2.recover_from_storage().unwrap();
        assert_eq!(versions, 2);
        assert_eq!(tables, 1);
        assert!(store2.is_collection_enabled("policies"));

        let hist = store2.history("policies", "pol-1");
        assert_eq!(hist.len(), 2);
        assert_eq!(hist[0].sys_to, t_mar01);
        assert_eq!(hist[1].sys_to, BITEMPORAL_INFINITY);
    }
}
