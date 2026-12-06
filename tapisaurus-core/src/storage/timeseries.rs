//! # Native Time-Series Engine (Gorilla/DoD + ALP Compressed Chunks)
//!
//! Engineered for IoT telemetry, observability metrics, and financial tick streams:
//! - Partitioned 16,384-point chunks with O(1) `[min_ts, max_ts]` Zone-Map pruning.
//! - Cold chunks seal via **Delta-of-Delta Bitpack** (timestamps) + **ALP** (float64 values).
//! - Native `time_bucket(interval_ms)` rollups (`count`, `sum`, `avg`, `min`, `max`, `first`, `last`).
//! - O(chunks) automatic retention expiry (`enforce_retention`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::codecs::{decode_f64_alp, decode_int64_dod, encode_f64_alp, encode_int64_dod};

/// Default chunk size for time-series partitions.
pub const DEFAULT_TS_CHUNK_SIZE: usize = 16_384;

/// Magic header for CRC32-verified compressed TimeSeries snapshots (`TPTS0001`).
pub const TIMESERIES_BINARY_MAGIC: &[u8; 8] = b"TPTS0001";

/// Aggregated rollup bucket produced by [`TimeSeriesTable::time_bucket`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimeBucketRow {
    pub bucket_start_ms: i64,
    pub count: u64,
    pub sum: f64,
    pub avg: f64,
    pub min: f64,
    pub max: f64,
    pub first: f64,
    pub last: f64,
}

#[derive(Debug, Clone)]
enum ChunkPayload {
    Open {
        timestamps: Vec<i64>,
        values: Vec<f64>,
    },
    Compressed {
        ts_bytes: Vec<u8>,
        val_bytes: Vec<u8>,
    },
}

#[derive(Debug, Clone)]
struct TsChunk {
    min_ts: i64,
    max_ts: i64,
    count: usize,
    payload: ChunkPayload,
}

impl TsChunk {
    fn seal(&mut self) {
        if let ChunkPayload::Open { timestamps, values } = &self.payload {
            let ts_bytes = encode_int64_dod(timestamps);
            let val_bytes = encode_f64_alp(values);
            self.payload = ChunkPayload::Compressed {
                ts_bytes,
                val_bytes,
            };
        }
    }

    fn compressed_bytes(&self) -> usize {
        match &self.payload {
            ChunkPayload::Open { timestamps, values } => timestamps.len() * 8 + values.len() * 8,
            ChunkPayload::Compressed {
                ts_bytes,
                val_bytes,
            } => ts_bytes.len() + val_bytes.len(),
        }
    }

    fn for_each_in_range<F>(&self, start_ms: i64, end_ms: i64, mut f: F) -> Result<(), String>
    where
        F: FnMut(i64, f64),
    {
        if self.max_ts < start_ms || self.min_ts > end_ms {
            return Ok(());
        }
        match &self.payload {
            ChunkPayload::Open { timestamps, values } => {
                for (&ts, &val) in timestamps.iter().zip(values.iter()) {
                    if ts >= start_ms && ts <= end_ms {
                        f(ts, val);
                    }
                }
            }
            ChunkPayload::Compressed {
                ts_bytes,
                val_bytes,
            } => {
                let ts_vec = decode_int64_dod(ts_bytes)?;
                let val_vec = decode_f64_alp(val_bytes)?;
                for (&ts, &val) in ts_vec.iter().zip(val_vec.iter()) {
                    if ts >= start_ms && ts <= end_ms {
                        f(ts, val);
                    }
                }
            }
        }
        Ok(())
    }
}

/// High-throughput compressed Time-Series table with Zone-Map pruning and `time_bucket` rollups.
#[derive(Debug, Clone)]
pub struct TimeSeriesTable {
    metric: String,
    chunk_size: usize,
    chunks: Vec<TsChunk>,
    total_points: u64,
}

impl TimeSeriesTable {
    pub fn new(metric: impl Into<String>) -> Self {
        Self::with_chunk_size(metric, DEFAULT_TS_CHUNK_SIZE)
    }

    pub fn with_chunk_size(metric: impl Into<String>, chunk_size: usize) -> Self {
        Self {
            metric: metric.into(),
            chunk_size: chunk_size.max(256),
            chunks: Vec::new(),
            total_points: 0,
        }
    }

    pub fn metric(&self) -> &str {
        &self.metric
    }

    pub fn total_points(&self) -> u64 {
        self.total_points
    }

    pub fn chunk_count(&self) -> usize {
        self.chunks.len()
    }

    pub fn memory_bytes(&self) -> usize {
        self.chunks.iter().map(|c| c.compressed_bytes()).sum()
    }

    /// Bulk-ingest `(timestamps_ms, values)` into partitioned chunks, auto-sealing full chunks
    /// with Delta-of-Delta + ALP compression.
    pub fn ingest_batch(&mut self, timestamps_ms: &[i64], values: &[f64]) -> Result<usize, String> {
        if timestamps_ms.len() != values.len() {
            return Err(format!(
                "timestamps length {} != values length {}",
                timestamps_ms.len(),
                values.len()
            ));
        }
        let n = timestamps_ms.len();
        if n == 0 {
            return Ok(0);
        }

        let mut offset = 0usize;
        while offset < n {
            // Check if last chunk is open and has room
            let need_new = match self.chunks.last() {
                Some(last) => {
                    matches!(last.payload, ChunkPayload::Compressed { .. })
                        || last.count >= self.chunk_size
                }
                None => true,
            };

            if need_new {
                if let Some(prev) = self.chunks.last_mut() {
                    prev.seal();
                }
                let take = (n - offset).min(self.chunk_size);
                let ts_slice = &timestamps_ms[offset..offset + take];
                let val_slice = &values[offset..offset + take];
                let mut min_ts = i64::MAX;
                let mut max_ts = i64::MIN;
                for &t in ts_slice {
                    if t < min_ts {
                        min_ts = t;
                    }
                    if t > max_ts {
                        max_ts = t;
                    }
                }
                let mut chunk = TsChunk {
                    min_ts,
                    max_ts,
                    count: take,
                    payload: ChunkPayload::Open {
                        timestamps: ts_slice.to_vec(),
                        values: val_slice.to_vec(),
                    },
                };
                if take >= self.chunk_size {
                    chunk.seal();
                }
                self.chunks.push(chunk);
                offset += take;
            } else {
                let last = self.chunks.last_mut().unwrap();
                let room = self.chunk_size - last.count;
                let take = (n - offset).min(room);
                let ts_slice = &timestamps_ms[offset..offset + take];
                let val_slice = &values[offset..offset + take];
                if let ChunkPayload::Open {
                    timestamps,
                    values: vals,
                } = &mut last.payload
                {
                    timestamps.extend_from_slice(ts_slice);
                    vals.extend_from_slice(val_slice);
                }
                for &t in ts_slice {
                    if t < last.min_ts {
                        last.min_ts = t;
                    }
                    if t > last.max_ts {
                        last.max_ts = t;
                    }
                }
                last.count += take;
                if last.count >= self.chunk_size {
                    last.seal();
                }
                offset += take;
            }
        }

        self.total_points += n as u64;
        Ok(n)
    }

    /// Seal all open chunks with Delta-of-Delta + ALP compression.
    pub fn seal_all(&mut self) {
        for c in &mut self.chunks {
            c.seal();
        }
    }

    /// Query raw `(timestamp_ms, value)` points inside `[start_ms, end_ms]` using Zone-Map pruning.
    pub fn query_range(&self, start_ms: i64, end_ms: i64) -> Result<Vec<(i64, f64)>, String> {
        let mut out = Vec::new();
        for c in &self.chunks {
            c.for_each_in_range(start_ms, end_ms, |ts, v| out.push((ts, v)))?;
        }
        Ok(out)
    }

    /// Execute a `time_bucket(bucket_ms)` rollup across `[start_ms, end_ms]`.
    pub fn time_bucket(
        &self,
        start_ms: i64,
        end_ms: i64,
        bucket_ms: i64,
    ) -> Result<(Vec<TimeBucketRow>, usize), String> {
        if bucket_ms <= 0 {
            return Err("bucket_ms must be > 0".into());
        }
        struct Acc {
            count: u64,
            sum: f64,
            min: f64,
            max: f64,
            first_ts: i64,
            first_val: f64,
            last_ts: i64,
            last_val: f64,
        }
        let mut buckets: BTreeMap<i64, Acc> = BTreeMap::new();
        let mut pruned_chunks = 0usize;

        for c in &self.chunks {
            if c.max_ts < start_ms || c.min_ts > end_ms {
                pruned_chunks += 1;
                continue;
            }
            c.for_each_in_range(start_ms, end_ms, |ts, val| {
                let b_start = ts.div_euclid(bucket_ms) * bucket_ms;
                buckets
                    .entry(b_start)
                    .and_modify(|a| {
                        a.count += 1;
                        a.sum += val;
                        if val < a.min {
                            a.min = val;
                        }
                        if val > a.max {
                            a.max = val;
                        }
                        if ts < a.first_ts {
                            a.first_ts = ts;
                            a.first_val = val;
                        }
                        if ts >= a.last_ts {
                            a.last_ts = ts;
                            a.last_val = val;
                        }
                    })
                    .or_insert(Acc {
                        count: 1,
                        sum: val,
                        min: val,
                        max: val,
                        first_ts: ts,
                        first_val: val,
                        last_ts: ts,
                        last_val: val,
                    });
            })?;
        }

        let rows = buckets
            .into_iter()
            .map(|(bucket_start_ms, a)| TimeBucketRow {
                bucket_start_ms,
                count: a.count,
                sum: a.sum,
                avg: a.sum / a.count as f64,
                min: a.min,
                max: a.max,
                first: a.first_val,
                last: a.last_val,
            })
            .collect();
        Ok((rows, pruned_chunks))
    }

    /// Drop whole chunks whose `max_ts < cutoff_ts_ms` in O(chunks), returning dropped point count.
    pub fn enforce_retention(&mut self, cutoff_ts_ms: i64) -> u64 {
        let mut dropped_points = 0u64;
        self.chunks.retain(|c| {
            if c.max_ts < cutoff_ts_ms {
                dropped_points += c.count as u64;
                false
            } else {
                true
            }
        });
        self.total_points = self.total_points.saturating_sub(dropped_points);
        dropped_points
    }

    /// Serialize the entire `TimeSeriesTable` (with Delta-of-Delta + ALP compressed chunks)
    /// into a CRC32-verified `TPTS0001` binary payload for crash-safe disk persistence.
    pub fn to_binary_bytes(&self) -> Vec<u8> {
        let mut payload = Vec::with_capacity(64 + self.memory_bytes());
        let name_b = self.metric.as_bytes();
        payload.extend_from_slice(&(name_b.len() as u32).to_le_bytes());
        payload.extend_from_slice(name_b);
        payload.extend_from_slice(&(self.chunk_size as u32).to_le_bytes());
        payload.extend_from_slice(&self.total_points.to_le_bytes());
        payload.extend_from_slice(&(self.chunks.len() as u32).to_le_bytes());

        for c in &self.chunks {
            payload.extend_from_slice(&c.min_ts.to_le_bytes());
            payload.extend_from_slice(&c.max_ts.to_le_bytes());
            payload.extend_from_slice(&(c.count as u32).to_le_bytes());
            let (ts_b, val_b) = match &c.payload {
                ChunkPayload::Open { timestamps, values } => {
                    (encode_int64_dod(timestamps), encode_f64_alp(values))
                }
                ChunkPayload::Compressed {
                    ts_bytes,
                    val_bytes,
                } => (ts_bytes.clone(), val_bytes.clone()),
            };
            payload.extend_from_slice(&(ts_b.len() as u32).to_le_bytes());
            payload.extend_from_slice(&ts_b);
            payload.extend_from_slice(&(val_b.len() as u32).to_le_bytes());
            payload.extend_from_slice(&val_b);
        }

        let crc = crc32fast::hash(&payload);
        let mut out = Vec::with_capacity(12 + payload.len());
        out.extend_from_slice(TIMESERIES_BINARY_MAGIC);
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&payload);
        out
    }

    /// Deserialize and CRC32-verify a `TPTS0001` binary snapshot across server restarts.
    pub fn from_binary_bytes(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < 12 || &bytes[..8] != TIMESERIES_BINARY_MAGIC {
            return Err("Invalid TPTS0001 binary header".into());
        }
        let expected_crc = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        let payload = &bytes[12..];
        let actual_crc = crc32fast::hash(payload);
        if expected_crc != actual_crc {
            return Err(format!(
                "TPTS0001 CRC32 mismatch: expected {expected_crc:#x}, got {actual_crc:#x}"
            ));
        }

        let mut pos = 0usize;
        let read_u32 = |pos: &mut usize| -> Result<u32, String> {
            if *pos + 4 > payload.len() {
                return Err("Truncated TPTS0001 u32".into());
            }
            let v = u32::from_le_bytes(payload[*pos..*pos + 4].try_into().unwrap());
            *pos += 4;
            Ok(v)
        };
        let read_i64 = |pos: &mut usize| -> Result<i64, String> {
            if *pos + 8 > payload.len() {
                return Err("Truncated TPTS0001 i64".into());
            }
            let v = i64::from_le_bytes(payload[*pos..*pos + 8].try_into().unwrap());
            *pos += 8;
            Ok(v)
        };
        let read_u64 = |pos: &mut usize| -> Result<u64, String> {
            if *pos + 8 > payload.len() {
                return Err("Truncated TPTS0001 u64".into());
            }
            let v = u64::from_le_bytes(payload[*pos..*pos + 8].try_into().unwrap());
            *pos += 8;
            Ok(v)
        };

        let nlen = read_u32(&mut pos)? as usize;
        if pos + nlen > payload.len() {
            return Err("Truncated TPTS0001 metric name".into());
        }
        let metric = String::from_utf8(payload[pos..pos + nlen].to_vec())
            .map_err(|e| format!("Invalid UTF-8 metric name: {e}"))?;
        pos += nlen;
        let chunk_size = read_u32(&mut pos)? as usize;
        let total_points = read_u64(&mut pos)?;
        let num_chunks = read_u32(&mut pos)? as usize;

        let mut chunks = Vec::with_capacity(num_chunks);
        for _ in 0..num_chunks {
            let min_ts = read_i64(&mut pos)?;
            let max_ts = read_i64(&mut pos)?;
            let count = read_u32(&mut pos)? as usize;
            let ts_len = read_u32(&mut pos)? as usize;
            if pos + ts_len > payload.len() {
                return Err("Truncated TPTS0001 ts_bytes".into());
            }
            let ts_bytes = payload[pos..pos + ts_len].to_vec();
            pos += ts_len;
            let val_len = read_u32(&mut pos)? as usize;
            if pos + val_len > payload.len() {
                return Err("Truncated TPTS0001 val_bytes".into());
            }
            let val_bytes = payload[pos..pos + val_len].to_vec();
            pos += val_len;
            chunks.push(TsChunk {
                min_ts,
                max_ts,
                count,
                payload: ChunkPayload::Compressed {
                    ts_bytes,
                    val_bytes,
                },
            });
        }

        Ok(Self {
            metric,
            chunk_size: chunk_size.max(256),
            chunks,
            total_points,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_timeseries_compress_bucket_and_retention() {
        let mut ts = TimeSeriesTable::with_chunk_size("cpu_temp", 1024);
        let t: Vec<i64> = (0..4096).map(|i| 1_700_000_000_000 + i * 1000).collect();
        let v: Vec<f64> = (0..4096).map(|i| 40.0 + (i % 20) as f64 * 0.25).collect();
        ts.ingest_batch(&t, &v).unwrap();
        assert_eq!(ts.total_points(), 4096);
        assert_eq!(ts.chunk_count(), 4);
        // Compressed size should be dramatically smaller than raw 65 KB (4096 * 16 bytes)
        assert!(ts.memory_bytes() < 12_000);

        let (buckets, pruned) = ts
            .time_bucket(
                1_700_000_000_000 + 3000 * 1000,
                1_700_000_000_000 + 4095 * 1000,
                60_000,
            )
            .unwrap();
        assert!(pruned >= 2);
        assert!(!buckets.is_empty());

        let dropped = ts.enforce_retention(1_700_000_000_000 + 2048 * 1000);
        assert_eq!(dropped, 2048);
        assert_eq!(ts.total_points(), 2048);
    }
}
