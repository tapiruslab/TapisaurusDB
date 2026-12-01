//! Billion-Scale Hyper-Columnar (`TPSEG001`) REST API handlers.
//!
//! Exposes disk-spilling 65,536-row LZ4+CRC32 columnar segments, Zone-Map O(1)
//! pruning/metadata-bypass aggregation, and multi-core Dictionary-Indexed `GROUP BY`
//! over HTTP for web applications and streaming analytical pipelines.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use axum::{
    extract::{Json, Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use serde::{Deserialize, Serialize};

use crate::api::{ApiResponse, AppState};
use tapisaurus_core::{PackedColumn, ZonePredicateOp, DEFAULT_ROW_GROUP_SIZE};

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HyperColumnInput {
    Int64 { values: Vec<i64> },
    Float64 { values: Vec<f64> },
    DictString { values: Vec<String> },
}

#[derive(Debug, Deserialize)]
pub struct HyperIngestRequest {
    /// Columnar payload (fastest path — zero row-to-column transpose overhead).
    pub columns: Option<HashMap<String, HyperColumnInput>>,
    /// Row-oriented JSON objects (ergonomic web-app path; auto-transposed into packed columns).
    pub rows: Option<Vec<serde_json::Map<String, serde_json::Value>>>,
}

#[derive(Debug, Deserialize)]
pub struct HyperPredicateInput {
    pub column: String,
    /// One of: `gt`, `gte`, `lt`, `lte`, `eq`, `between`
    pub op: String,
    pub value: f64,
    /// Upper bound (inclusive) when `op` is `"between"`.
    pub high: Option<f64>,
}

#[derive(Debug, Deserialize)]
pub struct HyperAggregateRequest {
    pub target_column: String,
    pub predicate: Option<HyperPredicateInput>,
}

#[derive(Debug, Deserialize)]
pub struct HyperGroupByRequest {
    pub group_column: String,
    pub target_column: String,
    pub predicate: Option<HyperPredicateInput>,
    pub limit: Option<usize>,
}

#[derive(Debug, Serialize)]
pub struct HyperTableSummary {
    pub table: String,
    pub total_rows: u64,
    pub segment_count: usize,
    pub resident_segments: usize,
    pub compressed_disk_bytes: u64,
    pub spill_enabled: bool,
    pub columns: Vec<String>,
}

fn parse_predicate(
    pred: Option<&HyperPredicateInput>,
) -> Result<Option<(&str, ZonePredicateOp, f64)>, String> {
    let Some(p) = pred else {
        return Ok(None);
    };
    let op = match p.op.to_ascii_lowercase().as_str() {
        "gt" | ">" => ZonePredicateOp::Gt,
        "gte" | ">=" => ZonePredicateOp::Gte,
        "lt" | "<" => ZonePredicateOp::Lt,
        "lte" | "<=" => ZonePredicateOp::Lte,
        "eq" | "=" | "==" => ZonePredicateOp::Eq,
        "between" => {
            let hi = p
                .high
                .ok_or_else(|| "Predicate op 'between' requires 'high' field".to_string())?;
            ZonePredicateOp::Between(p.value, hi)
        }
        other => {
            return Err(format!(
                "Unsupported predicate op '{other}'. Expected gt, gte, lt, lte, eq, or between"
            ));
        }
    };
    Ok(Some((p.column.as_str(), op, p.value)))
}

fn convert_rows_to_packed_columns(
    rows: &[serde_json::Map<String, serde_json::Value>],
) -> Result<HashMap<String, PackedColumn>, String> {
    if rows.is_empty() {
        return Ok(HashMap::new());
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum ColKind {
        Int64,
        Float64,
        DictString,
    }

    let mut kinds: HashMap<String, ColKind> = HashMap::new();
    for row in rows {
        for (k, v) in row {
            let kind = match v {
                serde_json::Value::Number(n) if n.is_i64() => ColKind::Int64,
                serde_json::Value::Number(_) => ColKind::Float64,
                _ => ColKind::DictString,
            };
            kinds
                .entry(k.clone())
                .and_modify(|existing| {
                    if *existing != kind {
                        *existing = match (*existing, kind) {
                            (ColKind::Int64, ColKind::Float64)
                            | (ColKind::Float64, ColKind::Int64) => ColKind::Float64,
                            _ => ColKind::DictString,
                        };
                    }
                })
                .or_insert(kind);
        }
    }

    let mut out = HashMap::with_capacity(kinds.len());
    for (col_name, kind) in kinds {
        match kind {
            ColKind::Int64 => {
                let mut vals = Vec::with_capacity(rows.len());
                for row in rows {
                    let v = row
                        .get(&col_name)
                        .and_then(|val| val.as_i64())
                        .unwrap_or(0);
                    vals.push(v);
                }
                out.insert(col_name, PackedColumn::Int64(vals));
            }
            ColKind::Float64 => {
                let mut vals = Vec::with_capacity(rows.len());
                for row in rows {
                    let v = row
                        .get(&col_name)
                        .and_then(|val| val.as_f64())
                        .unwrap_or(0.0);
                    vals.push(v);
                }
                out.insert(col_name, PackedColumn::Float64(vals));
            }
            ColKind::DictString => {
                let mut dict = Vec::new();
                let mut lookup: HashMap<String, u32> = HashMap::new();
                let mut codes = Vec::with_capacity(rows.len());
                for row in rows {
                    let s = match row.get(&col_name) {
                        Some(serde_json::Value::String(s)) => s.clone(),
                        Some(serde_json::Value::Null) | None => String::new(),
                        Some(other) => other.to_string(),
                    };
                    if let Some(&code) = lookup.get(&s) {
                        codes.push(code);
                    } else {
                        let code = dict.len() as u32;
                        dict.push(s.clone());
                        lookup.insert(s, code);
                        codes.push(code);
                    }
                }
                out.insert(col_name, PackedColumn::DictString { dict, codes });
            }
        }
    }
    Ok(out)
}

fn slice_packed_columns(
    cols: &HashMap<String, PackedColumn>,
    start: usize,
    end: usize,
) -> HashMap<String, PackedColumn> {
    let mut chunk = HashMap::with_capacity(cols.len());
    for (name, col) in cols {
        let sliced = match col {
            PackedColumn::Int64(v) => PackedColumn::Int64(v[start..end].to_vec()),
            PackedColumn::Float64(v) => PackedColumn::Float64(v[start..end].to_vec()),
            PackedColumn::DictString { dict, codes } => PackedColumn::DictString {
                dict: dict.clone(),
                codes: codes[start..end].to_vec(),
            },
        };
        chunk.insert(name.clone(), sliced);
    }
    chunk
}

/// `GET /v1/hyper` — list all active HyperColumnar analytical tables.
pub async fn list_hyper_tables(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let mut tables: Vec<HyperTableSummary> = state
        .db
        .hyper_tables()
        .iter()
        .map(|entry| {
            let t = entry.value().read();
            HyperTableSummary {
                table: entry.key().clone(),
                total_rows: t.total_rows(),
                segment_count: t.segment_count(),
                resident_segments: t.resident_segment_count(),
                compressed_disk_bytes: t.compressed_disk_bytes(),
                spill_enabled: t.spill_dir().is_some(),
                columns: t.column_names(),
            }
        })
        .collect();
    tables.sort_by(|a, b| a.table.cmp(&b.table));
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "tables": tables,
            "count": tables.len()
        }))),
    )
}

/// `GET /v1/hyper/{table}/stats` — return row count, segment count, RAM residency, and disk usage.
pub async fn hyper_table_stats(
    State(state): State<Arc<AppState>>,
    Path(table_name): Path<String>,
) -> impl IntoResponse {
    let Some(table_arc) = state.db.hyper_tables().get(&table_name).map(|e| e.clone()) else {
        return (
            StatusCode::NOT_FOUND,
            Json(ApiResponse::err(format!(
                "HyperColumnar table '{table_name}' not found"
            ))),
        );
    };
    let t = table_arc.read();
    let summary = HyperTableSummary {
        table: table_name,
        total_rows: t.total_rows(),
        segment_count: t.segment_count(),
        resident_segments: t.resident_segment_count(),
        compressed_disk_bytes: t.compressed_disk_bytes(),
        spill_enabled: t.spill_dir().is_some(),
        columns: t.column_names(),
    };
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::to_value(summary).unwrap())),
    )
}

/// `POST /v1/hyper/{table}/ingest` — ingest columnar or row-array batches into `TPSEG001` segments.
pub async fn ingest_hyper_batch(
    State(state): State<Arc<AppState>>,
    Path(table_name): Path<String>,
    Json(payload): Json<HyperIngestRequest>,
) -> impl IntoResponse {
    let start = Instant::now();

    let packed: HashMap<String, PackedColumn> = if let Some(col_map) = payload.columns {
        if col_map.is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiResponse::err("Payload 'columns' map cannot be empty")),
            );
        }
        let mut out = HashMap::with_capacity(col_map.len());
        for (name, input) in col_map {
            let col = match input {
                HyperColumnInput::Int64 { values } => PackedColumn::Int64(values),
                HyperColumnInput::Float64 { values } => PackedColumn::Float64(values),
                HyperColumnInput::DictString { values } => {
                    let refs: Vec<&str> = values.iter().map(|s| s.as_str()).collect();
                    PackedColumn::from_strings(&refs)
                }
            };
            out.insert(name, col);
        }
        out
    } else if let Some(rows) = payload.rows {
        if rows.is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiResponse::err("Payload 'rows' array cannot be empty")),
            );
        }
        match convert_rows_to_packed_columns(&rows) {
            Ok(p) => p,
            Err(e) => return (StatusCode::BAD_REQUEST, Json(ApiResponse::err(e))),
        }
    } else {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiResponse::err(
                "Request must provide either 'columns' or 'rows'",
            )),
        );
    };

    // Validate uniform column length
    let mut row_count = None;
    for (name, col) in &packed {
        match row_count {
            None => row_count = Some(col.len()),
            Some(expected) if expected != col.len() => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiResponse::err(format!(
                        "Column '{}' length {} does not match expected row count {}",
                        name,
                        col.len(),
                        expected
                    ))),
                );
            }
            _ => {}
        }
    }
    let total_rows_in_batch = row_count.unwrap_or(0);
    if total_rows_in_batch == 0 {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiResponse::err("Ingest batch contains 0 rows")),
        );
    }

    // Reserve working memory through RAII QueryMemoryGovernor
    let estimated_bytes = total_rows_in_batch
        .saturating_mul(packed.len())
        .saturating_mul(12);
    let mem_gov = state.db.query_memory_governor();
    let _mem_guard = match mem_gov.try_reserve(estimated_bytes) {
        Ok(g) => g,
        Err(e) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(ApiResponse::err(format!("Memory governor rejected ingest: {e}"))),
            );
        }
    };

    let table_arc = match state.db.get_or_create_hyper_table(&table_name) {
        Ok(t) => t,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(ApiResponse::err(e))),
    };

    let mut segment_ids = Vec::new();
    let (total_rows, segment_count, resident_segments, compressed_disk_bytes) = {
        let mut table = table_arc.write();
        if total_rows_in_batch <= DEFAULT_ROW_GROUP_SIZE {
            match table.append_segment(packed) {
                Ok(seg_id) => segment_ids.push(seg_id),
                Err(e) => {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(ApiResponse::err(e)),
                    );
                }
            }
        } else {
            let mut offset = 0usize;
            while offset < total_rows_in_batch {
                let end = (offset + DEFAULT_ROW_GROUP_SIZE).min(total_rows_in_batch);
                let chunk = slice_packed_columns(&packed, offset, end);
                match table.append_segment(chunk) {
                    Ok(seg_id) => segment_ids.push(seg_id),
                    Err(e) => {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(ApiResponse::err(e)),
                        );
                    }
                }
                offset = end;
            }
        }
        (
            table.total_rows(),
            table.segment_count(),
            table.resident_segment_count(),
            table.compressed_disk_bytes(),
        )
    };

    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    (
        StatusCode::CREATED,
        Json(ApiResponse::ok(serde_json::json!({
            "table": table_name,
            "rows_ingested": total_rows_in_batch,
            "segment_ids": segment_ids,
            "total_rows": total_rows,
            "segment_count": segment_count,
            "resident_segments": resident_segments,
            "compressed_disk_bytes": compressed_disk_bytes,
            "elapsed_ms": elapsed_ms
        }))),
    )
}

/// `POST /v1/hyper/{table}/aggregate` — SIMD + Zone-Map pruned & metadata-bypassed aggregation.
pub async fn aggregate_hyper_table(
    State(state): State<Arc<AppState>>,
    Path(table_name): Path<String>,
    Json(payload): Json<HyperAggregateRequest>,
) -> impl IntoResponse {
    let start = Instant::now();
    let Some(table_arc) = state.db.hyper_tables().get(&table_name).map(|e| e.clone()) else {
        return (
            StatusCode::NOT_FOUND,
            Json(ApiResponse::err(format!(
                "HyperColumnar table '{table_name}' not found"
            ))),
        );
    };
    let pred = match parse_predicate(payload.predicate.as_ref()) {
        Ok(p) => p,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(ApiResponse::err(e))),
    };

    let agg = {
        let table = table_arc.read();
        match table.aggregate_filtered(&payload.target_column, pred) {
            Ok(r) => r,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiResponse::err(e)),
                );
            }
        }
    };

    let avg = if agg.count > 0 {
        Some(agg.sum / agg.count as f64)
    } else {
        None
    };
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "table": table_name,
            "target_column": payload.target_column,
            "sum": agg.sum,
            "count": agg.count,
            "avg": avg,
            "min": agg.min,
            "max": agg.max,
            "segments_total": agg.segments_total,
            "segments_pruned": agg.segments_pruned,
            "segments_metadata_bypassed": agg.segments_metadata_bypassed,
            "segments_scanned": agg.segments_scanned,
            "elapsed_ms": elapsed_ms
        }))),
    )
}

/// `POST /v1/hyper/{table}/group-by` — multi-core dictionary-indexed `GROUP BY (SUM, COUNT, AVG)`.
pub async fn group_by_hyper_table(
    State(state): State<Arc<AppState>>,
    Path(table_name): Path<String>,
    Json(payload): Json<HyperGroupByRequest>,
) -> impl IntoResponse {
    let start = Instant::now();
    let Some(table_arc) = state.db.hyper_tables().get(&table_name).map(|e| e.clone()) else {
        return (
            StatusCode::NOT_FOUND,
            Json(ApiResponse::err(format!(
                "HyperColumnar table '{table_name}' not found"
            ))),
        );
    };
    let pred = match parse_predicate(payload.predicate.as_ref()) {
        Ok(p) => p,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(ApiResponse::err(e))),
    };

    let (groups_map, segments_pruned) = {
        let table = table_arc.read();
        match table.group_by_dict_sum_count(&payload.group_column, &payload.target_column, pred) {
            Ok(r) => r,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiResponse::err(e)),
                );
            }
        }
    };

    let mut groups: Vec<serde_json::Value> = groups_map
        .into_iter()
        .map(|(key, (sum, count))| {
            let avg = if count > 0 { sum / count as f64 } else { 0.0 };
            serde_json::json!({
                "key": key,
                "sum": sum,
                "count": count,
                "avg": avg
            })
        })
        .collect();
    groups.sort_by(|a, b| {
        let sa = a["sum"].as_f64().unwrap_or(0.0);
        let sb = b["sum"].as_f64().unwrap_or(0.0);
        sb.partial_cmp(&sa).unwrap_or(std::cmp::Ordering::Equal)
    });
    if let Some(limit) = payload.limit {
        groups.truncate(limit);
    }

    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "table": table_name,
            "group_column": payload.group_column,
            "target_column": payload.target_column,
            "groups": groups,
            "group_count": groups.len(),
            "segments_pruned": segments_pruned,
            "elapsed_ms": elapsed_ms
        }))),
    )
}

/// `DELETE /v1/hyper/{table}` — drop a HyperColumnar table and purge its `TPSEG001` files.
pub async fn drop_hyper_table(
    State(state): State<Arc<AppState>>,
    Path(table_name): Path<String>,
) -> impl IntoResponse {
    if state.db.drop_hyper_table(&table_name) {
        (
            StatusCode::OK,
            Json(ApiResponse::ok(serde_json::json!({
                "table": table_name,
                "dropped": true
            }))),
        )
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(ApiResponse::err(format!(
                "HyperColumnar table '{table_name}' not found"
            ))),
        )
    }
}
