//! Durable CDC Consumer Groups & SQL:2011 Bitemporal REST API Handlers.
//!
//! ## Durable CDC Consumer Groups
//! - `GET  /v1/cdc/stream?group=<g>&collection=<c>&from_lsn=<n>&limit=<k>`
//! - `POST /v1/cdc/ack` — commit consumer group checkpoint LSN
//! - `GET  /v1/cdc/groups` — list all durable consumer groups with lag telemetry
//! - `GET  /v1/cdc/groups/{group}/lag?collection=<c>` — inspect group lag
//! - `POST /v1/cdc/compact` — purge acknowledged CDC log records up to `up_to_lsn`
//!
//! ## SQL:2011 Bitemporal Versioning
//! - `POST   /v1/bitemporal/{collection}/enable` — enable `WITH SYSTEM VERSIONING`
//! - `POST   /v1/bitemporal/{collection}/upsert` — bitemporal insert/update with `valid_from`/`valid_to`
//! - `DELETE /v1/bitemporal/{collection}/{id}` — logical delete (writes audit tombstone)
//! - `POST   /v1/bitemporal/{collection}/query` — 2D System-Time × Valid-Time slice query
//! - `GET    /v1/bitemporal/{collection}/history/{id}` — immutable version chain audit log

use std::sync::Arc;

use axum::{
    extract::{Extension, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use serde::{Deserialize, Serialize};
use tapisaurus_core::document::model::{Document, DocumentId, Value};
use tapisaurus_core::{
    parse_temporal_timestamp, ConsumerGroupLag, OperationType, TemporalPredicate,
};

use super::{ApiResponse, AppState};

// ── Durable CDC Consumer Groups ──────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct CdcPollQuery {
    pub group: Option<String>,
    pub collection: Option<String>,
    pub from_lsn: Option<u64>,
    pub limit: Option<usize>,
}

/// `GET /v1/cdc/stream` — poll ordered CDC records by explicit LSN or consumer group offset.
pub async fn cdc_poll_stream(
    State(state): State<Arc<AppState>>,
    Query(q): Query<CdcPollQuery>,
) -> impl IntoResponse {
    let cdc = state.db.cdc_log();
    let records = cdc.poll(
        q.group.as_deref(),
        q.collection.as_deref(),
        q.from_lsn,
        q.limit.unwrap_or(100),
    );
    let last_lsn = records.last().map(|r| r.lsn).unwrap_or(0);
    let latest_lsn = cdc.latest_lsn();

    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "count": records.len(),
            "last_lsn": last_lsn,
            "latest_lsn": latest_lsn,
            "records": records,
        }))),
    )
}

#[derive(Debug, Deserialize)]
pub struct CdcAckRequest {
    pub group: String,
    #[serde(default)]
    pub collection: String,
    pub lsn: u64,
}

/// `POST /v1/cdc/ack` — persist consumer group checkpoint LSN.
pub async fn cdc_ack_offset(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CdcAckRequest>,
) -> impl IntoResponse {
    if req.group.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiResponse::<serde_json::Value>::err(
                "Consumer group name must not be empty",
            )),
        );
    }
    let cdc = state.db.cdc_log();
    let updated = cdc.ack(req.group.trim(), req.collection.trim(), req.lsn);
    let lag = cdc.group_lag(&updated.group, &updated.collection);
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "state": updated,
            "lag": lag,
        }))),
    )
}

/// `GET /v1/cdc/groups` — list all durable consumer groups and lag metrics.
pub async fn cdc_list_groups(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let cdc = state.db.cdc_log();
    let groups = cdc.list_groups();
    let lags: Vec<ConsumerGroupLag> = groups
        .iter()
        .map(|g| cdc.group_lag(&g.group, &g.collection))
        .collect();
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "latest_lsn": cdc.latest_lsn(),
            "buffered_records": cdc.len(),
            "groups": lags,
        }))),
    )
}

#[derive(Debug, Deserialize)]
pub struct CdcLagQuery {
    pub collection: Option<String>,
}

/// `GET /v1/cdc/groups/{group}/lag` — inspect lag for a specific consumer group.
pub async fn cdc_group_lag(
    State(state): State<Arc<AppState>>,
    Path(group): Path<String>,
    Query(q): Query<CdcLagQuery>,
) -> impl IntoResponse {
    let lag = state
        .db
        .cdc_log()
        .group_lag(&group, q.collection.as_deref().unwrap_or("*"));
    (StatusCode::OK, Json(ApiResponse::ok(lag)))
}

#[derive(Debug, Deserialize)]
pub struct CdcCompactRequest {
    pub up_to_lsn: u64,
}

/// `POST /v1/cdc/compact` — purge compacted CDC log entries up to `up_to_lsn`.
pub async fn cdc_compact(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CdcCompactRequest>,
) -> impl IntoResponse {
    let removed = state.db.cdc_log().compact_before(req.up_to_lsn);
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "purged": removed,
            "up_to_lsn": req.up_to_lsn,
            "remaining": state.db.cdc_log().len(),
        }))),
    )
}

// ── SQL:2011 Bitemporal Versioning ───────────────────────────────────────────

/// `POST /v1/bitemporal/{collection}/enable` — enable SQL:2011 system+valid versioning.
pub async fn bitemporal_enable(
    State(state): State<Arc<AppState>>,
    Path(collection): Path<String>,
) -> impl IntoResponse {
    let _ = state.db.get_or_create_collection(&collection);
    state.db.enable_bitemporal(&collection);
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "collection": collection,
            "system_versioning": true,
        }))),
    )
}

#[derive(Debug, Deserialize)]
pub struct BitemporalUpsertRequest {
    pub id: Option<String>,
    pub document: serde_json::Value,
    /// Optional explicit System Time override (RFC3339, YYYY-MM-DD, or epoch ms).
    pub sys_ts: Option<serde_json::Value>,
    /// Optional Valid Time start (RFC3339, YYYY-MM-DD, or epoch ms).
    pub valid_from: Option<serde_json::Value>,
    /// Optional Valid Time end (RFC3339, YYYY-MM-DD, or epoch ms).
    pub valid_to: Option<serde_json::Value>,
}

fn parse_opt_ts(val: Option<&serde_json::Value>) -> Result<Option<i64>, String> {
    let Some(v) = val else {
        return Ok(None);
    };
    match v {
        serde_json::Value::Null => Ok(None),
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(Some)
            .ok_or_else(|| "Temporal timestamp number must be an integer (epoch ms)".to_string()),
        serde_json::Value::String(s) => parse_temporal_timestamp(s).map(Some),
        _ => Err("Temporal timestamp must be an ISO-8601 string or epoch ms integer".to_string()),
    }
}

/// `POST /v1/bitemporal/{collection}/upsert` — atomic bitemporal insert/update + live collection sync.
pub async fn bitemporal_upsert(
    State(state): State<Arc<AppState>>,
    Path(collection): Path<String>,
    Json(req): Json<BitemporalUpsertRequest>,
) -> impl IntoResponse {
    let sys_ts = match parse_opt_ts(req.sys_ts.as_ref()) {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiResponse::<serde_json::Value>::err(e)),
            )
        }
    };
    let valid_from = match parse_opt_ts(req.valid_from.as_ref()) {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiResponse::<serde_json::Value>::err(e)),
            )
        }
    };
    let valid_to = match parse_opt_ts(req.valid_to.as_ref()) {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiResponse::<serde_json::Value>::err(e)),
            )
        }
    };

    let Some(obj) = req.document.as_object() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiResponse::<serde_json::Value>::err(
                "Field 'document' must be a JSON object",
            )),
        );
    };

    let doc_id = req
        .id
        .or_else(|| {
            obj.get("_id")
                .or_else(|| obj.get("id"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        })
        .unwrap_or_else(|| uuid::Uuid::now_v7().to_string());

    let mut doc = Document::with_id(doc_id.clone());
    for (k, v) in obj {
        if k != "_id" {
            doc.set(k.clone(), Value::from(v.clone()));
        }
    }
    doc.id = DocumentId::from(doc_id.clone());

    let col = state.db.get_or_create_collection(&collection);
    let before = col.find_by_id(&doc_id).ok();
    let op = if before.is_some() {
        let updated_fields = doc.fields.clone();
        let _ = col.update_by_id(&doc_id, move |existing| {
            existing.fields = updated_fields;
        });
        OperationType::Update
    } else {
        let _ = col.insert(doc.clone());
        OperationType::Insert
    };

    state.db.enable_bitemporal(&collection);
    let version =
        state
            .db
            .bitemporal()
            .record_upsert(&collection, doc.clone(), sys_ts, valid_from, valid_to);
    state
        .db
        .cdc_log()
        .append(&collection, op, &doc_id, before, Some(doc));

    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "version": version,
        }))),
    )
}

#[derive(Debug, Deserialize)]
pub struct BitemporalDeleteQuery {
    pub sys_ts: Option<String>,
}

/// `DELETE /v1/bitemporal/{collection}/{id}` — logical system-time delete preserving audit history.
pub async fn bitemporal_delete(
    State(state): State<Arc<AppState>>,
    Path((collection, id)): Path<(String, String)>,
    Query(q): Query<BitemporalDeleteQuery>,
) -> impl IntoResponse {
    let sys_ts = match q.sys_ts.as_deref() {
        Some(s) => match parse_temporal_timestamp(s) {
            Ok(ms) => Some(ms),
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiResponse::<serde_json::Value>::err(e)),
                )
            }
        },
        None => None,
    };

    let col = state.db.get_or_create_collection(&collection);
    let before = col.find_by_id(&id).ok();
    let _ = col.delete_by_id(&id);
    let tombstone = state
        .db
        .bitemporal()
        .record_delete(&collection, &id, before.clone(), sys_ts);
    state
        .db
        .cdc_log()
        .append(&collection, OperationType::Delete, &id, before, None);

    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "deleted": true,
            "tombstone": tombstone,
        }))),
    )
}

#[derive(Debug, Deserialize)]
pub struct TemporalPredicateSpec {
    pub as_of: Option<serde_json::Value>,
    pub between: Option<[serde_json::Value; 2]>,
    #[serde(default)]
    pub all: bool,
}

impl TemporalPredicateSpec {
    fn to_predicate(&self) -> Result<Option<TemporalPredicate>, String> {
        if self.all {
            return Ok(Some(TemporalPredicate::All));
        }
        if let Some(ref v) = self.as_of {
            let ts = parse_opt_ts(Some(v))?
                .ok_or_else(|| "Invalid as_of temporal timestamp".to_string())?;
            return Ok(Some(TemporalPredicate::AsOf(ts)));
        }
        if let Some(ref pair) = self.between {
            let start = parse_opt_ts(Some(&pair[0]))?
                .ok_or_else(|| "Invalid between[0] temporal timestamp".to_string())?;
            let end = parse_opt_ts(Some(&pair[1]))?
                .ok_or_else(|| "Invalid between[1] temporal timestamp".to_string())?;
            return Ok(Some(TemporalPredicate::Between(start, end)));
        }
        Ok(None)
    }
}

#[derive(Debug, Deserialize)]
pub struct BitemporalQueryRequest {
    pub system_time: Option<TemporalPredicateSpec>,
    pub valid_time: Option<TemporalPredicateSpec>,
}

#[derive(Debug, Serialize)]
pub struct BitemporalQueryResponse {
    pub collection: String,
    pub count: usize,
    pub rls_enforced: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant_scope: Option<String>,
    pub versions: Vec<tapisaurus_core::BitemporalVersion>,
}

/// `POST /v1/bitemporal/{collection}/query` — execute a 2D SQL:2011 temporal slice.
pub async fn bitemporal_query(
    State(state): State<Arc<AppState>>,
    Path(collection): Path<String>,
    headers: HeaderMap,
    caller: Option<Extension<super::AuthenticatedUser>>,
    Json(req): Json<BitemporalQueryRequest>,
) -> impl IntoResponse {
    let sys_pred = match req.system_time {
        Some(ref spec) => match spec.to_predicate() {
            Ok(p) => p,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiResponse::<BitemporalQueryResponse>::err(e)),
                )
            }
        },
        None => None,
    };
    let valid_pred = match req.valid_time {
        Some(ref spec) => match spec.to_predicate() {
            Ok(p) => p,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiResponse::<BitemporalQueryResponse>::err(e)),
                )
            }
        },
        None => None,
    };

    let caller_role = caller
        .map(|c| c.0.role)
        .unwrap_or(tapisaurus_security::Role::ReadOnly);
    let scope = super::admin_security::resolve_tenant_read_scope(
        &state,
        &collection,
        &headers,
        caller_role,
    );

    let mut versions = state
        .db
        .bitemporal()
        .query(&collection, sys_pred, valid_pred);

    let (rls_enforced, tenant_scope) = match scope {
        super::admin_security::TenantReadScope::AllowAll => (false, None),
        super::admin_security::TenantReadScope::DenyAll => {
            versions.clear();
            (true, None)
        }
        super::admin_security::TenantReadScope::FilterTenant {
            ref field,
            ref tenant_id,
        } => {
            versions.retain(|v| {
                super::admin_security::doc_matches_tenant(&v.document, field, tenant_id)
            });
            (true, Some(tenant_id.clone()))
        }
    };

    let count = versions.len();
    (
        StatusCode::OK,
        Json(ApiResponse::ok(BitemporalQueryResponse {
            collection,
            count,
            rls_enforced,
            tenant_scope,
            versions,
        })),
    )
}

/// `GET /v1/bitemporal/{collection}/history/{id}` — full immutable audit history of a document.
pub async fn bitemporal_history(
    State(state): State<Arc<AppState>>,
    Path((collection, id)): Path<(String, String)>,
    headers: HeaderMap,
    caller: Option<Extension<super::AuthenticatedUser>>,
) -> impl IntoResponse {
    let caller_role = caller
        .map(|c| c.0.role)
        .unwrap_or(tapisaurus_security::Role::ReadOnly);
    let scope = super::admin_security::resolve_tenant_read_scope(
        &state,
        &collection,
        &headers,
        caller_role,
    );

    let mut versions = state.db.bitemporal().history(&collection, &id);
    let (rls_enforced, tenant_scope) = match scope {
        super::admin_security::TenantReadScope::AllowAll => (false, None),
        super::admin_security::TenantReadScope::DenyAll => {
            versions.clear();
            (true, None)
        }
        super::admin_security::TenantReadScope::FilterTenant {
            ref field,
            ref tenant_id,
        } => {
            versions.retain(|v| {
                super::admin_security::doc_matches_tenant(&v.document, field, tenant_id)
            });
            (true, Some(tenant_id.clone()))
        }
    };

    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "collection": collection,
            "id": id,
            "rls_enforced": rls_enforced,
            "tenant_scope": tenant_scope,
            "version_count": versions.len(),
            "versions": versions,
        }))),
    )
}
