//! Enterprise Row-Level Security (RLS) Policy & Zero-Downtime Key Rotation (`KeyRing`) Admin APIs.

use std::sync::{Arc, OnceLock};

use axum::{
    extract::{Json, Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use dashmap::DashMap;
use serde::Deserialize;

use crate::api::{ApiResponse, AppState};
use tapisaurus_query::DatabaseContext;
use tapisaurus_security::{
    KeyRing, RlsEngine, RlsPolicy, Role, TenantContext, VersionedCiphertext,
};

static RLS_BY_DB: OnceLock<DashMap<usize, Arc<RlsEngine>>> = OnceLock::new();
static KEYRING_BY_DB: OnceLock<DashMap<usize, Arc<KeyRing>>> = OnceLock::new();

/// Obtain (or recover from persistent storage) the `RlsEngine` attached to `db`.
pub fn rls_for_db(db: &Arc<DatabaseContext>) -> Arc<RlsEngine> {
    let map = RLS_BY_DB.get_or_init(DashMap::new);
    let key = Arc::as_ptr(db) as usize;
    map.entry(key)
        .or_insert_with(|| {
            let engine = RlsEngine::new();
            if let Some(storage) = db.storage() {
                if let Ok(entries) = storage.prefix_scan(b"meta:rls:") {
                    for (_k, v) in entries {
                        if let Ok(policy) = serde_json::from_slice::<RlsPolicy>(&v) {
                            engine.register_policy(policy);
                        }
                    }
                }
            }
            Arc::new(engine)
        })
        .clone()
}

/// Obtain the zero-downtime `KeyRing` attached to `db`.
pub fn keyring_for_db(db: &Arc<DatabaseContext>) -> Arc<KeyRing> {
    let map = KEYRING_BY_DB.get_or_init(DashMap::new);
    let key = Arc::as_ptr(db) as usize;
    map.entry(key)
        .or_insert_with(|| {
            let pass = std::env::var("TAPISAURUS_MASTER_KEY")
                .unwrap_or_else(|_| "tapisaurus-default-keyring-v1-2026".to_string());
            Arc::new(KeyRing::from_passphrase(&pass))
        })
        .clone()
}

/// Extract `TenantContext` from HTTP headers (`X-Tenant-Id`) if present.
pub fn extract_tenant_context(headers: &HeaderMap, role: Role) -> Option<TenantContext> {
    let tenant_id = headers
        .get("x-tenant-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))?;
    let username = headers
        .get("x-user")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("api_user");
    Some(TenantContext::new(tenant_id, username, role))
}

/// Resolved tenant isolation scope for a read request against `collection`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TenantReadScope {
    AllowAll,
    FilterTenant { field: String, tenant_id: String },
    DenyAll,
}

/// Resolves server-side Row-Level Security read scope from `X-Tenant-Id`, active `RlsPolicy`, and caller role.
/// When an explicit `X-Tenant-Id` (non-`"all"`) header is supplied, strict tenant filtering is always
/// applied even if the caller holds `Role::Admin`.
pub fn resolve_tenant_read_scope(
    state: &Arc<AppState>,
    collection: &str,
    headers: &HeaderMap,
    caller_role: Role,
) -> TenantReadScope {
    let explicit_tenant = headers
        .get("x-tenant-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
    let policy = rls_for_db(&state.db).get_policy(collection);

    if let Some(tid) = explicit_tenant {
        let field = policy
            .map(|p| p.tenant_field)
            .unwrap_or_else(|| "department".to_string());
        return TenantReadScope::FilterTenant {
            field,
            tenant_id: tid.to_string(),
        };
    }

    if let Some(p) = policy {
        if p.enforce_on_read {
            if p.admin_bypass && caller_role == Role::Admin {
                return TenantReadScope::AllowAll;
            }
            return TenantReadScope::DenyAll;
        }
    }

    TenantReadScope::AllowAll
}

/// Evaluates whether a `Document` belongs to `tenant_id` under `field`.
pub fn doc_matches_tenant(
    doc: &tapisaurus_core::document::model::Document,
    field: &str,
    tenant_id: &str,
) -> bool {
    if let Some(val) = doc.get(field).and_then(|v| v.as_str()) {
        return val == tenant_id;
    }
    if field == "department" {
        return doc.get("tenant_id").and_then(|v| v.as_str()) == Some(tenant_id);
    }
    false
}

#[derive(Debug, Deserialize)]
pub struct UpsertRlsPolicyRequest {
    pub collection: String,
    pub tenant_field: Option<String>,
    pub enforce_on_read: Option<bool>,
    pub enforce_on_write: Option<bool>,
    pub admin_bypass: Option<bool>,
}

/// `POST /v1/admin/rls` — register or update a persistent Row-Level Security policy.
pub async fn register_rls_policy(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<UpsertRlsPolicyRequest>,
) -> impl IntoResponse {
    let policy = RlsPolicy {
        collection: payload.collection.clone(),
        tenant_field: payload
            .tenant_field
            .unwrap_or_else(|| "tenant_id".to_string()),
        enforce_on_read: payload.enforce_on_read.unwrap_or(true),
        enforce_on_write: payload.enforce_on_write.unwrap_or(true),
        admin_bypass: payload.admin_bypass.unwrap_or(false),
    };

    if let Some(storage) = state.db.storage() {
        if let Ok(bytes) = serde_json::to_vec(&policy) {
            let skey = format!("meta:rls:{}", policy.collection);
            if let Err(e) = storage.put(skey.as_bytes(), &bytes) {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiResponse::err(format!(
                        "Failed to persist RLS policy: {e}"
                    ))),
                );
            }
        }
    }

    rls_for_db(&state.db).register_policy(policy.clone());
    (
        StatusCode::CREATED,
        Json(ApiResponse::ok(serde_json::to_value(policy).unwrap())),
    )
}

/// `DELETE /v1/admin/rls/{collection}` — remove an RLS policy from a collection.
pub async fn delete_rls_policy(
    State(state): State<Arc<AppState>>,
    Path(collection): Path<String>,
) -> impl IntoResponse {
    if let Some(storage) = state.db.storage() {
        let skey = format!("meta:rls:{collection}");
        let _ = storage.delete(skey.as_bytes());
    }
    let removed = rls_for_db(&state.db).remove_policy(&collection);
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "collection": collection,
            "removed": removed
        }))),
    )
}

/// `GET /v1/admin/rls/{collection}` — inspect active RLS policy for `collection`.
pub async fn get_rls_policy(
    State(state): State<Arc<AppState>>,
    Path(collection): Path<String>,
) -> impl IntoResponse {
    match rls_for_db(&state.db).get_policy(&collection) {
        Some(p) => (
            StatusCode::OK,
            Json(ApiResponse::ok(serde_json::to_value(p).unwrap())),
        ),
        None => (
            StatusCode::NOT_FOUND,
            Json(ApiResponse::err(format!(
                "No RLS policy registered for '{collection}'"
            ))),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct RotateKeyRequest {
    /// Hex-encoded 32-byte key (64 hex chars) or omitted to auto-generate cryptographically random key.
    pub key_hex: Option<String>,
}

/// `GET /v1/admin/keys/status` — report active key version and total retained keys.
pub async fn key_ring_status(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let ring = keyring_for_db(&state.db);
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "active_key_id": ring.active_key_id(),
            "retained_keys": ring.key_count()
        }))),
    )
}

/// `POST /v1/admin/keys/rotate` — perform live zero-downtime AES-256-GCM key rotation.
pub async fn rotate_master_key(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<RotateKeyRequest>,
) -> impl IntoResponse {
    let key_bytes: [u8; 32] = if let Some(hex_str) = payload.key_hex {
        let s = hex_str.trim();
        let decoded: Option<Vec<u8>> = if s.len() == 64 {
            (0..32)
                .map(|i| u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).ok())
                .collect()
        } else {
            None
        };
        match decoded {
            Some(b) if b.len() == 32 => b.try_into().unwrap(),
            _ => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiResponse::err(
                        "key_hex must be exactly 64 hex characters (32 bytes)",
                    )),
                );
            }
        }
    } else {
        let mut raw = [0u8; 32];
        let u1 = uuid::Uuid::new_v4();
        let u2 = uuid::Uuid::new_v4();
        raw[..16].copy_from_slice(u1.as_bytes());
        raw[16..].copy_from_slice(u2.as_bytes());
        raw
    };

    let ring = keyring_for_db(&state.db);
    let new_key_id = ring.rotate_key(key_bytes);
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "rotated": true,
            "active_key_id": new_key_id,
            "retained_keys": ring.key_count()
        }))),
    )
}

#[derive(Debug, Deserialize)]
pub struct EncryptFieldRequest {
    pub plaintext: String,
}

#[derive(Debug, Deserialize)]
pub struct DecryptFieldRequest {
    pub payload: VersionedCiphertext,
}

/// `POST /v1/admin/keys/encrypt` — seal sensitive payload under the active KeyRing version.
pub async fn encrypt_with_keyring(
    State(state): State<Arc<AppState>>,
    Json(req): Json<EncryptFieldRequest>,
) -> impl IntoResponse {
    let ring = keyring_for_db(&state.db);
    match ring.encrypt(req.plaintext.as_bytes()) {
        Ok(ct) => (
            StatusCode::OK,
            Json(ApiResponse::ok(serde_json::to_value(ct).unwrap())),
        ),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiResponse::err(e))),
    }
}

/// `POST /v1/admin/keys/decrypt` — transparently unseal historical or current KeyRing ciphertext.
pub async fn decrypt_with_keyring(
    State(state): State<Arc<AppState>>,
    Json(req): Json<DecryptFieldRequest>,
) -> impl IntoResponse {
    let ring = keyring_for_db(&state.db);
    match ring.decrypt(&req.payload) {
        Ok(bytes) => (
            StatusCode::OK,
            Json(ApiResponse::ok(serde_json::json!({
                "key_id": req.payload.key_id,
                "active_key_id": ring.active_key_id(),
                "plaintext": String::from_utf8_lossy(&bytes)
            }))),
        ),
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::err(e))),
    }
}
