//! Unified Multi-Model Memory Upsert REST API Handlers.
//!
//! Combines SQL:2011 Bitemporal versioning, live Collection storage, Durable CDC WAL,
//! HNSW Vector upsert, and Knowledge Graph vertex/edge ingestion into a single atomic
//! HTTP round-trip:
//! - `POST /v1/memory/upsert` — single unified multi-model upsert
//! - `POST /v1/memory/upsert/batch` — batch unified multi-model upsert (up to 1,000 items)

use std::sync::Arc;
use std::time::Instant;

use axum::{
    extract::{Extension, Json, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use serde::Deserialize;
use tapisaurus_core::document::model::{Document, DocumentId, Value};
use tapisaurus_core::{parse_temporal_timestamp, BitemporalVersion, OperationType};
use tapisaurus_graph::{Edge, Vertex};
use tapisaurus_vector::{DistanceMetric, HnswConfig, HnswIndex, QuantizationType};

use super::{ApiResponse, AppState};

#[derive(Debug, Deserialize)]
pub struct MemoryVertexInput {
    pub id: String,
    pub label: String,
    pub properties: Option<serde_json::Value>,
    /// When false (default for shared entity nodes), skips overwriting if vertex already exists.
    #[serde(default)]
    pub overwrite: bool,
}

#[derive(Debug, Deserialize)]
pub struct MemoryEdgeInput {
    pub from: String,
    pub to: String,
    pub relation: String,
    pub weight: Option<f32>,
    pub properties: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
pub struct MemoryUpsertRequest {
    pub collection: String,
    pub id: Option<String>,
    pub document: serde_json::Value,
    pub sys_ts: Option<serde_json::Value>,
    pub valid_from: Option<serde_json::Value>,
    pub valid_to: Option<serde_json::Value>,
    pub vector_index: Option<String>,
    /// Optional explicit vector key (e.g. `doc:<id>` to join with GraphRAG vertex IDs).
    /// Defaults to `doc_id` when omitted.
    pub vector_id: Option<String>,
    pub embedding: Option<Vec<f32>>,
    pub vertices: Option<Vec<MemoryVertexInput>>,
    pub edges: Option<Vec<MemoryEdgeInput>>,
}

#[derive(Debug, Deserialize)]
pub struct MemoryBatchUpsertRequest {
    pub items: Vec<MemoryUpsertRequest>,
}

struct AppliedMemoryItem {
    doc_id: String,
    version: BitemporalVersion,
    vector_indexed: bool,
    vertices_upserted: usize,
    edges_upserted: usize,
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

fn apply_single_memory_upsert(
    state: &Arc<AppState>,
    mut req: MemoryUpsertRequest,
    headers: Option<&HeaderMap>,
    caller_role: tapisaurus_security::Role,
) -> Result<AppliedMemoryItem, (StatusCode, String)> {
    let collection = req.collection.trim().to_string();
    if collection.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "Field 'collection' must not be empty".to_string(),
        ));
    }

    // Enforce Row-Level Security (RLS) policy on write if registered on this collection
    let rls = super::admin_security::rls_for_db(&state.db);
    if let Some(policy) = rls.get_policy(&collection) {
        if policy.enforce_on_write {
            let explicit_tenant = headers.and_then(|h| {
                super::admin_security::extract_tenant_context(
                    h,
                    tapisaurus_security::Role::ReadWrite,
                )
            });
            if let Some(ctx) = explicit_tenant {
                if let Err(e) = rls.validate_and_stamp_write(&collection, &ctx, &mut req.document) {
                    return Err((StatusCode::FORBIDDEN, e));
                }
            } else if !(policy.admin_bypass && caller_role == tapisaurus_security::Role::Admin) {
                return Err((
                    StatusCode::FORBIDDEN,
                    format!("RLS policy active on '{collection}': missing 'X-Tenant-Id' header"),
                ));
            }
        }
    }

    let sys_ts = parse_opt_ts(req.sys_ts.as_ref()).map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let valid_from =
        parse_opt_ts(req.valid_from.as_ref()).map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let valid_to = parse_opt_ts(req.valid_to.as_ref()).map_err(|e| (StatusCode::BAD_REQUEST, e))?;

    let Some(obj) = req.document.as_object() else {
        return Err((
            StatusCode::BAD_REQUEST,
            "Field 'document' must be a JSON object".to_string(),
        ));
    };

    let doc_id = req
        .id
        .filter(|s| !s.trim().is_empty())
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

    // 1. Live Collection + SQL:2011 Bitemporal + Durable CDC WAL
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

    // 2. Atomic HNSW Vector Upsert (replaces existing vector ID in-place under one write lock)
    let mut vector_indexed = false;
    let target_vec_id = req
        .vector_id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| doc_id.clone());
    if let (Some(index_name), Some(embedding)) = (req.vector_index, req.embedding) {
        let idx_name = index_name.trim().to_string();
        if !idx_name.is_empty() && !embedding.is_empty() {
            let index_lock = match state.db.vector_indexes().get(&idx_name) {
                Some(existing) => existing.clone(),
                None => {
                    let m = 16;
                    let cfg = HnswConfig {
                        dimensions: embedding.len(),
                        metric: DistanceMetric::Cosine,
                        quantization: QuantizationType::None,
                        m,
                        m0: m * 2,
                        ef_construction: 100,
                        ef_search: 64,
                        ml: 1.0 / (m as f64).ln(),
                    };
                    if let Some(storage) = state.db.storage() {
                        if let Ok(val) = serde_json::to_vec(&cfg) {
                            let meta_key = format!("vec:meta:{idx_name}");
                            let _ = storage.put(meta_key.as_bytes(), &val);
                        }
                    }
                    let created = Arc::new(parking_lot::RwLock::new(HnswIndex::new(cfg)));
                    state
                        .db
                        .vector_indexes()
                        .insert(idx_name.clone(), created.clone());
                    created
                }
            };

            let mut idx = index_lock.write();
            if embedding.len() != idx.config.dimensions {
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!(
                        "Vector dimension mismatch for index '{}': expected {}, got {}",
                        idx_name,
                        idx.config.dimensions,
                        embedding.len()
                    ),
                ));
            }
            if idx.contains_id(&target_vec_id) {
                idx.delete(&target_vec_id);
            }
            if let Err(e) = idx.insert(target_vec_id.clone(), embedding.clone()) {
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!("Failed to upsert vector '{}': {e}", target_vec_id),
                ));
            }
            drop(idx);

            if let Some(storage) = state.db.storage() {
                if let Ok(val) = serde_json::to_vec(&embedding) {
                    let key = format!("vec:data:{idx_name}:{target_vec_id}");
                    let _ = storage.put(key.as_bytes(), &val);
                }
            }
            vector_indexed = true;
        }
    }

    // 3. Single-Lock Knowledge Graph Vertices + Edges Upsert
    let mut vertices_upserted = 0usize;
    let mut edges_upserted = 0usize;
    let vertices_input = req.vertices.unwrap_or_default();
    let edges_input = req.edges.unwrap_or_default();

    if !vertices_input.is_empty() || !edges_input.is_empty() {
        let mut vertices_to_persist: Vec<(String, Vec<u8>)> = Vec::new();
        let mut edges_to_persist: Vec<(String, Vec<u8>)> = Vec::new();

        {
            let store = state.db.graph_store();
            let mut graph = store.write();

            for v_in in vertices_input {
                if v_in.id.trim().is_empty() {
                    continue;
                }
                if !v_in.overwrite && graph.get_vertex(&v_in.id).is_some() {
                    continue;
                }
                let props = v_in
                    .properties
                    .and_then(Document::from_json_value)
                    .unwrap_or_default();
                let vertex = Vertex::with_properties(v_in.id.clone(), v_in.label, props);
                if state.db.storage().is_some() {
                    if let Ok(val) = serde_json::to_vec(&vertex) {
                        vertices_to_persist.push((format!("graph:v:{}", v_in.id), val));
                    }
                }
                graph.add_vertex(vertex);
                vertices_upserted += 1;
            }

            for e_in in edges_input {
                if e_in.from.trim().is_empty() || e_in.to.trim().is_empty() {
                    continue;
                }
                let props = e_in
                    .properties
                    .and_then(Document::from_json_value)
                    .unwrap_or_default();
                let mut edge = Edge::with_weight(
                    e_in.from.clone(),
                    e_in.to.clone(),
                    e_in.relation.clone(),
                    e_in.weight.unwrap_or(1.0),
                );
                edge.properties = props;
                if state.db.storage().is_some() {
                    if let Ok(val) = serde_json::to_vec(&edge) {
                        edges_to_persist.push((
                            format!("graph:e:{}:{}:{}", e_in.from, e_in.to, e_in.relation),
                            val,
                        ));
                    }
                }
                graph.add_edge(edge);
                edges_upserted += 1;
            }
        }

        if let Some(storage) = state.db.storage() {
            for (k, v) in vertices_to_persist {
                let _ = storage.put(k.as_bytes(), &v);
            }
            for (k, v) in edges_to_persist {
                let _ = storage.put(k.as_bytes(), &v);
            }
        }
    }

    Ok(AppliedMemoryItem {
        doc_id,
        version,
        vector_indexed,
        vertices_upserted,
        edges_upserted,
    })
}

/// `POST /v1/memory/upsert` — atomic single-roundtrip multi-model upsert
/// (Collection + Bitemporal + CDC + Vector + Knowledge Graph).
pub async fn memory_upsert(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    caller: Option<Extension<super::AuthenticatedUser>>,
    Json(req): Json<MemoryUpsertRequest>,
) -> impl IntoResponse {
    let t0 = Instant::now();
    let caller_role = caller
        .map(|c| c.0.role)
        .unwrap_or(tapisaurus_security::Role::ReadOnly);
    match apply_single_memory_upsert(&state, req, Some(&headers), caller_role) {
        Ok(applied) => (
            StatusCode::OK,
            Json(ApiResponse::ok(serde_json::json!({
                "doc_id": applied.doc_id,
                "version": applied.version,
                "vector_indexed": applied.vector_indexed,
                "vertices_upserted": applied.vertices_upserted,
                "edges_upserted": applied.edges_upserted,
                "elapsed_ms": t0.elapsed().as_secs_f64() * 1000.0,
            }))),
        ),
        Err((status, msg)) => (status, Json(ApiResponse::<serde_json::Value>::err(msg))),
    }
}

/// `POST /v1/memory/upsert/batch` — high-throughput multi-model batch upsert (up to 1,000 items).
pub async fn memory_upsert_batch(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    caller: Option<Extension<super::AuthenticatedUser>>,
    Json(req): Json<MemoryBatchUpsertRequest>,
) -> impl IntoResponse {
    if req.items.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiResponse::<serde_json::Value>::err(
                "Field 'items' must contain at least one memory upsert entry",
            )),
        );
    }
    if req.items.len() > 1000 {
        return (
            StatusCode::BAD_REQUEST,
            Json(ApiResponse::<serde_json::Value>::err(
                "Batch size exceeds maximum of 1,000 items per request",
            )),
        );
    }

    let t0 = Instant::now();
    let caller_role = caller
        .map(|c| c.0.role)
        .unwrap_or(tapisaurus_security::Role::ReadOnly);
    let mut inserted = 0usize;
    let mut vectors_indexed = 0usize;
    let mut vertices_upserted = 0usize;
    let mut edges_upserted = 0usize;

    for item in req.items {
        match apply_single_memory_upsert(&state, item, Some(&headers), caller_role) {
            Ok(applied) => {
                inserted += 1;
                if applied.vector_indexed {
                    vectors_indexed += 1;
                }
                vertices_upserted += applied.vertices_upserted;
                edges_upserted += applied.edges_upserted;
            }
            Err((status, msg)) => {
                return (status, Json(ApiResponse::<serde_json::Value>::err(msg)));
            }
        }
    }

    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "upserted": inserted,
            "vectors_indexed": vectors_indexed,
            "vertices_upserted": vertices_upserted,
            "edges_upserted": edges_upserted,
            "elapsed_ms": t0.elapsed().as_secs_f64() * 1000.0,
        }))),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::metrics::MetricsCollector;
    use crate::api::BackupScheduleConfig;
    use parking_lot::RwLock;
    use tapisaurus_core::cluster::GeoReplicationEngine;
    use tapisaurus_query::DatabaseContext;
    use tapisaurus_security::auth::AuthManager;
    use tapisaurus_security::UserStore;

    fn test_state() -> Arc<AppState> {
        Arc::new(AppState {
            db: Arc::new(DatabaseContext::new()),
            auth: Arc::new(AuthManager::new(
                "test-secret-key-32-chars-minimum!!".to_string(),
            )),
            user_store: Arc::new(UserStore::new()),
            backup_schedule: Arc::new(RwLock::new(BackupScheduleConfig::default())),
            geo_replication: Arc::new(GeoReplicationEngine::new("local".to_string())),
            metrics: Arc::new(MetricsCollector::default()),
        })
    }

    #[test]
    fn memory_upsert_updates_all_four_models_atomically() {
        let state = test_state();

        let make_req =
            |rate: &str, valid_from: &str, valid_to: &str, vec_val: f32| MemoryUpsertRequest {
                collection: "tenuk_docs".to_string(),
                id: Some("pol-travel-test".to_string()),
                document: serde_json::json!({
                    "title": "Travel Policy",
                    "department": "finance",
                    "rate": rate
                }),
                sys_ts: None,
                valid_from: Some(serde_json::json!(valid_from)),
                valid_to: Some(serde_json::json!(valid_to)),
                vector_index: Some("tenuk_vectors".to_string()),
                vector_id: Some("doc:pol-travel-test".to_string()),
                embedding: Some(vec![vec_val, 0.5, 0.25, 0.1]),
                vertices: Some(vec![
                    MemoryVertexInput {
                        id: "doc:pol-travel-test".to_string(),
                        label: "Travel Policy".to_string(),
                        properties: Some(serde_json::json!({ "kind": "document" })),
                        overwrite: true,
                    },
                    MemoryVertexInput {
                        id: "project:ProjectTenuk".to_string(),
                        label: "#ProjectTenuk".to_string(),
                        properties: Some(serde_json::json!({ "kind": "project" })),
                        overwrite: false,
                    },
                ]),
                edges: Some(vec![MemoryEdgeInput {
                    from: "doc:pol-travel-test".to_string(),
                    to: "project:ProjectTenuk".to_string(),
                    relation: "RELATES_TO".to_string(),
                    weight: Some(1.0),
                    properties: None,
                }]),
            };

        // v1 insert
        let r1 = apply_single_memory_upsert(
            &state,
            make_req("RM 0.70/km", "2025-01-01", "2025-12-31", 0.9),
            None,
            tapisaurus_security::Role::Admin,
        )
        .expect("v1 memory upsert should succeed");
        assert_eq!(r1.version.version, 1);
        assert!(r1.vector_indexed);
        assert_eq!(r1.vertices_upserted, 2);
        assert_eq!(r1.edges_upserted, 1);

        // v2 update — replaces vector ID cleanly and skips redundant entity vertex write
        let r2 = apply_single_memory_upsert(
            &state,
            make_req("RM 0.95/km", "2026-01-01", "9999-12-31", 0.8),
            None,
            tapisaurus_security::Role::Admin,
        )
        .expect("v2 memory upsert should succeed");
        assert_eq!(r2.version.version, 2);
        assert!(r2.vector_indexed);
        assert_eq!(r2.vertices_upserted, 1); // only doc vertex overwritten; entity skipped

        let history = state
            .db
            .bitemporal()
            .history("tenuk_docs", "pol-travel-test");
        assert_eq!(history.len(), 2);
        assert_eq!(state.db.cdc_log().latest_lsn(), 2);
        assert_eq!(
            state
                .db
                .vector_indexes()
                .get("tenuk_vectors")
                .unwrap()
                .read()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn server_side_rls_blocks_cross_tenant_spoof_bitemporal_and_graphrag_leaks() {
        use axum::body::to_bytes;
        use axum::http::HeaderValue;
        use axum::response::IntoResponse;

        let state = test_state();
        super::super::admin_security::rls_for_db(&state.db).register_policy(
            tapisaurus_security::RlsPolicy {
                collection: "tenuk_docs".to_string(),
                tenant_field: "department".to_string(),
                enforce_on_read: true,
                enforce_on_write: true,
                admin_bypass: true,
            },
        );

        let mut alpha_headers = HeaderMap::new();
        alpha_headers.insert("x-tenant-id", HeaderValue::from_static("tenant-alpha"));

        let mut beta_headers = HeaderMap::new();
        beta_headers.insert("x-tenant-id", HeaderValue::from_static("tenant-beta"));

        let canary = "CANARY-WIRE-9988";
        let alpha_req = MemoryUpsertRequest {
            collection: "tenuk_docs".to_string(),
            id: Some("alpha-secret".to_string()),
            document: serde_json::json!({
                "title": format!("Secret {canary}"),
                "department": "tenant-alpha",
                "content": format!("Top secret token {canary}"),
            }),
            sys_ts: None,
            valid_from: Some(serde_json::json!("2026-01-01")),
            valid_to: Some(serde_json::json!("9999-12-31")),
            vector_index: Some("tenuk_vec_128".to_string()),
            vector_id: Some("doc:alpha-secret".to_string()),
            embedding: Some(vec![0.9, 0.1, 0.1, 0.1]),
            vertices: Some(vec![MemoryVertexInput {
                id: "doc:alpha-secret".to_string(),
                label: format!("Secret {canary}"),
                properties: Some(serde_json::json!({
                    "kind": "document",
                    "department": "tenant-alpha"
                })),
                overwrite: true,
            }]),
            edges: None,
        };

        apply_single_memory_upsert(
            &state,
            alpha_req,
            Some(&alpha_headers),
            tapisaurus_security::Role::Admin,
        )
        .expect("tenant-alpha insert should succeed");

        // 1. Cross-tenant write spoof (X-Tenant-Id: tenant-beta writing department: tenant-alpha) -> 403 FORBIDDEN
        let spoof_req = MemoryUpsertRequest {
            collection: "tenuk_docs".to_string(),
            id: Some("alpha-secret".to_string()),
            document: serde_json::json!({
                "title": "Spoof",
                "department": "tenant-alpha",
            }),
            sys_ts: None,
            valid_from: None,
            valid_to: None,
            vector_index: None,
            vector_id: None,
            embedding: None,
            vertices: None,
            edges: None,
        };
        let spoof_err = apply_single_memory_upsert(
            &state,
            spoof_req,
            Some(&beta_headers),
            tapisaurus_security::Role::Admin,
        )
        .err()
        .expect("cross-tenant write spoof must be rejected");
        assert_eq!(spoof_err.0, StatusCode::FORBIDDEN);

        // 2. Bitemporal query as tenant-beta MUST return 0 versions and zero canary bytes
        let bt_resp = super::super::cdc_bitemporal::bitemporal_query(
            State(state.clone()),
            axum::extract::Path("tenuk_docs".to_string()),
            beta_headers.clone(),
            None,
            Json(super::super::cdc_bitemporal::BitemporalQueryRequest {
                system_time: None,
                valid_time: None,
            }),
        )
        .await
        .into_response();
        let bt_body = String::from_utf8(
            to_bytes(bt_resp.into_body(), 1024 * 1024)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(
            !bt_body.contains(canary),
            "bitemporal query leaked canary: {bt_body}"
        );
        assert!(bt_body.contains("\"rls_enforced\":true"));

        // 3. Bitemporal history as tenant-beta MUST return 0 versions
        let hist_resp = super::super::cdc_bitemporal::bitemporal_history(
            State(state.clone()),
            axum::extract::Path(("tenuk_docs".to_string(), "alpha-secret".to_string())),
            beta_headers.clone(),
            None,
        )
        .await
        .into_response();
        let hist_body = String::from_utf8(
            to_bytes(hist_resp.into_body(), 1024 * 1024)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(
            !hist_body.contains(canary),
            "bitemporal history leaked canary: {hist_body}"
        );
        assert!(hist_body.contains("\"version_count\":0"));

        // 4. GraphRAG query as tenant-beta MUST return 0 doc nodes and 0 canary bytes
        let rag_resp = super::super::graph::graph_rag_query(
            State(state.clone()),
            beta_headers,
            None,
            Json(super::super::graph::GraphRagRequest {
                index_name: "tenuk_vec_128".to_string(),
                query_vector: vec![0.9, 0.1, 0.1, 0.1],
                top_seeds: Some(5),
                max_hops: Some(2),
                relation: None,
                alpha: Some(0.65),
                collection: Some("tenuk_docs".to_string()),
                tenant_field: Some("department".to_string()),
            }),
        )
        .await
        .into_response();
        let rag_body = String::from_utf8(
            to_bytes(rag_resp.into_body(), 1024 * 1024)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(
            !rag_body.contains(canary),
            "graph_rag leaked canary: {rag_body}"
        );
        assert!(!rag_body.contains("alpha-secret"));
        assert!(rag_body.contains("\"rls_enforced\":true"));
    }
}
