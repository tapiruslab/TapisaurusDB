//! Knowledge Graph REST API handlers supporting vertices, edges, BFS traversal, and shortest path.

use axum::{
    extract::{Extension, Json, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use serde::Deserialize;
use std::sync::Arc;

use crate::api::{ApiResponse, AppState};
use tapisaurus_core::document::model::Document;
use tapisaurus_graph::{Edge, Vertex};

#[derive(Debug, Deserialize)]
pub struct CreateVertexRequest {
    pub id: String,
    pub label: String,
    pub properties: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
pub struct CreateEdgeRequest {
    pub from: String,
    pub to: String,
    pub relation: String,
    pub weight: Option<f32>,
    pub properties: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
pub struct TraverseQuery {
    pub start: String,
    pub depth: Option<usize>,
    pub relation: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ShortestPathQuery {
    pub start: String,
    pub target: String,
}

pub async fn create_vertex(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<CreateVertexRequest>,
) -> impl IntoResponse {
    let doc = payload
        .properties
        .and_then(Document::from_json_value)
        .unwrap_or_default();

    let vertex = Vertex::with_properties(payload.id.clone(), payload.label.clone(), doc);

    if let Some(storage) = state.db.storage() {
        let key = format!("graph:v:{}", payload.id);
        match serde_json::to_vec(&vertex) {
            Ok(val) => {
                if let Err(e) = storage.put(key.as_bytes(), &val) {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(ApiResponse::err(format!(
                            "Failed to persist vertex to storage engine: {e}"
                        ))),
                    );
                }
            }
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiResponse::err(format!("Failed to serialize vertex: {e}"))),
                );
            }
        }
    }

    state.db.graph_store().write().add_vertex(vertex);

    (
        StatusCode::CREATED,
        Json(ApiResponse::ok(serde_json::json!({
            "id": payload.id,
            "label": payload.label,
            "status": "Created",
        }))),
    )
}

pub async fn get_vertex(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let store = state.db.graph_store();
    let graph = store.read();
    match graph.get_vertex(&id) {
        Some(v) => {
            let props = serde_json::to_value(&v.properties).unwrap_or(serde_json::Value::Null);
            (
                StatusCode::OK,
                Json(ApiResponse::ok(serde_json::json!({
                    "id": v.id,
                    "label": v.label,
                    "properties": props,
                }))),
            )
        }
        None => (
            StatusCode::NOT_FOUND,
            Json(ApiResponse::err(format!("Vertex '{id}' not found"))),
        ),
    }
}

pub async fn create_edge(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<CreateEdgeRequest>,
) -> impl IntoResponse {
    let doc = payload
        .properties
        .and_then(Document::from_json_value)
        .unwrap_or_default();

    let mut edge = Edge::with_weight(
        payload.from.clone(),
        payload.to.clone(),
        payload.relation.clone(),
        payload.weight.unwrap_or(1.0),
    );
    edge.properties = doc;

    if let Some(storage) = state.db.storage() {
        let key = format!(
            "graph:e:{}:{}:{}",
            payload.from, payload.to, payload.relation
        );
        match serde_json::to_vec(&edge) {
            Ok(val) => {
                if let Err(e) = storage.put(key.as_bytes(), &val) {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(ApiResponse::err(format!(
                            "Failed to persist edge to storage engine: {e}"
                        ))),
                    );
                }
            }
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiResponse::err(format!("Failed to serialize edge: {e}"))),
                );
            }
        }
    }

    state.db.graph_store().write().add_edge(edge);

    (
        StatusCode::CREATED,
        Json(ApiResponse::ok(serde_json::json!({
            "from": payload.from,
            "to": payload.to,
            "relation": payload.relation,
            "status": "Created",
        }))),
    )
}

pub async fn traverse_graph(
    State(state): State<Arc<AppState>>,
    Query(query): Query<TraverseQuery>,
) -> impl IntoResponse {
    let depth = query.depth.unwrap_or(3);
    let store = state.db.graph_store();
    let graph = store.read();
    if graph.get_vertex(&query.start).is_none() {
        return (
            StatusCode::NOT_FOUND,
            Json(ApiResponse::err(format!(
                "Starting vertex '{}' not found in graph",
                query.start
            ))),
        );
    }
    let paths = graph.traverse_bfs(&query.start, depth, query.relation.as_deref());

    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "start": query.start,
            "depth": depth,
            "visited_count": paths.len(),
            "paths": paths,
        }))),
    )
}

pub async fn shortest_path(
    State(state): State<Arc<AppState>>,
    Query(query): Query<ShortestPathQuery>,
) -> impl IntoResponse {
    let store = state.db.graph_store();
    let graph = store.read();
    match graph.shortest_path(&query.start, &query.target) {
        Some(path) => (
            StatusCode::OK,
            Json(ApiResponse::ok(serde_json::json!({
                "start": query.start,
                "target": query.target,
                "hop_count": path.len().saturating_sub(1),
                "path": path,
            }))),
        ),
        None => (
            StatusCode::NOT_FOUND,
            Json(ApiResponse::err("No path found between vertices")),
        ),
    }
}

pub async fn graph_stats(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let store = state.db.graph_store();
    let graph = store.read();
    Json(ApiResponse::ok(serde_json::json!({
        "vertices": graph.vertex_count(),
        "edges": graph.edge_count(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct GraphRagRequest {
    pub index_name: String,
    pub query_vector: Vec<f32>,
    pub top_seeds: Option<usize>,
    pub max_hops: Option<usize>,
    pub relation: Option<String>,
    pub alpha: Option<f32>,
    pub collection: Option<String>,
    pub tenant_field: Option<String>,
}

fn is_graph_vertex_allowed(v: &Vertex, field: &str, tenant_id: &str) -> bool {
    let v_tenant = v
        .properties
        .get(field)
        .or_else(|| v.properties.get("department"))
        .or_else(|| v.properties.get("tenant_id"))
        .and_then(|val| val.as_str());
    if v.id.starts_with("doc:") {
        v_tenant == Some(tenant_id)
    } else {
        v_tenant == Some(tenant_id) || v_tenant == Some("shared")
    }
}

/// POST /v1/graph/rag — Single-pass Vector-Seeded CSR GraphRAG retrieval.
/// Combines HNSW nearest-neighbor seed search with binary CSR k-hop BFS traversal
/// and hybrid similarity + topology scoring in one zero-network roundtrip.
pub async fn graph_rag_query(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    caller: Option<Extension<super::AuthenticatedUser>>,
    Json(payload): Json<GraphRagRequest>,
) -> impl IntoResponse {
    let top_seeds = payload.top_seeds.unwrap_or(3).max(1);
    let max_hops = payload.max_hops.unwrap_or(2);
    let alpha = payload.alpha.unwrap_or(0.65).clamp(0.0, 1.0);

    let caller_role = caller
        .map(|c| c.0.role)
        .unwrap_or(tapisaurus_security::Role::ReadOnly);
    let scope = if let Some(ref col) = payload.collection {
        super::admin_security::resolve_tenant_read_scope(&state, col, &headers, caller_role)
    } else {
        let explicit_tenant = headers
            .get("x-tenant-id")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
        match explicit_tenant {
            Some(tid) => super::admin_security::TenantReadScope::FilterTenant {
                field: payload
                    .tenant_field
                    .clone()
                    .unwrap_or_else(|| "department".to_string()),
                tenant_id: tid.to_string(),
            },
            None => super::admin_security::TenantReadScope::AllowAll,
        }
    };

    if matches!(scope, super::admin_security::TenantReadScope::DenyAll) {
        return (
            StatusCode::OK,
            Json(ApiResponse::ok(serde_json::json!({
                "index_name": payload.index_name,
                "csr_nodes": 0,
                "csr_edges": 0,
                "seed_count": 0,
                "rls_enforced": true,
                "tenant_scope": serde_json::Value::Null,
                "nodes": Vec::<serde_json::Value>::new(),
                "prompt_context": "### RLS Access Denied\n",
            }))),
        );
    }

    let oversample = match scope {
        super::admin_security::TenantReadScope::FilterTenant { .. } => (top_seeds * 32).max(128),
        _ => top_seeds,
    };

    let raw_seeds = match state.db.vector_indexes().get(&payload.index_name) {
        Some(idx_lock) => idx_lock.read().search(&payload.query_vector, oversample),
        None => {
            return (
                StatusCode::NOT_FOUND,
                Json(ApiResponse::err(format!(
                    "Vector index '{}' not found",
                    payload.index_name
                ))),
            );
        }
    };

    let store = state.db.graph_store();
    let graph = store.read();
    let csr = tapisaurus_graph::CsrGraph::from_graph_store(&graph);

    let seeds: Vec<_> = match scope {
        super::admin_security::TenantReadScope::FilterTenant {
            ref field,
            ref tenant_id,
        } => raw_seeds
            .into_iter()
            .filter(|s| {
                graph
                    .get_vertex(&s.id)
                    .is_some_and(|v| is_graph_vertex_allowed(v, field, tenant_id))
            })
            .take(top_seeds)
            .collect(),
        _ => raw_seeds,
    };

    let mut best_scores: std::collections::HashMap<String, (f32, usize, f32)> =
        std::collections::HashMap::new();

    for seed in &seeds {
        let seed_sim = (1.0 - seed.distance).clamp(0.0, 1.0);
        let hops = csr.k_hop_bfs_fast(&seed.id, max_hops, payload.relation.as_deref());
        for (vid, depth) in hops {
            if let super::admin_security::TenantReadScope::FilterTenant {
                ref field,
                ref tenant_id,
            } = scope
            {
                let allowed = graph
                    .get_vertex(&vid)
                    .is_some_and(|v| is_graph_vertex_allowed(v, field, tenant_id));
                if !allowed {
                    continue;
                }
            }
            let topo_score = 1.0 / (1.0 + depth as f32);
            let hybrid = alpha * seed_sim + (1.0 - alpha) * topo_score;
            best_scores
                .entry(vid)
                .and_modify(|e| {
                    if hybrid > e.2 {
                        *e = (seed_sim, depth, hybrid);
                    }
                })
                .or_insert((seed_sim, depth, hybrid));
        }
    }

    let mut ranked: Vec<(String, f32, usize, f32)> = best_scores
        .into_iter()
        .map(|(id, (sim, depth, hybrid))| (id, sim, depth, hybrid))
        .collect();
    ranked.sort_by(|a, b| b.3.partial_cmp(&a.3).unwrap_or(std::cmp::Ordering::Equal));

    let mut markdown = String::from("### Verified Knowledge GraphRAG Context\n");
    let mut nodes_json = Vec::with_capacity(ranked.len());
    for (id, seed_sim, hop_distance, hybrid_score) in &ranked {
        if let Some(v) = graph.get_vertex(id) {
            let props = serde_json::to_value(&v.properties).unwrap_or(serde_json::Value::Null);
            markdown.push_str(&format!(
                "- **{}** (`{}`) [hop={}, score={:.3}] — {}\n",
                v.label, v.id, hop_distance, hybrid_score, props
            ));
            nodes_json.push(serde_json::json!({
                "id": v.id,
                "label": v.label,
                "properties": props,
                "seed_similarity": seed_sim,
                "hop_distance": hop_distance,
                "hybrid_score": hybrid_score,
            }));
        }
    }

    let (rls_enforced, tenant_scope) = match scope {
        super::admin_security::TenantReadScope::FilterTenant { tenant_id, .. } => {
            (true, Some(tenant_id))
        }
        super::admin_security::TenantReadScope::DenyAll => (true, None),
        super::admin_security::TenantReadScope::AllowAll => (false, None),
    };

    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "index_name": payload.index_name,
            "csr_nodes": csr.node_count(),
            "csr_edges": csr.edge_count(),
            "seed_count": seeds.len(),
            "rls_enforced": rls_enforced,
            "tenant_scope": tenant_scope,
            "nodes": nodes_json,
            "prompt_context": markdown,
        }))),
    )
}

#[derive(Debug, Deserialize)]
pub struct GraphAnalyticsRequest {
    /// One of: `pagerank`, `ppr`, `louvain`, `shortest_path`, `dijkstra`, `components`, `triangles`, `k_core`
    pub algorithm: String,
    pub start: Option<String>,
    pub target: Option<String>,
    pub seeds: Option<Vec<String>>,
    pub damping: Option<f32>,
    pub iterations: Option<usize>,
    pub invert_weight: Option<bool>,
}

/// `POST /v1/graph/analytics` — execute high-speed zero-JSON CSR graph algorithms.
pub async fn graph_analytics(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<GraphAnalyticsRequest>,
) -> impl IntoResponse {
    let start_t = std::time::Instant::now();
    let csr = {
        let store = state.db.graph_store();
        let g = store.read();
        tapisaurus_graph::CsrGraph::from_graph_store(&g)
    };

    let result = match payload.algorithm.to_ascii_lowercase().as_str() {
        "pagerank" => {
            let ranks = csr.pagerank_fast(
                payload.damping.unwrap_or(0.85),
                payload.iterations.unwrap_or(20),
            );
            serde_json::json!({ "algorithm": "pagerank", "scores": ranks })
        }
        "ppr" | "personalized_pagerank" => {
            let seeds = payload.seeds.unwrap_or_default();
            let refs: Vec<&str> = seeds.iter().map(|s| s.as_str()).collect();
            let ranks = csr.personalized_pagerank(
                &refs,
                payload.damping.unwrap_or(0.85),
                payload.iterations.unwrap_or(20),
            );
            serde_json::json!({ "algorithm": "personalized_pagerank", "scores": ranks })
        }
        "louvain" => {
            let comms = csr.louvain_communities(payload.iterations.unwrap_or(10));
            serde_json::json!({ "algorithm": "louvain", "communities": comms })
        }
        "shortest_path" | "bidirectional_bfs" => {
            let (Some(s), Some(t)) = (payload.start.as_deref(), payload.target.as_deref()) else {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiResponse::err(
                        "'shortest_path' requires 'start' and 'target'",
                    )),
                );
            };
            let path = csr.shortest_path_bidirectional(s, t);
            serde_json::json!({ "algorithm": "shortest_path_bidirectional", "path": path })
        }
        "dijkstra" | "sssp" => {
            let (Some(s), Some(t)) = (payload.start.as_deref(), payload.target.as_deref()) else {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ApiResponse::err("'dijkstra' requires 'start' and 'target'")),
                );
            };
            let res = csr.dijkstra_sssp(s, t, payload.invert_weight.unwrap_or(false));
            serde_json::json!({ "algorithm": "dijkstra_sssp", "result": res })
        }
        "components" | "connected_components" => {
            let comps = csr.connected_components();
            serde_json::json!({
                "algorithm": "connected_components",
                "component_count": comps.len(),
                "components": comps
            })
        }
        "triangles" | "triangle_count" => {
            let count = csr.triangle_count();
            serde_json::json!({ "algorithm": "triangle_count", "triangles": count })
        }
        "k_core" => {
            let cores = csr.k_core_numbers();
            serde_json::json!({ "algorithm": "k_core", "core_numbers": cores })
        }
        other => {
            return (
                StatusCode::BAD_REQUEST,
                Json(ApiResponse::err(format!(
                    "Unsupported graph algorithm '{other}'. Use pagerank, ppr, louvain, shortest_path, dijkstra, components, triangles, or k_core"
                ))),
            );
        }
    };

    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "csr_nodes": csr.node_count(),
            "csr_edges": csr.edge_count(),
            "elapsed_ms": start_t.elapsed().as_secs_f64() * 1000.0,
            "output": result
        }))),
    )
}
