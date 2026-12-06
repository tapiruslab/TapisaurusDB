//! Native Time-Series (Gorilla/ALP) & Spatial (R-Tree + Morton GeoHash + Hybrid Vector) REST APIs.

use std::sync::Arc;
use std::time::Instant;

use axum::{
    extract::{Json, Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use serde::Deserialize;

use crate::api::{ApiResponse, AppState};

// ── Time-Series REST Handlers ────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct TimeSeriesIngestRequest {
    pub timestamps_ms: Vec<i64>,
    pub values: Vec<f64>,
}

#[derive(Debug, Deserialize)]
pub struct TimeSeriesQueryRequest {
    pub start_ms: i64,
    pub end_ms: i64,
    pub bucket_ms: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct TimeSeriesRetentionRequest {
    pub cutoff_ts_ms: i64,
}

/// `POST /v1/timeseries/{metric}/ingest` — bulk ingest into Gorilla/ALP compressed chunks.
pub async fn timeseries_ingest(
    State(state): State<Arc<AppState>>,
    Path(metric): Path<String>,
    Json(payload): Json<TimeSeriesIngestRequest>,
) -> impl IntoResponse {
    let start = Instant::now();
    let ts_arc = state.db.get_or_create_timeseries(&metric);
    let result = {
        let mut ts = ts_arc.write();
        ts.ingest_batch(&payload.timestamps_ms, &payload.values)
            .map(|ingested| {
                (
                    ingested,
                    ts.total_points(),
                    ts.chunk_count(),
                    ts.memory_bytes(),
                )
            })
    };
    match result {
        Ok((ingested, total_points, chunk_count, compressed_bytes)) => {
            if let Err(e) = state.db.persist_timeseries(&metric) {
                return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiResponse::err(e)));
            }
            (
                StatusCode::CREATED,
                Json(ApiResponse::ok(serde_json::json!({
                    "metric": metric,
                    "points_ingested": ingested,
                    "total_points": total_points,
                    "chunk_count": chunk_count,
                    "compressed_bytes": compressed_bytes,
                    "elapsed_ms": start.elapsed().as_secs_f64() * 1000.0
                }))),
            )
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::err(e))),
    }
}

/// `POST /v1/timeseries/{metric}/query` — range scan or `time_bucket` rollup.
pub async fn timeseries_query(
    State(state): State<Arc<AppState>>,
    Path(metric): Path<String>,
    Json(payload): Json<TimeSeriesQueryRequest>,
) -> impl IntoResponse {
    let start = Instant::now();
    let Some(ts_arc) = state.db.timeseries_tables().get(&metric).map(|e| e.clone()) else {
        return (
            StatusCode::NOT_FOUND,
            Json(ApiResponse::err(format!(
                "TimeSeries metric '{metric}' not found"
            ))),
        );
    };
    let ts = ts_arc.read();
    if let Some(bucket_ms) = payload.bucket_ms {
        match ts.time_bucket(payload.start_ms, payload.end_ms, bucket_ms) {
            Ok((buckets, pruned)) => (
                StatusCode::OK,
                Json(ApiResponse::ok(serde_json::json!({
                    "metric": metric,
                    "bucket_ms": bucket_ms,
                    "pruned_chunks": pruned,
                    "buckets": buckets,
                    "elapsed_ms": start.elapsed().as_secs_f64() * 1000.0
                }))),
            ),
            Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::err(e))),
        }
    } else {
        match ts.query_range(payload.start_ms, payload.end_ms) {
            Ok(points) => (
                StatusCode::OK,
                Json(ApiResponse::ok(serde_json::json!({
                    "metric": metric,
                    "count": points.len(),
                    "points": points,
                    "elapsed_ms": start.elapsed().as_secs_f64() * 1000.0
                }))),
            ),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiResponse::err(e))),
        }
    }
}

/// `POST /v1/timeseries/{metric}/retention` — drop expired chunks in O(chunks).
pub async fn timeseries_retention(
    State(state): State<Arc<AppState>>,
    Path(metric): Path<String>,
    Json(payload): Json<TimeSeriesRetentionRequest>,
) -> impl IntoResponse {
    let Some(ts_arc) = state.db.timeseries_tables().get(&metric).map(|e| e.clone()) else {
        return (
            StatusCode::NOT_FOUND,
            Json(ApiResponse::err(format!(
                "TimeSeries metric '{metric}' not found"
            ))),
        );
    };
    let (dropped, remaining_points, chunk_count) = {
        let mut ts = ts_arc.write();
        let dropped = ts.enforce_retention(payload.cutoff_ts_ms);
        (dropped, ts.total_points(), ts.chunk_count())
    };
    if let Err(e) = state.db.persist_timeseries(&metric) {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiResponse::err(e)));
    }
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "metric": metric,
            "dropped_points": dropped,
            "remaining_points": remaining_points,
            "chunk_count": chunk_count
        }))),
    )
}

// ── Spatial R-Tree & Hybrid Spatial-Vector REST Handlers ─────────────────────

#[derive(Debug, Deserialize)]
pub struct SpatialInsertItem {
    pub id: String,
    pub lat: f64,
    pub lon: f64,
    pub metadata: Option<serde_json::Value>,
    pub embedding: Option<Vec<f32>>,
}

#[derive(Debug, Deserialize)]
pub struct SpatialInsertRequest {
    pub points: Vec<SpatialInsertItem>,
}

#[derive(Debug, Deserialize)]
pub struct SpatialRadiusRequest {
    pub lat: f64,
    pub lon: f64,
    pub radius_meters: f64,
}

#[derive(Debug, Deserialize)]
pub struct SpatialKnnRequest {
    pub lat: f64,
    pub lon: f64,
    pub k: usize,
}

#[derive(Debug, Deserialize)]
pub struct SpatialHybridRequest {
    pub lat: f64,
    pub lon: f64,
    pub radius_meters: f64,
    pub query_vector: Vec<f32>,
    pub top_k: Option<usize>,
    pub geo_weight: Option<f64>,
}

/// `POST /v1/spatial/{index}/insert` — batch insert geo-points (+ optional AI embeddings).
pub async fn spatial_insert(
    State(state): State<Arc<AppState>>,
    Path(index_name): Path<String>,
    Json(payload): Json<SpatialInsertRequest>,
) -> impl IntoResponse {
    let idx_arc = state.db.get_or_create_spatial_index(&index_name);
    let count = payload.points.len();
    let mut persisted_pts = Vec::with_capacity(count);
    let (total_points, rtree_leaves) = {
        let mut idx = idx_arc.write();
        for p in payload.points {
            let pt = tapisaurus_core::SpatialPoint {
                id: p.id,
                lat: p.lat,
                lon: p.lon,
                geohash: tapisaurus_core::encode_geohash_u64(p.lat, p.lon),
                metadata: p.metadata,
                embedding: p.embedding,
            };
            idx.insert_point(pt.clone());
            persisted_pts.push(pt);
        }
        (idx.len(), idx.leaf_count())
    };
    if let Err(e) = state.db.persist_spatial_points(&index_name, &persisted_pts) {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiResponse::err(e)));
    }
    (
        StatusCode::CREATED,
        Json(ApiResponse::ok(serde_json::json!({
            "index": index_name,
            "inserted": count,
            "total_points": total_points,
            "rtree_leaves": rtree_leaves
        }))),
    )
}

/// `POST /v1/spatial/{index}/radius` — `ST_DWithin` R-Tree MBR pruned radius query.
pub async fn spatial_radius(
    State(state): State<Arc<AppState>>,
    Path(index_name): Path<String>,
    Json(payload): Json<SpatialRadiusRequest>,
) -> impl IntoResponse {
    let start = Instant::now();
    let Some(idx_arc) = state
        .db
        .spatial_indexes()
        .get(&index_name)
        .map(|e| e.clone())
    else {
        return (
            StatusCode::NOT_FOUND,
            Json(ApiResponse::err(format!(
                "Spatial index '{index_name}' not found"
            ))),
        );
    };
    let idx = idx_arc.read();
    let (hits, pruned) = idx.query_radius(payload.lat, payload.lon, payload.radius_meters);
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "index": index_name,
            "count": hits.len(),
            "leaves_pruned": pruned,
            "hits": hits,
            "elapsed_ms": start.elapsed().as_secs_f64() * 1000.0
        }))),
    )
}

/// `POST /v1/spatial/{index}/knn` — R-Tree branch-and-bound geospatial kNN search.
pub async fn spatial_knn(
    State(state): State<Arc<AppState>>,
    Path(index_name): Path<String>,
    Json(payload): Json<SpatialKnnRequest>,
) -> impl IntoResponse {
    let start = Instant::now();
    let Some(idx_arc) = state
        .db
        .spatial_indexes()
        .get(&index_name)
        .map(|e| e.clone())
    else {
        return (
            StatusCode::NOT_FOUND,
            Json(ApiResponse::err(format!(
                "Spatial index '{index_name}' not found"
            ))),
        );
    };
    let idx = idx_arc.read();
    let hits = idx.knn(payload.lat, payload.lon, payload.k);
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "index": index_name,
            "count": hits.len(),
            "hits": hits,
            "elapsed_ms": start.elapsed().as_secs_f64() * 1000.0
        }))),
    )
}

/// `POST /v1/spatial/{index}/hybrid` — fused Spatial Radius + Vector Cosine AI search.
pub async fn spatial_hybrid(
    State(state): State<Arc<AppState>>,
    Path(index_name): Path<String>,
    Json(payload): Json<SpatialHybridRequest>,
) -> impl IntoResponse {
    let start = Instant::now();
    let Some(idx_arc) = state
        .db
        .spatial_indexes()
        .get(&index_name)
        .map(|e| e.clone())
    else {
        return (
            StatusCode::NOT_FOUND,
            Json(ApiResponse::err(format!(
                "Spatial index '{index_name}' not found"
            ))),
        );
    };
    let idx = idx_arc.read();
    let (hits, pruned) = idx.hybrid_spatial_vector_search(
        payload.lat,
        payload.lon,
        payload.radius_meters,
        &payload.query_vector,
        payload.top_k.unwrap_or(10),
        payload.geo_weight.unwrap_or(0.3),
    );
    (
        StatusCode::OK,
        Json(ApiResponse::ok(serde_json::json!({
            "index": index_name,
            "count": hits.len(),
            "leaves_pruned": pruned,
            "hits": hits,
            "elapsed_ms": start.elapsed().as_secs_f64() * 1000.0
        }))),
    )
}
