//! Comprehensive Verification & `--release` Benchmark Suite for TapisaurusDB v0.3.0 Next-Gen Upgrades:
//! 1. Phase 1: SQL Bulk INSERT Pipeline (2,000 durable rows) + Prepared AST Cache
//! 2. Phase 2: TPSEG002 Next-Gen Columnar Codecs (ALP Float64 + Delta-of-Delta Int64 + Bitpacked Dict)
//! 3. Phase 3: PQ8 ADC LUT + RaBitQ SIGMOD 2024 Quantizer + Adaptive Bitmap Pre-Filtered ANN
//! 4. Phase 4: Complete Zero-JSON CSR Graph Algorithm Suite + Live POST /v1/graph/analytics
//! 5. Phase 5: Native Time-Series (1M points Gorilla/ALP + time_bucket) & Spatial R-Tree + Hybrid Vector
//! 6. Phase 6: Native Redis RESP2/RESP3 TCP Wire Gateway + Enterprise RLS & Zero-Downtime Key Rotation

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::broadcast;
use tower::ServiceExt;

use tapisaurus_core::{
    decode_f64_alp, decode_int64_dod, encode_f64_alp, encode_int64_dod, PackedColumn,
    PackedRowGroup, SpatialIndex, TimeSeriesTable, DEFAULT_ROW_GROUP_SIZE, HYPER_SEGMENT_MAGIC_V2,
};
use tapisaurus_graph::{CsrGraph, Edge, GraphStore, Vertex};
use tapisaurus_query::{DatabaseContext, QueryResult};
use tapisaurus_security::{KeyRing, RlsEngine, RlsPolicy, Role, TenantContext};
use tapisaurus_server::api::{create_router, AppState};
use tapisaurus_server::run_redis_server_with_shutdown;
use tapisaurus_vector::{
    AdaptiveFilterStrategy, DistanceMetric, HnswConfig, HnswIndex, ProductQuantizer,
    RaBitQQuantizer,
};

fn build_test_app(db: Arc<DatabaseContext>) -> (axum::Router, String) {
    let auth = Arc::new(tapisaurus_security::auth::AuthManager::new(
        b"test-secret-key-1234567890123456",
    ));
    let token = auth.generate_token("admin", Role::Admin, 3600).unwrap();
    let state = Arc::new(AppState {
        db,
        auth,
        user_store: Arc::new(tapisaurus_security::UserStore::new()),
        backup_schedule: Arc::new(parking_lot::RwLock::new(Default::default())),
        geo_replication: Arc::new(tapisaurus_core::cluster::GeoReplicationEngine::new(
            "apac".to_string(),
        )),
        metrics: Arc::new(Default::default()),
    });
    (create_router(state), token)
}

#[test]
fn test_phase1_sql_bulk_pipeline_and_prepared_ast_cache() {
    let dir = tempfile::tempdir().unwrap();
    let db = DatabaseContext::with_storage_dir(dir.path()).unwrap();

    // Build a 2,000-row multi-value SQL INSERT statement
    let mut sql = String::with_capacity(2000 * 48);
    sql.push_str("INSERT INTO orders (order_id, region, amount) VALUES ");
    for i in 0..2000usize {
        if i > 0 {
            sql.push_str(", ");
        }
        let region = match i % 4 {
            0 => "APAC",
            1 => "EU",
            2 => "US",
            _ => "LATAM",
        };
        sql.push_str(&format!(
            "({i}, '{region}', {:.2})",
            (i % 500) as f64 + 9.99
        ));
    }

    let t0 = Instant::now();
    let stmt = tapisaurus_query::parse_query(&sql).unwrap();
    let res = db.execute(stmt).unwrap();
    let sql_batch_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let QueryResult::Inserted(ids) = res else {
        panic!("Expected Inserted");
    };
    assert_eq!(ids.len(), 2000);
    assert_eq!(db.get_or_create_collection("orders").count(&[]), 2000);

    // Verify PreparedAstCache hits on repeated SQL queries
    let q = "SELECT * FROM orders WHERE order_id = 42";
    let _ = db.execute_sql_cached(q).unwrap();
    assert_eq!(db.ast_cache().misses(), 1);
    let t_cached = Instant::now();
    for _ in 0..500 {
        let _ = db.ast_cache().parse_or_cached(q).unwrap();
    }
    let cached_parse_us = (t_cached.elapsed().as_secs_f64() * 1_000_000.0) / 500.0;
    assert_eq!(db.ast_cache().hits(), 500);

    let rows_per_sec = 2000.0 / (sql_batch_ms / 1000.0);
    println!(
        "[PHASE 1 BENCH] Durable SQL 2,000-row batch INSERT: {:.2} ms ({:.0} rows/s) | Prepared AST cache hit: {:.2} us/query",
        sql_batch_ms, rows_per_sec, cached_parse_us
    );
}

#[test]
fn test_phase2_tpseg002_alp_dod_bitpack_codecs() {
    let n = DEFAULT_ROW_GROUP_SIZE;
    let ts: Vec<i64> = (0..n)
        .map(|i| 1_700_000_000_000 + (i as i64) * 1000)
        .collect();
    let mut prices: Vec<f64> = (0..n).map(|i| ((i % 2000) as f64) * 0.25 + 10.50).collect();
    prices[7] = f64::NAN;
    prices[13] = -0.0;
    prices[19] = std::f64::consts::PI;
    let regs = ["APAC", "EU", "US", "LATAM"];
    let codes: Vec<u32> = (0..n).map(|i| (i % 4) as u32).collect();

    let raw_bytes = n * (8 + 8 + 4); // 1,310,720 bytes raw
    let mut cols = HashMap::new();
    cols.insert("ts".to_string(), PackedColumn::Int64(ts.clone()));
    cols.insert("price".to_string(), PackedColumn::Float64(prices.clone()));
    cols.insert(
        "region".to_string(),
        PackedColumn::DictString {
            dict: regs.iter().map(|s| s.to_string()).collect(),
            codes: codes.clone(),
        },
    );

    let group = PackedRowGroup::new(1, cols).unwrap();
    let t_enc = Instant::now();
    let bytes = group.to_compressed_bytes().unwrap();
    let enc_ms = t_enc.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(&bytes[..8], HYPER_SEGMENT_MAGIC_V2);

    let t_dec = Instant::now();
    let decoded = PackedRowGroup::from_compressed_bytes(&bytes).unwrap();
    let dec_ms = t_dec.elapsed().as_secs_f64() * 1000.0;

    // Verify exact bit-for-bit IEEE-754 fidelity on Float64 ALP
    let Some(PackedColumn::Float64(dec_prices)) = decoded.columns.get("price") else {
        panic!("Missing price column");
    };
    assert_eq!(dec_prices.len(), prices.len());
    for (a, b) in prices.iter().zip(dec_prices.iter()) {
        assert_eq!(a.to_bits(), b.to_bits());
    }
    assert_eq!(decode_int64_dod(&encode_int64_dod(&ts)).unwrap(), ts);
    let alp_only = encode_f64_alp(&prices);
    assert_eq!(decode_f64_alp(&alp_only).unwrap().len(), n);

    let ratio = raw_bytes as f64 / bytes.len() as f64;
    assert!(
        ratio > 8.0,
        "Expected >8x TPSEG002 compression, got {ratio:.1}x"
    );
    println!(
        "[PHASE 2 BENCH] TPSEG002 (65,536 rows ALP+DoD+Bitpack+LZ4): {} bytes vs {} raw ({:.1}x compression) | encode {:.2} ms | decode {:.2} ms",
        bytes.len(), raw_bytes, ratio, enc_ms, dec_ms
    );
}

#[test]
fn test_phase3_pq8_rabitq_and_adaptive_filtered_ann() {
    let dim = 128usize;
    let count = 2_000usize;
    let mut rng_state = 0xCAFE_BABE_1234_5678u64;
    let mut next_f32 = || -> f32 {
        rng_state ^= rng_state << 13;
        rng_state ^= rng_state >> 7;
        rng_state ^= rng_state << 17;
        ((rng_state & 0xFFFF) as f32 / 32768.0) - 1.0
    };

    let mut vectors = Vec::with_capacity(count);
    for _ in 0..count {
        let mut v: Vec<f32> = (0..dim).map(|_| next_f32()).collect();
        let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-6);
        for x in &mut v {
            *x /= norm;
        }
        vectors.push(v);
    }

    // 1. Product Quantizer (PQ8, M=16 subspaces -> 16 bytes vs 512 bytes = 32x compression!)
    let pq = ProductQuantizer::train(&vectors[..512], 16, 64, 5).unwrap();
    let pq_codes: Vec<_> = vectors.iter().map(|v| pq.encode(v)).collect();
    assert_eq!(pq_codes[0].codes.len(), 16);

    let query = &vectors[0];
    let t_pq = Instant::now();
    let adc = pq.build_adc_table(query);
    let mut best_pq_idx = 0usize;
    let mut best_pq_d = f32::INFINITY;
    for (i, code) in pq_codes.iter().enumerate() {
        let d = adc.distance_sq(code);
        if d < best_pq_d {
            best_pq_d = d;
            best_pq_idx = i;
        }
    }
    let pq_us = t_pq.elapsed().as_secs_f64() * 1_000_000.0;
    assert_eq!(best_pq_idx, 0);

    // 2. RaBitQ (SIGMOD 2024 Hadamard 32x Binary Quantization + Unbiased Estimator)
    let rq = RaBitQQuantizer::new(dim, 42);
    let rq_vecs: Vec<_> = vectors.iter().map(|v| rq.quantize(v)).collect();
    assert_eq!(rq_vecs[0].bits.len(), 2); // 128 bits = 16 bytes vs 512 bytes (32x)!

    let t_rq = Instant::now();
    let (q_rot, _) = rq.prepare_query(query);
    let mut best_rq_idx = 0usize;
    let mut best_rq_d = f32::INFINITY;
    for (i, rv) in rq_vecs.iter().enumerate() {
        let d = rq.estimate_cosine_distance(&q_rot, rv);
        if d < best_rq_d {
            best_rq_d = d;
            best_rq_idx = i;
        }
    }
    let rq_us = t_rq.elapsed().as_secs_f64() * 1_000_000.0;
    assert_eq!(best_rq_idx, 0);

    // 3. Adaptive Bitmap Pre-Filtered ANN on HnswIndex
    let mut hnsw = HnswIndex::new(HnswConfig {
        dimensions: dim,
        metric: DistanceMetric::Cosine,
        ..Default::default()
    });
    for (i, v) in vectors.iter().enumerate() {
        hnsw.insert(format!("doc_{i}"), v.clone()).unwrap();
    }

    // Low selectivity (5% = 100 docs): MUST select DirectBitsetSimdScan (100% recall!)
    let low_ids: Vec<String> = (0..100).map(|i| format!("doc_{i}")).collect();
    let low_refs: Vec<&str> = low_ids.iter().map(|s| s.as_str()).collect();
    let low_bs = hnsw.build_id_bitset(low_refs);
    let t_low = Instant::now();
    let (low_res, low_strat) = hnsw.search_adaptive_filtered(query, 10, &low_bs);
    let low_us = t_low.elapsed().as_secs_f64() * 1_000_000.0;
    assert_eq!(low_strat, AdaptiveFilterStrategy::DirectBitsetSimdScan);
    assert_eq!(low_res.len(), 10);
    assert_eq!(low_res[0].id, "doc_0");

    // High selectivity (60% = 1,200 docs): MUST select InGraphHnswFiltered
    let high_ids: Vec<String> = (0..1200).map(|i| format!("doc_{i}")).collect();
    let high_refs: Vec<&str> = high_ids.iter().map(|s| s.as_str()).collect();
    let high_bs = hnsw.build_id_bitset(high_refs);
    let t_high = Instant::now();
    let (high_res, high_strat) = hnsw.search_adaptive_filtered(query, 10, &high_bs);
    let high_us = t_high.elapsed().as_secs_f64() * 1_000_000.0;
    assert_eq!(high_strat, AdaptiveFilterStrategy::InGraphHnswFiltered);
    assert_eq!(high_res[0].id, "doc_0");

    println!(
        "[PHASE 3 BENCH] 2k x 128D | PQ8 ADC (32x): {:.1} us | RaBitQ (32x): {:.1} us | Adaptive Filtered ANN low-5%: {:.1} us (100% recall) | high-60%: {:.1} us",
        pq_us, rq_us, low_us, high_us
    );
}

#[tokio::test]
async fn test_phase4_csr_graph_algorithms_and_http_analytics() {
    let mut gs = GraphStore::new();
    let n = 1000usize;
    for i in 0..n {
        gs.add_vertex(Vertex::new(format!("n{i}"), "Node"));
    }
    // Create 20 dense communities of 50 nodes + sparse bridge edges
    for c in 0..20usize {
        let base = c * 50;
        for i in 0..50usize {
            let u = base + i;
            let v1 = base + ((i + 1) % 50);
            let v2 = base + ((i + 2) % 50);
            gs.add_edge(Edge::with_weight(
                format!("n{u}"),
                format!("n{v1}"),
                "LINK",
                1.0,
            ));
            gs.add_edge(Edge::with_weight(
                format!("n{u}"),
                format!("n{v2}"),
                "LINK",
                2.0,
            ));
        }
        if c + 1 < 20 {
            gs.add_edge(Edge::with_weight(
                format!("n{}", base + 49),
                format!("n{}", (c + 1) * 50),
                "BRIDGE",
                5.0,
            ));
        }
    }

    let csr = CsrGraph::from_graph_store(&gs);
    assert_eq!(csr.node_count(), 1000);

    let t_bi = Instant::now();
    let sp = csr.shortest_path_bidirectional("n0", "n999").unwrap();
    let bi_us = t_bi.elapsed().as_secs_f64() * 1_000_000.0;
    assert_eq!(sp.first().unwrap(), "n0");
    assert_eq!(sp.last().unwrap(), "n999");

    let t_dijk = Instant::now();
    let (dpath, dcost) = csr.dijkstra_sssp("n0", "n49", false).unwrap();
    let dijk_us = t_dijk.elapsed().as_secs_f64() * 1_000_000.0;
    assert!(!dpath.is_empty() && dcost > 0.0);

    let t_louv = Instant::now();
    let comms = csr.louvain_communities(10);
    let louv_ms = t_louv.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(comms.len(), 1000);

    let ppr = csr.personalized_pagerank(&["n0"], 0.85, 15);
    assert_eq!(ppr[0].0, "n0");
    assert_eq!(csr.connected_components().len(), 1);
    assert!(csr.triangle_count() >= 900);
    let cores = csr.k_core_numbers();
    assert!(*cores.get("n10").unwrap() >= 3);

    // Verify live HTTP POST /v1/graph/analytics
    let db = Arc::new(DatabaseContext::new());
    {
        let store = db.graph_store();
        let mut g = store.write();
        g.add_vertex(Vertex::new("a", "N"));
        g.add_vertex(Vertex::new("b", "N"));
        g.add_vertex(Vertex::new("c", "N"));
        g.add_edge(Edge::with_weight("a", "b", "R", 1.0));
        g.add_edge(Edge::with_weight("b", "c", "R", 1.0));
        g.add_edge(Edge::with_weight("c", "a", "R", 1.0));
    }
    let (app, token) = build_test_app(db);
    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/graph/analytics")
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(json!({ "algorithm": "triangles" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["data"]["output"]["triangles"], 1);

    println!(
        "[PHASE 4 BENCH] CSR 1k nodes / {} edges | Bidirectional BFS: {:.1} us | Dijkstra SSSP: {:.1} us | Louvain: {:.2} ms | Triangles: {}",
        csr.edge_count(), bi_us, dijk_us, louv_ms, csr.triangle_count()
    );
}

#[tokio::test]
async fn test_phase5_timeseries_1m_and_spatial_rtree_hybrid() {
    // 1. TimeSeries 1,000,000 points Gorilla/ALP ingestion + time_bucket
    let n = 1_000_000usize;
    let ts_vals: Vec<i64> = (0..n)
        .map(|i| 1_700_000_000_000 + (i as i64) * 1000)
        .collect();
    let metrics: Vec<f64> = (0..n).map(|i| 20.0 + (i % 100) as f64 * 0.5).collect();

    let mut ts_table = TimeSeriesTable::new("datacenter_watts");
    let t_ing = Instant::now();
    ts_table.ingest_batch(&ts_vals, &metrics).unwrap();
    ts_table.seal_all();
    let ts_ing_ms = t_ing.elapsed().as_secs_f64() * 1000.0;
    let raw_ts_bytes = n * 16;
    let ts_ratio = raw_ts_bytes as f64 / ts_table.memory_bytes() as f64;
    assert!(
        ts_ratio > 10.0,
        "Expected >10x TS compression, got {ts_ratio:.1}x"
    );

    let t_bkt = Instant::now();
    let last_start = 1_700_000_000_000 + 950_000 * 1000;
    let last_end = 1_700_000_000_000 + 999_999 * 1000;
    let (buckets, pruned) = ts_table.time_bucket(last_start, last_end, 60_000).unwrap();
    let ts_bkt_ms = t_bkt.elapsed().as_secs_f64() * 1000.0;
    assert!(pruned >= 55);
    assert!(!buckets.is_empty());

    // 2. Spatial R-Tree (10,000 points) + Hybrid Spatial-Vector
    let mut sp = SpatialIndex::new("smart_city");
    for i in 0..10_000usize {
        let lat = 1.0 + ((i % 200) as f64) * 0.05;
        let lon = 100.0 + ((i / 200) as f64) * 0.05;
        let emb = vec![(i % 7) as f32 / 7.0, 1.0 - (i % 7) as f32 / 7.0, 0.25, 0.5];
        sp.insert(format!("poi_{i}"), lat, lon, None, Some(emb));
    }
    let t_rad = Instant::now();
    let (rad_hits, rad_pruned) = sp.query_radius(3.0, 101.5, 10_000.0);
    let rad_us = t_rad.elapsed().as_secs_f64() * 1_000_000.0;
    assert!(!rad_hits.is_empty() && rad_pruned > 100);

    let (hyb_hits, _) =
        sp.hybrid_spatial_vector_search(3.0, 101.5, 15_000.0, &[1.0, 0.0, 0.25, 0.5], 5, 0.25);
    assert_eq!(hyb_hits.len(), 5);

    // 3. Verify live HTTP /v1/timeseries/* & /v1/spatial/*
    let db = Arc::new(DatabaseContext::new());
    let (app, token) = build_test_app(db);

    let r_ts = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/timeseries/temp/ingest")
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "timestamps_ms": [1000, 2000, 3000], "values": [24.5, 25.0, 25.5] })
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_ts.status(), StatusCode::CREATED);

    let r_sp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/spatial/campus/insert")
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "points": [
                            { "id": "usim", "lat": 2.8453, "lon": 101.7755, "embedding": [0.9, 0.1, 0.0] }
                        ]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_sp.status(), StatusCode::CREATED);

    let pts_per_sec = n as f64 / (ts_ing_ms / 1000.0);
    println!(
        "[PHASE 5 BENCH] TimeSeries 1M pts ingest+compress: {:.1} ms ({:.2}M pts/s, {:.1}x compression) | time_bucket: {:.2} ms | Spatial 10k R-Tree radius: {:.1} us ({} leaves pruned)",
        ts_ing_ms, pts_per_sec / 1_000_000.0, ts_ratio, ts_bkt_ms, rad_us, rad_pruned
    );
}

#[tokio::test]
async fn test_phase6_redis_resp3_wire_and_enterprise_rls_key_rotation() {
    // 1. Enterprise RLS + Zero-Downtime Key Rotation
    let rls = RlsEngine::new();
    rls.register_policy(RlsPolicy::tenant_isolated("records"));
    let t_alpha = TenantContext::new("tenant_alpha", "u1", Role::ReadWrite);
    let t_beta = TenantContext::new("tenant_beta", "u2", Role::ReadWrite);

    let mut row = json!({ "name": "Secret Alpha" });
    rls.validate_and_stamp_write("records", &t_alpha, &mut row)
        .unwrap();
    assert!(rls.can_read("records", &t_alpha, &row));
    assert!(!rls.can_read("records", &t_beta, &row));

    let ring = KeyRing::new([0xAAu8; 32]);
    let ct1 = ring.encrypt(b"clinical-vault-payload").unwrap();
    ring.rotate_key([0xBBu8; 32]);
    assert_eq!(ring.active_key_id(), 2);
    assert_eq!(ring.decrypt(&ct1).unwrap(), b"clinical-vault-payload");
    let ct2 = ring.rewrap(&ct1).unwrap();
    assert_eq!(ct2.key_id, 2);
    assert_eq!(ring.decrypt(&ct2).unwrap(), b"clinical-vault-payload");

    // 2. Live TCP Redis RESP2/RESP3 Wire Server (6th Native Wire Protocol!)
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    let addr = format!("127.0.0.1:{port}");

    let db = Arc::new(DatabaseContext::new());
    let (tx, rx) = broadcast::channel::<()>(1);
    let addr_srv = addr.clone();
    let handle = tokio::spawn(async move {
        let _ = run_redis_server_with_shutdown(&addr_srv, db, rx).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(40)).await;

    let mut stream = TcpStream::connect(&addr).await.unwrap();
    async fn send_recv(stream: &mut TcpStream, cmd: &[u8]) -> String {
        stream.write_all(cmd).await.unwrap();
        let mut buf = [0u8; 512];
        let n = stream.read(&mut buf).await.unwrap();
        String::from_utf8_lossy(&buf[..n]).to_string()
    }

    assert_eq!(
        send_recv(&mut stream, b"*1\r\n$4\r\nPING\r\n").await,
        "+PONG\r\n"
    );
    assert_eq!(
        send_recv(
            &mut stream,
            b"*5\r\n$3\r\nSET\r\n$7\r\nsession\r\n$5\r\ntoken\r\n$2\r\nEX\r\n$2\r\n60\r\n"
        )
        .await,
        "+OK\r\n"
    );
    assert_eq!(
        send_recv(&mut stream, b"*2\r\n$3\r\nGET\r\n$7\r\nsession\r\n").await,
        "$5\r\ntoken\r\n"
    );
    assert_eq!(
        send_recv(&mut stream, b"*2\r\n$4\r\nINCR\r\n$4\r\nhits\r\n").await,
        ":1\r\n"
    );
    assert_eq!(
        send_recv(
            &mut stream,
            b"*6\r\n$4\r\nZADD\r\n$2\r\nlb\r\n$3\r\n100\r\n$5\r\nalice\r\n$3\r\n250\r\n$3\r\nbob\r\n"
        )
        .await,
        ":2\r\n"
    );
    let zres = send_recv(
        &mut stream,
        b"*4\r\n$6\r\nZRANGE\r\n$2\r\nlb\r\n$1\r\n0\r\n$2\r\n-1\r\n",
    )
    .await;
    assert!(zres.contains("alice") && zres.contains("bob"));

    // Benchmark 1,000 sequential Redis TCP round-trips
    let t_redis = Instant::now();
    for _ in 0..1000 {
        let r = send_recv(&mut stream, b"*2\r\n$3\r\nGET\r\n$7\r\nsession\r\n").await;
        assert_eq!(r, "$5\r\ntoken\r\n");
    }
    let redis_us = (t_redis.elapsed().as_secs_f64() * 1_000_000.0) / 1000.0;

    let _ = tx.send(());
    let _ = handle.await;

    println!(
        "[PHASE 6 BENCH] Redis RESP3 TCP wire GET round-trip: {:.1} us/op | RLS & KeyRing rotation: OK",
        redis_us
    );
}
