//! Comprehensive Verification & Cold-Recovery Suite for TapisaurusDB v0.5.0:
//! 1. Durable CDC Log & Consumer Groups (Live HTTP + SQL mutations, multi-group independent
//!    offsets, lag telemetry, compaction, and cold restart recovery with exact resume).
//! 2. SQL:2011 Bitemporal Versioning (System Time + Valid Time 2D slices via SQL
//!    `CREATE TABLE ... WITH SYSTEM VERSIONING`, `FOR SYSTEM_TIME AS OF / BETWEEN / ALL`,
//!    `FOR VALID_TIME AS OF`, REST `/v1/bitemporal/...` upsert/delete/query/history,
//!    and full cold restart recovery).

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{json, Value};
use tower::ServiceExt;

use tapisaurus_query::{parse_query, DatabaseContext, QueryResult};
use tapisaurus_security::Role;
use tapisaurus_server::api::{create_router, AppState};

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

async fn send_json(
    app: &axum::Router,
    method: &str,
    uri: &str,
    token: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {token}"));
    let req = if let Some(b) = body {
        builder = builder.header("content-type", "application/json");
        builder.body(Body::from(b.to_string())).unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    let json_val: Value = serde_json::from_slice(&bytes).unwrap_or(json!({}));
    (status, json_val)
}

/// 1. Durable CDC Consumer Groups: SQL + REST capture, independent consumer group offsets,
///    lag metrics, log compaction, and 100% crash-safe cold restart resume.
#[tokio::test]
async fn test_v05_durable_cdc_consumer_groups_and_cold_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let data_path = dir.path().to_path_buf();

    // ── Session 1: Emit mutations via both SQL and REST, ACK partial progress ──
    {
        let db = Arc::new(DatabaseContext::with_storage_dir(&data_path).unwrap());
        let (app, token) = build_test_app(db.clone());

        // SQL INSERT + UPDATE + DELETE
        db.execute(
            parse_query("INSERT INTO orders (_id, customer, total) VALUES ('ord-1', 'Ahmad', 120)")
                .unwrap(),
        )
        .unwrap();
        db.execute(parse_query("UPDATE orders SET total = 180 WHERE _id = 'ord-1'").unwrap())
            .unwrap();

        // REST POST to a separate collection
        let (st, _) = send_json(
            &app,
            "POST",
            "/v1/collections/invoices/documents",
            &token,
            Some(json!({ "_id": "inv-1", "amount": 500 })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);

        // SQL DELETE on orders
        db.execute(parse_query("DELETE FROM orders WHERE _id = 'ord-1'").unwrap())
            .unwrap();

        // Poll orders stream via consumer group `billing-worker` -> expects 3 events (LSN 1, 2, 4)
        let (st, body) = send_json(
            &app,
            "GET",
            "/v1/cdc/stream?group=billing-worker&collection=orders&limit=10",
            &token,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let recs = body["data"]["records"].as_array().unwrap();
        assert_eq!(recs.len(), 3);
        assert_eq!(recs[0]["lsn"], 1);
        assert_eq!(recs[0]["operation"], "insert");
        assert_eq!(recs[1]["lsn"], 2);
        assert_eq!(recs[1]["operation"], "update");
        assert_eq!(recs[1]["before"]["total"], 120);
        assert_eq!(recs[1]["after"]["total"], 180);
        assert_eq!(recs[2]["lsn"], 4);
        assert_eq!(recs[2]["operation"], "delete");
        assert_eq!(recs[2]["before"]["total"], 180);

        // ACK only up to LSN 2 for `billing-worker` (leaving LSN 4 pending)
        let (st, ack_body) = send_json(
            &app,
            "POST",
            "/v1/cdc/ack",
            &token,
            Some(json!({ "group": "billing-worker", "collection": "orders", "lsn": 2 })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(ack_body["data"]["lag"]["last_acked_lsn"], 2);
        assert_eq!(ack_body["data"]["lag"]["pending_events"], 1);

        // Independent second consumer group `audit-lakehouse` reads ALL collections from LSN 1
        let (st, all_body) = send_json(
            &app,
            "GET",
            "/v1/cdc/stream?group=audit-lakehouse&limit=10",
            &token,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(all_body["data"]["count"], 4);
        let (st, _) = send_json(
            &app,
            "POST",
            "/v1/cdc/ack",
            &token,
            Some(json!({ "group": "audit-lakehouse", "collection": "*", "lsn": 4 })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }

    // ── Session 2: Cold restart from disk — verify exact consumer group resume & monotonic LSN ──
    {
        let db2 = Arc::new(DatabaseContext::with_storage_dir(&data_path).unwrap());
        let (app2, token2) = build_test_app(db2.clone());

        // `billing-worker` resumes strictly at LSN 4 without replaying LSN 1 or 2!
        let (st, resumed) = send_json(
            &app2,
            "GET",
            "/v1/cdc/stream?group=billing-worker&collection=orders",
            &token2,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let recs = resumed["data"]["records"].as_array().unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0]["lsn"], 4);
        assert_eq!(recs[0]["operation"], "delete");

        // `audit-lakehouse` has 0 pending events
        let (st, lag) = send_json(
            &app2,
            "GET",
            "/v1/cdc/groups/audit-lakehouse/lag",
            &token2,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(lag["data"]["last_acked_lsn"], 4);
        assert_eq!(lag["data"]["pending_events"], 0);

        // New mutation after restart continues cleanly at LSN 5
        db2.execute(
            parse_query("INSERT INTO orders (_id, customer, total) VALUES ('ord-2', 'Siti', 300)")
                .unwrap(),
        )
        .unwrap();
        assert_eq!(db2.cdc_log().latest_lsn(), 5);

        // Compact records <= 2 and verify remaining records
        let (st, comp) = send_json(
            &app2,
            "POST",
            "/v1/cdc/compact",
            &token2,
            Some(json!({ "up_to_lsn": 2 })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(comp["data"]["purged"], 2);
        assert_eq!(comp["data"]["remaining"], 3);
    }
}

/// 2. SQL:2011 Bitemporal Versioning: 2D System-Time × Valid-Time queries via both SQL
///    (`FOR SYSTEM_TIME AS OF / BETWEEN / ALL`, `FOR VALID_TIME AS OF`) and REST API,
///    plus full cold-recovery audit verification.
#[tokio::test]
async fn test_v05_sql2011_bitemporal_2d_queries_and_cold_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let data_path = dir.path().to_path_buf();

    // ── Session 1: Create WITH SYSTEM VERSIONING table, record retroactive updates & deletes ──
    {
        let db = Arc::new(DatabaseContext::with_storage_dir(&data_path).unwrap());
        let (app, token) = build_test_app(db.clone());

        // 1. SQL:2011 DDL `CREATE TABLE ... WITH SYSTEM VERSIONING`
        let res = db
            .execute(
                parse_query(
                    "CREATE TABLE policies (id TEXT PRIMARY KEY, plan TEXT, rate INT) WITH SYSTEM VERSIONING",
                )
                .unwrap(),
            )
            .unwrap();
        assert!(matches!(res, QueryResult::Success(_)));
        assert!(db.bitemporal().is_collection_enabled("policies"));

        // 2. Version 1 (recorded Jan 1, valid Jan 1 .. Apr 1): rate = 100
        let (st, v1) = send_json(
            &app,
            "POST",
            "/v1/bitemporal/policies/upsert",
            &token,
            Some(json!({
                "id": "pol-100",
                "document": { "plan": "Gold", "rate": 100 },
                "sys_ts": "2026-01-01T00:00:00Z",
                "valid_from": "2026-01-01T00:00:00Z",
                "valid_to": "2026-04-01T00:00:00Z"
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(v1["data"]["version"]["version"], 1);

        // 3. Version 2 (recorded Mar 1 retroactively, valid Feb 1 .. Apr 1): rate = 125
        let (st, v2) = send_json(
            &app,
            "POST",
            "/v1/bitemporal/policies/upsert",
            &token,
            Some(json!({
                "id": "pol-100",
                "document": { "plan": "Gold", "rate": 125 },
                "sys_ts": "2026-03-01T00:00:00Z",
                "valid_from": "2026-02-01T00:00:00Z",
                "valid_to": "2026-04-01T00:00:00Z"
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(v2["data"]["version"]["version"], 2);

        // 4. Version 3 (deleted May 1 in system time — audit tombstone preserved)
        let (st, del) = send_json(
            &app,
            "DELETE",
            "/v1/bitemporal/policies/pol-100?sys_ts=2026-05-01T00:00:00Z",
            &token,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(del["data"]["tombstone"]["deleted"], true);

        // 5. SQL:2011 2D Bitemporal Query A:
        //    "What did the database believe on Feb 15 about coverage valid on Feb 15?" -> rate = 100
        let qa = db
            .execute(
                parse_query(
                    "SELECT * FROM policies FOR SYSTEM_TIME AS OF '2026-02-15T00:00:00Z' FOR VALID_TIME AS OF '2026-02-15T00:00:00Z' WHERE plan = 'Gold'",
                )
                .unwrap(),
            )
            .unwrap();
        let QueryResult::Documents(docs_a) = qa else {
            panic!("Expected Documents");
        };
        assert_eq!(docs_a.len(), 1);
        assert_eq!(
            docs_a[0].get("rate"),
            Some(&tapisaurus_core::Value::Integer(100))
        );
        assert_eq!(
            docs_a[0].get("_version"),
            Some(&tapisaurus_core::Value::Integer(1))
        );

        // 6. SQL:2011 2D Bitemporal Query B:
        //    "What did the database believe on Mar 15 about coverage valid on Feb 15?" -> rate = 125
        let qb = db
            .execute(
                parse_query(
                    "SELECT * FROM policies FOR SYSTEM_TIME AS OF '2026-03-15T00:00:00Z' FOR VALID_TIME AS OF '2026-02-15T00:00:00Z'",
                )
                .unwrap(),
            )
            .unwrap();
        let QueryResult::Documents(docs_b) = qb else {
            panic!("Expected Documents");
        };
        assert_eq!(docs_b.len(), 1);
        assert_eq!(
            docs_b[0].get("rate"),
            Some(&tapisaurus_core::Value::Integer(125))
        );

        // 7. After May 1 deletion: AS OF May 10 returns 0 active rows, while FOR SYSTEM_TIME ALL returns full 3-version audit chain
        let qc = db
            .execute(
                parse_query("SELECT * FROM policies FOR SYSTEM_TIME AS OF '2026-05-10T00:00:00Z'")
                    .unwrap(),
            )
            .unwrap();
        let QueryResult::Documents(docs_c) = qc else {
            panic!("Expected Documents");
        };
        assert!(docs_c.is_empty());

        let q_all = db
            .execute(parse_query("SELECT * FROM policies FOR SYSTEM_TIME ALL").unwrap())
            .unwrap();
        let QueryResult::Documents(docs_all) = q_all else {
            panic!("Expected Documents");
        };
        assert_eq!(docs_all.len(), 3);
        assert_eq!(
            docs_all[2].get("_deleted"),
            Some(&tapisaurus_core::Value::Boolean(true))
        );
    }

    // ── Session 2: Cold restart from disk — verify full SQL:2011 + REST audit recovery ──
    {
        let db2 = Arc::new(DatabaseContext::with_storage_dir(&data_path).unwrap());
        let (app2, token2) = build_test_app(db2.clone());

        assert!(db2.bitemporal().is_collection_enabled("policies"));

        // SQL:2011 time-travel query works immediately after cold restart!
        let q_after = db2
            .execute(
                parse_query(
                    "SELECT * FROM policies FOR SYSTEM_TIME AS OF '2026-03-15T00:00:00Z' FOR VALID_TIME AS OF '2026-02-15T00:00:00Z'",
                )
                .unwrap(),
            )
            .unwrap();
        let QueryResult::Documents(docs) = q_after else {
            panic!("Expected Documents");
        };
        assert_eq!(docs.len(), 1);
        assert_eq!(
            docs[0].get("rate"),
            Some(&tapisaurus_core::Value::Integer(125))
        );

        // REST /v1/bitemporal/{collection}/history/{id} returns all 3 immutable versions
        let (st, hist) = send_json(
            &app2,
            "GET",
            "/v1/bitemporal/policies/history/pol-100",
            &token2,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(hist["data"]["version_count"], 3);

        // REST /v1/bitemporal/{collection}/query supports 2D BETWEEN + AS OF
        let (st, qrest) = send_json(
            &app2,
            "POST",
            "/v1/bitemporal/policies/query",
            &token2,
            Some(json!({
                "system_time": { "between": ["2026-01-01T00:00:00Z", "2026-04-01T00:00:00Z"] },
                "valid_time": { "as_of": "2026-02-15T00:00:00Z" }
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(qrest["data"]["count"], 2);
    }
}
