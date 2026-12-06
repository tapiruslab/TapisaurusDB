# 🧩 TapisaurusDB Official Wire Protocol Compatibility Matrix

> **Last Updated:** December 2026  
> **Release Target:** TapisaurusDB v0.4.0 (Production-Ready 6-Way Multi-Model Server)  
> **Engine Architecture:** Clean-Slate Safe Rust Kernel with 6 Native Wire Gateways (PostgreSQL, MySQL, MongoDB, Redis RESP3, gRPC, REST/WS), `TPSEG002` ALP/Gorilla Hyper-Columnar, PQ8/RaBitQ Vectors, Full CSR GraphRAG, Native Time-Series & Spatial R-Tree  

---

## 🎯 Architectural Philosophy: Wire-Protocol Compatibility vs. Legacy Emulation

TapisaurusDB does **not** emulate the legacy internal architecture of PostgreSQL, MongoDB, or MySQL (e.g., PostgreSQL table-level OIDs, fork-based connection models, or MySQL MyISAM table locks). Instead, TapisaurusDB implements **Native Wire Ingress Gateways** backed by a high-throughput, unified LSM-Tree storage engine with Multi-Version Concurrency Control (MVCC Serializable Snapshot Isolation), HNSW vector indexing, and graph traversal.

The goal of TapisaurusDB's wire gateways is to **eliminate database sprawl and client rewrite friction** — allowing existing applications, ORMs, and administrative GUIs to connect directly to TapisaurusDB using standard client libraries without code modifications.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                             Client Ecosystem                                │
│       (psql, mongosh, mysql CLI, DBeaver, Prisma, Drizzle, SQLAlchemy)      │
└──────────────────────────────────────┬──────────────────────────────────────┘
                                       │ Standard Wire TCP Packets
                                       ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                    TapisaurusDB Multi-Wire Ingress Gateways                       │
│     Port 5432 (PostgreSQL)  │  Port 27017 (MongoDB)  │  Port 3306 (MySQL)   │
├─────────────────────────────────────────────────────────────────────────────┤
│ • Handshake & Authentication (Argon2id, SASL PLAIN, Cleartext, Ed25519 JWT) │
│ • Extended Query Protocol (Parse, Bind, Describe, Execute, Sync)            │
│ • Virtual Catalog Reflection (`pg_catalog.*`, `information_schema.*`)       │
└──────────────────────────────────────┬──────────────────────────────────────┘
                                       │ AST (TapisaurusQL)
                                       ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                Unified Core Storage & Vector Engine (Safe Rust)              │
│       MemTable SkipList + LSM-Tree SSTable + WAL + HNSW + Graph + MVCC      │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 🐘 1. PostgreSQL Wire Protocol (Port 5432 / 5433)

TapisaurusDB provides wire-level compatibility for PostgreSQL clients communicating via the **PostgreSQL Frontend/Backend Protocol v3.0**.

### Compatibility Status:
* **Core DML / CRUD:** ✅ 95%
* **Extended Query Protocol:** ✅ 92%
* **Transaction Control:** ✅ 90% (MVCC Snapshot Isolation + SSI)
* **ORM Introspection:** ✅ 88% (Prisma, Drizzle, DBeaver, SQLAlchemy)
* **Advanced Procedural / Extensions:** 🟡 25% (Roadmap)

### Feature Breakdown:

| Feature / Capability | Status | Detailed Description |
|:---|:---:|:---|
| **Simple Query Protocol (`Q`)** | ✅ **Supported** | Direct execution of single/multi-statement SQL strings. |
| **Extended Query Protocol (`P/B/D/E/S/C`)** | ✅ **Supported** | Full Parse (`P`), Parameter Bind (`B`), Describe (`D`), Portal Execute (`E`), Sync (`S`), and Close (`C`) state machine. |
| **Binary Parameter Decoding** | ✅ **Supported** | Binary format (Code 1) parameter decoding for `int2`, `int4`, `int8`, `float4`, `float8`, `bool`, `varchar`. |
| **Transaction States (`I`, `T`, `E`)** | ✅ **Supported** | Connection-level MVCC transaction tracking. Commands rejected with `SQLSTATE 25P02` in aborted transactions until `ROLLBACK`. |
| **Lexical Expression Precedence** | ✅ **Supported** | Pratt recursive-descent parser handling nested `(A OR B) AND (C OR (D AND E))` with rigorous precedence. |
| **SQL Predicates** | ✅ **Supported** | `BETWEEN ... AND ...`, `NOT BETWEEN`, `IN (...)`, `NOT IN`, `LIKE '...'`, `NOT LIKE`, `IS NULL`, `IS NOT NULL`. |
| **Multi-Column Sorting** | ✅ **Supported** | `ORDER BY col1 ASC, col2 DESC, col3 ASC` with lexicographical tie-breaking. |
| **Pagination** | ✅ **Supported** | `LIMIT <n> OFFSET <m>` with pushdown iterators. |
| **Relational Joins** | ✅ **Supported** | Hash joins (`INNER JOIN`, `LEFT JOIN`) on indexed equality predicates. |
| **Virtual System Catalogs** | ✅ **Supported** | Powered by `tapisaurus-catalog`: `pg_class`, `pg_namespace`, `pg_attribute`, `pg_attrdef`, `pg_index`, `pg_constraint` (PK/UNIQUE/FK), `pg_type`, `pg_am`, `pg_collation`, `pg_description`, `pg_indexes`, plus `information_schema.{tables,columns,table_constraints,key_column_usage,referential_constraints,constraint_column_usage}` with full SQL `JOIN`, `= ANY(...)`, and Extended Query `Describe` support. |
| **Postgres Built-in Functions** | ✅ **Supported** | `version()`, `current_schema()`, `current_schemas()`, `current_database()`, `current_user`, `current_setting(...)`, `format_type()`, `pg_get_expr()`, `obj_description()`, `col_description()`, `pg_table_is_visible()`. |
| **Window Functions (`OVER()`)** | ✅ **Supported** | `ROW_NUMBER()`, `RANK()`, `DENSE_RANK()`, `SUM()`, `AVG()`, `COUNT()`, `MIN()`, `MAX()`, `LAG()`, and `LEAD()` with `OVER (PARTITION BY ... ORDER BY ...)`. |
| **Common Table Expressions (`WITH` / `WITH RECURSIVE`)** | ✅ **Supported** | Non-recursive chained CTEs and `WITH RECURSIVE` fixed-point iterative CTEs with safety depth guards (`tapisaurus-query/src/cte_window.rs`). |
| **Materialized Views & `RETURNING`** | ✅ **Supported** | `CREATE / REFRESH / DROP MATERIALIZED VIEW` (persisted across restarts) and `INSERT / UPDATE / DELETE ... RETURNING * | cols`. |
| **Foreign Key Referential Actions** | ✅ **Supported** | Automatic `ON DELETE CASCADE`, `ON DELETE RESTRICT`, and `ON DELETE SET NULL` enforcement across related collections. |
| **Atomic Multi-Key Transactions** | ✅ **Supported** | Single group-commit `StorageEngine::write_batch` WAL flush (`TxnBegin` + ops + `TxnCommit`), RAII `QueryMemoryGovernor`, and Raft quorum replication with transparent Follower-to-Leader forwarding. |
| **Procedural Languages (PL/pgSQL)** | ❌ **Non-Goal** | Procedural stored languages run inside TapisaurusDB are not planned; use native microservices or Rust embedded modules. |
| **Postgres Logical Replication Stream** | 🟡 **Alternative** | TapisaurusDB uses native WebSocket/gRPC CDC Streams instead of Postgres WAL logical decoding. |

---

## 🍃 2. MongoDB Wire Protocol (Port 27017)

TapisaurusDB natively parses incoming BSON payloads over TCP Port 27017 using **OP_MSG (OpCode 2013)** and **OP_QUERY (OpCode 2004)**.

### Compatibility Status:
* **CRUD Operations:** ✅ 92%
* **Query Selectors:** ✅ 85%
* **Index Management:** ✅ 90%
* **Administrative Commands:** ✅ 85%
* **Aggregation Pipeline:** 🟡 45% (Core stages supported; multi-stage subqueries in roadmap)

### Feature Breakdown:

| Feature / Command | Status | Detailed Description |
|:---|:---:|:---|
| **Handshake & Hello** | ✅ **Supported** | `isMaster`, `hello`, `ping`, client driver metadata negotiation. |
| **Authentication** | ✅ **Supported** | SASL PLAIN and Argon2id challenge-response authentication. |
| **CRUD Commands** | ✅ **Supported** | `find`, `insert`, `update`, `delete`, `count`, `distinct`, `findAndModify`. |
| **Query Selectors** | ✅ **Supported** | `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin`, `$regex`, `$exists`, `$and`, `$or`. |
| **Update Operators** | ✅ **Supported** | `$set`, `$unset`, `$inc`, `$push`, `$pull`. |
| **Cursor Pagination** | ✅ **Supported** | Stateful server cursors with `getMore` and `killCursors`. |
| **Index Introspection** | ✅ **Supported** | `createIndexes`, `listIndexes`, `dropIndexes`. |
| **Database & Collection Admin** | ✅ **Supported** | `collStats`, `dbStats`, `serverStatus`, `renameCollection`, `connectionStatus`, `dropDatabase`, `drop`. |
| **Aggregation Pipeline** | 🟡 **Partial** | `$match`, `$project`, `$group`, `$sort`, `$limit`, `$skip`, `$count` fully functional. |
| **Complex Aggregations** | 🟡 **Planned (v0.3)** | Multi-database `$lookup`, `$facet`, `$graphLookup` in active development. |
| **Change Streams (`watch()`)** | ✅ **Alternative** | Native WebSocket real-time change stream available on Port 27018 (`/v1/collections/:name/stream`). |
| **GridFS** | ❌ **Non-Goal** | TapisaurusDB focuses on high-speed structured/vector data; object storage should use S3/MinIO. |

---

## 🐬 3. MySQL / MariaDB Wire Protocol (Port 3306)

TapisaurusDB provides wire compatibility for standard MySQL clients (v5.7 and v8.0 protocol).

### Compatibility Status:
* **Connection Handshake:** ✅ 95% (Protocol v10)
* **Standard DML / Queries:** ✅ 85%
* **Admin & Schema Reflection:** ✅ 80%
* **Prepared Statements Binary:** 🟡 50% (Text protocol primary; binary protocol partial)

### Feature Breakdown:

| Feature / Command | Status | Detailed Description |
|:---|:---:|:---|
| **Handshake Initialization** | ✅ **Supported** | Protocol version 10 handshake, capability flags negotiation, auth-plugin (`mysql_native_password` / cleartext). |
| **`COM_QUERY` (Text Protocol)** | ✅ **Supported** | Standard SQL execution (`SELECT`, `INSERT`, `UPDATE`, `DELETE`). |
| **`COM_PING` & `COM_QUIT`** | ✅ **Supported** | Connection keep-alive and graceful socket teardown. |
| **Metadata & Reflection** | ✅ **Supported** | `SHOW FULL TABLES`, `SHOW TABLES`, `SHOW DATABASES`, `SHOW COLUMNS FROM`, `SHOW CREATE TABLE` (PK + FK + column types), `SHOW TABLE STATUS`, `SHOW INDEX FROM`, `SHOW VARIABLES [LIKE ...]`, `DESCRIBE / DESC`, and full `information_schema.{tables,columns,statistics,table_constraints,key_column_usage,referential_constraints,schemata}` SQL evaluation. |
| **Laravel / PHP PDO Compatibility** | ✅ **Supported** | Standard Eloquent CRUD, table listings, and basic migration assertions. |
| **MySQL Binary Prepared (`COM_STMT_*`)**| 🟡 **Partial** | Parameter binding for basic types; complete binary type coverage scheduled for v0.2. |
| **Stored Procedures & Triggers** | ❌ **Non-Goal** | MySQL triggers and stored procedures not supported; handled via external microservices. |

---

## ⚡ 4. Native High-Performance Protocols (gRPC & REST)

TapisaurusDB's native interfaces offer the highest throughput with zero translation overhead:

| Gateway | Port | Transport | Capabilities |
|:---|:---:|:---:|:---|
| **gRPC** | `50051` | HTTP/2 + ProtoBuf | Zero-copy vector streaming, raw batch insertion, distributed cluster RPC, Ed25519 Bearer token auth. |
| **Redis RESP2/RESP3** | `6379` | TCP RESP2 / RESP3 | Drop-in Redis cache & data structures (`PING`, `HELLO 3`, `SET EX/PX/NX/XX`, `GET`, `INCR/DECR`, `MSET/MGET`, `HSET/HGET/HGETALL`, `LPUSH/RPUSH/LRANGE`, `ZADD/ZRANGE WITHSCORES`, `TTL/EXPIRE`, `KEYS`, `INFO`) at **51.0 µs** TCP loopback RTT. |
| **REST API & Embedded Studio** | `27018` | HTTP/1.1 + JSON | CRUD, atomic transactions, live `POST /v1/graph/rag` & `/v1/graph/analytics` (Louvain/PPR/Dijkstra/Bidirectional BFS), billion-scale `POST /v1/hyper/{table}/{ingest,aggregate,group-by}` (`TPSEG002` ALP/DoD/Bitpack), native `/v1/timeseries/*` & `/v1/spatial/*` (R-Tree + Hybrid Vector), `TapirSync`, Prometheus `/metrics`, and embedded `/studio/` workbench. |
| **WebSocket** | `27018` | WebSocket Bus | Real-time Change Data Capture (CDC), live query mutations, server broadcast. |

### Next-Gen v0.3.0 Engine Highlights (`TPSEG002`, PQ8/RaBitQ, CSR Graph, Time-Series, Spatial & RLS):
* **Lossless `TPSEG002` Columnar Codecs:** **ALP** (Float64), **Delta-of-Delta Bitpack** (Int64/Timestamps), and **Bitpacked Dictionary** + LZ4+CRC32 achieving **274.0× lossless compression** on 65,536-row segments (**33.2M rows/s** encode, **44.3M rows/s** decode) and **1.70 ms** Zone-Map pruned queries across **1.00 Billion rows**.
* **Next-Gen Vector Search:** HNSW (`56.8 µs`), SSD DiskANN, SSD IVF-EMEANS, **PQ8 ADC LUT** (32× compression, `63.7 µs`/2k×128D), **RaBitQ** (32× Hadamard unbiased quantizer), and **Adaptive Bitmap Pre-Filtered ANN** (`30.9 µs`, **100% recall** at low selectivity).
* **Zero-JSON CSR Graph & Specialized Engines:** **5.2 µs** Dijkstra SSSP, **67.3 µs** Bidirectional BFS, **1.71 ms** Louvain communities, **30.99M pts/s** Gorilla/ALP Time-Series (`14.2×` compression, `3.20 ms` `time_bucket`), and **33.0 µs** Spatial R-Tree `ST_DWithin` + Hybrid Spatial-Vector AI search.
* **Enterprise Security & Hardening:** **Row-Level Security (`RlsEngine`)** tenant isolation, zero-downtime AES-256-GCM **Key Rotation (`KeyRing`)**, fail-closed `TAPISAURUS_ENV=production` auth, Clock-Pro RAM cap (`TAPISAURUS_MAX_MEMORY_DOCUMENTS`), and atomic RAII `QueryMemoryGovernor`.

---

## 🧪 5. Verified Client Ecosystem & Tested Tools

The following clients, drivers, and frameworks have been empirically tested and verified against TapisaurusDB's multi-wire gateways:

### Command-Line & GUI Tools:
* ✅ **`psql`** (PostgreSQL CLI v14, v15, v16)
* ✅ **`mongosh`** (MongoDB Shell v2.x)
* ✅ **`mysql`** (MySQL Client CLI v8.0, MariaDB v10.x)
* ✅ **DBeaver Universal Database Tool** (Community Edition v23+)
* ✅ **TablePlus** (via PostgreSQL connection mode)
* ✅ **Postman** (REST API & WebSockets collection)

### ORMs & Application Frameworks:
* ✅ **Prisma ORM** (Introspection & CRUD via Postgres Wire)
* ✅ **Drizzle ORM** (PostgreSQL dialect)
* ✅ **SQLAlchemy** (Python, psycopg2 / psycopg3 driver)
* ✅ **PyMongo** (Python v4.x official driver)
* ✅ **Mongoose / Node.js mongodb driver** (JavaScript/TypeScript)
* ✅ **PHP PDO & Laravel Eloquent** (`DB_CONNECTION=mysql`)
* ✅ **LangGraph / LangChain** (PostgreSQL checkpointer & episodic memory)

---

## ⚠️ 6. Error Handling & Standards Compliance

TapisaurusDB adheres strictly to industry error specifications:
* When a PostgreSQL client executes an unsupported query feature, TapisaurusDB returns standard **`SQLSTATE 0A000` (FEATURE NOT SUPPORTED)** with an actionable error description rather than a silent failure or protocol crash.
* In MongoDB mode, unsupported aggregation pipeline stages emit MongoDB error code `115 (CommandNotSupported)` with links to the GitHub issue tracker.
* Connection failures due to authentication return **`SQLSTATE 28P01` (Invalid Password)** or Mongo code `18 (AuthFailed)`.

---

*For feature requests, edge-case compatibility reports, or driver verification questions, please open an issue on the [TapisaurusDB Issue Tracker](https://github.com/tapiruslab/TapisaurusDB/issues).*
