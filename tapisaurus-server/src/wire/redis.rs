//! # Native Redis RESP2 / RESP3 Wire Protocol Gateway (6th Native Protocol — Port 6379)
//!
//! Enables standard Redis clients (`redis-cli`, `ioredis`, `redis-py`, `go-redis`, `predis`)
//! to talk directly to TapisaurusDB with zero proxy overhead:
//! - Full streaming RESP2 / RESP3 parser (arrays, bulk strings, inline commands).
//! - Lock-free `DashMap` in-memory cache with per-key TTL (`EX`/`PX`), Strings, Hashes,
//!   Lists, and Sorted Sets (`ZADD`/`ZRANGE`/`ZSCORE`), plus optional WAL persistence.

use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tracing::{info, warn};

use tapisaurus_query::DatabaseContext;

#[derive(Debug, Clone, Serialize, Deserialize)]
enum RedisValue {
    String(Vec<u8>),
    Hash(HashMap<String, Vec<u8>>),
    List(VecDeque<Vec<u8>>),
    ZSet(Vec<(f64, String)>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedRedisEntry {
    value: RedisValue,
    expires_at_epoch_ms: Option<u64>,
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone)]
struct RedisEntry {
    value: RedisValue,
    expires_at: Option<Instant>,
}

impl RedisEntry {
    fn is_expired(&self) -> bool {
        self.expires_at.is_some_and(|t| Instant::now() >= t)
    }
}

/// Lock-free in-process Redis data store shared across RESP2/RESP3 connections.
#[derive(Debug, Default)]
pub struct RedisStore {
    entries: DashMap<String, RedisEntry>,
}

impl RedisStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Recover all persisted Redis Strings, Hashes, Lists, Sorted Sets, and active TTLs
    /// from TapisaurusDB's durable WAL/LSM storage on startup.
    pub fn recover_from_db(db: &DatabaseContext) -> Self {
        let store = Self::new();
        let Some(storage) = db.storage() else {
            return store;
        };
        let now_ms = now_epoch_ms();
        if let Ok(entries) = storage.prefix_scan(b"redis:v2:") {
            for (k_bytes, v_bytes) in entries {
                let Ok(k_str) = std::str::from_utf8(&k_bytes) else {
                    continue;
                };
                let Some(key) = k_str.strip_prefix("redis:v2:") else {
                    continue;
                };
                if let Ok(persisted) = serde_json::from_slice::<PersistedRedisEntry>(&v_bytes) {
                    let expires_at = match persisted.expires_at_epoch_ms {
                        Some(exp_ms) if exp_ms <= now_ms => {
                            let _ = storage.delete(&k_bytes);
                            continue;
                        }
                        Some(exp_ms) => {
                            Some(Instant::now() + Duration::from_millis(exp_ms - now_ms))
                        }
                        None => None,
                    };
                    store.entries.insert(
                        key.to_string(),
                        RedisEntry {
                            value: persisted.value,
                            expires_at,
                        },
                    );
                }
            }
        }
        store
    }

    fn persist_key(&self, key: &str, db: Option<&DatabaseContext>) {
        let Some(ctx) = db else {
            return;
        };
        let Some(storage) = ctx.storage() else {
            return;
        };
        if let Some(entry) = self.entries.get(key) {
            let expires_at_epoch_ms = entry.expires_at.map(|inst| {
                let rem = inst.saturating_duration_since(Instant::now());
                now_epoch_ms().saturating_add(rem.as_millis() as u64)
            });
            let persisted = PersistedRedisEntry {
                value: entry.value.clone(),
                expires_at_epoch_ms,
            };
            if let Ok(bytes) = serde_json::to_vec(&persisted) {
                let skey = format!("redis:v2:{key}");
                let _ = storage.put(skey.as_bytes(), &bytes);
            }
        }
    }

    fn delete_persisted_key(key: &str, db: Option<&DatabaseContext>) {
        if let Some(ctx) = db {
            if let Some(storage) = ctx.storage() {
                let skey = format!("redis:v2:{key}");
                let _ = storage.delete(skey.as_bytes());
            }
        }
    }

    fn get_valid(&self, key: &str) -> Option<RedisEntry> {
        let entry = self.entries.get(key)?;
        if entry.is_expired() {
            drop(entry);
            self.entries.remove(key);
            return None;
        }
        Some(entry.clone())
    }

    /// Execute a single parsed RESP command and return wire-encoded RESP response bytes.
    pub fn execute_command(&self, args: &[Vec<u8>], db: Option<&DatabaseContext>) -> Vec<u8> {
        if args.is_empty() {
            return resp_error("ERR empty command");
        }
        let cmd = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
        match cmd.as_str() {
            "PING" => {
                if args.len() > 1 {
                    resp_bulk(&args[1])
                } else {
                    resp_simple("PONG")
                }
            }
            "ECHO" => {
                if args.len() < 2 {
                    resp_error("ERR wrong number of arguments for 'echo' command")
                } else {
                    resp_bulk(&args[1])
                }
            }
            "HELLO" => {
                let proto = args
                    .get(1)
                    .and_then(|b| std::str::from_utf8(b).ok())
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(2);
                resp_array(&[
                    resp_bulk(b"server"),
                    resp_bulk(b"tapisaurusdb"),
                    resp_bulk(b"version"),
                    resp_bulk(env!("CARGO_PKG_VERSION").as_bytes()),
                    resp_bulk(b"proto"),
                    resp_int(proto),
                    resp_bulk(b"mode"),
                    resp_bulk(b"standalone"),
                ])
            }
            "COMMAND" | "CLIENT" => resp_simple("OK"),
            "INFO" => {
                let info = format!(
                    "# Server\r\nredis_version:7.2.0\r\ntapisaurus_version:{}\r\n# Keyspace\r\ndb0:keys={}\r\n",
                    env!("CARGO_PKG_VERSION"),
                    self.entries.len()
                );
                resp_bulk(info.as_bytes())
            }
            "DBSIZE" => resp_int(self.entries.len() as i64),
            "FLUSHDB" | "FLUSHALL" => {
                let keys: Vec<String> = self.entries.iter().map(|e| e.key().clone()).collect();
                self.entries.clear();
                for k in keys {
                    Self::delete_persisted_key(&k, db);
                }
                resp_simple("OK")
            }
            "SET" => {
                if args.len() < 3 {
                    return resp_error("ERR wrong number of arguments for 'set' command");
                }
                let key = String::from_utf8_lossy(&args[1]).to_string();
                let val = args[2].clone();
                let mut ttl: Option<Instant> = None;
                let mut nx = false;
                let mut xx = false;
                let mut i = 3;
                while i < args.len() {
                    let opt = String::from_utf8_lossy(&args[i]).to_ascii_uppercase();
                    match opt.as_str() {
                        "EX" if i + 1 < args.len() => {
                            if let Ok(secs) = String::from_utf8_lossy(&args[i + 1]).parse::<u64>() {
                                ttl = Some(Instant::now() + Duration::from_secs(secs));
                            }
                            i += 2;
                        }
                        "PX" if i + 1 < args.len() => {
                            if let Ok(ms) = String::from_utf8_lossy(&args[i + 1]).parse::<u64>() {
                                ttl = Some(Instant::now() + Duration::from_millis(ms));
                            }
                            i += 2;
                        }
                        "NX" => {
                            nx = true;
                            i += 1;
                        }
                        "XX" => {
                            xx = true;
                            i += 1;
                        }
                        _ => i += 1,
                    }
                }
                let exists = self.get_valid(&key).is_some();
                if (nx && exists) || (xx && !exists) {
                    return resp_null();
                }
                self.entries.insert(
                    key.clone(),
                    RedisEntry {
                        value: RedisValue::String(val),
                        expires_at: ttl,
                    },
                );
                self.persist_key(&key, db);
                resp_simple("OK")
            }
            "GET" => {
                if args.len() < 2 {
                    return resp_error("ERR wrong number of arguments for 'get' command");
                }
                let key = String::from_utf8_lossy(&args[1]);
                match self.get_valid(&key) {
                    Some(RedisEntry {
                        value: RedisValue::String(v),
                        ..
                    }) => resp_bulk(&v),
                    Some(_) => resp_error(
                        "WRONGTYPE Operation against a key holding the wrong kind of value",
                    ),
                    None => resp_null(),
                }
            }
            "DEL" => {
                let mut removed = 0i64;
                for arg in &args[1..] {
                    let key = String::from_utf8_lossy(arg);
                    if self.entries.remove(key.as_ref()).is_some() {
                        removed += 1;
                    }
                    Self::delete_persisted_key(&key, db);
                }
                resp_int(removed)
            }
            "EXISTS" => {
                let mut count = 0i64;
                for arg in &args[1..] {
                    let key = String::from_utf8_lossy(arg);
                    if self.get_valid(&key).is_some() {
                        count += 1;
                    }
                }
                resp_int(count)
            }
            "INCR" | "DECR" | "INCRBY" => {
                if args.len() < 2 {
                    return resp_error("ERR wrong number of arguments");
                }
                let delta: i64 = match cmd.as_str() {
                    "INCR" => 1,
                    "DECR" => -1,
                    _ => match args
                        .get(2)
                        .and_then(|b| std::str::from_utf8(b).ok())
                        .and_then(|s| s.parse::<i64>().ok())
                    {
                        Some(d) => d,
                        None => return resp_error("ERR value is not an integer or out of range"),
                    },
                };
                let key = String::from_utf8_lossy(&args[1]).to_string();
                let current = match self.get_valid(&key) {
                    Some(RedisEntry {
                        value: RedisValue::String(v),
                        ..
                    }) => match std::str::from_utf8(&v)
                        .ok()
                        .and_then(|s| s.parse::<i64>().ok())
                    {
                        Some(n) => n,
                        None => return resp_error("ERR value is not an integer or out of range"),
                    },
                    Some(_) => {
                        return resp_error(
                            "WRONGTYPE Operation against a key holding the wrong kind of value",
                        )
                    }
                    None => 0,
                };
                let next = current.saturating_add(delta);
                self.entries.insert(
                    key.clone(),
                    RedisEntry {
                        value: RedisValue::String(next.to_string().into_bytes()),
                        expires_at: None,
                    },
                );
                self.persist_key(&key, db);
                resp_int(next)
            }
            "MSET" => {
                if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
                    return resp_error("ERR wrong number of arguments for 'mset' command");
                }
                let mut i = 1;
                while i + 1 < args.len() {
                    let k = String::from_utf8_lossy(&args[i]).to_string();
                    let v = args[i + 1].clone();
                    self.entries.insert(
                        k.clone(),
                        RedisEntry {
                            value: RedisValue::String(v),
                            expires_at: None,
                        },
                    );
                    self.persist_key(&k, db);
                    i += 2;
                }
                resp_simple("OK")
            }
            "MGET" => {
                let mut out = Vec::with_capacity(args.len().saturating_sub(1));
                for arg in &args[1..] {
                    let k = String::from_utf8_lossy(arg);
                    match self.get_valid(&k) {
                        Some(RedisEntry {
                            value: RedisValue::String(v),
                            ..
                        }) => out.push(resp_bulk(&v)),
                        _ => out.push(resp_null()),
                    }
                }
                resp_array(&out)
            }
            "EXPIRE" | "PEXPIRE" => {
                if args.len() < 3 {
                    return resp_error("ERR wrong number of arguments");
                }
                let key = String::from_utf8_lossy(&args[1]);
                let Ok(dur_val) = String::from_utf8_lossy(&args[2]).parse::<u64>() else {
                    return resp_error("ERR value is not an integer or out of range");
                };
                let dur = if cmd == "EXPIRE" {
                    Duration::from_secs(dur_val)
                } else {
                    Duration::from_millis(dur_val)
                };
                if let Some(mut entry) = self.entries.get_mut(key.as_ref()) {
                    entry.expires_at = Some(Instant::now() + dur);
                    drop(entry);
                    self.persist_key(&key, db);
                    resp_int(1)
                } else {
                    resp_int(0)
                }
            }
            "TTL" | "PTTL" => {
                if args.len() < 2 {
                    return resp_error("ERR wrong number of arguments");
                }
                let key = String::from_utf8_lossy(&args[1]);
                match self.get_valid(&key) {
                    None => resp_int(-2),
                    Some(RedisEntry {
                        expires_at: None, ..
                    }) => resp_int(-1),
                    Some(RedisEntry {
                        expires_at: Some(exp),
                        ..
                    }) => {
                        let rem = exp.saturating_duration_since(Instant::now());
                        if cmd == "TTL" {
                            resp_int(rem.as_secs() as i64)
                        } else {
                            resp_int(rem.as_millis() as i64)
                        }
                    }
                }
            }
            "HSET" => {
                if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
                    return resp_error("ERR wrong number of arguments for 'hset' command");
                }
                let key = String::from_utf8_lossy(&args[1]).to_string();
                let added = {
                    let mut entry = self
                        .entries
                        .entry(key.clone())
                        .or_insert_with(|| RedisEntry {
                            value: RedisValue::Hash(HashMap::new()),
                            expires_at: None,
                        });
                    let RedisValue::Hash(ref mut map) = entry.value else {
                        return resp_error(
                            "WRONGTYPE Operation against a key holding the wrong kind of value",
                        );
                    };
                    let mut added = 0i64;
                    let mut i = 2;
                    while i + 1 < args.len() {
                        let f = String::from_utf8_lossy(&args[i]).to_string();
                        if map.insert(f, args[i + 1].clone()).is_none() {
                            added += 1;
                        }
                        i += 2;
                    }
                    added
                };
                self.persist_key(&key, db);
                resp_int(added)
            }
            "HGET" => {
                if args.len() < 3 {
                    return resp_error("ERR wrong number of arguments for 'hget' command");
                }
                let key = String::from_utf8_lossy(&args[1]);
                let field = String::from_utf8_lossy(&args[2]);
                match self.get_valid(&key) {
                    Some(RedisEntry {
                        value: RedisValue::Hash(map),
                        ..
                    }) => match map.get(field.as_ref()) {
                        Some(v) => resp_bulk(v),
                        None => resp_null(),
                    },
                    Some(_) => resp_error(
                        "WRONGTYPE Operation against a key holding the wrong kind of value",
                    ),
                    None => resp_null(),
                }
            }
            "HGETALL" => {
                if args.len() < 2 {
                    return resp_error("ERR wrong number of arguments for 'hgetall' command");
                }
                let key = String::from_utf8_lossy(&args[1]);
                match self.get_valid(&key) {
                    Some(RedisEntry {
                        value: RedisValue::Hash(map),
                        ..
                    }) => {
                        let mut out = Vec::with_capacity(map.len() * 2);
                        for (k, v) in map {
                            out.push(resp_bulk(k.as_bytes()));
                            out.push(resp_bulk(&v));
                        }
                        resp_array(&out)
                    }
                    Some(_) => resp_error(
                        "WRONGTYPE Operation against a key holding the wrong kind of value",
                    ),
                    None => resp_array(&[]),
                }
            }
            "LPUSH" | "RPUSH" => {
                if args.len() < 3 {
                    return resp_error("ERR wrong number of arguments");
                }
                let key = String::from_utf8_lossy(&args[1]).to_string();
                let new_len = {
                    let mut entry = self
                        .entries
                        .entry(key.clone())
                        .or_insert_with(|| RedisEntry {
                            value: RedisValue::List(VecDeque::new()),
                            expires_at: None,
                        });
                    let RedisValue::List(ref mut list) = entry.value else {
                        return resp_error(
                            "WRONGTYPE Operation against a key holding the wrong kind of value",
                        );
                    };
                    for val in &args[2..] {
                        if cmd == "LPUSH" {
                            list.push_front(val.clone());
                        } else {
                            list.push_back(val.clone());
                        }
                    }
                    list.len() as i64
                };
                self.persist_key(&key, db);
                resp_int(new_len)
            }
            "LRANGE" => {
                if args.len() < 4 {
                    return resp_error("ERR wrong number of arguments for 'lrange' command");
                }
                let key = String::from_utf8_lossy(&args[1]);
                let start = String::from_utf8_lossy(&args[2])
                    .parse::<isize>()
                    .unwrap_or(0);
                let stop = String::from_utf8_lossy(&args[3])
                    .parse::<isize>()
                    .unwrap_or(-1);
                match self.get_valid(&key) {
                    Some(RedisEntry {
                        value: RedisValue::List(list),
                        ..
                    }) => {
                        let len = list.len() as isize;
                        if len == 0 {
                            return resp_array(&[]);
                        }
                        let s = if start < 0 {
                            (len + start).max(0)
                        } else {
                            start
                        } as usize;
                        let e = if stop < 0 { len + stop } else { stop }.min(len - 1);
                        if s as isize > e {
                            return resp_array(&[]);
                        }
                        let items: Vec<Vec<u8>> = list
                            .iter()
                            .skip(s)
                            .take((e as usize) - s + 1)
                            .map(|v| resp_bulk(v))
                            .collect();
                        resp_array(&items)
                    }
                    Some(_) => resp_error(
                        "WRONGTYPE Operation against a key holding the wrong kind of value",
                    ),
                    None => resp_array(&[]),
                }
            }
            "ZADD" => {
                if args.len() < 4 || !(args.len() - 2).is_multiple_of(2) {
                    return resp_error("ERR wrong number of arguments for 'zadd' command");
                }
                let key = String::from_utf8_lossy(&args[1]).to_string();
                let added = {
                    let mut entry = self
                        .entries
                        .entry(key.clone())
                        .or_insert_with(|| RedisEntry {
                            value: RedisValue::ZSet(Vec::new()),
                            expires_at: None,
                        });
                    let RedisValue::ZSet(ref mut zset) = entry.value else {
                        return resp_error(
                            "WRONGTYPE Operation against a key holding the wrong kind of value",
                        );
                    };
                    let mut added = 0i64;
                    let mut i = 2;
                    while i + 1 < args.len() {
                        let Ok(score) = String::from_utf8_lossy(&args[i]).parse::<f64>() else {
                            return resp_error("ERR value is not a valid float");
                        };
                        let member = String::from_utf8_lossy(&args[i + 1]).to_string();
                        if let Some(pos) = zset.iter().position(|(_, m)| m == &member) {
                            zset[pos].0 = score;
                        } else {
                            zset.push((score, member));
                            added += 1;
                        }
                        i += 2;
                    }
                    zset.sort_by(|a, b| {
                        a.0.partial_cmp(&b.0)
                            .unwrap_or(Ordering::Equal)
                            .then_with(|| a.1.cmp(&b.1))
                    });
                    added
                };
                self.persist_key(&key, db);
                resp_int(added)
            }
            "ZRANGE" => {
                if args.len() < 4 {
                    return resp_error("ERR wrong number of arguments for 'zrange' command");
                }
                let key = String::from_utf8_lossy(&args[1]);
                let start = String::from_utf8_lossy(&args[2])
                    .parse::<isize>()
                    .unwrap_or(0);
                let stop = String::from_utf8_lossy(&args[3])
                    .parse::<isize>()
                    .unwrap_or(-1);
                let with_scores = args
                    .get(4)
                    .is_some_and(|b| String::from_utf8_lossy(b).eq_ignore_ascii_case("WITHSCORES"));
                match self.get_valid(&key) {
                    Some(RedisEntry {
                        value: RedisValue::ZSet(zset),
                        ..
                    }) => {
                        let len = zset.len() as isize;
                        if len == 0 {
                            return resp_array(&[]);
                        }
                        let s = if start < 0 {
                            (len + start).max(0)
                        } else {
                            start
                        } as usize;
                        let e = if stop < 0 { len + stop } else { stop }.min(len - 1);
                        if s as isize > e {
                            return resp_array(&[]);
                        }
                        let mut items = Vec::new();
                        for (score, member) in zset.iter().skip(s).take((e as usize) - s + 1) {
                            items.push(resp_bulk(member.as_bytes()));
                            if with_scores {
                                items.push(resp_bulk(score.to_string().as_bytes()));
                            }
                        }
                        resp_array(&items)
                    }
                    Some(_) => resp_error(
                        "WRONGTYPE Operation against a key holding the wrong kind of value",
                    ),
                    None => resp_array(&[]),
                }
            }
            "KEYS" => {
                let pattern = args
                    .get(1)
                    .map(|b| String::from_utf8_lossy(b).to_string())
                    .unwrap_or_else(|| "*".to_string());
                let mut matched = Vec::new();
                for entry in self.entries.iter() {
                    if entry.value().is_expired() {
                        continue;
                    }
                    let k = entry.key();
                    let ok = if pattern == "*" {
                        true
                    } else if let Some(prefix) = pattern.strip_suffix('*') {
                        k.starts_with(prefix)
                    } else {
                        k == &pattern
                    };
                    if ok {
                        matched.push(resp_bulk(k.as_bytes()));
                    }
                }
                resp_array(&matched)
            }
            "QUIT" => resp_simple("OK"),
            other => resp_error(&format!("ERR unknown command '{other}'")),
        }
    }
}

fn resp_simple(msg: &str) -> Vec<u8> {
    format!("+{msg}\r\n").into_bytes()
}

fn resp_error(msg: &str) -> Vec<u8> {
    format!("-{msg}\r\n").into_bytes()
}

fn resp_int(v: i64) -> Vec<u8> {
    format!(":{v}\r\n").into_bytes()
}

fn resp_null() -> Vec<u8> {
    b"$-1\r\n".to_vec()
}

fn resp_bulk(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() + 16);
    out.extend_from_slice(format!("${}\r\n", data.len()).as_bytes());
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
    out
}

fn resp_array(encoded_items: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(format!("*{}\r\n", encoded_items.len()).as_bytes());
    for item in encoded_items {
        out.extend_from_slice(item);
    }
    out
}

/// Read one RESP2/RESP3 array or inline command from a buffered TCP stream.
async fn read_resp_command<R: AsyncBufReadExt + AsyncReadExt + Unpin>(
    reader: &mut R,
) -> Result<Option<Vec<Vec<u8>>>, std::io::Error> {
    let mut first_line = String::new();
    let n = reader.read_line(&mut first_line).await?;
    if n == 0 {
        return Ok(None);
    }
    let trimmed = first_line.trim_end_matches(['\r', '\n']);
    if trimmed.is_empty() {
        return Ok(Some(Vec::new()));
    }
    if let Some(count_str) = trimmed.strip_prefix('*') {
        let count: usize = count_str.parse().unwrap_or(0).min(1024);
        let mut args = Vec::with_capacity(count);
        for _ in 0..count {
            let mut len_line = String::new();
            if reader.read_line(&mut len_line).await? == 0 {
                return Ok(None);
            }
            let len_trimmed = len_line.trim_end_matches(['\r', '\n']);
            let byte_len: usize = len_trimmed
                .strip_prefix('$')
                .and_then(|s| s.parse().ok())
                .unwrap_or(0)
                .min(16 * 1024 * 1024);
            let mut buf = vec![0u8; byte_len + 2]; // payload + \r\n
            reader.read_exact(&mut buf).await?;
            buf.truncate(byte_len);
            args.push(buf);
        }
        Ok(Some(args))
    } else {
        // Inline command (e.g. `PING\r\n` or `SET foo bar\r\n`)
        let args = trimmed
            .split_whitespace()
            .map(|s| s.as_bytes().to_vec())
            .collect();
        Ok(Some(args))
    }
}

async fn handle_redis_client(stream: TcpStream, store: Arc<RedisStore>, db: Arc<DatabaseContext>) {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    loop {
        match read_resp_command(&mut reader).await {
            Ok(Some(args)) if args.is_empty() => continue,
            Ok(Some(args)) => {
                let is_quit = args[0].eq_ignore_ascii_case(b"QUIT");
                let response = store.execute_command(&args, Some(db.as_ref()));
                if write_half.write_all(&response).await.is_err() {
                    break;
                }
                if is_quit {
                    break;
                }
            }
            Ok(None) => break,
            Err(e) => {
                warn!("Redis RESP client read error: {e}");
                break;
            }
        }
    }
}

/// Start the native Redis RESP2/RESP3 TCP wire server on `addr` (e.g. `127.0.0.1:6379`).
pub async fn run_redis_server(addr: &str, db: Arc<DatabaseContext>) -> std::io::Result<()> {
    let (_tx, rx) = broadcast::channel::<()>(1);
    run_redis_server_with_shutdown(addr, db, rx).await
}

/// Start the native Redis RESP2/RESP3 TCP wire server with graceful shutdown support.
pub async fn run_redis_server_with_shutdown(
    addr: &str,
    db: Arc<DatabaseContext>,
    mut shutdown: broadcast::Receiver<()>,
) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    let store = Arc::new(RedisStore::recover_from_db(db.as_ref()));
    info!("Redis RESP2/RESP3 Wire Gateway listening on {addr}");

    loop {
        tokio::select! {
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, _peer)) => {
                        let st = store.clone();
                        let ctx = db.clone();
                        tokio::spawn(async move {
                            handle_redis_client(stream, st, ctx).await;
                        });
                    }
                    Err(e) => warn!("Redis accept error: {e}"),
                }
            }
            _ = shutdown.recv() => {
                info!("Redis RESP2/RESP3 Wire Gateway shutting down");
                break;
            }
        }
    }
    Ok(())
}
