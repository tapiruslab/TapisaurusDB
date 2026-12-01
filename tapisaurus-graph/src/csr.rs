//! # Compressed Sparse Row (`TPCSR001`) Native Binary Graph Engine
//!
//! Contiguous cache-friendly adjacency representation for million-edge traversals:
//! - Neighbors of vertex `u` are stored contiguously at `targets[offsets[u]..offsets[u+1]]`.
//! - Dictionary-encoded relation codes (`u32`) eliminate per-edge String allocations & hashing.
//! - Compact binary `TPCSR001` snapshot codec with CRC32 integrity verification (zero JSON overhead).

use std::collections::{HashMap, VecDeque};

use crate::graph::{Direction, GraphStore};

/// Magic header for compact binary CSR graph snapshots.
pub const CSR_BINARY_MAGIC: &[u8; 8] = b"TPCSR001";

/// Cache-friendly Compressed Sparse Row (CSR) graph representation.
#[derive(Debug, Clone, Default)]
pub struct CsrGraph {
    pub node_ids: Vec<String>,
    id_to_idx: HashMap<String, u32>,
    pub offsets: Vec<u32>,
    pub targets: Vec<u32>,
    pub weights: Vec<f32>,
    pub relation_dict: Vec<String>,
    pub edge_rel_codes: Vec<u32>,
}

impl CsrGraph {
    /// Compile a [`GraphStore`] into a contiguous CSR adjacency structure.
    pub fn from_graph_store(store: &GraphStore) -> Self {
        let mut node_ids: Vec<String> = store.all_vertex_ids();
        node_ids.sort();
        let mut id_to_idx = HashMap::with_capacity(node_ids.len());
        for (i, id) in node_ids.iter().enumerate() {
            id_to_idx.insert(id.clone(), i as u32);
        }

        let mut offsets = Vec::with_capacity(node_ids.len() + 1);
        let mut targets = Vec::new();
        let mut weights = Vec::new();
        let mut relation_dict: Vec<String> = Vec::new();
        let mut rel_lookup: HashMap<String, u32> = HashMap::new();
        let mut edge_rel_codes = Vec::new();

        offsets.push(0);
        for id in &node_ids {
            for edge in store.edges(id, Direction::Outgoing, None) {
                if let Some(&to_idx) = id_to_idx.get(&edge.to) {
                    let rel_code = if let Some(&code) = rel_lookup.get(&edge.relation) {
                        code
                    } else {
                        let code = relation_dict.len() as u32;
                        relation_dict.push(edge.relation.clone());
                        rel_lookup.insert(edge.relation.clone(), code);
                        code
                    };
                    targets.push(to_idx);
                    weights.push(edge.weight);
                    edge_rel_codes.push(rel_code);
                }
            }
            offsets.push(targets.len() as u32);
        }

        Self {
            node_ids,
            id_to_idx,
            offsets,
            targets,
            weights,
            relation_dict,
            edge_rel_codes,
        }
    }

    pub fn node_count(&self) -> usize {
        self.node_ids.len()
    }

    pub fn edge_count(&self) -> usize {
        self.targets.len()
    }

    /// Ultra-fast integer-indexed k-hop BFS traversal (zero String hashing in inner loop).
    pub fn k_hop_bfs_fast(
        &self,
        start_id: &str,
        max_depth: usize,
        relation_filter: Option<&str>,
    ) -> Vec<(String, usize)> {
        let Some(&start_idx) = self.id_to_idx.get(start_id) else {
            return Vec::new();
        };
        let filter_code = relation_filter.and_then(|r| {
            self.relation_dict
                .iter()
                .position(|x| x == r)
                .map(|i| i as u32)
        });
        if relation_filter.is_some() && filter_code.is_none() {
            return vec![(start_id.to_string(), 0)];
        }

        let n = self.node_ids.len();
        let mut visited = vec![false; n];
        let mut queue: VecDeque<(u32, usize)> = VecDeque::new();
        let mut results = Vec::new();

        visited[start_idx as usize] = true;
        queue.push_back((start_idx, 0));

        while let Some((u, depth)) = queue.pop_front() {
            results.push((self.node_ids[u as usize].clone(), depth));
            if depth >= max_depth {
                continue;
            }
            let start = self.offsets[u as usize] as usize;
            let end = self.offsets[u as usize + 1] as usize;
            for e_idx in start..end {
                if let Some(fc) = filter_code {
                    if self.edge_rel_codes[e_idx] != fc {
                        continue;
                    }
                }
                let v = self.targets[e_idx] as usize;
                if !visited[v] {
                    visited[v] = true;
                    queue.push_back((v as u32, depth + 1));
                }
            }
        }

        results
    }

    /// Cache-friendly contiguous PageRank over CSR arrays.
    pub fn pagerank_fast(&self, damping: f32, iterations: usize) -> Vec<(String, f32)> {
        let n = self.node_ids.len();
        if n == 0 {
            return Vec::new();
        }
        let inv_n = 1.0 / n as f32;
        let mut ranks = vec![inv_n; n];
        let mut next = vec![0.0f32; n];
        let base = (1.0 - damping) * inv_n;

        for _ in 0..iterations {
            next.fill(base);
            let mut dangling_sum = 0.0f32;
            for u in 0..n {
                let start = self.offsets[u] as usize;
                let end = self.offsets[u + 1] as usize;
                let deg = end - start;
                if deg == 0 {
                    dangling_sum += ranks[u];
                } else {
                    let contrib = damping * ranks[u] / deg as f32;
                    for e_idx in start..end {
                        next[self.targets[e_idx] as usize] += contrib;
                    }
                }
            }
            if dangling_sum > 0.0 {
                let share = damping * dangling_sum * inv_n;
                for r in &mut next {
                    *r += share;
                }
            }
            std::mem::swap(&mut ranks, &mut next);
        }

        let mut scored: Vec<(String, f32)> = self
            .node_ids
            .iter()
            .cloned()
            .zip(ranks)
            .collect();
        scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        scored
    }

    /// Serialize CSR graph to compact binary `TPCSR001` wire bytes with CRC32 checksum.
    pub fn to_binary_bytes(&self) -> Vec<u8> {
        let mut payload = Vec::with_capacity(
            32 + self.offsets.len() * 4 + self.targets.len() * 12 + self.node_ids.len() * 16,
        );
        payload.extend_from_slice(&(self.node_ids.len() as u32).to_le_bytes());
        payload.extend_from_slice(&(self.targets.len() as u32).to_le_bytes());
        payload.extend_from_slice(&(self.relation_dict.len() as u32).to_le_bytes());

        for id in &self.node_ids {
            let b = id.as_bytes();
            payload.extend_from_slice(&(b.len() as u32).to_le_bytes());
            payload.extend_from_slice(b);
        }
        for rel in &self.relation_dict {
            let b = rel.as_bytes();
            payload.extend_from_slice(&(b.len() as u32).to_le_bytes());
            payload.extend_from_slice(b);
        }
        for &o in &self.offsets {
            payload.extend_from_slice(&o.to_le_bytes());
        }
        for &t in &self.targets {
            payload.extend_from_slice(&t.to_le_bytes());
        }
        for &w in &self.weights {
            payload.extend_from_slice(&w.to_le_bytes());
        }
        for &rc in &self.edge_rel_codes {
            payload.extend_from_slice(&rc.to_le_bytes());
        }

        let crc = crc32fast::hash(&payload);
        let mut out = Vec::with_capacity(12 + payload.len());
        out.extend_from_slice(CSR_BINARY_MAGIC);
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&payload);
        out
    }

    /// Deserialize and CRC32-verify a `TPCSR001` binary snapshot.
    pub fn from_binary_bytes(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < 24 || &bytes[..8] != CSR_BINARY_MAGIC {
            return Err("Invalid TPCSR001 binary header".into());
        }
        let expected_crc = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        let payload = &bytes[12..];
        let actual_crc = crc32fast::hash(payload);
        if expected_crc != actual_crc {
            return Err(format!(
                "TPCSR001 CRC32 mismatch: expected {expected_crc:#x}, got {actual_crc:#x}"
            ));
        }

        let mut pos = 0usize;
        let read_u32 = |p: &mut usize| -> Result<u32, String> {
            if *p + 4 > payload.len() {
                return Err("Truncated TPCSR001 u32".into());
            }
            let v = u32::from_le_bytes(payload[*p..*p + 4].try_into().unwrap());
            *p += 4;
            Ok(v)
        };
        let read_str = |p: &mut usize| -> Result<String, String> {
            let len = read_u32(p)? as usize;
            if *p + len > payload.len() {
                return Err("Truncated TPCSR001 string".into());
            }
            let s = String::from_utf8(payload[*p..*p + len].to_vec())
                .map_err(|e| format!("Invalid UTF-8 in TPCSR001: {e}"))?;
            *p += len;
            Ok(s)
        };

        let n_nodes = read_u32(&mut pos)? as usize;
        let n_edges = read_u32(&mut pos)? as usize;
        let n_rels = read_u32(&mut pos)? as usize;

        let mut node_ids = Vec::with_capacity(n_nodes);
        let mut id_to_idx = HashMap::with_capacity(n_nodes);
        for i in 0..n_nodes {
            let id = read_str(&mut pos)?;
            id_to_idx.insert(id.clone(), i as u32);
            node_ids.push(id);
        }

        let mut relation_dict = Vec::with_capacity(n_rels);
        for _ in 0..n_rels {
            relation_dict.push(read_str(&mut pos)?);
        }

        let mut offsets = Vec::with_capacity(n_nodes + 1);
        for _ in 0..=n_nodes {
            offsets.push(read_u32(&mut pos)?);
        }
        let mut targets = Vec::with_capacity(n_edges);
        for _ in 0..n_edges {
            targets.push(read_u32(&mut pos)?);
        }
        let mut weights = Vec::with_capacity(n_edges);
        for _ in 0..n_edges {
            let bits = read_u32(&mut pos)?;
            weights.push(f32::from_bits(bits));
        }
        let mut edge_rel_codes = Vec::with_capacity(n_edges);
        for _ in 0..n_edges {
            edge_rel_codes.push(read_u32(&mut pos)?);
        }

        Ok(Self {
            node_ids,
            id_to_idx,
            offsets,
            targets,
            weights,
            relation_dict,
            edge_rel_codes,
        })
    }
}
