//! # Compressed Sparse Row (`TPCSR001`) Native Binary Graph Engine
//!
//! Contiguous cache-friendly adjacency representation for million-edge traversals:
//! - Neighbors of vertex `u` are stored contiguously at `targets[offsets[u]..offsets[u+1]]`.
//! - Dictionary-encoded relation codes (`u32`) eliminate per-edge String allocations & hashing.
//! - Compact binary `TPCSR001` snapshot codec with CRC32 integrity verification (zero JSON overhead).

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, VecDeque};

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
            for (u, &rank) in ranks.iter().enumerate() {
                let start = self.offsets[u] as usize;
                let end = self.offsets[u + 1] as usize;
                let deg = end - start;
                if deg == 0 {
                    dangling_sum += rank;
                } else {
                    let contrib = damping * rank / deg as f32;
                    for &target in &self.targets[start..end] {
                        next[target as usize] += contrib;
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

        let mut scored: Vec<(String, f32)> = self.node_ids.iter().cloned().zip(ranks).collect();
        scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(Ordering::Equal));
        scored
    }

    /// Build reverse (incoming) adjacency CSR `(rev_offsets, rev_sources)` in O(V + E).
    fn build_reverse_adjacency(&self) -> (Vec<u32>, Vec<u32>) {
        let n = self.node_ids.len();
        let mut counts = vec![0u32; n];
        for &t in &self.targets {
            counts[t as usize] += 1;
        }
        let mut rev_offsets = vec![0u32; n + 1];
        for i in 0..n {
            rev_offsets[i + 1] = rev_offsets[i] + counts[i];
        }
        let mut rev_sources = vec![0u32; self.targets.len()];
        let mut cursor = rev_offsets[..n].to_vec();
        for u in 0..n {
            let start = self.offsets[u] as usize;
            let end = self.offsets[u + 1] as usize;
            for &v in &self.targets[start..end] {
                let pos = cursor[v as usize] as usize;
                rev_sources[pos] = u as u32;
                cursor[v as usize] += 1;
            }
        }
        (rev_offsets, rev_sources)
    }

    /// **Bidirectional BFS Shortest Path** on integer CSR arrays (10x-100x faster than single-side BFS).
    pub fn shortest_path_bidirectional(
        &self,
        start_id: &str,
        target_id: &str,
    ) -> Option<Vec<String>> {
        let &start = self.id_to_idx.get(start_id)?;
        let &target = self.id_to_idx.get(target_id)?;
        if start == target {
            return Some(vec![self.node_ids[start as usize].clone()]);
        }
        let n = self.node_ids.len();
        let (rev_offsets, rev_sources) = self.build_reverse_adjacency();

        let mut fwd_parent: Vec<u32> = vec![u32::MAX; n];
        let mut bwd_parent: Vec<u32> = vec![u32::MAX; n];
        fwd_parent[start as usize] = start;
        bwd_parent[target as usize] = target;

        let mut fwd_q = VecDeque::new();
        let mut bwd_q = VecDeque::new();
        fwd_q.push_back(start);
        bwd_q.push_back(target);

        let mut meeting: Option<u32> = None;

        while !fwd_q.is_empty() && !bwd_q.is_empty() {
            if fwd_q.len() <= bwd_q.len() {
                let level_len = fwd_q.len();
                for _ in 0..level_len {
                    let u = fwd_q.pop_front().unwrap();
                    let s = self.offsets[u as usize] as usize;
                    let e = self.offsets[u as usize + 1] as usize;
                    for &v in &self.targets[s..e] {
                        if fwd_parent[v as usize] == u32::MAX {
                            fwd_parent[v as usize] = u;
                            if bwd_parent[v as usize] != u32::MAX {
                                meeting = Some(v);
                                break;
                            }
                            fwd_q.push_back(v);
                        }
                    }
                    if meeting.is_some() {
                        break;
                    }
                }
            } else {
                let level_len = bwd_q.len();
                for _ in 0..level_len {
                    let v = bwd_q.pop_front().unwrap();
                    let s = rev_offsets[v as usize] as usize;
                    let e = rev_offsets[v as usize + 1] as usize;
                    for &u in &rev_sources[s..e] {
                        if bwd_parent[u as usize] == u32::MAX {
                            bwd_parent[u as usize] = v;
                            if fwd_parent[u as usize] != u32::MAX {
                                meeting = Some(u);
                                break;
                            }
                            bwd_q.push_back(u);
                        }
                    }
                    if meeting.is_some() {
                        break;
                    }
                }
            }
            if meeting.is_some() {
                break;
            }
        }

        let mid = meeting?;
        let mut left = Vec::new();
        let mut cur = mid;
        loop {
            left.push(cur);
            if cur == start {
                break;
            }
            cur = fwd_parent[cur as usize];
        }
        left.reverse();

        let mut cur_b = mid;
        while cur_b != target {
            cur_b = bwd_parent[cur_b as usize];
            left.push(cur_b);
        }

        Some(
            left.into_iter()
                .map(|idx| self.node_ids[idx as usize].clone())
                .collect(),
        )
    }

    /// **Weighted Dijkstra SSSP** on contiguous CSR edges.
    ///
    /// When `invert_similarity_weight` is `true`, edge cost is `1.0 / weight.max(1e-6)`
    /// (treating higher edge weights as stronger/closer links); otherwise cost is `weight.max(0.0)`.
    pub fn dijkstra_sssp(
        &self,
        start_id: &str,
        target_id: &str,
        invert_similarity_weight: bool,
    ) -> Option<(Vec<String>, f32)> {
        #[derive(Copy, Clone, PartialEq)]
        struct State {
            cost: f32,
            node: u32,
        }
        impl Eq for State {}
        impl Ord for State {
            fn cmp(&self, other: &Self) -> Ordering {
                other
                    .cost
                    .partial_cmp(&self.cost)
                    .unwrap_or(Ordering::Equal)
            }
        }
        impl PartialOrd for State {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }

        let &start = self.id_to_idx.get(start_id)?;
        let &target = self.id_to_idx.get(target_id)?;
        let n = self.node_ids.len();
        let mut dist = vec![f32::INFINITY; n];
        let mut parent = vec![u32::MAX; n];
        let mut heap = BinaryHeap::new();

        dist[start as usize] = 0.0;
        parent[start as usize] = start;
        heap.push(State {
            cost: 0.0,
            node: start,
        });

        while let Some(State { cost, node }) = heap.pop() {
            if node == target {
                break;
            }
            if cost > dist[node as usize] {
                continue;
            }
            let s = self.offsets[node as usize] as usize;
            let e = self.offsets[node as usize + 1] as usize;
            for edge_idx in s..e {
                let next = self.targets[edge_idx];
                let raw_w = self.weights[edge_idx];
                let step_cost = if invert_similarity_weight {
                    1.0 / raw_w.max(1e-6)
                } else {
                    raw_w.max(0.0)
                };
                let next_cost = cost + step_cost;
                if next_cost < dist[next as usize] {
                    dist[next as usize] = next_cost;
                    parent[next as usize] = node;
                    heap.push(State {
                        cost: next_cost,
                        node: next,
                    });
                }
            }
        }

        if !dist[target as usize].is_finite() {
            return None;
        }
        let mut path = Vec::new();
        let mut cur = target;
        loop {
            path.push(self.node_ids[cur as usize].clone());
            if cur == start {
                break;
            }
            cur = parent[cur as usize];
        }
        path.reverse();
        Some((path, dist[target as usize]))
    }

    /// **Personalized PageRank (PPR)** biased toward `seed_ids` — gold standard for GraphRAG relevance.
    pub fn personalized_pagerank(
        &self,
        seed_ids: &[&str],
        damping: f32,
        iterations: usize,
    ) -> Vec<(String, f32)> {
        let n = self.node_ids.len();
        if n == 0 {
            return Vec::new();
        }
        let mut teleport = vec![0.0f32; n];
        let mut valid_seeds = 0usize;
        for &sid in seed_ids {
            if let Some(&idx) = self.id_to_idx.get(sid) {
                teleport[idx as usize] += 1.0;
                valid_seeds += 1;
            }
        }
        if valid_seeds == 0 {
            return self.pagerank_fast(damping, iterations);
        }
        let inv_seeds = 1.0 / valid_seeds as f32;
        for t in &mut teleport {
            *t *= inv_seeds;
        }

        let mut ranks = teleport.clone();
        let mut next = vec![0.0f32; n];

        for _ in 0..iterations.max(1) {
            for i in 0..n {
                next[i] = (1.0 - damping) * teleport[i];
            }
            let mut dangling_sum = 0.0f32;
            for (u, &rank) in ranks.iter().enumerate() {
                let s = self.offsets[u] as usize;
                let e = self.offsets[u + 1] as usize;
                let deg = e - s;
                if deg == 0 {
                    dangling_sum += rank;
                } else {
                    let contrib = damping * rank / deg as f32;
                    for &v in &self.targets[s..e] {
                        next[v as usize] += contrib;
                    }
                }
            }
            if dangling_sum > 0.0 {
                let factor = damping * dangling_sum;
                for i in 0..n {
                    next[i] += factor * teleport[i];
                }
            }
            std::mem::swap(&mut ranks, &mut next);
        }

        let mut scored: Vec<(String, f32)> = self.node_ids.iter().cloned().zip(ranks).collect();
        scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(Ordering::Equal));
        scored
    }

    /// **Connected Components** via O(V + E) Disjoint-Set (Union-Find with path compression).
    pub fn connected_components(&self) -> Vec<Vec<String>> {
        let n = self.node_ids.len();
        if n == 0 {
            return Vec::new();
        }
        let mut parent: Vec<usize> = (0..n).collect();
        let mut rank = vec![0u8; n];

        fn find(parent: &mut [usize], mut x: usize) -> usize {
            while parent[x] != x {
                parent[x] = parent[parent[x]];
                x = parent[x];
            }
            x
        }

        for u in 0..n {
            let s = self.offsets[u] as usize;
            let e = self.offsets[u + 1] as usize;
            for &v in &self.targets[s..e] {
                let ru = find(&mut parent, u);
                let rv = find(&mut parent, v as usize);
                if ru != rv {
                    if rank[ru] < rank[rv] {
                        parent[ru] = rv;
                    } else if rank[ru] > rank[rv] {
                        parent[rv] = ru;
                    } else {
                        parent[rv] = ru;
                        rank[ru] += 1;
                    }
                }
            }
        }

        let mut groups: HashMap<usize, Vec<String>> = HashMap::new();
        for i in 0..n {
            let root = find(&mut parent, i);
            groups
                .entry(root)
                .or_default()
                .push(self.node_ids[i].clone());
        }
        let mut out: Vec<Vec<String>> = groups.into_values().collect();
        out.sort_by_key(|a| std::cmp::Reverse(a.len()));
        out
    }

    /// **Louvain Modularity Community Detection** (undirected projection) for Global GraphRAG clustering.
    pub fn louvain_communities(&self, max_passes: usize) -> HashMap<String, usize> {
        let n = self.node_ids.len();
        if n == 0 {
            return HashMap::new();
        }
        // Build symmetric weighted adjacency lists
        let mut adj: Vec<Vec<(usize, f32)>> = vec![Vec::new(); n];
        let mut two_m = 0.0f32;
        for u in 0..n {
            let s = self.offsets[u] as usize;
            let e = self.offsets[u + 1] as usize;
            for edge_idx in s..e {
                let v = self.targets[edge_idx] as usize;
                let w = self.weights[edge_idx].max(1e-4);
                adj[u].push((v, w));
                if u != v {
                    adj[v].push((u, w));
                }
                two_m += 2.0 * w;
            }
        }
        if two_m <= 0.0 {
            return self
                .node_ids
                .iter()
                .enumerate()
                .map(|(i, id)| (id.clone(), i))
                .collect();
        }

        let deg: Vec<f32> = adj
            .iter()
            .map(|nbrs| nbrs.iter().map(|&(_, w)| w).sum())
            .collect();
        let mut comm: Vec<usize> = (0..n).collect();
        let mut comm_tot: Vec<f32> = deg.clone();

        for _ in 0..max_passes.max(1) {
            let mut moved = false;
            for u in 0..n {
                let c_old = comm[u];
                let k_u = deg[u];
                comm_tot[c_old] -= k_u;

                let mut nbr_comm_weights: HashMap<usize, f32> = HashMap::new();
                for &(v, w) in &adj[u] {
                    if v != u {
                        *nbr_comm_weights.entry(comm[v]).or_insert(0.0) += w;
                    }
                }

                let mut best_c = c_old;
                let mut best_gain = 0.0f32;
                let old_in = *nbr_comm_weights.get(&c_old).unwrap_or(&0.0);
                let base_score = old_in - (comm_tot[c_old] * k_u) / two_m;

                for (&c_cand, &w_in) in &nbr_comm_weights {
                    let score = w_in - (comm_tot[c_cand] * k_u) / two_m;
                    let gain = score - base_score;
                    if gain > best_gain + 1e-6 {
                        best_gain = gain;
                        best_c = c_cand;
                    }
                }

                comm[u] = best_c;
                comm_tot[best_c] += k_u;
                if best_c != c_old {
                    moved = true;
                }
            }
            if !moved {
                break;
            }
        }

        // Renumber communities densely 0..K
        let mut remap: HashMap<usize, usize> = HashMap::new();
        let mut result = HashMap::with_capacity(n);
        for (i, id) in self.node_ids.iter().enumerate() {
            let next_id = remap.len();
            let cid = *remap.entry(comm[i]).or_insert(next_id);
            result.insert(id.clone(), cid);
        }
        result
    }

    /// **Triangle Count** on undirected projection using sorted adjacency intersection.
    pub fn triangle_count(&self) -> u64 {
        let n = self.node_ids.len();
        if n < 3 {
            return 0;
        }
        let mut adj: Vec<Vec<usize>> = vec![Vec::new(); n];
        for u in 0..n {
            let s = self.offsets[u] as usize;
            let e = self.offsets[u + 1] as usize;
            for &v_u32 in &self.targets[s..e] {
                let v = v_u32 as usize;
                if u != v {
                    adj[u].push(v);
                    adj[v].push(u);
                }
            }
        }
        for list in &mut adj {
            list.sort_unstable();
            list.dedup();
        }

        let mut triangles = 0u64;
        for u in 0..n {
            for &v in &adj[u] {
                if v <= u {
                    continue;
                }
                // Count common neighbors w > v via merge intersection
                let (mut i, mut j) = (0usize, 0usize);
                let a = &adj[u];
                let b = &adj[v];
                while i < a.len() && j < b.len() {
                    match a[i].cmp(&b[j]) {
                        Ordering::Less => i += 1,
                        Ordering::Greater => j += 1,
                        Ordering::Equal => {
                            if a[i] > v {
                                triangles += 1;
                            }
                            i += 1;
                            j += 1;
                        }
                    }
                }
            }
        }
        triangles
    }

    /// **K-Core Decomposition** (undirected coreness number per vertex).
    pub fn k_core_numbers(&self) -> HashMap<String, usize> {
        let n = self.node_ids.len();
        let mut adj: Vec<Vec<usize>> = vec![Vec::new(); n];
        for u in 0..n {
            let s = self.offsets[u] as usize;
            let e = self.offsets[u + 1] as usize;
            for &v_u32 in &self.targets[s..e] {
                let v = v_u32 as usize;
                if u != v {
                    adj[u].push(v);
                    adj[v].push(u);
                }
            }
        }
        for list in &mut adj {
            list.sort_unstable();
            list.dedup();
        }
        let mut deg: Vec<usize> = adj.iter().map(|l| l.len()).collect();
        let mut removed = vec![false; n];
        let mut core = vec![0usize; n];
        let mut remaining = n;
        let mut k = 0usize;

        while remaining > 0 {
            let mut changed = true;
            while changed {
                changed = false;
                for u in 0..n {
                    if !removed[u] && deg[u] <= k {
                        removed[u] = true;
                        core[u] = k;
                        remaining -= 1;
                        changed = true;
                        for &v in &adj[u] {
                            if !removed[v] {
                                deg[v] = deg[v].saturating_sub(1);
                            }
                        }
                    }
                }
            }
            k += 1;
        }

        self.node_ids
            .iter()
            .enumerate()
            .map(|(i, id)| (id.clone(), core[i]))
            .collect()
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
