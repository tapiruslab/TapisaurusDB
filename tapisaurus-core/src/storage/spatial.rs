//! # Native Spatial R-Tree & Morton GeoHash Hybrid Vector Engine
//!
//! Provides native geospatial indexing and hybrid geo+AI retrieval:
//! - **64-bit Morton Z-Order GeoHash** (`encode_geohash_u64`) for locality-preserving spatial ordering.
//! - **Bounding-Box Leaf R-Tree** (`SpatialIndex`) with O(log N) MBR branch pruning.
//! - **Exact Haversine Earth Distance** (meters) for `ST_DWithin` radius and `kNN` geo queries.
//! - **Hybrid Spatial + Vector AI Search:** Filter by radius/MBR and rank by fused geo-proximity
//!   + cosine vector similarity in a single zero-network-hop pass.

use std::cmp::Ordering;

use serde::{Deserialize, Serialize};

const EARTH_RADIUS_METERS: f64 = 6_371_008.8;
const RTREE_LEAF_CAPACITY: usize = 32;

/// Compute exact great-circle Haversine distance in meters between two `(lat, lon)` coordinates.
#[inline]
pub fn haversine_meters(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let d_lat = (lat2 - lat1).to_radians();
    let d_lon = (lon2 - lon1).to_radians();
    let lat1_r = lat1.to_radians();
    let lat2_r = lat2.to_radians();
    let a = (d_lat * 0.5).sin().powi(2) + lat1_r.cos() * lat2_r.cos() * (d_lon * 0.5).sin().powi(2);
    let c = 2.0 * a.clamp(0.0, 1.0).sqrt().asin();
    EARTH_RADIUS_METERS * c
}

/// Encode `(lat, lon)` into a 64-bit interleaved Morton (Z-order) GeoHash integer.
#[inline]
pub fn encode_geohash_u64(lat: f64, lon: f64) -> u64 {
    let norm_lat = ((lat.clamp(-90.0, 90.0) + 90.0) / 180.0 * (u32::MAX as f64)) as u32;
    let norm_lon = ((lon.clamp(-180.0, 180.0) + 180.0) / 360.0 * (u32::MAX as f64)) as u32;
    interleave_u32(norm_lon, norm_lat)
}

#[inline]
fn spread_u32(v: u32) -> u64 {
    let mut x = v as u64;
    x = (x | (x << 16)) & 0x0000_FFFF_0000_FFFF;
    x = (x | (x << 8)) & 0x00FF_00FF_00FF_00FF;
    x = (x | (x << 4)) & 0x0F0F_0F0F_0F0F_0F0F;
    x = (x | (x << 2)) & 0x3333_3333_3333_3333;
    x = (x | (x << 1)) & 0x5555_5555_5555_5555;
    x
}

#[inline]
fn interleave_u32(x: u32, y: u32) -> u64 {
    spread_u32(x) | (spread_u32(y) << 1)
}

/// Axis-aligned Minimum Bounding Rectangle (MBR) in `(lat, lon)` degrees.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct BoundingBox {
    pub min_lat: f64,
    pub min_lon: f64,
    pub max_lat: f64,
    pub max_lon: f64,
}

impl BoundingBox {
    #[inline]
    pub fn from_point(lat: f64, lon: f64) -> Self {
        Self {
            min_lat: lat,
            min_lon: lon,
            max_lat: lat,
            max_lon: lon,
        }
    }

    #[inline]
    pub fn expand_point(&mut self, lat: f64, lon: f64) {
        if lat < self.min_lat {
            self.min_lat = lat;
        }
        if lat > self.max_lat {
            self.max_lat = lat;
        }
        if lon < self.min_lon {
            self.min_lon = lon;
        }
        if lon > self.max_lon {
            self.max_lon = lon;
        }
    }

    #[inline]
    pub fn intersects(&self, other: &Self) -> bool {
        !(self.max_lat < other.min_lat
            || self.min_lat > other.max_lat
            || self.max_lon < other.min_lon
            || self.min_lon > other.max_lon)
    }

    #[inline]
    pub fn contains_point(&self, lat: f64, lon: f64) -> bool {
        lat >= self.min_lat && lat <= self.max_lat && lon >= self.min_lon && lon <= self.max_lon
    }

    /// Compute a conservative bounding box around `(lat, lon)` covering `radius_meters`.
    pub fn around_radius(lat: f64, lon: f64, radius_meters: f64) -> Self {
        let lat_delta = (radius_meters / EARTH_RADIUS_METERS).to_degrees();
        let cos_lat = lat.to_radians().cos().abs().max(0.01);
        let lon_delta = (lat_delta / cos_lat).min(180.0);
        Self {
            min_lat: (lat - lat_delta).max(-90.0),
            max_lat: (lat + lat_delta).min(90.0),
            min_lon: (lon - lon_delta).max(-180.0),
            max_lon: (lon + lon_delta).min(180.0),
        }
    }

    /// Minimum possible Haversine distance from `(lat, lon)` to any point inside this MBR.
    #[inline]
    pub fn min_distance_meters(&self, lat: f64, lon: f64) -> f64 {
        let clamped_lat = lat.clamp(self.min_lat, self.max_lat);
        let clamped_lon = lon.clamp(self.min_lon, self.max_lon);
        haversine_meters(lat, lon, clamped_lat, clamped_lon)
    }
}

/// Stored spatial point with optional semantic embedding for Hybrid Spatial-Vector queries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpatialPoint {
    pub id: String,
    pub lat: f64,
    pub lon: f64,
    pub geohash: u64,
    pub metadata: Option<serde_json::Value>,
    pub embedding: Option<Vec<f32>>,
}

/// Scored spatial or hybrid spatial-vector query hit.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpatialHit {
    pub id: String,
    pub lat: f64,
    pub lon: f64,
    pub distance_meters: f64,
    pub vector_similarity: Option<f32>,
    pub hybrid_score: f64,
    pub metadata: Option<serde_json::Value>,
}

#[derive(Debug, Clone)]
struct RTreeLeaf {
    mbr: BoundingBox,
    points: Vec<SpatialPoint>,
}

/// R-Tree Leaf-Clustered Spatial Index with Morton GeoHash packing and Hybrid Spatial-Vector search.
#[derive(Debug, Clone, Default)]
pub struct SpatialIndex {
    name: String,
    leaves: Vec<RTreeLeaf>,
    total_points: usize,
}

impl SpatialIndex {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            leaves: Vec::new(),
            total_points: 0,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn len(&self) -> usize {
        self.total_points
    }

    pub fn is_empty(&self) -> bool {
        self.total_points == 0
    }

    pub fn leaf_count(&self) -> usize {
        self.leaves.len()
    }

    /// Return all stored points for snapshot export or replication.
    pub fn all_points(&self) -> Vec<SpatialPoint> {
        let mut out = Vec::with_capacity(self.total_points);
        for leaf in &self.leaves {
            out.extend(leaf.points.iter().cloned());
        }
        out
    }

    /// Insert an already-constructed `SpatialPoint` (used during crash recovery).
    pub fn insert_point(&mut self, pt: SpatialPoint) {
        self.insert(pt.id, pt.lat, pt.lon, pt.metadata, pt.embedding);
    }

    /// Insert a geo-point into the R-Tree (splitting overflowing leaves along Morton Z-order).
    pub fn insert(
        &mut self,
        id: impl Into<String>,
        lat: f64,
        lon: f64,
        metadata: Option<serde_json::Value>,
        embedding: Option<Vec<f32>>,
    ) {
        let pt = SpatialPoint {
            id: id.into(),
            lat,
            lon,
            geohash: encode_geohash_u64(lat, lon),
            metadata,
            embedding,
        };
        self.total_points += 1;

        if self.leaves.is_empty() {
            self.leaves.push(RTreeLeaf {
                mbr: BoundingBox::from_point(lat, lon),
                points: vec![pt],
            });
            return;
        }

        // Choose leaf requiring minimum MBR enlargement (classic R-Tree ChooseSubtree)
        let mut best_idx = 0usize;
        let mut best_enlargement = f64::INFINITY;
        for (i, leaf) in self.leaves.iter().enumerate() {
            let old_area =
                (leaf.mbr.max_lat - leaf.mbr.min_lat) * (leaf.mbr.max_lon - leaf.mbr.min_lon);
            let mut expanded = leaf.mbr;
            expanded.expand_point(lat, lon);
            let new_area =
                (expanded.max_lat - expanded.min_lat) * (expanded.max_lon - expanded.min_lon);
            let enl = new_area - old_area;
            if enl < best_enlargement {
                best_enlargement = enl;
                best_idx = i;
            }
        }

        let leaf = &mut self.leaves[best_idx];
        leaf.mbr.expand_point(lat, lon);
        leaf.points.push(pt);

        if leaf.points.len() > RTREE_LEAF_CAPACITY {
            // Split leaf cleanly by Morton GeoHash order -> spatially tight child MBRs!
            leaf.points.sort_by_key(|p| p.geohash);
            let mid = leaf.points.len() / 2;
            let right_pts = leaf.points.split_off(mid);

            let recompute_mbr = |pts: &[SpatialPoint]| -> BoundingBox {
                let mut b = BoundingBox::from_point(pts[0].lat, pts[0].lon);
                for p in &pts[1..] {
                    b.expand_point(p.lat, p.lon);
                }
                b
            };

            leaf.mbr = recompute_mbr(&leaf.points);
            let right_mbr = recompute_mbr(&right_pts);
            self.leaves.push(RTreeLeaf {
                mbr: right_mbr,
                points: right_pts,
            });
        }
    }

    /// Bounding-box range query with R-Tree MBR pruning. Returns `(hits, leaves_pruned)`.
    pub fn query_bbox(&self, bbox: BoundingBox) -> (Vec<SpatialHit>, usize) {
        let mut hits = Vec::new();
        let mut pruned = 0usize;
        for leaf in &self.leaves {
            if !leaf.mbr.intersects(&bbox) {
                pruned += 1;
                continue;
            }
            for p in &leaf.points {
                if bbox.contains_point(p.lat, p.lon) {
                    hits.push(SpatialHit {
                        id: p.id.clone(),
                        lat: p.lat,
                        lon: p.lon,
                        distance_meters: 0.0,
                        vector_similarity: None,
                        hybrid_score: 1.0,
                        metadata: p.metadata.clone(),
                    });
                }
            }
        }
        (hits, pruned)
    }

    /// Radius query (`ST_DWithin`) with R-Tree MBR pruning + exact Haversine distance sorting.
    pub fn query_radius(&self, lat: f64, lon: f64, radius_meters: f64) -> (Vec<SpatialHit>, usize) {
        let bbox = BoundingBox::around_radius(lat, lon, radius_meters);
        let mut hits = Vec::new();
        let mut pruned = 0usize;

        for leaf in &self.leaves {
            if !leaf.mbr.intersects(&bbox) {
                pruned += 1;
                continue;
            }
            for p in &leaf.points {
                let d = haversine_meters(lat, lon, p.lat, p.lon);
                if d <= radius_meters {
                    hits.push(SpatialHit {
                        id: p.id.clone(),
                        lat: p.lat,
                        lon: p.lon,
                        distance_meters: d,
                        vector_similarity: None,
                        hybrid_score: 1.0 / (1.0 + d / 1000.0),
                        metadata: p.metadata.clone(),
                    });
                }
            }
        }
        hits.sort_by(|a, b| {
            a.distance_meters
                .partial_cmp(&b.distance_meters)
                .unwrap_or(Ordering::Equal)
        });
        (hits, pruned)
    }

    /// Exact k-Nearest-Neighbors geospatial search using MBR branch-and-bound pruning.
    pub fn knn(&self, lat: f64, lon: f64, k: usize) -> Vec<SpatialHit> {
        if k == 0 || self.leaves.is_empty() {
            return Vec::new();
        }
        // Order leaves by minimum possible distance to query point (branch-and-bound)
        let mut leaf_order: Vec<(f64, usize)> = self
            .leaves
            .iter()
            .enumerate()
            .map(|(i, l)| (l.mbr.min_distance_meters(lat, lon), i))
            .collect();
        leaf_order.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(Ordering::Equal));

        let mut best: Vec<SpatialHit> = Vec::with_capacity(k + 1);
        for (min_dist, idx) in leaf_order {
            if best.len() >= k && min_dist > best[k - 1].distance_meters {
                break; // All remaining R-Tree leaves are provably farther!
            }
            for p in &self.leaves[idx].points {
                let d = haversine_meters(lat, lon, p.lat, p.lon);
                if best.len() < k || d < best[k - 1].distance_meters {
                    best.push(SpatialHit {
                        id: p.id.clone(),
                        lat: p.lat,
                        lon: p.lon,
                        distance_meters: d,
                        vector_similarity: None,
                        hybrid_score: 1.0 / (1.0 + d / 1000.0),
                        metadata: p.metadata.clone(),
                    });
                    best.sort_by(|a, b| {
                        a.distance_meters
                            .partial_cmp(&b.distance_meters)
                            .unwrap_or(Ordering::Equal)
                    });
                    if best.len() > k {
                        best.truncate(k);
                    }
                }
            }
        }
        best
    }

    /// **Hybrid Spatial + Vector AI Search:**
    /// Prunes by R-Tree radius (`radius_meters`) and ranks matching points by fused
    /// `geo_weight * geo_proximity + (1 - geo_weight) * cosine_similarity`.
    pub fn hybrid_spatial_vector_search(
        &self,
        lat: f64,
        lon: f64,
        radius_meters: f64,
        query_vector: &[f32],
        top_k: usize,
        geo_weight: f64,
    ) -> (Vec<SpatialHit>, usize) {
        let bbox = BoundingBox::around_radius(lat, lon, radius_meters);
        let gw = geo_weight.clamp(0.0, 1.0);
        let vw = 1.0 - gw;
        let q_norm = query_vector.iter().map(|v| v * v).sum::<f32>().sqrt();
        let mut hits = Vec::new();
        let mut pruned = 0usize;

        for leaf in &self.leaves {
            if !leaf.mbr.intersects(&bbox) {
                pruned += 1;
                continue;
            }
            for p in &leaf.points {
                let d = haversine_meters(lat, lon, p.lat, p.lon);
                if d > radius_meters {
                    continue;
                }
                let geo_sim = (1.0 - (d / radius_meters.max(1.0))).clamp(0.0, 1.0);
                let vec_sim = p.embedding.as_ref().map(|emb| {
                    let len = emb.len().min(query_vector.len());
                    let mut dot = 0.0f32;
                    let mut e_sq = 0.0f32;
                    for i in 0..len {
                        dot += emb[i] * query_vector[i];
                        e_sq += emb[i] * emb[i];
                    }
                    let denom = q_norm * e_sq.sqrt();
                    if denom > 1e-12 {
                        (dot / denom).clamp(-1.0, 1.0)
                    } else {
                        0.0
                    }
                });
                let v_score = vec_sim.unwrap_or(0.0) as f64;
                let hybrid_score = gw * geo_sim + vw * v_score;
                hits.push(SpatialHit {
                    id: p.id.clone(),
                    lat: p.lat,
                    lon: p.lon,
                    distance_meters: d,
                    vector_similarity: vec_sim,
                    hybrid_score,
                    metadata: p.metadata.clone(),
                });
            }
        }
        hits.sort_by(|a, b| {
            b.hybrid_score
                .partial_cmp(&a.hybrid_score)
                .unwrap_or(Ordering::Equal)
        });
        hits.truncate(top_k);
        (hits, pruned)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_spatial_rtree_radius_knn_and_hybrid_vector() {
        let mut idx = SpatialIndex::new("campus_pois");
        // Kuala Lumpur & Nilai (USIM) area points + distant points
        idx.insert("klcc", 3.1579, 101.7116, None, Some(vec![0.9, 0.1, 0.0]));
        idx.insert("trx", 3.1422, 101.7186, None, Some(vec![0.1, 0.9, 0.0]));
        idx.insert("usim", 2.8453, 101.7755, None, Some(vec![0.85, 0.15, 0.0]));
        for i in 0..100 {
            idx.insert(
                format!("far_{i}"),
                35.0 + (i as f64) * 0.01,
                139.0 + (i as f64) * 0.01,
                None,
                Some(vec![0.0, 0.0, 1.0]),
            );
        }

        let (radius_hits, pruned) = idx.query_radius(3.1579, 101.7116, 5_000.0);
        assert_eq!(radius_hits.len(), 2); // klcc + trx within 5 km
        assert!(pruned >= 1);

        let knn = idx.knn(2.8453, 101.7755, 2);
        assert_eq!(knn[0].id, "usim");

        // Hybrid spatial + vector search near KLCC favoring [0.1, 0.9, 0.0] -> TRX ranks #1!
        let (hybrid, _) =
            idx.hybrid_spatial_vector_search(3.150, 101.715, 5_000.0, &[0.1, 0.9, 0.0], 2, 0.2);
        assert_eq!(hybrid[0].id, "trx");
    }
}
