//! # High-Throughput Streaming Graph Analytics Engine
//!
//! Production-grade streaming graph processing infrastructure implementing:
//! - Exact & Reservoir-sampled Triangle Counting (TRIÈST / MASCOT algorithms with combinatorial correction)
//! - Incremental Connected Components via Disjoint-Set / Union-Find with path compression & union-by-rank
//! - High-Performance Streaming PageRank with dangling node redistribution
//! - Streaming Dynamic Community Detection via Label Propagation
//! - Bidirectional BFS Incremental Shortest Path and K-Hop Ego-Network Extraction
//! - Local & Global Clustering Coefficients
//! - Sliding Window Edge Management with lazy timestamp eviction and topological recomputation.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};

/// A single timestamped, directed edge arriving in the streaming graph engine.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamEdge {
    pub source: String,
    pub target: String,
    pub weight: f64,
    pub timestamp: u64,
}

impl StreamEdge {
    /// Creates a new weighted timestamped stream edge.
    pub fn new(
        source: impl Into<String>,
        target: impl Into<String>,
        weight: f64,
        timestamp: u64,
    ) -> Self {
        Self {
            source: source.into(),
            target: target.into(),
            weight,
            timestamp,
        }
    }

    /// Creates an unweighted edge with unit weight 1.0.
    pub fn unweighted(
        source: impl Into<String>,
        target: impl Into<String>,
        timestamp: u64,
    ) -> Self {
        Self::new(source, target, 1.0, timestamp)
    }

    /// Canonical representation for undirected comparisons (alphabetically ordered).
    pub fn canonical_pair(&self) -> (String, String) {
        if self.source <= self.target {
            (self.source.clone(), self.target.clone())
        } else {
            (self.target.clone(), self.source.clone())
        }
    }
}

/// High-speed deterministic 64-bit pseudo-random number generator (SplitMix64)
/// eliminating external crate dependencies while providing high-quality uniformity.
#[derive(Debug, Clone)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    pub fn new(seed: u64) -> Self {
        Self {
            state: if seed == 0 { 0x9E3779B97F4A7C15 } else { seed },
        }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }

    pub fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / ((1u64 << 53) as f64)
    }

    pub fn gen_range(&mut self, upper: usize) -> usize {
        if upper == 0 {
            0
        } else {
            (self.next_u64() % (upper as u64)) as usize
        }
    }
}

/// TRIÈST / MASCOT Reservoir Triangle Sampler for massive unconstrained streams.
///
/// Implements reservoir sampling with combinatorial correction factor:
/// \[
/// \xi^{(t)} = \max\left(1.0, \frac{(t-1)(t-2)}{M(M-1)}\right)
/// \]
/// maintaining unbiased global and local triangle estimates in bounded memory $M$.
#[derive(Debug, Clone)]
pub struct TriestTriangleSampler {
    capacity: usize,
    edges_seen: usize,
    reservoir: Vec<(String, String)>,
    reservoir_index: HashMap<(String, String), usize>,
    adjacency: HashMap<String, HashSet<String>>,
    global_triangles: f64,
    local_triangles: HashMap<String, f64>,
    rng: SplitMix64,
}

impl TriestTriangleSampler {
    /// Initializes a new sampler with fixed reservoir capacity $M$ and deterministic seed.
    pub fn new(capacity: usize, seed: u64) -> Self {
        Self {
            capacity: capacity.max(2),
            edges_seen: 0,
            reservoir: Vec::with_capacity(capacity.max(2)),
            reservoir_index: HashMap::new(),
            adjacency: HashMap::new(),
            global_triangles: 0.0,
            local_triangles: HashMap::new(),
            rng: SplitMix64::new(seed),
        }
    }

    fn canonical(u: &str, v: &str) -> (String, String) {
        if u <= v {
            (u.to_string(), v.to_string())
        } else {
            (v.to_string(), u.to_string())
        }
    }

    /// Processes an edge through the TRIÈST-Impr algorithm.
    pub fn sample_edge(&mut self, u: &str, v: &str) -> bool {
        if u == v {
            return false;
        }

        self.edges_seen += 1;
        let t = self.edges_seen;
        let pair = Self::canonical(u, v);

        // Ignore multiple copies of the exact same edge currently in reservoir
        if self.reservoir_index.contains_key(&pair) {
            return false;
        }

        // Shared neighborhood size in current reservoir
        let shared = self.shared_neighbors_internal(&pair.0, &pair.1);
        let shared_count = shared.len();

        // Combinatorial correction factor xi^(t)
        let xi = if t <= self.capacity || self.capacity < 2 {
            1.0
        } else {
            let m = self.capacity as f64;
            let t_f = t as f64;
            ((t_f - 1.0) * (t_f - 2.0)) / (m * (m - 1.0))
        };

        if shared_count > 0 {
            let increment = xi * (shared_count as f64);
            self.global_triangles += increment;

            *self.local_triangles.entry(pair.0.clone()).or_insert(0.0) += increment;
            *self.local_triangles.entry(pair.1.clone()).or_insert(0.0) += increment;
            for w in shared {
                *self.local_triangles.entry(w).or_insert(0.0) += xi;
            }
        }

        // Reservoir update step
        if self.reservoir.len() < self.capacity {
            self.insert_to_reservoir(pair);
            true
        } else {
            let p = (self.capacity as f64) / (t as f64);
            if self.rng.next_f64() < p {
                let victim_idx = self.rng.gen_range(self.reservoir.len());
                self.remove_from_reservoir(victim_idx);
                self.insert_to_reservoir(pair);
                true
            } else {
                false
            }
        }
    }

    fn insert_to_reservoir(&mut self, pair: (String, String)) {
        let idx = self.reservoir.len();
        self.reservoir.push(pair.clone());
        self.reservoir_index.insert(pair.clone(), idx);

        self.adjacency
            .entry(pair.0.clone())
            .or_default()
            .insert(pair.1.clone());
        self.adjacency.entry(pair.1).or_default().insert(pair.0);
    }

    fn remove_from_reservoir(&mut self, idx: usize) {
        let victim = self.reservoir[idx].clone();
        let last_idx = self.reservoir.len() - 1;

        if idx != last_idx {
            let last_elem = self.reservoir[last_idx].clone();
            self.reservoir[idx] = last_elem.clone();
            self.reservoir_index.insert(last_elem, idx);
        }

        self.reservoir.pop();
        self.reservoir_index.remove(&victim);

        if let Some(set) = self.adjacency.get_mut(&victim.0) {
            set.remove(&victim.1);
            if set.is_empty() {
                self.adjacency.remove(&victim.0);
            }
        }
        if let Some(set) = self.adjacency.get_mut(&victim.1) {
            set.remove(&victim.0);
            if set.is_empty() {
                self.adjacency.remove(&victim.1);
            }
        }
    }

    fn shared_neighbors_internal(&self, u: &str, v: &str) -> Vec<String> {
        match (self.adjacency.get(u), self.adjacency.get(v)) {
            (Some(nu), Some(nv)) => nu.intersection(nv).cloned().collect(),
            _ => Vec::new(),
        }
    }

    pub fn global_estimate(&self) -> f64 {
        self.global_triangles.max(0.0)
    }

    pub fn local_estimate(&self, node: &str) -> f64 {
        self.local_triangles
            .get(node)
            .copied()
            .unwrap_or(0.0)
            .max(0.0)
    }

    pub fn reservoir_size(&self) -> usize {
        self.reservoir.len()
    }

    pub fn edges_seen(&self) -> usize {
        self.edges_seen
    }
}

/// Dynamic Streaming Label Propagation for real-time community discovery.
#[derive(Debug, Clone, Default)]
pub struct StreamingLabelPropagation {
    labels: HashMap<String, String>,
    weights: HashMap<String, HashMap<String, f64>>,
}

impl StreamingLabelPropagation {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn ingest_edge(&mut self, u: &str, v: &str, weight: f64) {
        if u == v {
            return;
        }

        // Initialize node labels to self if new
        self.labels
            .entry(u.to_string())
            .or_insert_with(|| u.to_string());
        self.labels
            .entry(v.to_string())
            .or_insert_with(|| v.to_string());

        let w = weight.max(0.0001);
        *self
            .weights
            .entry(u.to_string())
            .or_default()
            .entry(v.to_string())
            .or_insert(0.0) += w;
        *self
            .weights
            .entry(v.to_string())
            .or_default()
            .entry(u.to_string())
            .or_insert(0.0) += w;

        self.update_node_label(u);
        self.update_node_label(v);
    }

    fn update_node_label(&mut self, node: &str) {
        let neighbors = match self.weights.get(node) {
            Some(map) if !map.is_empty() => map,
            _ => return,
        };

        let mut label_weights: HashMap<String, f64> = HashMap::new();
        for (nbr, &w) in neighbors {
            if let Some(lbl) = self.labels.get(nbr) {
                *label_weights.entry(lbl.clone()).or_insert(0.0) += w;
            }
        }

        let mut best_label = self
            .labels
            .get(node)
            .cloned()
            .unwrap_or_else(|| node.to_string());
        let mut best_score = -1.0;

        for (lbl, score) in label_weights {
            if score > best_score || (score == best_score && lbl < best_label) {
                best_score = score;
                best_label = lbl;
            }
        }

        self.labels.insert(node.to_string(), best_label);
    }

    pub fn get_community(&self, node: &str) -> Option<&str> {
        self.labels.get(node).map(|s| s.as_str())
    }

    pub fn community_count(&self) -> usize {
        let set: HashSet<&str> = self.labels.values().map(|s| s.as_str()).collect();
        set.len()
    }

    pub fn communities(&self) -> HashMap<String, Vec<String>> {
        let mut result: HashMap<String, Vec<String>> = HashMap::new();
        for (node, comm) in &self.labels {
            result.entry(comm.clone()).or_default().push(node.clone());
        }
        for members in result.values_mut() {
            members.sort();
        }
        result
    }

    pub fn set_community(&mut self, node: &str, community: &str) {
        self.labels.insert(node.to_string(), community.to_string());
    }
}

/// The core Streaming Graph Engine providing incremental topological queries,
/// Union-Find connectivity, PageRank calculations, and edge windowing.
#[derive(Debug, Clone)]
pub struct StreamingGraphEngine {
    adjacency: HashMap<String, HashSet<String>>,
    in_adjacency: HashMap<String, HashSet<String>>,
    undirected_adjacency: HashMap<String, HashSet<String>>,
    edge_weights: HashMap<(String, String), f64>,
    edges: VecDeque<StreamEdge>,
    parent: HashMap<String, String>,
    rank: HashMap<String, usize>,
    triangles: usize,
    triest_sampler: TriestTriangleSampler,
    label_propagation: StreamingLabelPropagation,
}

impl Default for StreamingGraphEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamingGraphEngine {
    /// Creates an empty StreamingGraphEngine with default reservoir capacity (10,000 edges).
    pub fn new() -> Self {
        Self {
            adjacency: HashMap::new(),
            in_adjacency: HashMap::new(),
            undirected_adjacency: HashMap::new(),
            edge_weights: HashMap::new(),
            edges: VecDeque::new(),
            parent: HashMap::new(),
            rank: HashMap::new(),
            triangles: 0,
            triest_sampler: TriestTriangleSampler::new(10_000, 42),
            label_propagation: StreamingLabelPropagation::new(),
        }
    }

    /// Disjoint-Set Find with Path Compression.
    pub fn find(&mut self, node: &str) -> String {
        if !self.parent.contains_key(node) {
            self.parent.insert(node.to_string(), node.to_string());
            self.rank.insert(node.to_string(), 0);
            return node.to_string();
        }

        let mut current = node.to_string();
        let mut path = Vec::new();

        while let Some(p) = self.parent.get(&current) {
            if *p == current {
                break;
            }
            path.push(current.clone());
            current = p.clone();
        }

        for n in path {
            self.parent.insert(n, current.clone());
        }

        current
    }

    /// Disjoint-Set Union by Rank. Returns true if two disjoint components were merged.
    pub fn union(&mut self, node_a: &str, node_b: &str) -> bool {
        let root_a = self.find(node_a);
        let root_b = self.find(node_b);

        if root_a == root_b {
            return false;
        }

        let rank_a = *self.rank.get(&root_a).unwrap_or(&0);
        let rank_b = *self.rank.get(&root_b).unwrap_or(&0);

        if rank_a < rank_b {
            self.parent.insert(root_a, root_b);
        } else if rank_a > rank_b {
            self.parent.insert(root_b, root_a);
        } else {
            self.parent.insert(root_b, root_a.clone());
            self.rank.insert(root_a, rank_a + 1);
        }

        true
    }

    /// Tests whether two nodes belong to the same connected component.
    pub fn connected_same_component(&mut self, node_a: &str, node_b: &str) -> bool {
        if !self.adjacency.contains_key(node_a) && !self.parent.contains_key(node_a) {
            return false;
        }
        if !self.adjacency.contains_key(node_b) && !self.parent.contains_key(node_b) {
            return false;
        }
        self.find(node_a) == self.find(node_b)
    }

    fn find_immut(&self, node: &str) -> String {
        let mut current = node.to_string();
        while let Some(p) = self.parent.get(&current) {
            if *p == current {
                break;
            }
            current = p.clone();
        }
        current
    }

    /// Returns the number of weakly connected components.
    pub fn num_connected_components(&self) -> usize {
        let mut roots = HashSet::new();
        for v in self.adjacency.keys() {
            roots.insert(self.find_immut(v));
        }
        roots.len()
    }

    /// Returns the exact count of triangles formed by undirected edges.
    pub fn total_triangles(&self) -> usize {
        self.triangles
    }

    /// Returns the total number of distinct active vertices.
    pub fn vertex_count(&self) -> usize {
        self.adjacency.len()
    }

    /// Returns the number of active edges in the engine.
    pub fn edge_count(&self) -> usize {
        self.edges.len()
    }

    /// Ingests a new stream edge, updating Union-Find, exact and sampled triangles,
    /// and label propagation communities.
    pub fn ingest_edge(&mut self, edge: StreamEdge) {
        let u = edge.source.clone();
        let v = edge.target.clone();

        // 1. Maintain vertex mappings
        self.adjacency.entry(u.clone()).or_default();
        self.adjacency.entry(v.clone()).or_default();
        self.in_adjacency.entry(u.clone()).or_default();
        self.in_adjacency.entry(v.clone()).or_default();

        // 2. Incremental exact undirected triangle counting
        if u != v {
            let is_new_undirected = !self
                .undirected_adjacency
                .get(&u)
                .map(|nbrs| nbrs.contains(&v))
                .unwrap_or(false);

            if is_new_undirected {
                if let (Some(u_nbrs), Some(v_nbrs)) = (
                    self.undirected_adjacency.get(&u),
                    self.undirected_adjacency.get(&v),
                ) {
                    let common = u_nbrs.intersection(v_nbrs).count();
                    self.triangles += common;
                }
                self.undirected_adjacency
                    .entry(u.clone())
                    .or_default()
                    .insert(v.clone());
                self.undirected_adjacency
                    .entry(v.clone())
                    .or_default()
                    .insert(u.clone());
            }

            // 3. Update Union-Find
            self.union(&u, &v);

            // 4. Update TRIÈST reservoir triangle sampler
            self.triest_sampler.sample_edge(&u, &v);

            // 5. Update streaming label propagation
            self.label_propagation.ingest_edge(&u, &v, edge.weight);
        }

        // 6. Update directed graph structures
        self.adjacency
            .entry(u.clone())
            .or_default()
            .insert(v.clone());
        self.in_adjacency
            .entry(v.clone())
            .or_default()
            .insert(u.clone());
        self.edge_weights.insert((u, v), edge.weight);
        self.edges.push_back(edge);
    }

    /// High-performance PageRank with uniform dangling-node redistribution.
    pub fn compute_pagerank(
        &self,
        damping_factor: f64,
        max_iterations: usize,
        tolerance: f64,
    ) -> HashMap<String, f64> {
        let n = self.vertex_count();
        if n == 0 {
            return HashMap::new();
        }

        let n_f = n as f64;
        let initial_rank = 1.0 / n_f;
        let mut ranks: HashMap<String, f64> = self
            .adjacency
            .keys()
            .map(|k| (k.clone(), initial_rank))
            .collect();

        let base_score = (1.0 - damping_factor) / n_f;

        for _ in 0..max_iterations {
            let mut dangling_sum = 0.0;
            for (node, &r) in &ranks {
                let out_deg = self.adjacency.get(node).map(|s| s.len()).unwrap_or(0);
                if out_deg == 0 {
                    dangling_sum += r;
                }
            }

            let dangling_contrib = (damping_factor * dangling_sum) / n_f;
            let mut next_ranks: HashMap<String, f64> = HashMap::with_capacity(n);
            let mut delta = 0.0;

            for node in self.adjacency.keys() {
                let mut incoming_sum = 0.0;
                if let Some(in_nbrs) = self.in_adjacency.get(node) {
                    for in_node in in_nbrs {
                        let in_rank = ranks.get(in_node).copied().unwrap_or(0.0);
                        let out_deg = self.adjacency.get(in_node).map(|s| s.len()).unwrap_or(1);
                        incoming_sum += in_rank / (out_deg as f64);
                    }
                }

                let new_rank = base_score + dangling_contrib + (damping_factor * incoming_sum);
                let old_rank = ranks.get(node).copied().unwrap_or(0.0);
                delta += (new_rank - old_rank).abs();
                next_ranks.insert(node.clone(), new_rank);
            }

            ranks = next_ranks;
            if delta < tolerance {
                break;
            }
        }

        ranks
    }

    /// Bidirectional Breadth-First Search (BFS) for minimal hop distance.
    pub fn shortest_path_hops(&self, start: &str, goal: &str) -> Option<usize> {
        if start == goal {
            return if self.adjacency.contains_key(start) {
                Some(0)
            } else {
                None
            };
        }

        if !self.adjacency.contains_key(start) || !self.adjacency.contains_key(goal) {
            return None;
        }

        let mut forward_visited: HashMap<String, usize> = HashMap::new();
        let mut backward_visited: HashMap<String, usize> = HashMap::new();

        let mut forward_queue: VecDeque<String> = VecDeque::new();
        let mut backward_queue: VecDeque<String> = VecDeque::new();

        forward_visited.insert(start.to_string(), 0);
        backward_visited.insert(goal.to_string(), 0);

        forward_queue.push_back(start.to_string());
        backward_queue.push_back(goal.to_string());

        while !forward_queue.is_empty() && !backward_queue.is_empty() {
            // Expand smaller frontier for optimal performance
            if forward_queue.len() <= backward_queue.len() {
                if let Some(res) = Self::step_bfs(
                    &mut forward_queue,
                    &mut forward_visited,
                    &backward_visited,
                    &self.adjacency,
                ) {
                    return Some(res);
                }
            } else if let Some(res) = Self::step_bfs(
                &mut backward_queue,
                &mut backward_visited,
                &forward_visited,
                &self.in_adjacency,
            ) {
                return Some(res);
            }
        }

        None
    }

    fn step_bfs(
        queue: &mut VecDeque<String>,
        visited: &mut HashMap<String, usize>,
        other_visited: &HashMap<String, usize>,
        adj: &HashMap<String, HashSet<String>>,
    ) -> Option<usize> {
        let current = queue.pop_front()?;
        let current_dist = visited[&current];

        if let Some(neighbors) = adj.get(&current) {
            for nbr in neighbors {
                if let Some(&dist_other) = other_visited.get(nbr) {
                    return Some(current_dist + 1 + dist_other);
                }

                if !visited.contains_key(nbr) {
                    visited.insert(nbr.clone(), current_dist + 1);
                    queue.push_back(nbr.clone());
                }
            }
        }

        None
    }

    /// Extracts the K-hop Ego Network around a central vertex along with induced edges.
    pub fn k_hop_ego_network(&self, center: &str, k: usize) -> (HashSet<String>, Vec<StreamEdge>) {
        let mut visited_nodes: HashSet<String> = HashSet::new();
        if !self.adjacency.contains_key(center) {
            return (visited_nodes, Vec::new());
        }

        let mut queue: VecDeque<(String, usize)> = VecDeque::new();
        visited_nodes.insert(center.to_string());
        queue.push_back((center.to_string(), 0));

        while let Some((curr, depth)) = queue.pop_front() {
            if depth >= k {
                continue;
            }

            if let Some(nbrs) = self.undirected_adjacency.get(&curr) {
                for nbr in nbrs {
                    if visited_nodes.insert(nbr.clone()) {
                        queue.push_back((nbr.clone(), depth + 1));
                    }
                }
            }
        }

        // Collect induced stream edges
        let induced_edges: Vec<StreamEdge> = self
            .edges
            .iter()
            .filter(|e| visited_nodes.contains(&e.source) && visited_nodes.contains(&e.target))
            .cloned()
            .collect();

        (visited_nodes, induced_edges)
    }

    /// Calculates local clustering coefficient $C(u) = \frac{2 e(N(u))}{d_u (d_u - 1)}$
    pub fn local_clustering_coefficient(&self, node: &str) -> f64 {
        let neighbors = match self.undirected_adjacency.get(node) {
            Some(nbrs) if nbrs.len() >= 2 => nbrs,
            _ => return 0.0,
        };

        let deg = neighbors.len() as f64;
        let mut edges_between_neighbors = 0;

        let nbr_vec: Vec<&String> = neighbors.iter().collect();
        for i in 0..nbr_vec.len() {
            for j in (i + 1)..nbr_vec.len() {
                let u = nbr_vec[i];
                let v = nbr_vec[j];
                if let Some(u_nbrs) = self.undirected_adjacency.get(u) {
                    if u_nbrs.contains(v) {
                        edges_between_neighbors += 1;
                    }
                }
            }
        }

        (2.0 * (edges_between_neighbors as f64)) / (deg * (deg - 1.0))
    }

    /// Evicts edges older than the provided cutoff timestamp and lazily recalculates
    /// components, degrees, and exact triangle counts.
    pub fn evict_older_than(&mut self, cutoff_timestamp: u64) -> usize {
        let original_count = self.edges.len();
        let mut remaining = VecDeque::new();

        while let Some(edge) = self.edges.pop_front() {
            if edge.timestamp >= cutoff_timestamp {
                remaining.push_back(edge);
            }
        }

        let evicted = original_count - remaining.len();
        if evicted > 0 {
            self.rebuild_from_edges(remaining);
        } else {
            self.edges = remaining;
        }

        evicted
    }

    fn rebuild_from_edges(&mut self, active_edges: VecDeque<StreamEdge>) {
        self.adjacency.clear();
        self.in_adjacency.clear();
        self.undirected_adjacency.clear();
        self.edge_weights.clear();
        self.parent.clear();
        self.rank.clear();
        self.triangles = 0;
        self.edges.clear();

        for edge in active_edges {
            self.ingest_edge(edge);
        }
    }

    pub fn triest_sampler(&self) -> &TriestTriangleSampler {
        &self.triest_sampler
    }

    pub fn label_propagation(&self) -> &StreamingLabelPropagation {
        &self.label_propagation
    }
}

/// Managed Sliding-Window Graph View supporting real-time edge streaming,
/// automated time-based eviction, and degree centrality aggregations.
#[derive(Debug, Clone)]
pub struct WindowedGraphView {
    window_duration_ms: u64,
    engine: StreamingGraphEngine,
    latest_timestamp: u64,
}

impl WindowedGraphView {
    pub fn new(window_duration_ms: u64) -> Self {
        Self {
            window_duration_ms,
            engine: StreamingGraphEngine::new(),
            latest_timestamp: 0,
        }
    }

    pub fn ingest(&mut self, edge: StreamEdge) {
        if edge.timestamp > self.latest_timestamp {
            self.latest_timestamp = edge.timestamp;
        }

        self.engine.ingest_edge(edge);

        if self.latest_timestamp > self.window_duration_ms {
            let cutoff = self.latest_timestamp - self.window_duration_ms;
            self.engine.evict_older_than(cutoff);
        }
    }

    pub fn evict_older_than(&mut self, cutoff: u64) -> usize {
        self.engine.evict_older_than(cutoff)
    }

    pub fn engine(&self) -> &StreamingGraphEngine {
        &self.engine
    }

    pub fn engine_mut(&mut self) -> &mut StreamingGraphEngine {
        &mut self.engine
    }

    pub fn active_edges(&self) -> usize {
        self.engine.edge_count()
    }

    pub fn active_vertices(&self) -> usize {
        self.engine.vertex_count()
    }

    pub fn degree_of(&self, node: &str) -> usize {
        self.engine
            .undirected_adjacency
            .get(node)
            .map(|s| s.len())
            .unwrap_or(0)
    }

    pub fn top_k_degree(&self, k: usize) -> Vec<(String, usize)> {
        let mut degrees: Vec<(String, usize)> = self
            .engine
            .undirected_adjacency
            .iter()
            .map(|(node, set)| (node.clone(), set.len()))
            .collect();

        degrees.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        degrees.truncate(k);
        degrees
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_01_stream_edge_creation_and_canonical() {
        let edge = StreamEdge::new("B", "A", 2.5, 100);
        assert_eq!(edge.source, "B");
        assert_eq!(edge.target, "A");
        assert_eq!(edge.weight, 2.5);
        assert_eq!(edge.canonical_pair(), ("A".to_string(), "B".to_string()));

        let unweighted = StreamEdge::unweighted("X", "Y", 200);
        assert_eq!(unweighted.weight, 1.0);
    }

    #[test]
    fn test_02_union_find_disjoint_sets() {
        let mut engine = StreamingGraphEngine::new();
        assert_eq!(engine.find("A"), "A");
        assert_eq!(engine.find("B"), "B");

        assert!(engine.union("A", "B"));
        assert_eq!(engine.find("A"), engine.find("B"));
        assert!(!engine.union("A", "B")); // Already merged
    }

    #[test]
    fn test_03_connected_same_component() {
        let mut engine = StreamingGraphEngine::new();
        engine.ingest_edge(StreamEdge::unweighted("A", "B", 10));
        engine.ingest_edge(StreamEdge::unweighted("B", "C", 20));
        engine.ingest_edge(StreamEdge::unweighted("D", "E", 30));

        assert!(engine.connected_same_component("A", "C"));
        assert!(engine.connected_same_component("A", "B"));
        assert!(!engine.connected_same_component("A", "D"));
        assert_eq!(engine.num_connected_components(), 2);
    }

    #[test]
    fn test_04_exact_triangle_counting() {
        let mut engine = StreamingGraphEngine::new();
        assert_eq!(engine.total_triangles(), 0);

        engine.ingest_edge(StreamEdge::unweighted("A", "B", 1));
        engine.ingest_edge(StreamEdge::unweighted("B", "C", 2));
        assert_eq!(engine.total_triangles(), 0);

        // Closes triangle (A, B, C)
        engine.ingest_edge(StreamEdge::unweighted("C", "A", 3));
        assert_eq!(engine.total_triangles(), 1);

        // Add D connected to A and B -> creates triangle (A, B, D)
        engine.ingest_edge(StreamEdge::unweighted("A", "D", 4));
        engine.ingest_edge(StreamEdge::unweighted("B", "D", 5));
        assert_eq!(engine.total_triangles(), 2);
    }

    #[test]
    fn test_05_pagerank_convergence() {
        let mut engine = StreamingGraphEngine::new();
        engine.ingest_edge(StreamEdge::unweighted("A", "B", 1));
        engine.ingest_edge(StreamEdge::unweighted("B", "C", 2));
        engine.ingest_edge(StreamEdge::unweighted("C", "A", 3));

        let pr = engine.compute_pagerank(0.85, 100, 1e-6);
        assert_eq!(pr.len(), 3);
        // By symmetry in a directed 3-cycle, all ranks must be equal (~0.333)
        let pr_a = pr["A"];
        let pr_b = pr["B"];
        let pr_c = pr["C"];
        assert!((pr_a - pr_b).abs() < 1e-4);
        assert!((pr_b - pr_c).abs() < 1e-4);
    }

    #[test]
    fn test_06_pagerank_dangling_nodes() {
        let mut engine = StreamingGraphEngine::new();
        // A -> B, A -> C (B and C are sinks / dangling)
        engine.ingest_edge(StreamEdge::unweighted("A", "B", 1));
        engine.ingest_edge(StreamEdge::unweighted("A", "C", 2));

        let pr = engine.compute_pagerank(0.85, 50, 1e-5);
        let sum: f64 = pr.values().sum();
        assert!((sum - 1.0).abs() < 1e-3);
        assert!(pr["B"] > pr["A"]);
    }

    #[test]
    fn test_07_triest_exact_when_under_capacity() {
        let mut sampler = TriestTriangleSampler::new(100, 42);
        sampler.sample_edge("1", "2");
        sampler.sample_edge("2", "3");
        sampler.sample_edge("3", "1");

        assert_eq!(sampler.edges_seen(), 3);
        assert_eq!(sampler.global_estimate(), 1.0);
        assert_eq!(sampler.local_estimate("1"), 1.0);
    }

    #[test]
    fn test_08_triest_reservoir_sampling_under_stress() {
        let mut sampler = TriestTriangleSampler::new(10, 12345);
        // Feed 100 edges forming triangles
        for i in 0..20 {
            let u = format!("N{}", i);
            let v = format!("N{}", (i + 1) % 20);
            let w = format!("N{}", (i + 2) % 20);
            sampler.sample_edge(&u, &v);
            sampler.sample_edge(&v, &w);
            sampler.sample_edge(&w, &u);
        }

        assert_eq!(sampler.reservoir_size(), 10);
        assert!(sampler.global_estimate() > 0.0);
    }

    #[test]
    fn test_09_streaming_label_propagation_cliques() {
        let mut lpa = StreamingLabelPropagation::new();
        // Community 1: A, B, C
        lpa.ingest_edge("A", "B", 1.0);
        lpa.ingest_edge("B", "C", 1.0);
        lpa.ingest_edge("A", "C", 1.0);

        // Community 2: X, Y, Z
        lpa.ingest_edge("X", "Y", 1.0);
        lpa.ingest_edge("Y", "Z", 1.0);
        lpa.ingest_edge("X", "Z", 1.0);

        assert_eq!(lpa.get_community("A"), lpa.get_community("B"));
        assert_eq!(lpa.get_community("B"), lpa.get_community("C"));
        assert_eq!(lpa.get_community("X"), lpa.get_community("Y"));
        assert_eq!(lpa.get_community("Y"), lpa.get_community("Z"));
        assert_ne!(lpa.get_community("A"), lpa.get_community("X"));
    }

    #[test]
    fn test_10_streaming_label_propagation_communities_map() {
        let mut lpa = StreamingLabelPropagation::new();
        lpa.ingest_edge("P", "Q", 1.0);
        let comms = lpa.communities();
        assert_eq!(comms.len(), 1);
        let members = comms.values().next().unwrap();
        assert_eq!(members.len(), 2);
    }

    #[test]
    fn test_11_bidirectional_bfs_shortest_path() {
        let mut engine = StreamingGraphEngine::new();
        engine.ingest_edge(StreamEdge::unweighted("1", "2", 1));
        engine.ingest_edge(StreamEdge::unweighted("2", "3", 2));
        engine.ingest_edge(StreamEdge::unweighted("3", "4", 3));
        engine.ingest_edge(StreamEdge::unweighted("1", "4", 4)); // Direct shortcut

        assert_eq!(engine.shortest_path_hops("1", "1"), Some(0));
        assert_eq!(engine.shortest_path_hops("1", "4"), Some(1));
        assert_eq!(engine.shortest_path_hops("1", "3"), Some(2));
        assert_eq!(engine.shortest_path_hops("1", "99"), None);
    }

    #[test]
    fn test_12_k_hop_ego_network_extraction() {
        let mut engine = StreamingGraphEngine::new();
        engine.ingest_edge(StreamEdge::unweighted("Center", "L1_A", 1));
        engine.ingest_edge(StreamEdge::unweighted("Center", "L1_B", 2));
        engine.ingest_edge(StreamEdge::unweighted("L1_A", "L2_A", 3));
        engine.ingest_edge(StreamEdge::unweighted("L2_A", "L3_A", 4));

        let (nodes_1hop, edges_1hop) = engine.k_hop_ego_network("Center", 1);
        assert_eq!(nodes_1hop.len(), 3);
        assert_eq!(edges_1hop.len(), 2);

        let (nodes_2hop, _) = engine.k_hop_ego_network("Center", 2);
        assert_eq!(nodes_2hop.len(), 4);
    }

    #[test]
    fn test_13_local_clustering_coefficient() {
        let mut engine = StreamingGraphEngine::new();
        // Node C with neighbors A, B, D where (A, B) is connected
        engine.ingest_edge(StreamEdge::unweighted("C", "A", 1));
        engine.ingest_edge(StreamEdge::unweighted("C", "B", 2));
        engine.ingest_edge(StreamEdge::unweighted("C", "D", 3));
        engine.ingest_edge(StreamEdge::unweighted("A", "B", 4));

        // degree = 3 -> possible pairs = 3 * 2 / 2 = 3. Actual triangles = 1 (A-B).
        // C(C) = 1 / 3 = 0.3333333333333333
        let cc = engine.local_clustering_coefficient("C");
        assert!((cc - (1.0 / 3.0)).abs() < 1e-6);

        // Node with degree 1 has CC = 0.0
        assert_eq!(engine.local_clustering_coefficient("D"), 0.0);
    }

    #[test]
    fn test_14_windowed_graph_eviction_and_recomputation() {
        let mut window = WindowedGraphView::new(50);
        window.ingest(StreamEdge::unweighted("A", "B", 10));
        window.ingest(StreamEdge::unweighted("B", "C", 20));
        assert_eq!(window.active_edges(), 2);
        assert_eq!(window.active_vertices(), 3);

        // Ingest edge at timestamp 100 -> evicts edges before 50 (i.e. timestamps 10 & 20)
        window.ingest(StreamEdge::unweighted("C", "D", 100));
        assert_eq!(window.active_edges(), 1);
        assert_eq!(window.active_vertices(), 2);
        assert_eq!(window.degree_of("C"), 1);

        let top = window.top_k_degree(5);
        assert_eq!(top.len(), 2);
    }
}
