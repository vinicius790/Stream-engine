//! Pipeline execution graph and topology validation (Master Plan Part XIII).

use crate::error::StreamEngineError;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::Hash;

/// Kind of node in the execution graph.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum NodeKind {
    Source,
    Operator,
    Sink,
}

/// Description of a node in the execution graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeDescriptor {
    pub id: String,
    pub kind: NodeKind,
    pub parallelism: usize,
}

/// Description of a directed edge between nodes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EdgeDescriptor {
    pub from: String,
    pub to: String,
}

/// Execution graph representing pipeline topology.
#[derive(Debug, Clone, Default)]
pub struct ExecutionGraph {
    nodes: HashMap<String, NodeDescriptor>,
    edges: Vec<EdgeDescriptor>,
}

impl ExecutionGraph {
    /// Create a new empty execution graph.
    pub fn new() -> Self {
        Self {
            nodes: HashMap::new(),
            edges: Vec::new(),
        }
    }

    /// Add a node to the graph. Returns an error or replaces if duplicate? Here we insert/error or just insert.
    pub fn add_node(&mut self, node: NodeDescriptor) -> Result<(), StreamEngineError> {
        if self.nodes.contains_key(&node.id) {
            return Err(StreamEngineError::InvalidTopology {
                reason: format!("Duplicate node id: '{}'", node.id),
            });
        }
        self.nodes.insert(node.id.clone(), node);
        Ok(())
    }

    /// Add a directed edge to the graph.
    pub fn add_edge(&mut self, edge: EdgeDescriptor) -> Result<(), StreamEngineError> {
        if !self.nodes.contains_key(&edge.from) {
            return Err(StreamEngineError::InvalidTopology {
                reason: format!("Edge source node not found: '{}'", edge.from),
            });
        }
        if !self.nodes.contains_key(&edge.to) {
            return Err(StreamEngineError::InvalidTopology {
                reason: format!("Edge target node not found: '{}'", edge.to),
            });
        }
        // Avoid duplicate exact edges
        if self.edges.contains(&edge) {
            return Err(StreamEngineError::InvalidTopology {
                reason: format!("Duplicate edge from '{}' to '{}'", edge.from, edge.to),
            });
        }
        self.edges.push(edge);
        Ok(())
    }

    /// Validate the execution graph topology:
    /// - At least 1 Source and 1 Sink.
    /// - No orphan nodes (every node must have at least one incoming or outgoing edge, unless it's a single node graph, but specs say: no orphan nodes).
    /// - Kahn's algorithm cycle detection (no directed cycles).
    pub fn validate(&self) -> Result<Vec<String>, StreamEngineError> {
        if self.nodes.is_empty() {
            return Err(StreamEngineError::InvalidTopology {
                reason: "Graph is empty".to_string(),
            });
        }

        let mut sources = 0;
        let mut sinks = 0;

        for node in self.nodes.values() {
            match node.kind {
                NodeKind::Source => sources += 1,
                NodeKind::Sink => sinks += 1,
                NodeKind::Operator => {}
            }
        }

        if sources == 0 {
            return Err(StreamEngineError::InvalidTopology {
                reason: "Graph must contain at least one Source node".to_string(),
            });
        }
        if sinks == 0 {
            return Err(StreamEngineError::InvalidTopology {
                reason: "Graph must contain at least one Sink node".to_string(),
            });
        }

        // Check orphan nodes and build adjacency / in-degrees for Kahn's algorithm
        let mut in_degree: HashMap<String, usize> = HashMap::new();
        let mut adj: HashMap<String, Vec<String>> = HashMap::new();

        for id in self.nodes.keys() {
            in_degree.insert(id.clone(), 0);
            adj.insert(id.clone(), Vec::new());
        }

        let mut connected_nodes = HashSet::new();

        for edge in &self.edges {
            connected_nodes.insert(edge.from.clone());
            connected_nodes.insert(edge.to.clone());

            adj.get_mut(&edge.from).unwrap().push(edge.to.clone());
            *in_degree.get_mut(&edge.to).unwrap() += 1;
        }

        // If more than 1 node, check for orphan nodes (nodes with 0 incoming and 0 outgoing edges)
        if self.nodes.len() > 1 {
            for id in self.nodes.keys() {
                if !connected_nodes.contains(id) {
                    return Err(StreamEngineError::InvalidTopology {
                        reason: format!("Orphan node detected: '{}'", id),
                    });
                }
            }
        } else if self.nodes.len() == 1 && !self.edges.is_empty() {
            // Edge case: 1 node with edge to itself (cycle check handles it, but check orphans)
        }

        // Kahn's algorithm for cycle detection
        let mut queue = VecDeque::new();
        for (id, &deg) in &in_degree {
            if deg == 0 {
                queue.push_back(id.clone());
            }
        }

        let mut visited_count = 0;
        let mut topological_order = Vec::new();

        while let Some(u) = queue.pop_front() {
            visited_count += 1;
            topological_order.push(u.clone());

            if let Some(neighbors) = adj.get(&u) {
                for v in neighbors {
                    let deg = in_degree.get_mut(v).unwrap();
                    *deg -= 1;
                    if *deg == 0 {
                        queue.push_back(v.clone());
                    }
                }
            }
        }

        if visited_count != self.nodes.len() {
            return Err(StreamEngineError::InvalidTopology {
                reason: "Cycle detected in execution graph topology".to_string(),
            });
        }

        Ok(topological_order)
    }

    /// Compute deterministic FNV-1a 64-bit hash over canonical sorted nodes and edges.
    pub fn topology_fingerprint(&self) -> u64 {
        // FNV-1a 64-bit constants
        const FNV_OFFSET_BASIS: u64 = 0xcbf29ce484222325;
        const FNV_PRIME: u64 = 0x100000001b3;

        let mut hash = FNV_OFFSET_BASIS;

        // Sort nodes canonical by ID
        let mut sorted_nodes: Vec<&NodeDescriptor> = self.nodes.values().collect();
        sorted_nodes.sort_by(|a, b| a.id.cmp(&b.id));

        for node in sorted_nodes {
            // Hash node id bytes
            for byte in node.id.as_bytes() {
                hash ^= *byte as u64;
                hash = hash.wrapping_mul(FNV_PRIME);
            }
            // Hash node kind
            let kind_byte = match node.kind {
                NodeKind::Source => 0u8,
                NodeKind::Operator => 1u8,
                NodeKind::Sink => 2u8,
            };
            hash ^= kind_byte as u64;
            hash = hash.wrapping_mul(FNV_PRIME);

            // Hash parallelism
            for byte in node.parallelism.to_le_bytes() {
                hash ^= byte as u64;
                hash = hash.wrapping_mul(FNV_PRIME);
            }
        }

        // Sort edges canonical by (from, to)
        let mut sorted_edges: Vec<&EdgeDescriptor> = self.edges.iter().collect();
        sorted_edges.sort_by(|a, b| {
            let cmp = a.from.cmp(&b.from);
            if cmp == std::cmp::Ordering::Equal {
                a.to.cmp(&b.to)
            } else {
                cmp
            }
        });

        for edge in sorted_edges {
            for byte in edge.from.as_bytes() {
                hash ^= *byte as u64;
                hash = hash.wrapping_mul(FNV_PRIME);
            }
            for byte in edge.to.as_bytes() {
                hash ^= *byte as u64;
                hash = hash.wrapping_mul(FNV_PRIME);
            }
        }

        hash
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dag_valid() {
        let mut graph = ExecutionGraph::new();
        graph
            .add_node(NodeDescriptor {
                id: "src".into(),
                kind: NodeKind::Source,
                parallelism: 1,
            })
            .unwrap();
        graph
            .add_node(NodeDescriptor {
                id: "op".into(),
                kind: NodeKind::Operator,
                parallelism: 1,
            })
            .unwrap();
        graph
            .add_node(NodeDescriptor {
                id: "sink".into(),
                kind: NodeKind::Sink,
                parallelism: 1,
            })
            .unwrap();

        graph
            .add_edge(EdgeDescriptor {
                from: "src".into(),
                to: "op".into(),
            })
            .unwrap();
        graph
            .add_edge(EdgeDescriptor {
                from: "op".into(),
                to: "sink".into(),
            })
            .unwrap();

        let order = graph.validate().unwrap();
        assert_eq!(order.len(), 3);
        assert!(graph.topology_fingerprint() != 0);
    }

    #[test]
    fn test_cycle_rejected() {
        let mut graph = ExecutionGraph::new();
        graph
            .add_node(NodeDescriptor {
                id: "n1".into(),
                kind: NodeKind::Source,
                parallelism: 1,
            })
            .unwrap();
        graph
            .add_node(NodeDescriptor {
                id: "n2".into(),
                kind: NodeKind::Sink,
                parallelism: 1,
            })
            .unwrap();

        graph
            .add_edge(EdgeDescriptor {
                from: "n1".into(),
                to: "n2".into(),
            })
            .unwrap();
        graph
            .add_edge(EdgeDescriptor {
                from: "n2".into(),
                to: "n1".into(),
            })
            .unwrap();

        assert!(graph.validate().is_err());
    }

    #[test]
    fn test_disconnected_rejected() {
        let mut graph = ExecutionGraph::new();
        graph
            .add_node(NodeDescriptor {
                id: "src".into(),
                kind: NodeKind::Source,
                parallelism: 1,
            })
            .unwrap();
        graph
            .add_node(NodeDescriptor {
                id: "sink".into(),
                kind: NodeKind::Sink,
                parallelism: 1,
            })
            .unwrap();
        graph
            .add_node(NodeDescriptor {
                id: "orphan".into(),
                kind: NodeKind::Operator,
                parallelism: 1,
            })
            .unwrap();

        graph
            .add_edge(EdgeDescriptor {
                from: "src".into(),
                to: "sink".into(),
            })
            .unwrap();

        assert!(graph.validate().is_err());
    }

    #[test]
    fn test_fingerprint_deterministic() {
        let mut g1 = ExecutionGraph::new();
        g1.add_node(NodeDescriptor {
            id: "src".into(),
            kind: NodeKind::Source,
            parallelism: 1,
        })
        .unwrap();
        g1.add_node(NodeDescriptor {
            id: "sink".into(),
            kind: NodeKind::Sink,
            parallelism: 1,
        })
        .unwrap();
        g1.add_edge(EdgeDescriptor {
            from: "src".into(),
            to: "sink".into(),
        })
        .unwrap();

        let mut g2 = ExecutionGraph::new();
        // Insert in reverse order to test canonical sorting
        g2.add_node(NodeDescriptor {
            id: "sink".into(),
            kind: NodeKind::Sink,
            parallelism: 1,
        })
        .unwrap();
        g2.add_node(NodeDescriptor {
            id: "src".into(),
            kind: NodeKind::Source,
            parallelism: 1,
        })
        .unwrap();
        g2.add_edge(EdgeDescriptor {
            from: "src".into(),
            to: "sink".into(),
        })
        .unwrap();

        assert_eq!(g1.topology_fingerprint(), g2.topology_fingerprint());
    }
}
