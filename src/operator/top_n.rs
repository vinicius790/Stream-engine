//! Streaming Top-N operator implementation.
//!
//! Maintains per-partition top-N elements over unbounded data streams with
//! continuous rank updates, retract changelog generation (retract-before-insert),
//! and deterministic tie-breaking.

use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Represents an item ranked within a partition's top-N window.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RankedEntry<K> {
    /// 1-based rank within the partition (1 being the highest score).
    pub rank: usize,
    /// Unique identifier for the ranked item.
    pub item_key: K,
    /// Score associated with the item.
    pub score: i64,
}

/// Represents a change in ranking for continuous changelog streaming.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RankDiff<K> {
    /// `true` indicates a retraction (-U / -D), `false` indicates an accumulation (+U / +I).
    pub is_retract: bool,
    /// 1-based rank affected by this diff.
    pub rank: usize,
    /// Unique identifier for the ranked item.
    pub item_key: K,
    /// Score associated with the item at this rank.
    pub score: i64,
}

/// Internal state for a single partition.
#[derive(Debug, Clone)]
struct PartitionState<K> {
    /// Mapping from item key to current score for point lookups.
    scores: BTreeMap<K, i64>,
    /// Sorted set of (Reverse(score), key) for updates and top-N extraction.
    ordered: BTreeSet<(std::cmp::Reverse<i64>, K)>,
}

impl<K: Ord> Default for PartitionState<K> {
    fn default() -> Self {
        Self {
            scores: BTreeMap::new(),
            ordered: BTreeSet::new(),
        }
    }
}

/// Stateful Streaming Top-N operator partitioned by key `P`.
///
/// Keeps track of the highest `n` elements per partition based on their `i64` score.
/// When scores are equal, ties are broken deterministically by ascending order of `item_key`.
#[derive(Debug, Clone)]
pub struct StreamingTopN<P: Eq + std::hash::Hash + Clone, K: Ord + Clone> {
    n: usize,
    partitions: HashMap<P, PartitionState<K>>,
}

impl<P: Eq + std::hash::Hash + Clone, K: Ord + Clone> StreamingTopN<P, K> {
    /// Creates a new `StreamingTopN` operator retaining up to `n` items per partition.
    pub fn new(n: usize) -> Self {
        Self {
            n,
            partitions: HashMap::new(),
        }
    }

    /// Returns the configured capacity `n`.
    pub fn n(&self) -> usize {
        self.n
    }

    /// Returns the number of currently tracked active partitions.
    pub fn partition_count(&self) -> usize {
        self.partitions.len()
    }

    /// Returns `true` if no partitions are currently tracked.
    pub fn is_empty(&self) -> bool {
        self.partitions.is_empty()
    }

    /// Returns total items stored across all partitions.
    pub fn total_item_count(&self) -> usize {
        self.partitions.values().map(|p| p.scores.len()).sum()
    }

    /// Returns the number of items stored in a specific partition.
    pub fn partition_item_count(&self, partition: &P) -> usize {
        self.partitions
            .get(partition)
            .map(|p| p.scores.len())
            .unwrap_or(0)
    }

    /// Checks whether an item exists within a partition.
    pub fn contains_item(&self, partition: &P, item_key: &K) -> bool {
        self.partitions
            .get(partition)
            .map(|p| p.scores.contains_key(item_key))
            .unwrap_or(false)
    }

    /// Retrieves the current score of an item in a partition.
    pub fn get_score(&self, partition: &P, item_key: &K) -> Option<i64> {
        self.partitions
            .get(partition)
            .and_then(|p| p.scores.get(item_key).copied())
    }

    /// Returns an iterator over active partition identifiers.
    pub fn iter_partitions(&self) -> impl Iterator<Item = &P> {
        self.partitions.keys()
    }

    /// Clears all state across all partitions.
    pub fn clear(&mut self) {
        self.partitions.clear();
    }

    /// Clears state for a specific partition. Returns `true` if partition existed.
    pub fn clear_partition(&mut self, partition: &P) -> bool {
        self.partitions.remove(partition).is_some()
    }

    /// Returns the current top-N items for the given partition in ranked order (1..=N).
    pub fn top_n(&self, partition: &P) -> Vec<RankedEntry<K>> {
        if self.n == 0 {
            return Vec::new();
        }
        match self.partitions.get(partition) {
            Some(state) => state
                .ordered
                .iter()
                .take(self.n)
                .enumerate()
                .map(|(idx, (rev_score, key))| RankedEntry {
                    rank: idx + 1,
                    item_key: key.clone(),
                    score: rev_score.0,
                })
                .collect(),
            None => Vec::new(),
        }
    }

    /// Inserts or updates an item score for a partition.
    ///
    /// If the top-N ranking for this partition changed as a result of the update,
    /// returns `Some(new_top_n)`. If top-N remains unchanged, returns `None`.
    pub fn update(&mut self, partition: P, item_key: K, score: i64) -> Option<Vec<RankedEntry<K>>> {
        let old_top = self.top_n(&partition);

        let state = self.partitions.entry(partition.clone()).or_default();
        if let Some(old_score) = state.scores.insert(item_key.clone(), score) {
            state
                .ordered
                .remove(&(std::cmp::Reverse(old_score), item_key.clone()));
        }
        state.ordered.insert((std::cmp::Reverse(score), item_key));

        let new_top = self.top_n(&partition);
        if old_top == new_top {
            None
        } else {
            Some(new_top)
        }
    }

    /// Updates an item score and produces changelog diffs (`RankDiff`).
    ///
    /// Diffs follow standard streaming retract semantics: all retractions (-U) are emitted
    /// before additions (+U) to avoid downstream unique constraint collisions.
    pub fn update_with_retract_diffs(
        &mut self,
        partition: P,
        item_key: K,
        score: i64,
    ) -> Vec<RankDiff<K>> {
        let old_top = self.top_n(&partition);

        let state = self.partitions.entry(partition.clone()).or_default();
        if let Some(old_score) = state.scores.insert(item_key.clone(), score) {
            state
                .ordered
                .remove(&(std::cmp::Reverse(old_score), item_key.clone()));
        }
        state.ordered.insert((std::cmp::Reverse(score), item_key));

        let new_top = self.top_n(&partition);
        compute_diffs(&old_top, &new_top)
    }

    /// Removes an item from a partition.
    ///
    /// If the removal changes the top-N list (e.g. removed item was in top-N, promoting another),
    /// returns `Some(new_top_n)`. If the item was not in top-N or did not exist, returns `None`.
    pub fn remove_item(&mut self, partition: &P, item_key: &K) -> Option<Vec<RankedEntry<K>>> {
        if !self.partitions.contains_key(partition) {
            return None;
        }

        let old_top = self.top_n(partition);
        let mut remove_partition = false;

        if let Some(state) = self.partitions.get_mut(partition) {
            let old_score = state.scores.remove(item_key)?;
            state
                .ordered
                .remove(&(std::cmp::Reverse(old_score), item_key.clone()));
            if state.scores.is_empty() {
                remove_partition = true;
            }
        }

        if remove_partition {
            self.partitions.remove(partition);
        }

        let new_top = self.top_n(partition);
        if old_top == new_top {
            None
        } else {
            Some(new_top)
        }
    }

    /// Removes an item and emits changelog diffs (`RankDiff`).
    pub fn remove_item_with_retract_diffs(
        &mut self,
        partition: &P,
        item_key: &K,
    ) -> Vec<RankDiff<K>> {
        let old_top = self.top_n(partition);
        let maybe_new = self.remove_item(partition, item_key);
        match maybe_new {
            Some(new_top) => compute_diffs(&old_top, &new_top),
            None => Vec::new(),
        }
    }
}

/// Computes minimal changelog diffs between `old_top` and `new_top`.
/// Emits all retractions first, followed by insertions.
fn compute_diffs<K: Ord + Clone>(
    old_top: &[RankedEntry<K>],
    new_top: &[RankedEntry<K>],
) -> Vec<RankDiff<K>> {
    if old_top == new_top {
        return Vec::new();
    }

    let mut diffs = Vec::new();

    // 1. Emit retractions for positions that changed or no longer exist
    for (i, old_entry) in old_top.iter().enumerate() {
        let changed = match new_top.get(i) {
            Some(new_entry) => old_entry != new_entry,
            None => true,
        };
        if changed {
            diffs.push(RankDiff {
                is_retract: true,
                rank: old_entry.rank,
                item_key: old_entry.item_key.clone(),
                score: old_entry.score,
            });
        }
    }

    // 2. Emit insertions for positions that changed or were newly added
    for (i, new_entry) in new_top.iter().enumerate() {
        let changed = match old_top.get(i) {
            Some(old_entry) => old_entry != new_entry,
            None => true,
        };
        if changed {
            diffs.push(RankDiff {
                is_retract: false,
                rank: new_entry.rank,
                item_key: new_entry.item_key.clone(),
                score: new_entry.score,
            });
        }
    }

    diffs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_empty_and_initial_insertions() {
        let mut top_n = StreamingTopN::<String, String>::new(3);
        assert!(top_n.is_empty());
        assert_eq!(top_n.partition_count(), 0);
        assert_eq!(top_n.top_n(&"p1".to_string()), vec![]);

        let res1 = top_n.update("p1".to_string(), "a".to_string(), 100);
        assert_eq!(
            res1,
            Some(vec![RankedEntry {
                rank: 1,
                item_key: "a".to_string(),
                score: 100,
            }])
        );

        let res2 = top_n.update("p1".to_string(), "b".to_string(), 200);
        assert_eq!(
            res2,
            Some(vec![
                RankedEntry {
                    rank: 1,
                    item_key: "b".to_string(),
                    score: 200,
                },
                RankedEntry {
                    rank: 2,
                    item_key: "a".to_string(),
                    score: 100,
                },
            ])
        );

        let res3 = top_n.update("p1".to_string(), "c".to_string(), 150);
        assert_eq!(
            res3,
            Some(vec![
                RankedEntry {
                    rank: 1,
                    item_key: "b".to_string(),
                    score: 200,
                },
                RankedEntry {
                    rank: 2,
                    item_key: "c".to_string(),
                    score: 150,
                },
                RankedEntry {
                    rank: 3,
                    item_key: "a".to_string(),
                    score: 100,
                },
            ])
        );
        assert_eq!(top_n.partition_count(), 1);
        assert_eq!(top_n.partition_item_count(&"p1".to_string()), 3);
    }

    #[test]
    fn test_top_n_capacity_truncation() {
        let mut top_n = StreamingTopN::<String, String>::new(2);
        top_n.update("p1".to_string(), "item1".to_string(), 50);
        top_n.update("p1".to_string(), "item2".to_string(), 90);
        let res = top_n.update("p1".to_string(), "item3".to_string(), 70);

        assert_eq!(
            res,
            Some(vec![
                RankedEntry {
                    rank: 1,
                    item_key: "item2".to_string(),
                    score: 90,
                },
                RankedEntry {
                    rank: 2,
                    item_key: "item3".to_string(),
                    score: 70,
                },
            ])
        );
        assert_eq!(top_n.partition_item_count(&"p1".to_string()), 3);
        assert!(top_n.contains_item(&"p1".to_string(), &"item1".to_string()));
    }

    #[test]
    fn test_score_update_promotes_item() {
        let mut top_n = StreamingTopN::<String, String>::new(3);
        top_n.update("p".to_string(), "k1".to_string(), 100);
        top_n.update("p".to_string(), "k2".to_string(), 80);
        top_n.update("p".to_string(), "k3".to_string(), 60);

        let res = top_n.update("p".to_string(), "k3".to_string(), 150);
        assert_eq!(
            res,
            Some(vec![
                RankedEntry {
                    rank: 1,
                    item_key: "k3".to_string(),
                    score: 150,
                },
                RankedEntry {
                    rank: 2,
                    item_key: "k1".to_string(),
                    score: 100,
                },
                RankedEntry {
                    rank: 3,
                    item_key: "k2".to_string(),
                    score: 80,
                },
            ])
        );
    }

    #[test]
    fn test_score_update_no_change_returns_none() {
        let mut top_n = StreamingTopN::<String, String>::new(2);
        top_n.update("p".to_string(), "a".to_string(), 100);
        top_n.update("p".to_string(), "b".to_string(), 80);

        // Score 20 is below top 2 (80)
        let res1 = top_n.update("p".to_string(), "c".to_string(), 20);
        assert_eq!(res1, None);

        // Updating "c" to 30 is still below rank 2
        let res2 = top_n.update("p".to_string(), "c".to_string(), 30);
        assert_eq!(res2, None);

        // Updating "a" with the exact same score
        let res3 = top_n.update("p".to_string(), "a".to_string(), 100);
        assert_eq!(res3, None);
    }

    #[test]
    fn test_tie_breaking_by_key() {
        let mut top_n = StreamingTopN::<String, String>::new(3);
        top_n.update("p".to_string(), "charlie".to_string(), 100);
        top_n.update("p".to_string(), "alice".to_string(), 100);
        top_n.update("p".to_string(), "bob".to_string(), 100);

        let current = top_n.top_n(&"p".to_string());
        assert_eq!(current[0].item_key, "alice");
        assert_eq!(current[0].rank, 1);
        assert_eq!(current[1].item_key, "bob");
        assert_eq!(current[1].rank, 2);
        assert_eq!(current[2].item_key, "charlie");
        assert_eq!(current[2].rank, 3);
    }

    #[test]
    fn test_retract_diffs_on_insertion_and_displacement() {
        let mut top_n = StreamingTopN::<String, String>::new(2);
        top_n.update("p".to_string(), "alice".to_string(), 100);
        top_n.update("p".to_string(), "bob".to_string(), 80);

        // Charlie arrives with 120, displacing Alice to rank 2 and Bob out of top-N
        let diffs = top_n.update_with_retract_diffs("p".to_string(), "charlie".to_string(), 120);

        assert_eq!(
            diffs,
            vec![
                RankDiff {
                    is_retract: true,
                    rank: 1,
                    item_key: "alice".to_string(),
                    score: 100,
                },
                RankDiff {
                    is_retract: true,
                    rank: 2,
                    item_key: "bob".to_string(),
                    score: 80,
                },
                RankDiff {
                    is_retract: false,
                    rank: 1,
                    item_key: "charlie".to_string(),
                    score: 120,
                },
                RankDiff {
                    is_retract: false,
                    rank: 2,
                    item_key: "alice".to_string(),
                    score: 100,
                },
            ]
        );
    }

    #[test]
    fn test_retract_diffs_when_top_n_unchanged() {
        let mut top_n = StreamingTopN::<String, String>::new(2);
        top_n.update("p".to_string(), "a".to_string(), 100);
        top_n.update("p".to_string(), "b".to_string(), 80);

        let diffs = top_n.update_with_retract_diffs("p".to_string(), "c".to_string(), 10);
        assert!(diffs.is_empty());
    }

    #[test]
    fn test_remove_item_from_top_n() {
        let mut top_n = StreamingTopN::<String, String>::new(2);
        top_n.update("p".to_string(), "a".to_string(), 100);
        top_n.update("p".to_string(), "b".to_string(), 80);
        top_n.update("p".to_string(), "c".to_string(), 60);

        // Remove item outside top-N
        let res_c = top_n.remove_item(&"p".to_string(), &"c".to_string());
        assert_eq!(res_c, None);

        // Remove rank 1 item "a": "b" promotes to rank 1
        let res_a = top_n.remove_item(&"p".to_string(), &"a".to_string());
        assert_eq!(
            res_a,
            Some(vec![RankedEntry {
                rank: 1,
                item_key: "b".to_string(),
                score: 80,
            }])
        );

        // Remove non-existent item
        assert_eq!(
            top_n.remove_item(&"p".to_string(), &"ghost".to_string()),
            None
        );

        // Remove last item: partition is pruned
        let res_b = top_n.remove_item(&"p".to_string(), &"b".to_string());
        assert_eq!(res_b, Some(vec![]));
        assert_eq!(top_n.partition_count(), 0);
    }

    #[test]
    fn test_multiple_partitions_isolation() {
        let mut top_n = StreamingTopN::<&'static str, &'static str>::new(2);
        top_n.update("partition-east", "server1", 95);
        top_n.update("partition-west", "server2", 99);

        assert_eq!(top_n.partition_count(), 2);
        assert_eq!(top_n.top_n(&"partition-east")[0].item_key, "server1");
        assert_eq!(top_n.top_n(&"partition-west")[0].item_key, "server2");

        top_n.clear_partition(&"partition-east");
        assert_eq!(top_n.partition_count(), 1);
        assert_eq!(top_n.top_n(&"partition-east"), vec![]);
        assert_eq!(top_n.top_n(&"partition-west")[0].item_key, "server2");
    }

    #[test]
    fn test_zero_capacity_and_negative_scores() {
        let mut zero_n = StreamingTopN::<String, String>::new(0);
        assert_eq!(zero_n.n(), 0);
        let res = zero_n.update("p".to_string(), "item".to_string(), 100);
        assert_eq!(res, None);
        assert!(zero_n.top_n(&"p".to_string()).is_empty());
        assert!(zero_n
            .update_with_retract_diffs("p".to_string(), "item".to_string(), 200)
            .is_empty());

        let mut neg_top_n = StreamingTopN::<String, String>::new(2);
        neg_top_n.update("p".to_string(), "n1".to_string(), -10);
        neg_top_n.update("p".to_string(), "n2".to_string(), -50);
        neg_top_n.update("p".to_string(), "n3".to_string(), -5);

        let ranking = neg_top_n.top_n(&"p".to_string());
        assert_eq!(ranking[0].item_key, "n3");
        assert_eq!(ranking[0].score, -5);
        assert_eq!(ranking[1].item_key, "n1");
        assert_eq!(ranking[1].score, -10);
    }
}
