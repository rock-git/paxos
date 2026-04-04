//! Learner role implementation for Basic Paxos.

use crate::{NodeId, ProposalNumber, Value};
use std::collections::{HashMap, HashSet};

/// Learner role in the Basic Paxos protocol
///
/// The Learner is responsible for:
/// - Recording which acceptors have accepted which values
/// - Detecting when a value has been chosen (quorum reached)
#[derive(Debug)]
pub struct Learner {
    total_nodes: usize,
    /// Map from value to set of acceptor IDs that have accepted it
    acceptances: HashMap<Value, HashSet<NodeId>>,
    /// The chosen value (once quorum is reached)
    chosen_value: Option<Value>,
}

impl Learner {
    /// Create a new learner
    pub fn new(total_nodes: usize) -> Self {
        Self {
            total_nodes,
            acceptances: HashMap::new(),
            chosen_value: None,
        }
    }

    /// Record an acceptance from an acceptor
    ///
    /// Returns the chosen value if quorum is reached, None otherwise.
    /// Once a value is chosen, subsequent calls will always return that value.
    pub fn record_accept(
        &mut self,
        _n: ProposalNumber,
        value: Value,
        from: NodeId,
    ) -> Option<Value> {
        // If we already have a chosen value, return it immediately
        if let Some(ref chosen) = self.chosen_value {
            return Some(chosen.clone());
        }

        // Record this acceptance
        let nodes = self.acceptances.entry(value.clone()).or_default();
        nodes.insert(from);

        let quorum = crate::quorum_size(self.total_nodes);
        tracing::debug!(
            "Learner recorded acceptance of '{}' from node {} (total: {}, quorum: {})",
            value,
            from,
            nodes.len(),
            quorum
        );

        // Check if quorum reached
        if nodes.len() >= quorum {
            tracing::info!(
                "Learner reached quorum for value '{}' ({} acceptances)",
                value,
                nodes.len()
            );
            self.chosen_value = Some(value.clone());
            return Some(value);
        }

        None
    }

    /// Get the chosen value if one has been learned
    pub fn chosen_value(&self) -> Option<&Value> {
        self.chosen_value.as_ref()
    }

    /// Check if a value has been chosen
    pub fn has_chosen_value(&self) -> bool {
        self.chosen_value.is_some()
    }

    /// Get the set of acceptors that have accepted a given value
    pub fn acceptors_for(&self, value: &Value) -> Option<&HashSet<NodeId>> {
        self.acceptances.get(value)
    }

    /// Get the number of acceptances for a value
    pub fn acceptance_count(&self, value: &Value) -> usize {
        self.acceptances.get(value).map_or(0, |s| s.len())
    }

    /// Reset the learner state (useful for testing)
    pub fn reset(&mut self) {
        self.acceptances.clear();
        self.chosen_value = None;
    }

    /// Get the total number of nodes
    pub fn total_nodes(&self) -> usize {
        self.total_nodes
    }

    /// Get the quorum size
    pub fn quorum_size(&self) -> usize {
        crate::quorum_size(self.total_nodes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ProposalNumber;

    #[test]
    fn test_learner_reaches_quorum() {
        let mut learner = Learner::new(3); // quorum = 2
        let n = ProposalNumber::new(1, 1);

        // First acceptance - not yet quorum
        let result = learner.record_accept(n, "value1".to_string(), 0);
        assert!(result.is_none());
        assert!(!learner.has_chosen_value());

        // Second acceptance - quorum reached
        let result = learner.record_accept(n, "value1".to_string(), 1);
        assert_eq!(result, Some("value1".to_string()));
        assert!(learner.has_chosen_value());
        assert_eq!(learner.chosen_value(), Some(&"value1".to_string()));
    }

    #[test]
    fn test_learner_different_values_no_quorum() {
        let mut learner = Learner::new(3); // quorum = 2
        let n = ProposalNumber::new(1, 1);

        // One acceptance for each of two different values
        learner.record_accept(n, "value1".to_string(), 0);
        learner.record_accept(n, "value2".to_string(), 1);

        // Neither reaches quorum
        assert!(!learner.has_chosen_value());
        assert_eq!(learner.chosen_value(), None);
    }

    #[test]
    fn test_learner_multiple_acceptors_same_value() {
        let mut learner = Learner::new(5); // quorum = 3
        let n = ProposalNumber::new(1, 1);

        // Same acceptor accepts twice (should only count once)
        learner.record_accept(n, "value1".to_string(), 0);
        learner.record_accept(n, "value1".to_string(), 0);

        assert_eq!(learner.acceptance_count(&"value1".to_string()), 1);

        // Two more different acceptors
        learner.record_accept(n, "value1".to_string(), 1);
        let result = learner.record_accept(n, "value1".to_string(), 2);

        assert_eq!(result, Some("value1".to_string()));
    }

    #[test]
    fn test_learner_ignores_duplicate_acceptances() {
        let mut learner = Learner::new(3);
        let n = ProposalNumber::new(1, 1);

        // Record acceptances
        learner.record_accept(n, "value1".to_string(), 0);
        learner.record_accept(n, "value1".to_string(), 0); // Duplicate
        learner.record_accept(n, "value1".to_string(), 1);

        // Should only count as 2 unique acceptors
        let acceptors = learner.acceptors_for(&"value1".to_string()).unwrap();
        assert_eq!(acceptors.len(), 2);
    }

    #[test]
    fn test_learner_returns_chosen_value_after_quorum() {
        let mut learner = Learner::new(3);
        let n = ProposalNumber::new(1, 1);

        // Reach quorum
        learner.record_accept(n, "value1".to_string(), 0);
        learner.record_accept(n, "value1".to_string(), 1);

        // Subsequent calls return the chosen value even with different proposals
        let result = learner.record_accept(
            ProposalNumber::new(2, 1),
            "value2".to_string(),
            2,
        );

        // Should still return the first chosen value
        assert_eq!(result, Some("value1".to_string()));
    }

    #[test]
    fn test_learner_quorum_sizes() {
        assert_eq!(Learner::new(3).quorum_size(), 2);
        assert_eq!(Learner::new(5).quorum_size(), 3);
        assert_eq!(Learner::new(7).quorum_size(), 4);
        assert_eq!(Learner::new(1).quorum_size(), 1);
    }

    #[test]
    fn test_learner_reset() {
        let mut learner = Learner::new(3);
        let n = ProposalNumber::new(1, 1);

        learner.record_accept(n, "value1".to_string(), 0);
        learner.record_accept(n, "value1".to_string(), 1);

        assert!(learner.has_chosen_value());

        learner.reset();

        assert!(!learner.has_chosen_value());
        assert_eq!(learner.chosen_value(), None);
        assert_eq!(learner.acceptance_count(&"value1".to_string()), 0);
    }
}
