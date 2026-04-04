//! Message types for Basic Paxos protocol.

use std::cmp::Ordering;

/// Maximum size for a value in bytes (1MB)
pub const MAX_VALUE_SIZE: usize = 1024 * 1024;

/// A value that can be proposed and accepted
pub type Value = String;

/// Validates that a value doesn't exceed the maximum size
pub fn validate_value_size(value: &str) -> Result<(), crate::PaxosError> {
    if value.len() > MAX_VALUE_SIZE {
        Err(crate::PaxosError::ValueTooLarge {
            size: value.len(),
            max: MAX_VALUE_SIZE,
        })
    } else {
        Ok(())
    }
}

/// Proposal number for ordering proposals
/// Uses (round, node_id) tuple to ensure global uniqueness
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ProposalNumber {
    /// The round number
    pub round: u64,
    /// The node that created this proposal
    pub node_id: crate::NodeId,
}

impl ProposalNumber {
    /// Create a new proposal number
    pub fn new(round: u64, node_id: crate::NodeId) -> Self {
        Self { round, node_id }
    }

    /// Get the next proposal number for this node
    pub fn next(&self) -> Self {
        Self {
            round: self.round + 1,
            node_id: self.node_id,
        }
    }
}

impl PartialOrd for ProposalNumber {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ProposalNumber {
    fn cmp(&self, other: &Self) -> Ordering {
        // First compare by round, then by node_id for deterministic ordering
        self.round
            .cmp(&other.round)
            .then_with(|| self.node_id.cmp(&other.node_id))
    }
}

/// Messages exchanged during the Basic Paxos protocol
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    /// Phase 1a: Proposer asks acceptors to promise not to accept lower proposals
    Prepare {
        /// The proposal number
        n: ProposalNumber,
        /// The node that sent this message
        from: crate::NodeId,
    },

    /// Phase 1b: Acceptor promises not to accept lower proposals
    Promise {
        /// The proposal number promised
        n: ProposalNumber,
        /// The highest accepted value this acceptor has seen (if any)
        accepted: Option<(ProposalNumber, Value)>,
        /// The node that sent this message
        from: crate::NodeId,
    },

    /// Phase 2a: Proposer asks acceptors to accept a value
    Propose {
        /// The proposal number
        n: ProposalNumber,
        /// The value to accept
        value: Value,
        /// The node that sent this message
        from: crate::NodeId,
    },

    /// Phase 2b: Acceptor accepts a value
    Accept {
        /// The proposal number
        n: ProposalNumber,
        /// The accepted value
        value: Value,
        /// The node that sent this message
        from: crate::NodeId,
    },

    /// Notification that a value has been chosen
    Learn {
        /// The chosen value
        value: Value,
        /// The node that sent this message
        from: crate::NodeId,
    },

    /// Negative acknowledgment for rejected proposals
    Nack {
        /// The proposal number that was rejected
        n: ProposalNumber,
        /// The current highest promised proposal number
        promised: ProposalNumber,
        /// The node that sent this message
        from: crate::NodeId,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_proposal_number_ordering() {
        let n1 = ProposalNumber::new(1, 1);
        let n2 = ProposalNumber::new(2, 1);
        let n3 = ProposalNumber::new(1, 2);

        // Higher round wins
        assert!(n1 < n2);
        assert!(n2 > n1);

        // Same round, higher node_id wins
        assert!(n1 < n3);
        assert!(n3 > n1);

        // Equal
        let n1_copy = ProposalNumber::new(1, 1);
        assert_eq!(n1, n1_copy);
    }

    #[test]
    fn test_proposal_number_next() {
        let n = ProposalNumber::new(5, 1);
        let next = n.next();
        assert_eq!(next.round, 6);
        assert_eq!(next.node_id, 1);
    }

}
