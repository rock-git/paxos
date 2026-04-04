//! Acceptor role implementation for Basic Paxos.

use crate::{Message, NodeId, ProposalNumber, Storage, Value};
use crate::message::validate_value_size;

/// Acceptor role in the Basic Paxos protocol
///
/// The Acceptor is responsible for:
/// - Promising not to accept proposals with lower numbers (Phase 1)
/// - Accepting values from proposers (Phase 2)
#[derive(Debug)]
pub struct Acceptor<S: Storage> {
    node_id: NodeId,
    storage: S,
}

impl<S: Storage> Acceptor<S> {
    /// Create a new acceptor
    pub fn new(node_id: NodeId, storage: S) -> Self {
        Self { node_id, storage }
    }

    /// Handle a Prepare message (Phase 1)
    ///
    /// Returns a Promise message if the proposal number is higher than
    /// any previously promised number.
    pub fn handle_prepare(&mut self, n: ProposalNumber, from: NodeId) -> Option<Message> {
        let promised = self.storage.load_promised();

        // Only promise if this is a higher proposal number
        if promised.map_or(true, |p| n > p) {
            // Save the promised number
            self.storage.save_promised(n);

            // Get any previously accepted value
            let accepted = self.storage.load_accepted();

            tracing::debug!(
                "Acceptor {} promising proposal {:?} to {}, previously accepted: {:?}",
                self.node_id,
                n,
                from,
                accepted
            );

            Some(Message::Promise {
                n,
                accepted,
                from: self.node_id,
            })
        } else {
            tracing::debug!(
                "Acceptor {} rejecting prepare {:?} (already promised {:?})",
                self.node_id,
                n,
                promised
            );
            // Send Nack to allow proposer to retry immediately
            promised.map(|p| Message::Nack {
                n,
                promised: p,
                from: self.node_id,
            })
        }
    }

    /// Handle a Propose message (Phase 2)
    ///
    /// Returns an Accept message if the proposal number matches
    /// the promised number.
    pub fn handle_propose(
        &mut self,
        n: ProposalNumber,
        value: Value,
        from: NodeId,
    ) -> Option<Message> {
        // Validate value size
        if let Err(e) = validate_value_size(&value) {
            tracing::warn!("Acceptor {} rejecting propose with oversized value: {}", self.node_id, e);
            return None;
        }

        let promised = self.storage.load_promised();

        // Only accept if this proposal number == promised number
        if promised.map_or(true, |p| n == p) {
            // Save the accepted value
            self.storage.save_accepted(n, value.clone());

            tracing::debug!(
                "Acceptor {} accepting proposal {:?} with value '{}' from {}",
                self.node_id,
                n,
                value,
                from
            );

            Some(Message::Accept {
                n,
                value,
                from: self.node_id,
            })
        } else {
            tracing::debug!(
                "Acceptor {} rejecting propose {:?} (promised {:?})",
                self.node_id,
                n,
                promised
            );
            // Send Nack to allow proposer to retry immediately
            promised.map(|p| Message::Nack {
                n,
                promised: p,
                from: self.node_id,
            })
        }
    }

    /// Get the node ID of this acceptor
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Get the currently promised proposal number
    pub fn promised(&self) -> Option<ProposalNumber> {
        self.storage.load_promised()
    }

    /// Get the currently accepted value
    pub fn accepted(&self) -> Option<(ProposalNumber, Value)> {
        self.storage.load_accepted()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::InMemoryStorage;

    #[test]
    fn test_acceptor_promises_higher_number() {
        let storage = InMemoryStorage::new();
        let mut acceptor = Acceptor::new(1, storage);

        // First prepare should succeed
        let n1 = ProposalNumber::new(1, 1);
        let response = acceptor.handle_prepare(n1, 0);
        assert!(response.is_some());
        assert_eq!(
            response,
            Some(Message::Promise {
                n: n1,
                accepted: None,
                from: 1,
            })
        );
    }

    #[test]
    fn test_acceptor_rejects_lower_number() {
        let storage = InMemoryStorage::new();
        let mut acceptor = Acceptor::new(1, storage);

        // First prepare with high number
        let n2 = ProposalNumber::new(2, 1);
        acceptor.handle_prepare(n2, 0);

        // Lower number should be rejected (returns Nack)
        let n1 = ProposalNumber::new(1, 1);
        let response = acceptor.handle_prepare(n1, 0);
        assert!(response.is_some());
        assert_eq!(
            response,
            Some(Message::Nack {
                n: n1,
                promised: n2,
                from: 1,
            })
        );
    }

    #[test]
    fn test_acceptor_accepts_matching_proposal() {
        let storage = InMemoryStorage::new();
        let mut acceptor = Acceptor::new(1, storage);

        // Promise phase
        let n = ProposalNumber::new(1, 1);
        acceptor.handle_prepare(n, 0);

        // Propose phase with same number should succeed
        let response = acceptor.handle_propose(n, "value1".to_string(), 0);
        assert!(response.is_some());
        assert_eq!(
            response,
            Some(Message::Accept {
                n,
                value: "value1".to_string(),
                from: 1,
            })
        );
    }

    #[test]
    fn test_acceptor_rejects_lower_proposal() {
        let storage = InMemoryStorage::new();
        let mut acceptor = Acceptor::new(1, storage);

        // Promise higher number first
        let n2 = ProposalNumber::new(2, 1);
        acceptor.handle_prepare(n2, 0);

        // Try to propose with lower number
        let n1 = ProposalNumber::new(1, 1);
        let response = acceptor.handle_propose(n1, "value1".to_string(), 0);
        assert!(response.is_some());
        assert_eq!(
            response,
            Some(Message::Nack {
                n: n1,
                promised: n2,
                from: 1,
            })
        );
    }

    #[test]
    fn test_acceptor_returns_previous_accepted_value() {
        let storage = InMemoryStorage::new();
        let mut acceptor = Acceptor::new(1, storage);

        // First, accept a value
        let n1 = ProposalNumber::new(1, 1);
        acceptor.handle_prepare(n1, 0);
        acceptor.handle_propose(n1, "first_value".to_string(), 0);

        // Now, a new prepare should include the previously accepted value
        let n2 = ProposalNumber::new(2, 1);
        let response = acceptor.handle_prepare(n2, 0);
        assert!(response.is_some());
        if let Some(Message::Promise { accepted, .. }) = response {
            assert_eq!(accepted, Some((n1, "first_value".to_string())));
        } else {
            panic!("Expected Promise response");
        }
    }

    #[test]
    fn test_acceptor_promise_includes_node_id() {
        let storage = InMemoryStorage::new();
        let mut acceptor = Acceptor::new(42, storage);

        let n = ProposalNumber::new(1, 1);
        let response = acceptor.handle_prepare(n, 0);

        if let Some(Message::Promise { from, .. }) = response {
            assert_eq!(from, 42);
        } else {
            panic!("Expected Promise response");
        }
    }
}
