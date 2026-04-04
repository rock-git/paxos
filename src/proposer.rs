//! Proposer role implementation for Basic Paxos.

use crate::{Message, NodeId, PaxosError, ProposalNumber, Value};
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::mpsc;

/// Default timeout for each phase (milliseconds)
pub const DEFAULT_PHASE_TIMEOUT_MS: u64 = 1000;

/// Proposer role in the Basic Paxos protocol
///
/// The Proposer is responsible for:
/// - Phase 1: Sending prepare requests and collecting promises
/// - Phase 2: Sending propose requests and collecting accepts
#[derive(Debug)]
pub struct Proposer {
    node_id: NodeId,
    total_nodes: usize,
    /// Channel for receiving responses from the node's message router
    response_rx: mpsc::UnboundedReceiver<Message>,
    /// Sender half for the node to use
    response_tx: mpsc::UnboundedSender<Message>,
    /// Timeout for each phase
    phase_timeout_ms: u64,
}

/// Result of the prepare phase
#[derive(Debug, Clone)]
struct PrepareResult {
    /// The proposal number used
    n: ProposalNumber,
    /// The value to propose (may be the proposer's value or a previously accepted value)
    value: Value,
    /// Whether any acceptor had already accepted a value
    had_prior_accept: bool,
}

impl Proposer {
    /// Create a new proposer with default timeout
    pub fn new(node_id: NodeId, total_nodes: usize) -> Self {
        Self::with_timeout(node_id, total_nodes, DEFAULT_PHASE_TIMEOUT_MS)
    }

    /// Create a new proposer with custom timeout
    pub fn with_timeout(node_id: NodeId, total_nodes: usize, phase_timeout_ms: u64) -> Self {
        let (response_tx, response_rx) = mpsc::unbounded_channel();
        Self {
            node_id,
            total_nodes,
            response_rx,
            response_tx,
            phase_timeout_ms,
        }
    }

    /// Get the current phase timeout in milliseconds
    pub fn phase_timeout_ms(&self) -> u64 {
        self.phase_timeout_ms
    }

    /// Set the phase timeout in milliseconds
    pub fn set_phase_timeout(&mut self, timeout_ms: u64) {
        self.phase_timeout_ms = timeout_ms;
    }

    /// Get the sender for responses - the Node uses this to forward Promise and Accept messages
    pub fn response_sender(&self) -> mpsc::UnboundedSender<Message> {
        self.response_tx.clone()
    }

    /// Propose a value using two-phase commit
    ///
    /// The send_fn is a callback used to send messages to other nodes
    /// Returns the chosen value if consensus is reached.
    pub async fn propose<F, Fut>(
        &mut self,
        value: Value,
        proposal_number: ProposalNumber,
        mut send_fn: F,
    ) -> Result<Value, PaxosError>
    where
        F: FnMut(NodeId, Message) -> Fut,
        Fut: std::future::Future<Output = Result<(), PaxosError>>,
    {
        tracing::info!(
            "Proposer {} starting proposal {} with value '{}'",
            self.node_id,
            proposal_number.round,
            value
        );

        // Phase 1: Prepare
        let prepare_result = self.phase_one_prepare(proposal_number, value, &mut send_fn).await?;

        tracing::info!(
            "Proposer {} completed Phase 1, using value '{}' (prior_accept: {})",
            self.node_id,
            prepare_result.value,
            prepare_result.had_prior_accept
        );

        // Phase 2: Propose
        self.phase_two_propose(prepare_result, send_fn).await
    }

    /// Phase 1: Send prepare requests and collect promises
    async fn phase_one_prepare<F, Fut>(
        &mut self,
        n: ProposalNumber,
        proposed_value: Value,
        send_fn: &mut F,
    ) -> Result<PrepareResult, PaxosError>
    where
        F: FnMut(NodeId, Message) -> Fut,
        Fut: std::future::Future<Output = Result<(), PaxosError>>,
    {
        let quorum = crate::quorum_size(self.total_nodes);
        let mut promises = HashMap::new();
        let mut promise_count = 0;

        // Broadcast prepare to all nodes
        tracing::debug!("Phase 1: Broadcasting Prepare({:?}) to all nodes", n);
        for node_id in 0..self.total_nodes as u64 {
            let msg = Message::Prepare {
                n,
                from: self.node_id,
            };
            if let Err(e) = send_fn(node_id, msg).await {
                tracing::warn!("Failed to send prepare to node {}: {}", node_id, e);
            }
        }

        // Collect promises with timeout
        let timeout = Duration::from_millis(self.phase_timeout_ms);
        let deadline = tokio::time::Instant::now() + timeout;
        let mut nack_highest: Option<ProposalNumber> = None;

        while promise_count < quorum {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(PaxosError::Timeout { phase: "prepare" });
            }

            let remaining = deadline - now;
            match tokio::time::timeout(remaining, self.response_rx.recv()).await {
                Ok(Some(Message::Promise { n: promise_n, accepted, from })) => {
                    if promise_n == n {
                        tracing::debug!(
                            "Phase 1: Received Promise from node {} for proposal {:?}",
                            from, n
                        );
                        promises.insert(from, accepted);
                        promise_count += 1;
                    }
                }
                Ok(Some(Message::Nack { n: nack_n, promised, from })) => {
                    if nack_n == n {
                        tracing::debug!(
                            "Phase 1: Received Nack from node {} (promised {:?})",
                            from, promised
                        );
                        // Track the highest promised number we've seen
                        if nack_highest.map_or(true, |h| promised > h) {
                            nack_highest = Some(promised);
                        }
                    }
                }
                Ok(Some(other)) => {
                    tracing::debug!("Phase 1: Received unexpected message: {:?}", other);
                }
                Ok(None) => {
                    return Err(PaxosError::Transport {
                        message: "Response channel closed".to_string(),
                    });
                }
                Err(_) => {
                    // Check if we received enough Nacks to know we can't succeed
                    if let Some(highest) = nack_highest {
                        return Err(PaxosError::AlreadyPromisedHigher {
                            requested: n,
                            promised: highest,
                        });
                    }
                    return Err(PaxosError::Timeout { phase: "prepare" });
                }
            }
        }

        // Check if any acceptor had already accepted a value
        let mut highest_accepted: Option<(ProposalNumber, Value)> = None;
        for (_, accepted) in &promises {
            if let Some((accepted_n, accepted_value)) = accepted {
                if highest_accepted
                    .as_ref()
                    .map_or(true, |(highest_n, _)| accepted_n > highest_n)
                {
                    highest_accepted = Some((*accepted_n, accepted_value.clone()));
                }
            }
        }

        let (value_to_propose, had_prior_accept) = if let Some((_, value)) = highest_accepted {
            (value, true)
        } else {
            (proposed_value, false)
        };

        Ok(PrepareResult {
            n,
            value: value_to_propose,
            had_prior_accept,
        })
    }

    /// Phase 2: Send propose requests and collect accepts
    async fn phase_two_propose<F, Fut>(
        &mut self,
        prepare_result: PrepareResult,
        mut send_fn: F,
    ) -> Result<Value, PaxosError>
    where
        F: FnMut(NodeId, Message) -> Fut,
        Fut: std::future::Future<Output = Result<(), PaxosError>>,
    {
        let n = prepare_result.n;
        let value = prepare_result.value;
        let quorum = crate::quorum_size(self.total_nodes);
        let mut accept_count = 0;

        // Broadcast propose to all nodes
        tracing::debug!(
            "Phase 2: Broadcasting Propose({:?}, '{}') to all nodes",
            n, value
        );
        for node_id in 0..self.total_nodes as u64 {
            let msg = Message::Propose {
                n,
                value: value.clone(),
                from: self.node_id,
            };
            if let Err(e) = send_fn(node_id, msg).await {
                tracing::warn!("Failed to send propose to node {}: {}", node_id, e);
            }
        }

        // Collect accepts with timeout
        let timeout = Duration::from_millis(self.phase_timeout_ms);
        let deadline = tokio::time::Instant::now() + timeout;
        let mut nack_highest: Option<ProposalNumber> = None;

        while accept_count < quorum {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(PaxosError::QuorumNotReached {
                    received: accept_count,
                    required: quorum,
                });
            }

            let remaining = deadline - now;
            match tokio::time::timeout(remaining, self.response_rx.recv()).await {
                Ok(Some(Message::Accept {
                    n: accept_n,
                    value: accept_value,
                    from,
                })) => {
                    if accept_n == n && accept_value == value {
                        tracing::debug!(
                            "Phase 2: Received Accept from node {} for proposal {:?}",
                            from, n
                        );
                        accept_count += 1;
                    }
                }
                Ok(Some(Message::Nack { n: nack_n, promised, from })) => {
                    if nack_n == n {
                        tracing::debug!(
                            "Phase 2: Received Nack from node {} (promised {:?})",
                            from, promised
                        );
                        if nack_highest.map_or(true, |h| promised > h) {
                            nack_highest = Some(promised);
                        }
                    }
                }
                Ok(Some(other)) => {
                    tracing::debug!("Phase 2: Received unexpected message: {:?}", other);
                }
                Ok(None) => {
                    return Err(PaxosError::Transport {
                        message: "Response channel closed".to_string(),
                    });
                }
                Err(_) => {
                    if let Some(highest) = nack_highest {
                        return Err(PaxosError::AlreadyPromisedHigher {
                            requested: n,
                            promised: highest,
                        });
                    }
                    return Err(PaxosError::QuorumNotReached {
                        received: accept_count,
                        required: quorum,
                    });
                }
            }
        }

        tracing::info!(
            "Proposer {} reached consensus on value '{}' with {} accepts",
            self.node_id,
            value,
            accept_count
        );

        Ok(value)
    }

    /// Get the node ID
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_proposer_creation() {
        let proposer = Proposer::new(0, 3);
        assert_eq!(proposer.node_id(), 0);
    }
}
