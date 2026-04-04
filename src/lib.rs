//! Basic Paxos consensus algorithm implementation in Rust.
//!
//! This crate provides a library implementation of the Basic Paxos consensus algorithm
//! with Proposer, Acceptor, and Learner roles. It uses Tokio for async runtime and
//! provides in-memory transport for testing and demonstration.

pub mod acceptor;
pub mod error;
pub mod learner;
pub mod message;
pub mod node;
pub mod proposer;
pub mod storage;
pub mod transport;

pub use acceptor::Acceptor;
pub use error::PaxosError;
pub use learner::Learner;
pub use message::{Message, ProposalNumber, Value};
pub use node::{Node, NodeCommand};
pub use proposer::Proposer;
pub use storage::{InMemoryStorage, Storage};
pub use transport::{InMemoryTransport, Transport};

/// Node identifier type
pub type NodeId = u64;

/// Calculate quorum size for given total nodes (majority)
pub fn quorum_size(total_nodes: usize) -> usize {
    (total_nodes / 2) + 1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_quorum_size() {
        assert_eq!(quorum_size(3), 2);
        assert_eq!(quorum_size(5), 3);
        assert_eq!(quorum_size(7), 4);
    }
}
