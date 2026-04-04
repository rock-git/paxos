//! Error types for Paxos consensus algorithm.

use std::fmt;

/// Errors that can occur during Paxos consensus
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PaxosError {
    /// Proposal was rejected because a higher proposal number was already promised
    AlreadyPromisedHigher {
        /// The requested proposal number
        requested: crate::ProposalNumber,
        /// The promised proposal number
        promised: crate::ProposalNumber,
    },

    /// Value exceeds maximum size limit
    ValueTooLarge {
        /// The size of the value
        size: usize,
        /// The maximum allowed size
        max: usize,
    },

    /// Could not reach quorum within timeout
    Timeout {
        /// Description of what timed out
        phase: &'static str,
    },

    /// Quorum not reached (not enough responses)
    QuorumNotReached {
        /// Number of responses received
        received: usize,
        /// Number required for quorum
        required: usize,
    },

    /// Node is not a proposer
    NotProposer,

    /// Value was already chosen with a different value
    ValueAlreadyChosen {
        /// The value that was already chosen
        existing: crate::Value,
        /// The new value that was attempted
        attempted: crate::Value,
    },

    /// Transport error
    Transport {
        /// Description of the transport error
        message: String,
    },
}

impl fmt::Display for PaxosError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PaxosError::AlreadyPromisedHigher { requested, promised } => {
                write!(f, "Already promised higher proposal: requested {:?}, promised {:?}", requested, promised)
            }
            PaxosError::ValueTooLarge { size, max } => {
                write!(f, "Value too large: {} bytes (max {} bytes)", size, max)
            }
            PaxosError::Timeout { phase } => write!(f, "Timeout during {}", phase),
            PaxosError::QuorumNotReached { received, required } => {
                write!(f, "Quorum not reached: received {}, required {}", received, required)
            }
            PaxosError::NotProposer => write!(f, "Node is not a proposer"),
            PaxosError::ValueAlreadyChosen { existing, attempted } => {
                write!(f, "Value already chosen: existing '{}', attempted '{}'", existing, attempted)
            }
            PaxosError::Transport { message } => write!(f, "Transport error: {}", message),
        }
    }
}

impl std::error::Error for PaxosError {}
