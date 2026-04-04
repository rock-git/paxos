//! Transport abstraction for node-to-node communication.

use crate::{Message, NodeId};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;

/// Transport trait for sending and receiving messages between nodes
///
/// This trait abstracts the network layer, allowing for different
/// implementations (in-memory channels, TCP, etc.)
#[async_trait::async_trait]
pub trait Transport: Send + Sync + Clone + 'static {
    /// Send a message to a specific node
    async fn send(&self, to: NodeId, msg: Message) -> Result<(), crate::PaxosError>;

    /// Receive a message from the transport
    async fn recv(&self) -> Option<Message>;

    /// Try to receive a message without blocking
    fn try_recv(&self) -> Option<Message>;

    /// Get the node ID associated with this transport
    fn node_id(&self) -> NodeId;

    /// Get the total number of nodes in the cluster
    fn total_nodes(&self) -> usize;
}

/// Router that distributes messages to the correct node
#[derive(Debug)]
pub struct MessageRouter {
    nodes: HashMap<NodeId, mpsc::UnboundedSender<Message>>,
}

impl MessageRouter {
    /// Create a new message router
    pub fn new() -> Self {
        Self {
            nodes: HashMap::new(),
        }
    }

    /// Register a node's sender
    pub fn register(&mut self, node_id: NodeId, sender: mpsc::UnboundedSender<Message>) {
        self.nodes.insert(node_id, sender);
    }

    /// Route a message to the target node
    pub fn route(&self, to: NodeId, msg: Message) -> Result<(), crate::PaxosError> {
        if let Some(sender) = self.nodes.get(&to) {
            sender.send(msg).map_err(|_| crate::PaxosError::Transport {
                message: format!("Failed to send to node {}", to),
            })
        } else {
            Err(crate::PaxosError::Transport {
                message: format!("Node {} not found", to),
            })
        }
    }
}

impl Default for MessageRouter {
    fn default() -> Self {
        Self::new()
    }
}

/// Shared in-memory transport that uses a central router
#[derive(Debug, Clone)]
pub struct InMemoryTransport {
    node_id: NodeId,
    total_nodes: usize,
    receiver: Arc<tokio::sync::Mutex<mpsc::UnboundedReceiver<Message>>>,
    router: Arc<tokio::sync::Mutex<MessageRouter>>,
}

impl InMemoryTransport {
    /// Create a cluster of shared memory transports
    pub fn create_cluster(node_count: usize) -> Vec<Self> {
        let node_ids: Vec<NodeId> = (0..node_count as u64).collect();
        let mut transports = Vec::new();
        let mut senders = HashMap::new();
        let mut receivers = HashMap::new();

        // Create channels for each node
        for &node_id in &node_ids {
            let (tx, rx) = mpsc::unbounded_channel();
            senders.insert(node_id, tx);
            receivers.insert(node_id, rx);
        }

        // Create router
        let mut router = MessageRouter::new();
        for (node_id, sender) in senders {
            router.register(node_id, sender);
        }
        let router = Arc::new(tokio::sync::Mutex::new(router));

        // Create transports
        for node_id in node_ids {
            let rx = receivers.remove(&node_id).unwrap();
            let transport = Self {
                node_id,
                total_nodes: node_count,
                receiver: Arc::new(tokio::sync::Mutex::new(rx)),
                router: router.clone(),
            };
            transports.push(transport);
        }

        transports
    }
}

#[async_trait::async_trait]
impl Transport for InMemoryTransport {
    async fn send(&self, to: NodeId, msg: Message) -> Result<(), crate::PaxosError> {
        tracing::debug!("Node {} sending to {}: {:?}", self.node_id, to, msg);
        let router = self.router.lock().await;
        router.route(to, msg)
    }

    async fn recv(&self) -> Option<Message> {
        let mut rx = self.receiver.lock().await;
        rx.recv().await
    }

    fn try_recv(&self) -> Option<Message> {
        // Try to lock without blocking - if we can't get the lock, return None
        if let Ok(mut rx) = self.receiver.try_lock() {
            rx.try_recv().ok()
        } else {
            None
        }
    }

    fn node_id(&self) -> NodeId {
        self.node_id
    }

    fn total_nodes(&self) -> usize {
        self.total_nodes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ProposalNumber;

    #[tokio::test]
    async fn test_in_memory_transport_send_recv() {
        let mut transports = InMemoryTransport::create_cluster(3);
        assert_eq!(transports.len(), 3);

        let transport0 = transports.remove(0);
        let transport1 = transports.remove(0);

        // Node 0 sends to Node 1
        let msg = Message::Prepare {
            n: ProposalNumber::new(1, 0),
            from: 0,
        };
        transport0.send(1, msg.clone()).await.unwrap();

        // Node 1 should receive the message
        let received = transport1.recv().await;
        assert_eq!(received, Some(msg));
    }

    #[tokio::test]
    async fn test_in_memory_transport_multiple_messages() {
        let transports = InMemoryTransport::create_cluster(3);

        // Send multiple messages
        for i in 0..3 {
            let msg = Message::Prepare {
                n: ProposalNumber::new(i as u64, 0),
                from: 0,
            };
            transports[0].send(i as u64, msg).await.unwrap();
        }

        // Each node should receive one message
        for i in 0..3 {
            let received = transports[i].recv().await;
            assert!(received.is_some());
            if let Some(Message::Prepare { n, from }) = received {
                assert_eq!(n.round, i as u64);
                assert_eq!(from, 0);
            }
        }
    }

    #[test]
    fn test_message_router() {
        let mut router = MessageRouter::new();
        let (tx, mut rx) = mpsc::unbounded_channel();

        router.register(1, tx);

        let msg = Message::Prepare {
            n: ProposalNumber::new(1, 0),
            from: 0,
        };
        router.route(1, msg.clone()).unwrap();

        let received = rx.try_recv().unwrap();
        assert_eq!(received, msg);
    }

    #[tokio::test]
    async fn test_transport_properties() {
        let transports = InMemoryTransport::create_cluster(5);

        for (i, transport) in transports.iter().enumerate() {
            assert_eq!(transport.node_id(), i as u64);
            assert_eq!(transport.total_nodes(), 5);
        }
    }
}
