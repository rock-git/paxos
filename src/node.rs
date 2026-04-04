//! Node runtime combining all Paxos roles.

use crate::{
    acceptor::Acceptor,
    learner::Learner,
    proposer::Proposer,
    InMemoryStorage, Message, NodeId, PaxosError, ProposalNumber, Transport, Value,
};
use tokio::sync::{mpsc, oneshot};
use std::time::Duration;

/// Commands that can be sent to a running node
#[derive(Debug)]
pub enum NodeCommand {
    /// Request to propose a value
    Propose {
        value: Value,
        proposal_number: ProposalNumber,
        /// Channel to send the result back
        respond_to: oneshot::Sender<Result<Value, PaxosError>>,
    },
    /// Get the current chosen value
    GetChosenValue {
        respond_to: oneshot::Sender<Option<Value>>,
    },
}

/// A Paxos node that can act as Proposer, Acceptor, and/or Learner
#[derive(Debug)]
pub struct Node<T: Transport> {
    node_id: NodeId,
    acceptor: Acceptor<InMemoryStorage>,
    learner: Learner,
    /// Whether this node can act as a proposer
    is_proposer: bool,
    transport: T,
    total_nodes: usize,
    /// Command channel receiver (if running as a managed node)
    command_rx: Option<mpsc::UnboundedReceiver<NodeCommand>>,
    /// Command channel sender (for external use)
    command_tx: mpsc::UnboundedSender<NodeCommand>,
}

impl<T: Transport> Node<T> {
    /// Create a new node with acceptor and learner roles
    pub fn new(node_id: NodeId, total_nodes: usize, transport: T) -> Self {
        let acceptor = Acceptor::new(node_id, InMemoryStorage::new());
        let learner = Learner::new(total_nodes);
        let (command_tx, command_rx) = mpsc::unbounded_channel();

        Self {
            node_id,
            acceptor,
            learner,
            is_proposer: false,
            transport,
            total_nodes,
            command_rx: Some(command_rx),
            command_tx,
        }
    }

    /// Get a command sender for this node
    pub fn command_sender(&self) -> mpsc::UnboundedSender<NodeCommand> {
        self.command_tx.clone()
    }

    /// Enable proposer role for this node
    pub fn enable_proposer(&mut self) {
        self.is_proposer = true;
    }

    /// Propose a value directly (requires proposer role, node not running)
    ///
    /// This method is used when the node is not running in a separate task.
    /// For running nodes, use the command channel instead.
    pub async fn propose(
        &mut self,
        value: Value,
        proposal_number: ProposalNumber,
    ) -> Result<Value, PaxosError> {
        if !self.is_proposer {
            return Err(PaxosError::NotProposer);
        }

        let mut proposer = Proposer::new(self.node_id, self.total_nodes);
        let response_tx = proposer.response_sender();

        // Run message processing concurrently with the proposal
        // by spawning a task that forwards messages to the proposer
        let transport = self.transport.clone();
        let forward_handle = tokio::spawn(async move {
            let timeout = Duration::from_millis(1500);
            let deadline = tokio::time::Instant::now() + timeout;

            loop {
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    break;
                }

                let remaining = deadline - now;
                match tokio::time::timeout(remaining, transport.recv()).await {
                    Ok(Some(msg @ (Message::Promise { .. } | Message::Accept { .. } | Message::Nack { .. }))) => {
                        if let Err(_) = response_tx.send(msg) {
                            break; // Proposer is done
                        }
                    }
                    Ok(Some(_)) => {} // Other messages are ignored by forwarder
                    Ok(None) => break,
                    Err(_) => break, // Timeout
                }
            }
        });

        // Run the proposal
        let result = proposer
            .propose(value, proposal_number, |to, msg| {
                let transport = self.transport.clone();
                async move { transport.send(to, msg).await }
            })
            .await;

        // Wait for forwarder to finish
        let _ = tokio::time::timeout(Duration::from_millis(100), forward_handle).await;

        result
    }

    /// Run the node's message processing loop
    /// This method runs indefinitely until the transport is closed
    pub async fn run(&mut self) {
        tracing::info!("Node {} starting message processing loop", self.node_id);

        // Take ownership of the command receiver
        let mut command_rx = self
            .command_rx
            .take()
            .expect("Node already running or run_for was called");

        loop {
            tokio::select! {
                // Handle incoming transport messages
                msg = self.transport.recv() => {
                    match msg {
                        Some(msg) => {
                            self.handle_message(msg).await;
                        }
                        None => {
                            tracing::info!("Node {} transport closed, shutting down", self.node_id);
                            break;
                        }
                    }
                }

                // Handle commands
                cmd = command_rx.recv() => {
                    match cmd {
                        Some(cmd) => self.handle_command(cmd).await,
                        None => {
                            tracing::debug!("Node {} command channel closed", self.node_id);
                            // Continue running, just no more external commands
                        }
                    }
                }
            }
        }
    }

    /// Run the node's message processing loop with a timeout
    /// Returns after the timeout duration
    pub async fn run_for(&mut self, duration: std::time::Duration) {
        let deadline = tokio::time::Instant::now() + duration;

        // Take ownership of the command receiver
        let mut command_rx = self
            .command_rx
            .take()
            .expect("Node already running or run_for was called");

        loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }

            let remaining = deadline - now;

            tokio::select! {
                // Handle incoming transport messages
                msg = self.transport.recv() => {
                    match msg {
                        Some(msg) => {
                            self.handle_message(msg).await;
                        }
                        None => {
                            tracing::info!("Node {} transport closed, shutting down", self.node_id);
                            break;
                        }
                    }
                }

                // Handle commands
                cmd = command_rx.recv() => {
                    if let Some(cmd) = cmd {
                        self.handle_command(cmd).await;
                    }
                }

                // Timeout
                _ = tokio::time::sleep(remaining) => {
                    break;
                }
            }
        }

        // Put the receiver back so run/run_for can be called again
        self.command_rx = Some(command_rx);
    }

    /// Handle a node command
    async fn handle_command(&mut self, cmd: NodeCommand) {
        match cmd {
            NodeCommand::Propose {
                value,
                proposal_number,
                respond_to,
            } => {
                if !self.is_proposer {
                    let _ = respond_to.send(Err(PaxosError::NotProposer));
                    return;
                }

                // Spawn the proposal in a separate task so the run loop can
                // continue processing messages
                let transport = self.transport.clone();
                let node_id = self.node_id;
                let total_nodes = self.total_nodes;

                tokio::spawn(async move {
                    // Create a fresh proposer for this proposal
                    let mut proposer = Proposer::new(node_id, total_nodes);
                    let response_tx = proposer.response_sender();
                    let transport_clone = transport.clone();

                    // Spawn a task to forward Promise/Accept messages to the proposer
                    let forward_handle = tokio::spawn(async move {
                        let timeout = Duration::from_millis(1500);
                        let deadline = tokio::time::Instant::now() + timeout;

                        loop {
                            let now = tokio::time::Instant::now();
                            if now >= deadline {
                                break;
                            }

                            let remaining = deadline - now;
                            match tokio::time::timeout(remaining, transport_clone.recv()).await {
                                Ok(Some(msg @ (Message::Promise { .. } | Message::Accept { .. } | Message::Nack { .. }))) => {
                                    if let Err(_) = response_tx.send(msg) {
                                        break; // Proposer is done
                                    }
                                }
                                Ok(Some(_)) => {} // Other messages ignored
                                Ok(None) => break,
                                Err(_) => break, // Timeout
                            }
                        }
                    });

                    // Run the proposal
                    let result = proposer
                        .propose(value, proposal_number, |to, msg| {
                            let transport = transport.clone();
                            async move { transport.send(to, msg).await }
                        })
                        .await;

                    // Wait for forwarder to finish
                    let _ = tokio::time::timeout(Duration::from_millis(100), forward_handle).await;

                    let _ = respond_to.send(result);
                });
            }
            NodeCommand::GetChosenValue { respond_to } => {
                let value = self.learner.chosen_value().cloned();
                let _ = respond_to.send(value);
            }
        }
    }

    /// Handle a single incoming message
    async fn handle_message(&mut self, msg: Message) {
        tracing::debug!("Node {} received message: {:?}", self.node_id, msg);

        match msg {
            Message::Prepare { n, from } => {
                if let Some(response) = self.acceptor.handle_prepare(n, from) {
                    if let Err(e) = self.transport.send(from, response).await {
                        tracing::warn!("Node {} failed to send promise: {}", self.node_id, e);
                    }
                }
            }
            Message::Propose { n, value, from } => {
                if let Some(response) = self.acceptor.handle_propose(n, value.clone(), from) {
                    // Send accept response
                    if let Err(e) = self.transport.send(from, response.clone()).await {
                        tracing::warn!("Node {} failed to send accept: {}", self.node_id, e);
                    }

                    // Also record in learner
                    if let Message::Accept { n, value, from } = response {
                        self.learner.record_accept(n, value, from);
                    }
                }
            }
            // Promise, Accept, and Nack messages are handled by the proposal task's forwarder
            // when running via command channel, or by the propose() method's forwarder
            Message::Promise { .. } | Message::Accept { .. } | Message::Nack { .. } => {
                tracing::debug!(
                    "Node {} received {:?} (will be handled by proposal forwarder)",
                    self.node_id,
                    msg
                );
            }
            Message::Learn { value, from } => {
                tracing::info!(
                    "Node {} learned value '{}' from node {}",
                    self.node_id, value, from
                );
            }
        }
    }

    /// Get the chosen value if one has been learned
    pub fn chosen_value(&self) -> Option<&Value> {
        self.learner.chosen_value()
    }

    /// Get the node ID
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Check if this node has the proposer role
    pub fn is_proposer(&self) -> bool {
        self.is_proposer
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::InMemoryTransport;

    #[test]
    fn test_node_creation() {
        let transport = InMemoryTransport::create_cluster(3).remove(0);
        let node = Node::new(0, 3, transport);

        assert_eq!(node.node_id(), 0);
        assert!(!node.is_proposer());
        assert_eq!(node.chosen_value(), None);
    }

    #[test]
    fn test_node_enable_proposer() {
        let transport = InMemoryTransport::create_cluster(3).remove(0);
        let mut node = Node::new(0, 3, transport);

        assert!(!node.is_proposer());
        node.enable_proposer();
        assert!(node.is_proposer());
    }

    #[tokio::test]
    async fn test_node_propose_without_role() {
        let transport = InMemoryTransport::create_cluster(3).remove(0);
        let mut node = Node::new(0, 3, transport);

        let result = node
            .propose("test".to_string(), ProposalNumber::new(1, 0))
            .await;
        assert!(matches!(result, Err(PaxosError::NotProposer)));
    }

    #[tokio::test]
    async fn test_node_command_channel() {
        let transport = InMemoryTransport::create_cluster(3).remove(0);
        let mut node = Node::new(0, 3, transport);
        node.enable_proposer();

        let sender = node.command_sender();

        // Start node in background
        let handle = tokio::spawn(async move {
            node.run_for(Duration::from_millis(100)).await;
            node
        });

        // Send a command
        let (tx, rx) = oneshot::channel();
        sender
            .send(NodeCommand::GetChosenValue { respond_to: tx })
            .unwrap();

        // Wait for response
        let result = tokio::time::timeout(Duration::from_millis(50), rx).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap().unwrap(), None);

        // Wait for node to finish
        let _ = handle.await;
    }
}
