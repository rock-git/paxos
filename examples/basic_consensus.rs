//! Basic consensus example demonstrating Basic Paxos
//!
//! This example creates a 3-node cluster and demonstrates a successful
//! consensus round where all nodes agree on a single value.

use paxos::{InMemoryTransport, Node, NodeCommand, ProposalNumber};
use std::time::Duration;
use tracing::{info, Level};

#[tokio::main]
async fn main() {
    // Initialize tracing for nice output
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .with_target(false)
        .with_thread_ids(false)
        .init();

    info!("=== Basic Paxos Consensus Example ===");
    info!("Creating 3-node cluster...\n");

    // Create transport for 3 nodes
    let transports = InMemoryTransport::create_cluster(3);

    // Create all nodes
    let mut node0 = Node::new(0, 3, transports[0].clone());
    let mut node1 = Node::new(1, 3, transports[1].clone());
    let mut node2 = Node::new(2, 3, transports[2].clone());

    // Enable proposer role on node 0
    node0.enable_proposer();
    info!("Node 0 enabled as proposer");

    // Get command sender before moving node
    let node0_sender = node0.command_sender();

    // Spawn all nodes
    let handle0 = tokio::spawn(async move {
        node0.run_for(Duration::from_secs(3)).await;
        node0
    });

    let handle1 = tokio::spawn(async move {
        node1.run_for(Duration::from_secs(3)).await;
        node1
    });

    let handle2 = tokio::spawn(async move {
        node2.run_for(Duration::from_secs(3)).await;
        node2
    });

    // Give nodes time to start
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Send propose command via the command channel
    info!("\n=== Starting Consensus Round ===");
    info!("Node 0 proposing value: 'hello-paxos'");

    let (tx, rx) = tokio::sync::oneshot::channel();
    node0_sender
        .send(NodeCommand::Propose {
            value: "hello-paxos".to_string(),
            proposal_number: ProposalNumber::new(1, 0),
            respond_to: tx,
        })
        .expect("Failed to send propose command");

    // Wait for the result with timeout
    let result = tokio::time::timeout(Duration::from_secs(3), rx).await;

    match result {
        Ok(Ok(Ok(chosen_value))) => {
            info!("\n=== Consensus Reached ===");
            info!("Chosen value: {}", chosen_value);
        }
        Ok(Ok(Err(e))) => {
            info!("\n=== Consensus Failed ===");
            info!("Error: {}", e);
        }
        Ok(Err(_)) => {
            info!("\n=== Consensus Failed ===");
            info!("Command channel closed unexpectedly");
        }
        Err(_) => {
            info!("\n=== Consensus Timeout ===");
            info!("Proposal timed out waiting for responses");
        }
    }

    // Wait for all nodes to finish
    let node0 = handle0.await.unwrap();
    let node1 = handle1.await.unwrap();
    let node2 = handle2.await.unwrap();

    // Check the learned value in each node
    info!("\n=== Final State ===");
    info!("Node 0 chosen value: {:?}", node0.chosen_value());
    info!("Node 1 chosen value: {:?}", node1.chosen_value());
    info!("Node 2 chosen value: {:?}", node2.chosen_value());

    info!("\n=== Example Complete ===");
}
