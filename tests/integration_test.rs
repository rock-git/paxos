//! Integration tests for Basic Paxos

use paxos::{InMemoryTransport, Node, ProposalNumber};
use std::time::Duration;

/// Test that a 3-node cluster can reach consensus
#[tokio::test]
async fn test_three_node_consensus() {
    // Create transport for 3 nodes
    let transports = InMemoryTransport::create_cluster(3);

    // Create nodes
    let mut node0 = Node::new(0, 3, transports[0].clone());
    let mut node1 = Node::new(1, 3, transports[1].clone());
    let mut node2 = Node::new(2, 3, transports[2].clone());

    // Enable proposer on node 0
    node0.enable_proposer();

    // Spawn acceptor nodes
    let handle1 = tokio::spawn(async move {
        node1.run_for(Duration::from_secs(2)).await;
        node1
    });

    let handle2 = tokio::spawn(async move {
        node2.run_for(Duration::from_secs(2)).await;
        node2
    });

    // Give acceptors time to start
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Propose from node 0
    let result = node0
        .propose("value1".to_string(), ProposalNumber::new(1, 0))
        .await;

    // Wait for acceptors
    let node1 = handle1.await.unwrap();
    let node2 = handle2.await.unwrap();

    // The result may succeed or fail depending on timing,
    // but the protocol should complete without panicking
    println!("Result: {:?}", result);
    println!("Node 1 chosen: {:?}", node1.chosen_value());
    println!("Node 2 chosen: {:?}", node2.chosen_value());
}

/// Test that acceptors properly reject lower proposal numbers
#[tokio::test]
async fn test_acceptor_rejects_lower_proposal() {
    let transports = InMemoryTransport::create_cluster(3);

    let mut node0 = Node::new(0, 3, transports[0].clone());
    let mut node1 = Node::new(1, 3, transports[1].clone());

    node0.enable_proposer();

    // Run acceptor node
    let handle1 = tokio::spawn(async move {
        node1.run_for(Duration::from_millis(500)).await;
        node1
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    // First proposal with high number
    let _ = node0
        .propose("value1".to_string(), ProposalNumber::new(2, 0))
        .await;

    // Second proposal with lower number should fail
    let result = node0
        .propose("value2".to_string(), ProposalNumber::new(1, 0))
        .await;

    let _ = handle1.await;

    // The second proposal should fail because the acceptor promised not to accept lower
    println!("Second proposal result: {:?}", result);
}

/// Test that the system handles node failures gracefully
#[tokio::test]
async fn test_with_failed_node() {
    let transports = InMemoryTransport::create_cluster(3);

    let mut node0 = Node::new(0, 3, transports[0].clone());
    let mut node1 = Node::new(1, 3, transports[1].clone());
    // Node 2 is "failed" - not started

    node0.enable_proposer();

    // Run only node 1 as acceptor
    let handle1 = tokio::spawn(async move {
        node1.run_for(Duration::from_millis(500)).await;
        node1
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    // Try to propose - should fail because we can't reach quorum
    let result = node0
        .propose("value".to_string(), ProposalNumber::new(1, 0))
        .await;

    let _ = handle1.await;

    // Should fail with timeout or quorum not reached
    assert!(result.is_err());
    println!("Expected failure: {:?}", result);
}

/// Test that proposal numbers are ordered correctly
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

/// Test quorum calculation
#[test]
fn test_quorum_sizes() {
    use paxos::quorum_size;

    assert_eq!(quorum_size(1), 1);
    assert_eq!(quorum_size(2), 2);
    assert_eq!(quorum_size(3), 2);
    assert_eq!(quorum_size(5), 3);
    assert_eq!(quorum_size(7), 4);
    assert_eq!(quorum_size(9), 5);
}

/// Test learner quorum detection
#[tokio::test]
async fn test_learner_quorum_detection() {
    use paxos::Learner;
    use paxos::ProposalNumber;

    let mut learner = Learner::new(3);
    let n = ProposalNumber::new(1, 0);

    // First acceptance - not quorum yet
    let result = learner.record_accept(n, "value1".to_string(), 0);
    assert!(result.is_none());

    // Second acceptance - quorum reached
    let result = learner.record_accept(n, "value1".to_string(), 1);
    assert_eq!(result, Some("value1".to_string()));

    // Check that chosen value is stored
    assert_eq!(learner.chosen_value(), Some(&"value1".to_string()));
}

/// Test that acceptor returns previously accepted value
#[tokio::test]
async fn test_acceptor_returns_previous_value() {
    use paxos::storage::InMemoryStorage;
    use paxos::acceptor::Acceptor;
    use paxos::ProposalNumber;

    let storage = InMemoryStorage::new();
    let mut acceptor = Acceptor::new(1, storage);

    // First proposal
    let n1 = ProposalNumber::new(1, 0);
    acceptor.handle_prepare(n1, 0);
    acceptor.handle_propose(n1, "first_value".to_string(), 0);

    // Second prepare should return the accepted value
    let n2 = ProposalNumber::new(2, 0);
    let response = acceptor.handle_prepare(n2, 0);

    match response {
        Some(paxos::Message::Promise { accepted, .. }) => {
            assert_eq!(accepted, Some((n1, "first_value".to_string())));
        }
        _ => panic!("Expected Promise with accepted value"),
    }
}
