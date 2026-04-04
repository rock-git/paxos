---
title: "feat: Rust Basic Paxos 实现（学习研究版）"
type: feat
status: active
date: 2026-04-04
origin: docs/brainstorms/2026-04-04-basic-paxos-rust-requirements.md
---

# feat: Rust Basic Paxos 实现（学习研究版）

## Overview
在空workspace中新建一个Rust crate，实现Basic Paxos共识算法。输出为可导入的库（附带单元测试和集成测试）以及一个可运行的命令行示例，用于观察多节点达成共识的完整流程。

## Problem Frame
用户希望从零实现Basic Paxos来深入理解两阶段提交和多数派原理。代码需要结构清晰、测试充分，并且能通过运行示例直观看到消息流转和最终选定值。（see origin: docs/brainstorms/2026-04-04-basic-paxos-rust-requirements.md）

## Requirements Trace
- R1. 完整的Basic Paxos两阶段提交（Prepare/Promise、Propose/Accept）
- R2. 包含Proposer、Acceptor、Learner三种角色
- R3. 保证safety：最终只有一个值被选定，且Learner只能学习已选定的值
- R4. 以Rust crate形式提供库，暴露清晰API
- R5. 使用Tokio异步运行时和channel进行节点间通信
- R6. 通信层抽象为Transport trait，支持不同实现
- R7. 使用内存存储，无需磁盘持久化
- R8. 提供命令行示例程序
- R9. 示例输出每个阶段的消息流转和最终选定值
- R10. 单元测试覆盖Prepare/Promise、Propose/Accept、Learner多数派判定
- R11. 集成测试验证多节点场景下的共识成功和少数节点故障时的safety

## Scope Boundaries
- 不实现Multi-Paxos（无连续日志复制）
- 不引入磁盘持久化、集群成员变更、Leader租约
- 不引入serde/JSON等序列化库，消息使用纯Rust enum通过内存channel传递
- 不引入thiserror/anyhow，错误类型使用简单自定义enum

## Context & Research

### Relevant Code and Patterns
- 当前workspace为空，无既有代码或模式可复用。
- 参考典型的Rust library + examples项目结构。

### Institutional Learnings
- `docs/solutions/` 目录不存在，无既有经验文档。

### External References
- （本次规划未引入外部研究；Basic Paxos算法逻辑明确，标准Rust/Tokio模式已足够支撑实现）

## Key Technical Decisions
- **消息格式**：使用纯Rust enum（`Message::Prepare { ... }`, `Message::Promise { ... }` 等），要求实现`Clone`和`Debug`。由于 Transport 基于内存 channel，不需要 serde/JSON 序列化，保持零依赖且易于阅读。
- **Transport 抽象**：定义 `Transport` trait，包含 `send(to, msg)` 和 `receive()` 方法。提供 `InMemoryTransport` 实现，内部使用 `tokio::sync::mpsc` 在节点间路由消息，便于测试和示例使用。
- **存储抽象**：定义 `Storage` trait，包含 `load_promised()`、`save_promised()`、`load_accepted()`、`save_accepted()`。提供 `InMemoryStorage` 实现，使用 `std::sync::Mutex<HashMap>` 或 `tokio::sync::Mutex<HashMap>` 保存状态。满足R7的内存存储要求，同时保留未来替换为持久化的可能性。
- **错误处理**：使用简单自定义 `PaxosError` enum（如 `Timeout`、`QuorumNotReached`、`AlreadyPromisedHigher` 等），不引入 `thiserror`/`anyhow`，降低学习成本。
- **Node 运行时**：每个节点作为一个 Tokio task 运行，内部持有 Acceptor、Learner、Proposer（若当前节点发起提案）以及 Transport 和 Storage 实例。Node 负责从 Transport 接收消息并分发给对应角色处理。
- **Proposer 发起提案**：由示例程序显式调用某个 Node 的 `propose(value)` 方法触发，不内置自动 Leader 选举。

## Open Questions

### Resolved During Planning
- **消息序列化格式**：使用纯 Rust enum 通过 channel 传递，无需 serde/JSON。
- **示例中的传输层**：使用内存 channel 的 `InMemoryTransport`，不引入 `tokio::net` loopback TCP。
- **错误处理库**：不引入 `thiserror` 或 `anyhow`，使用自定义 enum。

### Deferred to Implementation
- 具体的 `Node::run()` 消息路由模式（match + dispatch 还是 actor mailbox）可在编码时根据实现舒适度微调。
- Proposer 的超时重试策略具体参数（如重试间隔、最大重试次数）留到实现阶段确定。

## High-Level Technical Design

> *This illustrates the intended approach and is directional guidance for review, not implementation specification. The implementing agent should treat it as context, not code to reproduce.*

```mermaid
flowchart TB
    subgraph Node
        A[Acceptor]
        P[Proposer]
        L[Learner]
        R[Router / Message Loop]
    end

    T[InMemoryTransport<br/>tokio mpsc channels]

    R -->|dispatch| A
    R -->|dispatch| P
    R -->|dispatch| L
    A -->|send| T
    P -->|send| T
    L -->|send| T
    T -->|recv| R
```

**消息流程（一次成功提案）：**
1. 示例调用 `node1.propose("value_a")`。
2. Proposer 进入 Phase 1：向所有 Acceptor 广播 `Prepare(n)`。
3. 各 Acceptor 检查已承诺的编号，若 `n` 更大则保存并回复 `Promise(n, accepted_value)`。
4. Proposer 收集到多数派 `Promise` 后，选择已接受的最高值（若无则使用自己的值），进入 Phase 2：广播 `Propose(n, value)`。
5. 各 Acceptor 检查 `n` 是否匹配已承诺的编号，若匹配则保存 `Accepted(n, value)` 并回复 `Accepted(n, value)`。
6. Proposer 收集到多数派 `Accepted` 后，认为值已被选定，广播 `Learn(value)` 或直接告知 Learner。
7. Learner 在观察到多数派 Acceptor 的 `Accepted` 后，输出/保存最终选定的值。

## Implementation Units

- [ ] **Unit 1: 创建 Crate 骨架与核心类型定义**

**Goal:** 建立 Rust crate 结构，定义消息枚举、提案编号类型、错误类型和存储 trait。

**Requirements:** R4, R7

**Dependencies:** None

**Files:**
- Create: `Cargo.toml`
- Create: `src/lib.rs`
- Create: `src/message.rs`
- Create: `src/error.rs`
- Create: `src/storage.rs`

**Approach:**
- `Cargo.toml` 配置为 library crate，依赖 `tokio = { version = "1", features = ["full"] }` 和 `tracing`（可选，用于示例输出）。
- `message.rs` 定义 `Message` enum，包含 `Prepare { n }`、`Promise { n, accepted }`、`Propose { n, value }`、`Accept { n, value }`、`Learn { value }`。
- `error.rs` 定义 `PaxosError` enum，覆盖超时和非法状态。
- `storage.rs` 定义 `Storage` trait 和 `InMemoryStorage` 实现。
- `ProposalNumber` 使用 `(round, node_id)` 元组，并实现 `Ord` 以保证全局单调递增可比。

**Test scenarios:**
- Happy path: `InMemoryStorage` 能正确保存和读取 promised/accepted 状态。
- Edge case: 并发写入同一 Acceptor 状态时无数据竞争。

**Verification:**
- `cargo test` 通过 Unit 1 相关测试。

---

- [ ] **Unit 2: 实现 Transport 抽象与内存传输层**

**Goal:** 定义 `Transport` trait 并实现基于 `tokio::sync::mpsc` 的 `InMemoryTransport`，支持节点间异步收发消息。

**Requirements:** R5, R6

**Dependencies:** Unit 1

**Files:**
- Create: `src/transport.rs`

**Approach:**
- `Transport` trait 提供 `async fn send(to: NodeId, msg: Message)` 和 `fn receiver(&self) -> mpsc::Receiver<Message>`（或等效方法）。
- `InMemoryTransport` 内部维护一个从 `NodeId` 到 `mpsc::Sender<Message>` 的路由表，通过 `clone()` 分发给每个节点。
- 提供构造函数 `InMemoryTransport::new(node_count)` 一次性创建所有 channel。

**Test scenarios:**
- Happy path: 节点 A 通过 transport 向节点 B 发送消息，B 能正确收到。
- Integration: 多个节点同时收发消息，无消息丢失或错乱。

**Verification:**
- `cargo test` 通过 transport 相关测试。

---

- [ ] **Unit 3: 实现 Acceptor 与 Learner 逻辑**

**Goal:** 实现 Acceptor 的两阶段响应逻辑和 Learner 的多数派判定逻辑。

**Requirements:** R1, R2, R3, R10

**Dependencies:** Unit 1, Unit 2

**Files:**
- Create: `src/acceptor.rs`
- Create: `src/learner.rs`

**Approach:**
- `Acceptor` 结构体持有 `Storage` 和 `node_id`，暴露 `handle_prepare(n)` -> `Option<Message>` 和 `handle_propose(n, value)` -> `Option<Message>`。
- `handle_prepare` 仅在 `n > promised_n` 时更新 promised 并返回 `Promise`。
- `handle_propose` 仅在 `n >= promised_n` 时保存 accepted 并返回 `Accept`。
- `Learner` 结构体维护一个从 `value` 到收到 `Accept` 的节点 ID 集合的映射，当某个值的集合大小达到 `quorum(total_nodes)` 时，返回 `Some(chosen_value)`。

**Test scenarios:**
- Happy path: Acceptor 收到合法的 Prepare 后返回 Promise；收到匹配的 Propose 后返回 Accept。
- Edge case: Acceptor 收到更小的 proposal number 时拒绝。
- Edge case: Acceptor 收到 Propose 时 proposal number 与 promised 不一致，拒绝。
- Happy path: Learner 在收到 quorum 个 Accept 后成功判定 chosen value。
- Edge case: Learner 收到分散的多个不同值，均未达 quorum，返回 None。

**Verification:**
- `cargo test` 通过 acceptor 和 learner 的单元测试。

---

- [ ] **Unit 4: 实现 Proposer 逻辑**

**Goal:** 实现 Proposer 的两阶段提交逻辑：Prepare 阶段收集 Promise，Propose 阶段广播并收集 Accept。

**Requirements:** R1, R2, R10

**Dependencies:** Unit 1, Unit 2, Unit 3

**Files:**
- Create: `src/proposer.rs`

**Approach:**
- `Proposer` 持有 `node_id`、`total_nodes`、`Transport` 以及当前提案状态。
- 提供 `propose(value, proposal_number)` 方法，内部顺序执行 Phase 1 和 Phase 2。
- Phase 1：广播 `Prepare`，等待 `Promise` 直到超时或收到 quorum。若已存在 accepted value，则替换为已接受的值。
- Phase 2：广播 `Propose(n, value)`，等待 `Accept` 直到超时或收到 quorum。
- 任一阶段未在约定时间内收到 quorum，则返回错误（本版本不实现无限重试，仅做简单重试或一次失败）。

**Test scenarios:**
- Happy path: Proposer 成功完成两阶段提交并返回 chosen value。
- Error path: 少数 Acceptor 故障，Proposer 仍能收集到 quorum 并成功提交。
- Error path: 超过半数 Acceptor 无响应，Phase 1 或 Phase 2 超时失败。
- Edge case: Promise 中已有 accepted value，Proposer 必须使用已有值而不是原始提议值。

**Verification:**
- `cargo test` 通过 proposer 的单元测试（使用 mock transport 或 in-memory transport 配合受控 acceptor 响应）。

---

- [ ] **Unit 5: 实现 Node 运行时与消息路由**

**Goal:** 将 Acceptor、Learner、Proposer 组合成完整的 Node，实现从 Transport 接收消息并分发给对应角色处理的消息循环。

**Requirements:** R2, R4, R5

**Dependencies:** Unit 3, Unit 4

**Files:**
- Create: `src/node.rs`

**Approach:**
- `Node` 结构体包含 `node_id`、可选的 `Proposer`（当前节点若发起提案则持有）、`Acceptor`、`Learner`、以及 `Transport`。
- 提供 `Node::run()` -> 一个 `tokio::spawn` 可运行的 async 循环，不断从 transport 接收消息并 match 分发：
  - `Prepare` / `Propose` -> Acceptor
  - `Learn` -> Learner（或直接由 Proposer 在成功后将结果写入 Learner）
  - `Promise` / `Accept` -> Proposer（若当前节点是发起者）
- 提供 `Node::propose(value)` 方法，在持有 Proposer 时触发提案流程。

**Test scenarios:**
- Integration: 一个 Node 的 `run()` 循环能正确将 Prepare 路由给 Acceptor 并产生回复。
- Integration: `Node::propose` 触发完整流程后，Learner 最终输出 chosen value。

**Verification:**
- `cargo test` 通过 node 相关集成测试片段。
- `cargo build` 无警告通过。

---

- [ ] **Unit 6: 创建可运行示例程序**

**Goal:** 提供命令行示例，启动多个 Node task，演示一次成功的 Basic Paxos 共识过程并打印消息流转。

**Requirements:** R8, R9

**Dependencies:** Unit 5

**Files:**
- Create: `examples/basic_consensus.rs`

**Approach:**
- 示例中创建 3 或 5 个 Node（使用 `InMemoryTransport` 和 `InMemoryStorage`）。
- 调用其中一个 Node 的 `propose("hello-paxos")` 方法。
- 使用 `tracing_subscriber` 输出每个阶段的消息（Prepare 广播、Promise 回复、Propose 广播、Accept 回复、最终 Learn）。
- 示例最后打印 `Chosen value: hello-paxos` 并退出。

**Test scenarios:**
- Happy path: 运行 `cargo run --example basic_consensus` 后，终端输出完整的消息流转和最终选定的值。

**Verification:**
- `cargo run --example basic_consensus` 成功运行并输出一致的结果。

---

- [ ] **Unit 7: 编写单元测试与集成测试**

**Goal:** 补充测试覆盖，确保 Prepare/Promise、Propose/Accept、Learner 多数派、以及多节点场景下的 safety。

**Requirements:** R10, R11

**Dependencies:** Unit 5, Unit 6

**Files:**
- Create: `tests/integration_test.rs`
- Modify: `src/acceptor.rs`、`src/learner.rs`、`src/proposer.rs`、`src/node.rs`（添加 `#[cfg(test)]` 模块）

**Approach:**
- `acceptor.rs` / `learner.rs` / `proposer.rs` 各自的 `#[cfg(test)]` 模块已在前序单元中逐步添加，本节做查漏补缺。
- `tests/integration_test.rs` 中编写端到端场景：
  - 3 节点集群成功达成共识。
  - 5 节点集群中 2 个节点故障，仍能成功达成共识。
  - 验证 safety：一旦某个值被 learner 判定为 chosen，后续任何新 proposal 都无法改变该值。

**Execution note:** Test-first posture was partially applied earlier; this unit hardens integration coverage.

**Test scenarios:**
- Happy path (integration): 3 个健康节点对提案 `v1` 达成共识。
- Happy path (integration): 5 节点中 2 节点完全无响应，其余 3 节点仍对 `v1` 达成共识。
- Safety (integration): 先让集群对 `v1` 达成共识，再发起新提案 `v2`， learner 仍然报告 chosen value 为 `v1`。

**Verification:**
- `cargo test` 全部通过（含单元测试和集成测试）。

## System-Wide Impact

- **Interaction graph:** 这是一个完全独立的 crate，不修改任何既有代码或服务接口。
- **Error propagation:** Node 内部错误通过 `Result` 向上传播到示例程序，示例程序选择打印错误并退出。
- **State lifecycle risks:** 所有状态均为内存状态，进程退出即丢失（符合 R7 的边界约束）。
- **API surface parity:** 当前无既有 API 需要保持兼容。
- **Integration coverage:** `tests/integration_test.rs` 覆盖多节点共识和故障场景。
- **Unchanged invariants:** 不适用（greenfield 项目）。

## Risks & Dependencies

| Risk | Mitigation |
|------|------------|
| Tokio actor/消息路由模式对初学者较复杂 | 示例中仅使用简单的 `tokio::spawn` + `mpsc::channel`，避免引入 `tokio::select!` 以外的复杂并发原语 |
| 超时逻辑设计过复杂导致测试不稳定 | 在测试中注入可控 transport，避免依赖真实时间；示例中使用较长超时（如 2-5 秒） |
| Multi-Paxos 需求被提前引入 | plan 和 scope boundaries 明确排除 Multi-Paxos，代码注释中亦可标注此边界 |

## Documentation / Operational Notes

- 示例程序 `examples/basic_consensus.rs` 的输出即是最直观的文档。
- 可在 `README.md`（如需要）中简单说明运行方式：`cargo run --example basic_consensus` 和 `cargo test`。

## Sources & References

- **Origin document:** [docs/brainstorms/2026-04-04-basic-paxos-rust-requirements.md](../brainstorms/2026-04-04-basic-paxos-rust-requirements.md)
