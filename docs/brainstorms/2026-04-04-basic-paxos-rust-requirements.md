---
date: 2026-04-04
topic: basic-paxos-rust
---

# Rust Basic Paxos 实现（学习研究版）

## Problem Frame
用户希望通过实现一个最小可用、可运行的 Basic Paxos 算法来深入理解共识机制。目标环境是学习研究，因此代码需要结构清晰、测试充分，并能通过可运行的示例直观观察 Paxos 的执行流程。

## Requirements

**核心算法**
- R1. 实现完整的 Basic Paxos 两阶段提交（Prepare/Promise 和 Propose/Accept）。
- R2. 包含 Proposer、Acceptor 和 Learner 三种角色。
- R3. 保证 safety：只有一个提案值会被最终选定；已选定的值不可变；Learner 只能学习到已被选定的值。

**工程结构**
- R4. 以 Rust crate 的形式提供库（`lib.rs`），暴露清晰的 API（如 `Node`、`Proposer`、`Acceptor`、`Learner`）。
- R5. 库内部使用 Tokio 异步运行时（`tokio::spawn`、`tokio::sync::mpsc`）处理节点间通信。
- R6. 通信层抽象为 trait（如 `Transport`），允许在测试和示例中使用不同的实现（如内存 channel、模拟消息延迟/丢包）。
- R7. 持久化逻辑使用内存存储（`HashMap` 等）即可，不需要写入磁盘文件。

**可运行示例**
- R8. 提供命令行示例程序（`examples/` 或 `bin/`），可以在单机上启动多个 Paxos 节点进程/任务，模拟一次共识过程。
- R9. 示例输出每个阶段的消息流转和最终选定的值，便于观察算法行为。

**测试**
- R10. 为 Prepare/Promise、Propose/Accept 以及 Learner 的多数派判定编写单元测试。
- R11. 提供集成测试：在多节点场景下验证 Basic Paxos 能成功达成共识，并在少数节点故障时保持 safety。

## Success Criteria
- 运行示例命令后，能看到多个 Acceptor 最终对同一个值达成一致。
- 单元测试和集成测试全部通过，覆盖两阶段提交的核心逻辑和多数派规则。
- 代码结构清晰，每个角色（Proposer/Acceptor/Learner）职责单一，无需额外文档即可阅读。

## Scope Boundaries
- 本版本仅实现 Basic Paxos，不实现 Multi-Paxos（不支持连续多个值的日志复制）。
- 不引入磁盘持久化、集群成员变更、Leader 租约等生产级优化。
- 不实现真正的网络 TCP/UDP 传输，示例使用内存 channel 或本地 loopback 模拟。

## Key Decisions
- **库 + 示例程序**：既可以通过 API 和测试逐行理解算法，又能运行完整示例观察效果。
- **Tokio 异步**：虽然学习成本稍高，但更贴近真实分布式系统的并发模型，且 channel 通信在异步下更自然。
- **内存存储**：第一版本优先展示核心共识逻辑，避免持久化文件操作带来的额外复杂度。

## Dependencies / Assumptions
- 依赖 `tokio` 作为异步运行时。
- 示例运行在单机，通过 Tokio task 或本地进程模拟多节点。

## Outstanding Questions

### Resolve Before Planning
- （无）

### Deferred to Planning
- [Needs research] 消息序列化格式（`serde` + JSON 还是直接用 Rust enum 通过 channel 传递）。
- [Needs research] 示例中是纯 memory channel 还是用 `tokio::net` 做 loopback TCP 模拟真实网络。
- [Technical] 是否需要引入 `thiserror` 或 `anyhow` 进行错误处理。

## Next Steps
→ `/ce:plan` for structured implementation planning.
