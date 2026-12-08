// Package saga 实现消息驱动的持久化编排式 Saga 内核。
//
// 核心边界与语义：
//   - 跨服务步骤推进通过 Outbox + 可靠消息（COMMAND / REPLY）完成，不依赖下游同步 RPC 客户端。
//   - 支持顺序（A → B、A → B → C → D）与并行分支汇合（A → (B ∥ C) → D）有向无环图（DAG）。
//   - 参与方通过 sys_saga_participant_step 单行持久化仲裁正向执行、确定业务拒绝、未知态、取消 tombstone 与补偿。
//   - 编排器通过 sys_saga_instance / sys_saga_step 与 claim_token CAS 实现多实例租约接管与崩溃恢复。
//   - Saga 通过本地事务与业务补偿达成最终一致，不承诺数据库式全局隔离；中间已提交本地效果在补偿前可能对并发读可见。
//   - TCC 预留模型不在本包当前实现范围内；本包不反向导入 adapter、go-micro 或任何业务仓库。
package saga
