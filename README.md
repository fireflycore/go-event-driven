# go-event-driven

Firefly 事件基础库。当前提供 M1 快照路径的核心包与 `go-micro` 适配实现：事件信封与描述注册（`event`）、显式 PostgreSQL 迁移（`migrations`）、事务 Outbox（`outbox.Store` / `Append` / `WakeupSignal`）、Polling Relay（`outbox.PGQueue` / `relay.Worker`）、受控 NATS JetStream 发布/消费绑定与滞后统计（`natsjs.Publisher` / `natsjs.PullConsumer`）、事务 Inbox 与 SNAPSHOT 消费运行器（`inbox.TransactionalProcessor` / `consumer.Runner`）、持久化失败预算与受控隔离恢复（`quarantine.PGStore` / `quarantine.Worker`），以及 `go-micro` 单向桥接与可观测性托管（`adapter`）。已引用正式发布的 `gormx v1.0.6`，可独立构建；生产采用继续按场景完成 PoC 和故障验收。

## 安装

当前版本为 `v0.0.2`，首个版本为 `v0.0.1`。使用 Go 1.27.3 或更高版本：

```bash
go get github.com/fireflycore/go-event-driven@v0.0.2
```

按需导入核心包；接入 `go-micro` 时，由组合根额外导入 `github.com/fireflycore/go-event-driven/adapter`。版本 `v0.0.2` 提供 SNAPSHOT + 本地数据库事务路径，其他消费语义按能力门控拒绝启用。

## 基础库边界

- 核心事件包（`event`、`outbox`、`inbox`、`relay`、`consumer`、`quarantine`、`natsjs`、`migrations`）不引用统一 Proto 仓库、业务生成代码、Protobuf runtime、gRPC 或 `go-micro`，也不要求 Buf/protoc。
- `go-micro` 保持纯同步运行时，绝不反向依赖 `go-event-driven`；身份归因提取、OTel 异步 Span Link、M1 核心指标、日志 Hooks 与生命周期托管单向收口在 `go-event-driven/adapter`。
- 领域载荷由调用方或应用适配层编码为 `[]byte`，本库按原样复制、存储和传递，不反射领域消息、不解析业务字段。
- 注册表按稳定 `event_type` 绑定路由、版本和消费语义。消费方根据相同事件类型选择自己的载荷解码器，业务 Schema 演进由应用管理。
- `source_app_id` 使用部署绑定的服务身份。应用适配层负责核对载荷与提供方、租户、完整聚合键一致，再调用基础库。
- 事务 Outbox 与事务 Inbox 直接复用 `gormx/tx` 的活跃事务句柄与提交后回调能力，不另建事务 Context Key，不静默退回根连接，也不使用 GORM Hook 隐式发事件。
- NATS 运行发布端与消费端均强制双向 TLS、角色用户名/密码与各自 `CustomInboxPrefix`，仅通过 `STREAM.INFO` / `CONSUMER.INFO` 核验预建对象，绝不自动创建或修改 Stream/Consumer。
- 隔离与失败预算采用独立短事务持久化：隔离记录未提交成功前绝不 `Term/ACK`；同键异摘要拒绝覆盖；`quarantine.Worker` 仅续跑经受控命令审批进入 `RETRYING` 的任务，绝不循环自动重放所有 `QUARANTINED` 消息。
- 本库不读取 Consul 凭证；运行时参数由组合根注入。基础库和同步运行时保持单向依赖边界，不引入 Saga/TCC、CDC、Redis、Kafka 或完整控制面 UI。

## 代码组织

| 目录 | 职责 |
| --- | --- |
| `event/` | 信封、描述符、注册表、订阅能力门控与编码；领域事件归应用 |
| `outbox/`、`inbox/` | 可靠发布与消费幂等的本地事务边界 |
| `relay/`、`consumer/` | 后台调度、投递处理与恢复接入 |
| `quarantine/` | 失败预算、查询、审批命令与租约恢复存储 |
| `natsjs/` | 连接配置、预建绑定、传输投递与消费统计 |
| `adapter/` | go-micro 身份桥接、Outbox 包装、Trace、Metrics、Runtime |
| `migrations/` | 嵌入 SQL 与显式迁移核验 |
| `internal/testutil/eventtest/` | 集成测试公用 PG/NATS 环境读取和连接；仅 `integration` 构建启用 |

文件按处理职责分开：`consumer/runner.go` 负责装配和拉取循环，`process.go` 处理单条投递，`replay.go` 执行受控重放，`failure.go` 决定失败处置；配置与路由分别放在 `config.go`、`binding.go`。隔离存储入口为 `quarantine/store.go`，SQL 按 `intake.go`、`query.go`、`command.go`、`recovery.go` 组织，行解码收在 `record_codec.go`。

`adapter` 内的可信身份、Outbox 包装、运行时、预检、指标采集分别有独立文件。应用组合根负责装配这些组件；业务事件契约、发布器和消费处理器放在服务自己的 `internal/event/`，事务与业务操作在 `biz` 编排、SQL 在 `data` 实现。

`v0.0.2` 按职责拆分内部文件并统一远程集成测试支持，保留 `v0.0.1` 的全部公开 API、包路径和生产处理逻辑；升级无需修改调用代码或执行新的 SQL 迁移。

## 消费与恢复边界

- 消费运行器与事务 Inbox 必须拥有物理事务提交边界。入口收到已有、跨库或过期事务上下文时拒绝处理，不拉取、写隔离记录或 ACK；业务与 Inbox 真正提交后才确认消息。
- 预取队列和处理中消息均发送 `InProgress`。NATS 适配器强制核验显式 ACK、无限 MaxDeliver 和 Pull 模式；运行器读取实际 AckWait（BackOff 非空时取首项），把心跳与拉取等待限制在其三分之一内，并检查批次不超过 Broker 上限。其他 Source 应实现 `DeliveryPolicyProvider` 提供实际约束。
- `adapter` 是可选的框架适配包，目前负责对接 `go-micro`；`go-micro` 不反向引用事件库。核心包的依赖链不引用 `go-micro`、业务 Proto、Protobuf runtime 或 gRPC；集成包通过 `go-micro` 使用其框架依赖。
- `adapter.Runtime.Start` 与 `Run` 都监督 Worker 退出；预检期间 Stop 会取消启动且等待其退出，Worker 致命退出会终止同组 Worker、执行清理并保持 FAILED。
- 未识别事件持久化到接收职责后，新增 Handler 不自动解除隔离。受控命令显式提供 `TargetConsumerScope`，持久化目标和审计；原 `consumer_scope`、事件 ID 和载荷保持不变。已确定业务职责的失败禁止改 scope 绕过去重。
- 新增迁移 `0002_quarantine_replay_target.sql` 为隔离记录和命令增加目标职责；不修改 `0001` 或其校验和。部署时显式 Apply，运行时只读 VerifyApplied。

受控重放命令示意（仅由已鉴权的运维/控制端调用）：

```go
command, err := qStore.RequestRedrive(ctx, quarantine.RedriveRequest{
    QuarantineID:          record.ID,
    CommandIdempotencyKey: operationID,
    ExpectedClaimToken:    record.ClaimToken,
    ActorUserID:           trustedOperatorID,
    Reason:                "Handler 已部署，批准重放",
    TargetConsumerScope:   "authz.user_projection",
})
```

目标职责必须已在恢复 Worker 对应的 Runner 中注册；相同命令键改变目标会被拒绝。`TargetConsumerScope` 为空时沿用原职责。

## 公开 API 概览

- **事件契约（`event`）**：`Envelope`、`EventDescriptor`、`Registry`、`Builder`、`PreparedEvent`、`BuildSubject` / `ParseSubject`、`TenantScope` / `GlobalScope`、`ValidateEnvelopeBinding`、`ValidateSubscription`。
- **显式迁移（`migrations`）**：`Migrations`、`Apply`、`Applied`、`VerifyApplied`。
- **事务 Outbox 与 Relay 队列（`outbox`）**：
  - 写入侧：`Outbox`、`TxAccessor`、`NewStore`、`Append`、`AppendPrepared`、`AppendOption`、`Notifier`、`WakeupSignal`。
  - 队列侧：`RelayQueue`、`ClaimedRecord`、`NewPGQueue`（`ClaimBatch`、`RenewLease`、`MarkSent`、`MarkRetryOrDead`、`PurgeSentBefore`、`CountByStatus`）。
- **双触发 Relay（`relay`）**：`Publisher`、`Message`、`Backoff`、`ExponentialBackoff`、`Config`、`Hooks`、`NewWorker`、`Run`、`ProcessOnce`、`PurgeOnce`。
- **受控 NATS JetStream（`natsjs`）**：`LoadCredentialsFile`、`ClientConfig`、`Connect`、`NewPublisher`（`VerifyBinding`、`Publish`）、`NewPullConsumer`（`VerifyBinding`、`Fetch`、`InspectStats`）。
- **事务 Inbox 与 SNAPSHOT Consumer（`inbox`、`consumer`）**：
  - `inbox.TxExecutor`、`inbox.TransactionalProcessor`（`NewTransactionalProcessor`、`Process`，基于 `ON CONFLICT (consumer_scope, event_id) DO NOTHING` 与 R10 冲突态校验）、`inbox.CountByStatus`。
  - `consumer.Delivery`、`consumer.Source`、`consumer.RouteBinding`、`consumer.WithQuarantine`、`consumer.NewRunner`、`Run`、`ProcessOnce`、`ProcessDelivery`、`ReplayQuarantined`。
- **持久化失败预算、隔离与受控恢复（`quarantine`）**：
  - `quarantine.NewPGStore`（`CheckTakeover`、`RecordBusinessFailure`、`QuarantineImmediately`、`ResolveRetryPendingInTx`、`GetByID`、`List`、`ListCommands`、`RequestRedrive`、`MarkResolvedByAudit`、`ClaimRetryingBatch`、`RenewRetryingLease`、`MarkRedriveSucceeded`、`MarkRedriveFailed`、`CountOpen`）。
  - `quarantine.NewWorker`（`Run`、`ProcessOnce`，配合 `runner.ReplayQuarantined` 沿用原 `consumer_scope` 与原 `event_id` 受控重放）。
- **`go-micro` 桥接与可观测性（`adapter`）**：
  - 部署身份与可信归因：`ProducerIdentityFromAppConfig`、`VerifyServiceAppMatch`、`AttributionFromContext`、`AppendOptionFromContext`、`NewOutboxAdapter`（透明包装 `outbox.Outbox`，提取 `InvokeAppId` / `UserContext.UserId` 与活动 Span，绝不复制 `Session`、Token 或签名串）。
  - 异步链路追踪：`SpanContextFromEnvelope`、`SpanLinkFromEnvelope`、`WrapTransactionalHandler`（新建独立根 Consumer Span + 生产者 Span Link，同时完整保留 `txCtx` 中的 `gormx/tx` 事务句柄）。
  - M1 指标与日志 Hooks：`NewMetrics`、`NewPGInboxStatusCounter`（暴露 `outbox_pending_count`、`outbox_dead_count`、`consumer_lag`、`consumer_oldest_unacked_age`、`consumer_retention_headroom`、`inbox_unknown_count`、`quarantine_open_count` 及运行期计数器）、`NewRelayHooks`、`NewConsumerHooks`、`NewQuarantineWorkerHooks`。
  - 生命周期托管：`NewRuntime`、`WithPrecheck`（内置 `MigrationsPrecheck`、`PublisherBindingPrecheck`、`ConsumerBindingPrecheck`）、`WithWorker`、`WithCleanup`、`Start`、`Stop`、`Run`、`Status`（启动前门控未过绝不拉起 Worker；停机先停领取并在 `GracePeriod` 内等待在途提交/ACK 完成，再按 LIFO 逆序关闭连接）。

## 接入方式

业务 UseCase 在现有本地事务内写业务事实并调用应用事件发布端口；发布器负责 JSON 编码，再调用 `outbox.Outbox.Append`。业务层无需组装 NATS 连接、Envelope 或 Worker。

```go
return transaction.InTx(ctx, func(txCtx context.Context) error {
    state, err := repository.Replace(txCtx, command)
    if err != nil {
        return err
    }
    return publisher.Publish(txCtx, state)
})
```

上面的 `repository`、`publisher` 是应用端口，`transaction`、仓储和 Outbox 共享同一个数据库的 `gormx/tx.Manager`。同步或事件模式在组合根选择，避免在每个业务操作中检查开关。

组合根构造 Registry、Outbox、Relay、Consumer 和隔离恢复 Worker，再交给 Runtime。下面的 Worker、连接与 `metrics` 均已构造；构造失败时由组合根释放已获得的资源。

```go
eventRuntime, err := adapter.NewRuntime(
    adapter.RuntimeConfig{
        GracePeriod:     15 * time.Second,
        PrecheckTimeout: 10 * time.Second,
        Logger:          serverLogger,
    },
    adapter.WithPrecheck("migrations", adapter.MigrationsPrecheck(sqlDB)),
    adapter.WithPrecheck("nats_publisher", adapter.PublisherBindingPrecheck(publisher)),
    adapter.WithPrecheck("nats_consumer", adapter.ConsumerBindingPrecheck(pullConsumer)),
    adapter.WithWorker("relay", relayWorker),
    adapter.WithWorker("consumer", runner),
    adapter.WithWorker("quarantine", quarantineWorker),
    adapter.WithWorker("metrics", metrics),
    adapter.WithCleanup("publisher_conn", func(context.Context) error {
        publisherConn.Close()
        return nil
    }),
    adapter.WithCleanup("consumer_conn", func(context.Context) error {
        consumerConn.Close()
        return nil
    }),
    adapter.WithCleanup("metrics", func(context.Context) error {
        return metrics.Close()
    }),
)
if err != nil {
    return err
}
// 预检失败时也执行 Stop，释放已经构造的连接与指标。
defer func() {
    _ = eventRuntime.Stop(context.Background())
}()
// 在进程 Serve 的受监督任务中直接返回 Run 的结果。
// 与其他监听并行启动时，ready 只在 Runtime 进入 RUNNING 后返回成功。
// Shutdown 调用 Stop(ctx)，等待在途 Worker 并按逆序释放资源。
return eventRuntime.Run(ctx)
```

消费 Handler 在 Runner 提供的 `txCtx` 中调用业务投影仓储；Inbox 完成标记、投影和重载意图应在该事务内提交。Handler 不自行 ACK，不在本地事务中执行外部副作用。跨进程通知任务只依赖持久化意图与发布端口。

可编译、可执行的完整接线见 [adapter 集成测试](adapter/integration_test.go)；其中涵盖角色凭证、Trace Link、指标、迁移门控和运行时启停。[consumer 集成测试](consumer/integration_test.go)覆盖核心发布与消费链。业务分层遵循前述应用 `internal/event/`、`biz`、`data` 与组合根职责。

## 迁移与测试

`migrations.Migrations()` 提供嵌入 SQL 和校验和，`migrations.Apply(ctx, db)` 显式应用，`VerifyApplied` 只读核对；构造组件不会执行 AutoMigrate。

依赖使用已发布的 `gormx v1.0.6`，无需相邻源码、临时工作区或本机路径 replace：

```bash
GOWORK=off go test -race -count=1 ./...
GOWORK=off go vet -tags=integration ./...
```

远程 PostgreSQL 18.3 + NATS JetStream 全套集成测试（覆盖迁移、事务 Outbox 双库、Relay CAS Fencing、NATS 最小权限绑定、端到端 SNAPSHOT 消费/乱序防倒灌、持久化隔离/受控重驱崩溃接管以及 `adapter` 生命周期/Trace Link/M1 指标采集；因多个包复用同一测试 durable Consumer，使用 `-p 1` 串行执行各包避免跨包争抢消息）：

```bash
export FIREFLY_IT_PG_ADDR=192.168.1.100:10112
export FIREFLY_IT_PG_DB=firefly_event_it
export FIREFLY_IT_PG_SECONDARY_DB=firefly_event_it_b
export FIREFLY_IT_PG_CERT_DIR=/opt/certs/postgres
# 通过私有测试配置注入 FIREFLY_IT_PG_USER 和 FIREFLY_IT_PG_PASSWORD。

export FIREFLY_IT_NATS_URL=tls://192.168.1.100:18511
export FIREFLY_IT_NATS_STREAM=FF_IT_M1_EVENTS
export FIREFLY_IT_NATS_CONSUMER=FF_IT_M1_SNAPSHOT
# 填写运行 Go 测试进程的机器上实际证书目录；当前本机已交接路径如下。
# NATS 服务器的 Compose 挂载目录仍为 /opt/certs/nats，两者无需相同。
export FIREFLY_IT_NATS_CERT_DIR=/opt/firefly/infra/certs/nats

GOWORK=off go test -p 1 -race -tags=integration -count=1 -v ./migrations ./outbox ./relay ./natsjs ./consumer ./quarantine ./adapter
```

各套件统一通过 `internal/testutil/eventtest/` 读取测试环境：支持 PG DSN 或地址/库名配置、证书目录或独立证书路径，以及 NATS 角色 JSON 或显式凭证。PG 密码以原值保留，通过 URL 编码传入；连接使用 verify-full mTLS，不使用环境派生的备用连接。缺少集成测试配置或证书文件时直接失败，不跳过冒充通过。数据库集成测试均在目标库创建本轮独占 schema 并在结束时仅清理本轮 schema，不修改共享 public 表；普通单元测试无需远端。开发机不启动基础设施，连接已有测试服务器，不安装 Docker 或 Testcontainers。
