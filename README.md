# go-event-driven

Firefly 事件基础库。当前提供 M1 快照路径的核心包与 `go-micro` 适配实现：事件信封与描述注册（`event`）、显式 PostgreSQL 迁移（`migrations`）、事务 Outbox（`outbox.Store` / `Append` / `WakeupSignal`）、Polling Relay（`outbox.PGQueue` / `relay.Worker`）、受控 NATS JetStream 发布/消费绑定与滞后统计（`natsjs.Publisher` / `natsjs.PullConsumer`）、事务 Inbox 与 SNAPSHOT 消费运行器（`inbox.TransactionalProcessor` / `consumer.Runner`）、持久化失败预算与受控隔离恢复（`quarantine.PGStore` / `quarantine.Worker`），以及 `go-micro` 单向桥接与可观测性托管（`adapter`）。已引用正式发布的 `gormx v1.0.6`，可独立构建；生产采用继续按场景完成 PoC 和故障验收。

## 安装

首个发布版本为 `v0.0.1`，使用 Go 1.27.3 或更高版本：

```bash
go get github.com/fireflycore/go-event-driven@v0.0.1
```

按需导入核心包；接入 `go-micro` 时，由组合根额外导入 `github.com/fireflycore/go-event-driven/adapter`。版本 `v0.0.1` 提供 SNAPSHOT + 本地数据库事务路径，其他消费语义按能力门控拒绝启用。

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

## 端到端接线示意（SNAPSHOT + 持久化隔离）

```go
// 1. 组合根：同一数据库的 tx.Manager 驱动业务 Repo、事务 Outbox 与事务 Inbox。
txMgr, err := tx.NewManager(gormDB)
if err != nil {
	return err
}
wakeup := outbox.NewWakeupSignal()
outboxStore, err := outbox.NewStore(
	txMgr,
	builder,
	outbox.WithNotifier(wakeup),
)
if err != nil {
	return err
}

// 2. 持久化失败预算与受控重驱存储（与 Inbox/业务表同库）。
qStore, err := quarantine.NewPGStore(sqlDB)
if err != nil {
	return err
}

// 3. 发布端与消费端各自使用最小运行凭证建立独立 NATS 连接。
pubCreds, err := natsjs.LoadCredentialsFile("/opt/firefly/infra/certs/nats/publisher.json")
if err != nil {
	return err
}
pubNC, pubJS, err := natsjs.Connect(natsjs.ClientConfig{
	URL:         "tls://192.168.1.100:18511",
	Credentials: pubCreds,
	TLS: natsjs.TLSConfig{
		CACertPath:     "/opt/firefly/infra/certs/nats/ca.pem",
		ClientCertPath: "/opt/firefly/infra/certs/nats/publisher.pem",
		ClientKeyPath:  "/opt/firefly/infra/certs/nats/publisher-key.pem",
	},
})
if err != nil {
	return err
}
defer pubNC.Close()

publisher, err := natsjs.NewPublisher(
	pubJS,
	natsjs.DefaultPublisherConfig("FF_IT_M1_EVENTS", "evt.it_m1.firefly_it."),
)
if err != nil {
	return err
}
if _, err := publisher.VerifyBinding(ctx); err != nil {
	return err
}

consCreds, err := natsjs.LoadCredentialsFile("/opt/firefly/infra/certs/nats/consumer.json")
if err != nil {
	return err
}
consNC, consJS, err := natsjs.Connect(natsjs.ClientConfig{
	URL:         "tls://192.168.1.100:18511",
	Credentials: consCreds,
	TLS: natsjs.TLSConfig{
		CACertPath:     "/opt/firefly/infra/certs/nats/ca.pem",
		ClientCertPath: "/opt/firefly/infra/certs/nats/consumer.pem",
		ClientKeyPath:  "/opt/firefly/infra/certs/nats/consumer-key.pem",
	},
})
if err != nil {
	return err
}
defer consNC.Close()

pullConsumer, err := natsjs.NewPullConsumer(
	consJS,
	natsjs.DefaultConsumerConfig("FF_IT_M1_EVENTS", "FF_IT_M1_SNAPSHOT", "it_m1"),
)
if err != nil {
	return err
}
if _, err := pullConsumer.VerifyBinding(ctx); err != nil {
	return err
}

// 4. 启动 Relay、带持久化失败预算的 SNAPSHOT Consumer 及受控隔离恢复 Worker。
queue, err := outbox.NewPGQueue(sqlDB)
if err != nil {
	return err
}
relayWorker, err := relay.NewWorker(
	queue,
	publisher,
	relay.DefaultConfig(),
	relay.WithWakeup(wakeup.C()),
)
if err != nil {
	return err
}
runner, err := consumer.NewRunner(
	pullConsumer,
	registry,
	txMgr,
	consumer.DefaultConfig(),
	[]consumer.RouteBinding{
		{
			Subscription: event.SubscriptionDescriptor{
				ConsumerScope: "authz.user_projection",
				EventType:     "example.user.disabled.v1",
				HandlerMode:   event.HandlerModeTransactional,
				Capabilities: event.SubscriptionCapabilities{
					MaxDeliver: -1,
				},
			},
			AllowedEnv:          "it_m1",
			AllowedSourceAppIDs: []string{"firefly_it"},
			Handler:             applySnapshotProjection,
		},
	},
	consumer.WithQuarantine(qStore, consumer.DefaultQuarantineConfig("authz.consumer")),
)
if err != nil {
	return err
}
qWorker, err := quarantine.NewWorker(
	qStore,
	runner.ReplayQuarantined,
	quarantine.DefaultWorkerConfig(),
	quarantine.WithWorkerHooks(adapter.NewQuarantineWorkerHooks(serverLogger, metrics)),
)
if err != nil {
	return err
}

// 5. 经 adapter.OutboxAdapter 与 adapter.Runtime 接入 go-micro 生命周期与可观测性。
bridgedOutbox, err := adapter.NewOutboxAdapter(
	outboxStore,
	adapter.WithExpectedServiceAppID(appCfg.Id),
)
if err != nil {
	return err
}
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
	adapter.WithWorker("quarantine", qWorker),
	adapter.WithWorker("metrics", metrics),
	adapter.WithCleanup("nats_publisher_conn", func(context.Context) error {
		pubNC.Close()
		return nil
	}),
	adapter.WithCleanup("nats_consumer_conn", func(context.Context) error {
		consNC.Close()
		return nil
	}),
	adapter.WithCleanup("metrics_reg", func(context.Context) error {
		return metrics.Close()
	}),
)
if err != nil {
	return err
}
// 在 sidecar-agent Serve 中调用 eventRuntime.Start(ctx)，Shutdown 中调用 eventRuntime.Stop(ctx)。
_ = bridgedOutbox
_ = eventRuntime
```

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

缺少集成测试配置或证书文件时直接失败，不跳过冒充通过。数据库集成测试均在目标库创建本轮独占 schema 并在结束时仅清理本轮 schema，不修改共享 public 表；普通单元测试无需远端。开发机不启动基础设施，连接已有测试服务器，不安装 Docker 或 Testcontainers。
