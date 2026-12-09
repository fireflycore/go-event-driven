# go-event-driven

Firefly 事件与分布式事务基础库。`v0.0.4` 提供事件信封与描述注册（`event`）、显式 PostgreSQL 迁移（`migrations`）、事务 Outbox（`outbox.Store` / `Append` / `WakeupSignal`）、Polling Relay（`outbox.PGQueue` / `relay.Worker`）、受控 NATS JetStream 发布/消费绑定与滞后统计（`natsjs.Publisher` / `natsjs.PullConsumer`）、事务 Inbox 与消费运行器（`inbox.TransactionalProcessor` / `consumer.Runner`）、持久化失败预算与受控隔离恢复（`quarantine.PGStore` / `quarantine.Worker`）、统一应用入口（`adapter.Application` / `Catalog`），以及同时支持消息和 RPC 传输的持久化 Saga 内核（`saga` 及迁移 `0003` / `0004`）。

`v0.0.4` 新增事务外 RPC Saga、纯 RPC 独立启用、混合传输流程及可信服务身份桥接；保留 `v0.0.3` 的消息 API、COMMAND/REPLY v1 和原迁移校验和。依赖维持 `gormx v1.0.7`，不需要本机 replace。

## 安装

当前版本为 `v0.0.4`，首个版本为 `v0.0.1`。使用 Go 1.27.3 或更高版本：

```bash
go get github.com/fireflycore/go-event-driven@v0.0.4
```

按需导入核心包；接入 `go-micro` 时，由组合根额外导入 `github.com/fireflycore/go-event-driven/adapter`。支持 SNAPSHOT + 本地事务消费，以及使用消息或 RPC 传输的 Saga；其他消费语义仍按能力门控限制启用。

## 基础库边界

- 核心包（`event`、`outbox`、`inbox`、`relay`、`consumer`、`quarantine`、`natsjs`、`migrations`、`saga`）不引用 `adapter`、统一 Proto 仓库、业务生成代码、Protobuf runtime、gRPC 或 `go-micro`，也不要求 Buf/protoc。
- `go-micro` 保持纯同步运行时，绝不反向依赖 `go-event-driven`；身份归因提取、OTel 异步 Span Link、M1 核心指标、日志 Hooks 与生命周期托管单向收口在 `go-event-driven/adapter`。
- 普通事件载荷由调用方或应用适配层编码为 `[]byte`，本库按原样复制、存储和传递，不反射领域消息、不解析业务字段；Saga 的步骤输入遵循下文统一 JSON 编码与摘要规范。
- 注册表按稳定 `event_type` 绑定路由、版本和消费语义。消费方根据相同事件类型选择自己的载荷解码器，业务 Schema 演进由应用管理。
- `source_app_id` 使用部署绑定的服务身份。应用适配层负责核对载荷与提供方、租户、完整聚合键一致，再调用基础库。
- 事务 Outbox 与事务 Inbox 直接复用 `gormx/tx` 的活跃事务句柄与提交后回调能力，不另建事务 Context Key，不静默退回根连接，也不使用 GORM Hook 隐式发事件。
- NATS 运行发布端与消费端均强制双向 TLS、角色用户名/密码与各自 `CustomInboxPrefix`，仅通过 `STREAM.INFO` / `CONSUMER.INFO` 核验预建对象，绝不自动创建或修改 Stream/Consumer。
- 隔离与失败预算采用独立短事务持久化：隔离记录未提交成功前绝不 `Term/ACK`；同键异摘要拒绝覆盖；`quarantine.Worker` 仅续跑经受控命令审批进入 `RETRYING` 的任务，绝不循环自动重放所有 `QUARANTINED` 消息。
- 本库不读取 Consul 凭证；运行时参数由组合根注入。基础库和同步运行时保持单向依赖边界；本版提供消息/RPC Saga，尚未实现 TCC、CDC、Redis、Kafka 或完整控制面 UI（调用 TCC 预留模型当前明确不支持）。

## 代码组织

| 目录 | 职责 |
| --- | --- |
| `event/` | 信封、描述符、注册表、订阅能力门控与编码；领域事件归应用 |
| `outbox/`、`inbox/` | 可靠发布与消费幂等的本地事务边界 |
| `relay/`、`consumer/` | 后台调度、投递处理与恢复接入 |
| `quarantine/` | 失败预算、查询、审批命令与租约恢复存储 |
| `natsjs/` | 连接配置、预建绑定、传输投递与消费统计 |
| `saga/` | 传输中立 Saga 内核：版本化 DAG 流程、共享协议与摘要、持久化编排器（支持 `MESSAGE` 与事务外 `RPC` 传输）、参与方单行步骤仲裁与后台恢复 Worker |
| `adapter/` | 应用级 Application/Catalog（统一普通事件、消息 Saga 与独立纯 RPC 事务装配）、go-micro 身份/RPC 桥接、Trace、Metrics、Runtime |
| `migrations/` | 嵌入 SQL 与显式迁移核验（`0001` M1 基建、`0002` 隔离重放目标、`0003` Saga 三表、`0004` Saga 传输字段与约束） |
| `internal/testutil/eventtest/` | 集成测试公用 PG/NATS 环境读取和连接；仅 `integration` 构建启用 |

文件按处理职责分开：`consumer/runner.go` 负责装配和拉取循环，`process.go` 处理单条投递，`replay.go` 执行受控重放，`failure.go` 决定失败处置；配置与路由分别放在 `config.go`、`binding.go`。隔离存储入口为 `quarantine/store.go`，SQL 按 `intake.go`、`query.go`、`command.go`、`recovery.go` 组织，行解码收在 `record_codec.go`。

`adapter` 内的可信身份、Outbox 包装、运行时、预检、指标采集分别有独立文件。应用通过 Application/Catalog 统一接入；各服务自己的 `internal/event/` 保存注册、出入站消息、发布器和消费方法，以消息字段和版本兼容，不引用兄弟业务仓库的 Go 契约模块。消息在事件适配层转换为本服务业务模型，事务与业务操作在 `biz` 编排、SQL 在 `data` 实现。

`v0.0.2` 按职责拆分内部文件并统一远程集成测试支持，保留 `v0.0.1` 的全部公开 API、包路径和生产处理逻辑；升级无需修改调用代码或执行新的 SQL 迁移。

## 从 v0.0.3 升级到 v0.0.4

- 部署前通过受控迁移流程显式应用 `0004_saga_transport.sql`，再执行迁移预检；消息模式和纯 RPC 模式都使用这一完整迁移集。启动构造不会自动执行 DDL，`0001` / `0002` / `0003` 校验和保持不变。
- 旧消息构造函数、注册方法和 COMMAND/REPLY v1 保持兼容；未声明 Transport 的远端步骤仍按 MESSAGE 执行。已有在途流程保留原版本和绑定，切换 RPC 须使用新的 WorkflowVersion。
- 纯 RPC 事务通过 `Transactions.Enabled=true`、`Enabled=false` 独立启用，登记 RPCBinding 和预期服务身份；无需 NATS URL、事件描述符、订阅组或 Outbox 实例。
- RPC 步骤必须填写有效 `ExpectedSourceAppID`，客户端从可信传输认证提供非空 `VerifiedPeerAppID`；服务端从已验证上下文取得调用者身份。
- `RecoveryWorkerConfig.StepTimeout` / `SagaConfig.RecoveryStepTimeout` 分别限制每次数据库操作，RPC 使用自身步骤期限；批次排队及调用期间持续续租，取消结果有界保存。公开手工推进入口仍沿用调用方 Context 期限。
- 依赖仍为正式 `gormx v1.0.7`，没有新增或升级模块依赖；TCC 不在本版范围。

## 从 v0.0.2 升级

- 已有低层 API 与普通 SNAPSHOT 语义保持兼容；应用可逐步采用 `Application` / `Catalog` 统一入口。
- 部署前须通过受控迁移流程显式应用 `0003_saga_infrastructure.sql`（新增 Saga 三表），再运行库的迁移预检；原 `0001` / `0002` 校验和保持不变，启动构造不会自动迁移。
- 依赖升级至 `gormx v1.0.7`，保留普通嵌套 `InTx` 的 rollback-only 保障，Saga 使用新增受控子作用域隔离业务写与提交回调。
- 普通订阅者不决定事务结果。Saga 参与者必须显式注册，业务负责补偿及并发版本/所有权保护；TCC 尚未实现。

## 应用级接入

`adapter.Application` 为每个应用统一装配连接、事务 Outbox、Relay、多个订阅组、隔离恢复、指标与生命周期。应用用一个 `Catalog` 声明发布契约和事件处理方法，无需为每类事件复制基础设施装配。

```go
catalog, err := adapter.NewCatalog(
    adapter.Publish(userUpdatedDescriptor),
    adapter.Subscribe("projections", "account.user_projection", userUpdatedDescriptor, handleUserUpdated),
    adapter.Subscribe("projections", "account.user_projection", userDisabledDescriptor, handleUserDisabled),
)
```

同一组共用一个预建 Consumer，按 `event_type` 分发给相应方法；同一消费职责可以处理多种事件。每组的 `ApplicationConfig.Subscriptions[group].Sources` 逐事件声明可信生产者；订阅组和注册方法须完整匹配，缺少来源或重复 durable 绑定时启动装配失败。需要独立消费进度或吞吐时使用另一个组，不复制运行时。单个组内同一事件只能绑定一个方法，需要多个独立处理职责时分别注册到不同组，并分别使用稳定的消费 scope。

`Application` 统一支持普通 `SNAPSHOT` 事件与消息/RPC `Saga`：普通订阅不自动成为事务参与者；消息流程通过 `adapter.RegisterSagaWorkflow` / `adapter.RegisterSagaParticipant` 声明，使用独立 COMMAND / REPLY 语义。纯 RPC 流程通过 `RegisterRPCWorkflow` / `BindRPCInvoker` / `RegisterRPCParticipant` 登记。必要连接、Outbox/Relay、Consumer、隔离恢复、指标和生命周期按声明装配。TCC 当前不支持。同应用多事件分发见 [多事件远程测试](adapter/application_integration_test.go)，事件与消息 Saga 共存见 [统一应用 Saga 远程测试](adapter/application_saga_integration_test.go)，RPC 独立启用及混合模式见 [应用 RPC 远程测试](adapter/application_rpc_integration_test.go)。

## 消息驱动 Saga 接入

`saga` 包提供嵌入发起应用的持久化编排器（`saga.Orchestrator`）、参与方本地步骤仲裁（`saga.Participant`）与服务级后台恢复扫描器（`saga.RecoveryWorker`），支持顺序流程（`A → B`、`A → B → C → D`）与并行分支汇合（`A → (B ∥ C) → D`）。跨服务推进完全依赖 Outbox + NATS JetStream + Consumer，不在流程中硬编码下游 RPC 客户端。

Saga 使用 `gormx v1.0.7` 提供的 `tx.Manager.InSavepoint`，通过正式版本依赖构建，无需工作区相对 `replace`。

### 协议与迁移边界

- **独立协议分类**：在 `event.ConsumptionSemantics` 新增 `SemanticsCommand`（`COMMAND`）与 `SemanticsReply`（`REPLY`），在 `event.SubscriptionCapabilities` 新增 `HasSagaArbitration` 与 `HasSagaOrchestrator` 能力门控；不将事务消息伪装成 `SNAPSHOT`，不套用旧版本跳过规则。
- **增量迁移 `0003_saga_infrastructure.sql`**：新增 `sys_saga_instance`、`sys_saga_step` 与 `sys_saga_participant_step` 三张表及约束/索引，不修改 `0001`、`0002` 校验和。
- **可信核验**：编排器处理 `ReplyMessage` 时同时核验可信 `SourceAppID`（兼顾 Consumer 逐事件来源白名单与步骤预期来源）、租户/全局作用域、`Participant`、`WorkflowName/WorkflowVersion`、`StepName/StepID` 及 `RequestDigest`，不单凭 `operation_id` 推进状态。
- **输入摘要**：命令发送与接收均验证实际 Payload 对应 `RequestDigest`，FORWARD、PROBE、COMPENSATE 均携带原始步骤输入。Saga 初始输入、BuildInput 结果、本地及远端步骤处理前均使用同一 JSON 规范：用 `UseNumber` 解码并重新编码，忽略空白、对象键顺序和字符串转义差异，保留数字字面量；空输入等价于 `null`，非 JSON 字节沿用 base64 JSON 字符串编码。该规范随 `v0.0.3` 的 Saga 协议生效，普通事件仍接受原有字节载荷。

### 失败分类与可见性语义

- **正向执行（参与方 `Execute` / 本地 `LocalExecute`）**：
  - 成功返回 `saga.StepOutput{Ownership, ResourceVersion, Payload}`，与 `sys_saga_participant_step=APPLIED`、`Reply(SUCCEEDED)` Outbox 同事务提交。
  - 确定业务拒绝返回 `saga.Reject(code, msg)` 或等价的 `saga.Rejected(code, msg), nil`：库通过 `gormx/tx.Manager.InSavepoint` 同时隔离业务写入、嵌套事务 rollback-only 和业务提交回调，回滚该子作用域后在父事务持久化 `REJECTED` 与 `Reply(REJECTED)` Outbox。复用既有嵌套 `InTx` 业务方法时统一传递库提供的 Context；单纯转换返回值并不提供隔离。发起方初始本地步骤拒绝会回滚整笔发起事务，不留下 Saga 或命令。
  - 结果不确定返回 `saga.Unknown(code, msg)`：持久化 `UNKNOWN` 并回传；支持仲裁的步骤按步骤键重传/查证或转补偿收口，不支持仲裁的步骤配置 `UnknownPolicyManual` 转 `MANUAL_REQUIRED`。
  - 其他普通错误视为可重试故障：整笔本地事务回滚，交由 Consumer 延迟重投。
- **补偿执行（`Compensate` / `LocalCompensate`）**：
  - 基于已保存的 `Ownership`（`created`/`reused`/`updated`/`none`）、`ResourceVersion` 与 `ForwardResult` 执行业务撤销，保护共享资源与后续并发修改。
  - 确定不可自动补偿返回 `saga.FailCompensation(code, msg)`，记录 `COMPENSATION_FAILED` 并推动 Saga 进入 `MANUAL_REQUIRED`，绝不返回 `COMPENSATED`。
  - 普通临时错误回滚保留补偿进度并重试，耗尽后转 `MANUAL_REQUIRED`。
- **中间状态可见性**：Saga 通过本地事务与业务补偿实现最终一致，不承诺数据库式全局隔离；已提交前置步骤的本地效果在全局完成或补偿完成前可能对并发读可见。前台 `Wait` 超时或取消只结束等待并返回最后已知快照（尚未读到时为 nil）及 Context 错误，不再追加数据库查询；`StartAndWait` 至少保留发起时的快照及 `operation_id`。后台 `RecoveryWorker` 继续在服务级 Context 下推进或补偿。

### 统一接入示例（普通事件 + 并行 Saga）

```go
// 1. 声明 COMMAND / REPLY 事件描述符（独立协议分类，非 SNAPSHOT）
stepBCmd := event.EventDescriptor{
    EventType: "demo.saga.step_b_cmd.v1", MajorVersion: 1,
    Domain: "saga", EventName: "step_b_cmd",
    Semantics: event.SemanticsCommand, ScopePolicy: event.ScopePolicyTenantOnly,
    AggregateType: saga.StepAggregateType,
}
stepBReply := event.EventDescriptor{
    EventType: "demo.saga.step_b_reply.v1", MajorVersion: 1,
    Domain: "saga", EventName: "step_b_reply",
    Semantics: event.SemanticsReply, ScopePolicy: event.ScopePolicyTenantOnly,
    AggregateType: saga.StepAggregateType,
}

// 2. 定义版本化 DAG 流程（支持 A -> B、A -> B -> C -> D、A -> (B || C) -> D）
wf := saga.Workflow{
    Name: "demo.parallel", Version: 1, StateSchemaVersion: 1,
    ScopePolicy: event.ScopePolicyTenantOnly,
    Steps: []saga.StepSpec{
        {Name: "A", Kind: saga.StepKindLocal, LocalExecute: execA, LocalCompensate: compA},
        {Name: "B", DependsOn: []string{"A"}, Participant: "svc_b", ExpectedSourceAppID: "svc_b_app", CommandEventType: stepBCmd.EventType, ReplyEventType: stepBReply.EventType},
        {Name: "C", DependsOn: []string{"A"}, Participant: "svc_c", ExpectedSourceAppID: "svc_c_app", CommandEventType: stepCCmd.EventType, ReplyEventType: stepCReply.EventType},
        {Name: "D", DependsOn: []string{"B", "C"}, Participant: "svc_d", ExpectedSourceAppID: "svc_d_app", CommandEventType: stepDCmd.EventType, ReplyEventType: stepDReply.EventType, BuildInput: buildDInput},
    },
}

// 3. 在同一 Catalog 注册普通事件与 Saga（发起方 / 参与方按需注册）
catalog, err := adapter.NewCatalog(
    adapter.Publish(userUpdatedDescriptor),
    adapter.RegisterSagaWorkflow("saga_replies", "app.saga_orchestrator", wf,
        stepBCmd, stepBReply, stepCCmd, stepCReply, stepDCmd, stepDReply),
)

// 4. 发起并可选等待结果（请求超时不终止后台恢复，可凭 operation_id 查询）
inst, err := application.Saga().StartAndWait(reqCtx, saga.StartRequest{
    WorkflowName:    "demo.parallel",
    WorkflowVersion: 1,
    IdempotencyKey:  requestIdempotencyKey,
    Scope:           event.TenantScope(tenantID),
    Input:           inputJSON,
})
```

完整故障与并行验证用例见 [Saga 消息故障矩阵远程测试](saga/integration_test.go)、[Saga RPC 故障矩阵远程测试](saga/rpc_integration_test.go) 与 [Saga 单元测试](saga/saga_test.go)。

### RPC 传输 Saga 与独立纯 RPC 应用

同一 `saga` 状态机、DAG、参与方仲裁与恢复内核现同时支持 `MESSAGE`（默认，兼容 `v0.0.3`）与 `RPC` 两种远端步骤传输：

- **独立启停与零 Broker 依赖**：在 `adapter.ApplicationConfig` 中设置 `Enabled: false` 且 `Transactions: &adapter.TransactionConfig{Enabled: true}` 即可独立启用纯 RPC 事务，不要求 `URL`、`CertDir`、NATS 连接、事件描述符、订阅组或 Outbox；同时启用 `Enabled: true` 与 `Transactions.Enabled: true` 时，可在同一 `Application` 中混用普通事件与 RPC/消息 Saga。
- **增量迁移 `0004_saga_transport.sql`**：在 `sys_saga_step` 新增 `transport`、`rpc_binding`、`dispatch_token` 三列，自动把历史 `REMOTE` 步骤回填为 `transport = 'MESSAGE'`，不修改 `0001`–`0003` 校验和。禁止在同一 `(workflow_name, workflow_version)` 上直接把在途 `MESSAGE` 实例切换为 `RPC`（运行期校验返回 `saga.ErrWorkflowTransportMismatch`），切换传输必须升级 `workflow_version`。
- **事务外调用与物理提交边界**：编排器严格按「事务 A 准备（CAS + `dispatch_token++` + 释放 DB 锁）→ 事务外有界并发 RPC（`MaxRPCConcurrency` + 独立短事务租约续期）→ 事务 B 核验并落盘（`claim_token` + `dispatch_token` 双重 Fencing）」推进；参与方 `HandleRPC` 拒绝在已有活跃 DB 事务内调用（返回 `inbox.ErrActiveTransaction`），且仅在本地动作与 `sys_saga_participant_step` 物理提交成功后返回结果。
- **恢复预算和租约**：`RecoveryWorkerConfig.StepTimeout` / `SagaConfig.RecoveryStepTimeout` 分别限制每次抢占、准备/本地推进和结果保存的数据库操作（默认 15 秒），不限制整轮扫描；RPC 取得并发槽位后按步骤 `Timeout`（默认 30 秒）计时，并响应服务级 Context 取消。整个批次在排队和调用期间持续续租，单条调用很短也不会跳过续租。调用取消后，结果使用独立、有时限的短事务保存为待查证；若保存失败，则由持久化意图在重启后恢复。
- **派发尝试**：准备事务在网络调用前原子增加尝试次数及 `dispatch_token`，计数表示持久化的派发意图。排队本身不再增加次数；进程停止或崩溃后无法证明意图是否已发送，按 UNKNOWN 查证或同键重试。持有租约时不会仅因准备时保存的恢复唤醒时间到期而接管正常排队批次。
- **传输层可信认证**：RPC 步骤登记必须填写有效的 `ExpectedSourceAppID`；客户端 `saga.RPCInvoker` 必须从已验证传输认证（如 mTLS 对端证书 CN）填充 `InvocationResult.VerifiedPeerAppID`（标记 `json:"-"`，禁止信任响应体自报字段）。结果入口始终拒绝空身份或不匹配身份，消息路径保留原有可选字段及订阅来源约束。服务端接入既有 `go-micro` RPC 服务时，优先使用 `adapter.HandleRPCParticipantFromServiceContext`，从已验签 `service.Context` 提取 `InvokeAppId` 与可选租户并校验 `ServiceAppId`。

```go
// 1. 纯 RPC 发起方应用（不配置 NATS URL / CertDir / Outbox）
invoker, _ := adapter.WrapRPCInvoker(myMTLSStockInvoker)
catalog, _ := adapter.NewCatalog(
    adapter.RegisterRPCWorkflow(saga.Workflow{
        Name: "order.reserve", Version: 1,
        Steps: []saga.StepSpec{
            {Name: "create_order", Kind: saga.StepKindLocal, LocalExecute: execOrder, LocalCompensate: compOrder},
            {
                Name: "reserve_stock", Kind: saga.StepKindRemote, Transport: saga.TransportRPC,
                DependsOn: []string{"create_order"}, Participant: "stock_service",
                ExpectedSourceAppID: "stock_service", RPCBinding: "rpc.stock.reserve",
            },
        },
    }),
    adapter.BindRPCInvoker("rpc.stock.reserve", invoker),
)
appRuntime, _ := adapter.NewApplication(adapter.ApplicationConfig{
    Enabled:      false, // 不启用事件/NATS
    Transactions: &adapter.TransactionConfig{Enabled: true},
    Saga:         &adapter.SagaConfig{MaxRPCConcurrency: 8},
}, appCfg, txManager, catalog, serverLogger)

// 2. 参与方在既有 go-micro RPC Handler 中桥接（无需 NATS/Outbox）
reply, err := adapter.HandleRPCParticipantFromServiceContext(
    ctx,
    participantApp.SagaParticipant("stock.rpc_participant"),
    appCfg.Id,
    cmd,
)
```

完整纯 RPC 无 NATS 与混合模式远程验证见 [应用 RPC 与混合模式集成测试](adapter/application_rpc_integration_test.go)。默认慢调用、逐操作预算、超时查证、排队续租、服务停止/重启及身份核验见 [RPC 正式回归](saga/rpc_regression_integration_test.go)。

```go
application, err := adapter.NewApplication(
    eventConfig,
    appConfig,
    transactionManager,
    catalog,
    serverLogger,
    adapter.WithPrecheck("business_schema", verifyBusinessSchema),
)
```

应用直接托管 `application.Run` / `Stop`，管理接口使用 `Ready` / `Status`。发布时将 Application 作为 `outbox.Outbox` 注入业务发布器，`Append` 仅允许 Catalog 显式声明发布的事件，继续要求同库活跃本地事务；仅订阅的事件不能借本应用身份发布。环境与生产者身份取自 app 配置；通用连接和运行时配置不再用具体业务事件命名，也不重复维护另一套环境字段。

统一装配按凭证角色复用 NATS 连接，每组创建一个 Runner；所有组共用一个隔离恢复扫描器，并按原 scope 或已审计的目标 scope 路由到原消费管线。连接、指标或后续装配失败时统一回收已取得资源。基础库自动加入只读迁移核验，业务迁移/任务通过现有 RuntimeOption 添加，不执行自动迁移或创建 Broker 资源。

`ApplicationConfig` 对应 `events`：共用 `enabled/url/cert_dir`；可选 `publisher` 配置 `stream/role`；`subscriptions` 按组配置 `stream/consumer/role/sources/intake_scope`。role 默认分别为 publisher 和 consumer，指向该角色的证书、私钥和凭证 JSON。部署端须保证 Consumer 过滤和角色 ACL 覆盖组内所需事件。启动预检核验 Stream Subject 与 Consumer Filter 覆盖全部注册事件及其来源；租户事件须覆盖该事件的完整租户槽位范围，不把单租户过滤误当作全租户订阅。

具体业务契约留在生产者维护的独立业务模块，发布方和订阅方共用同一份版本化定义；消费者 scope 归订阅方，不进入生产者契约或基础库。现有底层 Runtime、Outbox 和 Runner API 保留，新增入口不改变 SQL 迁移或线协议。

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
- **Saga 内核（`saga`）**：
  - 公共与消息兼容：`Workflow`、`StepSpec`、`StepOutput`、`Rejected`、`Reject` / `Unknown` / `FailCompensation`、`CommandMessage` / `ReplyMessage`、`Orchestrator`（`NewOrchestrator`、`RegisterWorkflow`、`Start`、`Wait`、`StartAndWait`、`Get`、`GetByOperationID`、`GetByIdempotencyKey`、`HandleReply`、`ClaimDue`、`AdvanceClaimed`、`ProcessDueOnce`、`CountByStatus`、`CountManualRequired`）、`Participant`（`NewParticipant`、`RegisterStep`、`HandleCommand`、`GetStepRecord`）、`RecoveryWorker`（`NewRecoveryWorker`、`ProcessOnce`、`Run`）。
  - RPC 传输扩展：`StepTransport`（`TransportMessage` / `TransportRPC`）、`Invocation`、`InvocationResult`、`RPCInvoker` / `RPCInvokerFunc`、`RPCRequest`、`ValidateRPCCommand`、`NewStepOrchestrator`（`WithOutbox`、`WithRPCInvoker`、`WithMaxRPCConcurrency`、`RegisterRPCInvoker`、`RenewLease`、`PrepareClaimedRPC`、`InvokePreparedRPC`、`ApplyRPCResults`）、`NewStepParticipant`（`WithParticipantOutbox`、`RPCParticipantStep`、`RegisterRPCStep`、`HandleRPC`）、`ErrMissingRPCBinding` / `ErrWorkflowTransportMismatch` / `ErrUntrustedCaller`。
- **`go-micro` 桥接与可观测性（`adapter`）**：
  - 统一应用入口：`Catalog`（`NewCatalog`、`Publish`、`Subscribe`、`RegisterSagaWorkflow`、`RegisterSagaParticipant`、`RegisterRPCWorkflow`、`BindRPCInvoker`、`RegisterRPCParticipant`）、`Application`（`NewApplication`、`Append`、`Saga`、`SagaParticipant`、`Run`、`Stop`、`Ready`、`Status`）、`ApplicationConfig.Transactions`（`TransactionConfig`）与 `SagaConfig.MaxRPCConcurrency`；RPC 桥接：`WrapRPCInvoker`、`HandleRPCParticipantFromServiceContext`。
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

新应用优先使用上述 Application/Catalog 统一接入。需要定制底层组件时，组合根也可构造 Registry、Outbox、Relay、Consumer 和隔离恢复 Worker，再交给 Runtime。下面的 Worker、连接与 `metrics` 均已构造；构造失败时由组合根释放已获得的资源。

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

依赖使用 `gormx v1.0.7`，无需相邻源码、临时工作区或本机路径 replace：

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

GOWORK=off go test -p 1 -race -tags=integration -count=1 -v ./migrations ./outbox ./relay ./natsjs ./consumer ./quarantine ./saga ./adapter
```

各套件统一通过 `internal/testutil/eventtest/` 读取测试环境：支持 PG DSN 或地址/库名配置、证书目录或独立证书路径，以及 NATS 角色 JSON 或显式凭证。PG 密码以原值保留，通过 URL 编码传入；连接使用 verify-full mTLS，不使用环境派生的备用连接。缺少集成测试配置或证书文件时直接失败，不跳过冒充通过。数据库集成测试均在目标库创建本轮独占 schema 并在结束时仅清理本轮 schema，不修改共享 public 表；普通单元测试无需远端。开发机不启动基础设施，连接已有测试服务器，不安装 Docker 或 Testcontainers。
