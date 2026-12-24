# go-event-driven

Firefly 内部事件总线 Go SDK，专注**事件发布 → 业务执行 → 可靠回执 → 持久化记录与恢复**。

- 本地物理事务唯一由 `github.com/fireflycore/gormx/tx` 拥有，业务写入与 `sys_outbox` 共用同一事务，业务消费效果、执行记录与待发回执共用同一事务。
- 不包含分布式事务/Saga 协调能力（由独立事务组件承担）；不实现事件级来源白名单或租户消息 ACL，仅保留格式、环境与路由一致性核验、敏感凭证禁入以及基础设施连接安全。

## 目录结构

- `event/`：不可变事件信封、Subject 规范、语义描述符（`SNAPSHOT` / `APPEND_FACT` / `DELTA` / `INVALIDATION`）、结构化执行结果与确定性拒绝（`HandlerResult` / `RejectionError`）。
- `outbox/`：与业务共用 `gormx/tx` 根事务的发布记录与不可变内容摘要防冲突校验（`AppendWithId` / `GetByEventId`）。
- `inbox/`：逻辑订阅执行记录、独立尝试记录（`AttemptTracker`）、`gormx/tx.InSavePoint` 确定拒绝隔离、同事务待发回执落盘与状态查询（`QueryExecutions` / `ListAttempts`）。
- `receipt/`：独立控制通道（`rcpt.<env>.<source_service>`）待发回执中继（`RelayWorker`）与发布方幂等修订归集（`ReceiverWorker` / `ReceiverStore`）。
- `relay/`：事务外事件中继器，PubAck 丢失后以原 `event_id` 退避重试。
- `consumer/`：共享进度拉取运行器、心跳续期、确认边界及隔离接管。
- `reconcile/` 提供可选的完整快照对账和周期修复，复用业务本地事务。
- `quarantine/`：毒消息与重试耗尽持久化隔离及受控重驱命令审计。
- `natsx/` 在服务启动时建立一条 NATS 连接，供普通 NATS 和 JetStream 使用方共享。
- `natsjs/` 使用已注入的 JetStream 客户端核验现有 Stream 和 Consumer，负责发布、拉取与确认。
- `entity/`：7 张事件、执行、回执与隔离表的 GORM 实体及统一 `Models()` 注册入口，主键、索引、状态约束和审计外键由实体标签声明。
- `adapter/` 提供应用注册与装配、启动时可选的订阅迁移、`Publish` / `WaitReceipt` / `QueryPublication` / `QueryExecutions`、配置结构和[多实例示例](adapter/component_example_test.go)。

## 统一注册与配置示例

在应用的数据层将事件实体与业务实体合并，一次注册到 gormx：

```go
import (
    eventEntity "github.com/fireflycore/go-event-driven/entity"
    "github.com/fireflycore/gormx"
    "github.com/fireflycore/gormx/tx"
)

tables := append(businessModels, eventEntity.Models()...)
postgresConfig.WithTables(tables)
postgresConfig.WithLoggerIgnoreFiles(eventEntity.LoggerIgnoreFiles())
postgresConfig.WithSQLSpan(true) // 可选，仅在已有链路中记录通过过滤的 SQL
postgresConfig.DisableForeignKeyConstraintWhenMigrating = false
postgresConfig.WithAutoMigrate(false)
postgres, err := gormx.NewPostgres(postgresConfig)
if err != nil {
    return nil, err
}
tx, err := tx.NewManager(postgres.DB)
if err != nil {
    return nil, err
}
```

数据库的创建、配置和关闭由应用负责。将业务仓储使用的同一个 `*tx.Manager` 传给 `adapter.NewApplication` 即可。事件库通过 `tx.DB` 复用应用的 GORM 配置、日志和插件，通过 `tx.TxDB(txCtx)` 在当前事务内写入业务关联的事件记录。使用 Wire 时，服务可通过 `NewTransaction` 将同一实例作为 `tx.Transaction` 注入业务用例。

`eventEntity.LoggerIgnoreFiles()` 返回 Outbox 领取与统计、Inbox 统计、回执领取、隔离重试领取与统计的来源文件。服务可按需注册这些文件，过滤普通成功 SQL 日志。发送确认、回执写入等业务操作仍保留日志，慢 SQL 和错误按原级别输出。从 `gormx v1.1.1` 起，请将原有 `logger_ignore_files` 配置迁移到数据层。

从 `gormx v1.1.2` 起，SQL 子 Span 与日志共用上述过滤规则。开启 `WithSQLSpan(true)` 后，仅在已有且正在记录的父 Span 下生成 SQL 子 Span。从 `gormx v1.1.3` 起，应用可以使用 `gormx.NewPostgresWithCleanup` 按需注册连接池指标并返回清理函数。事件库复用应用的连接池，无需重复注册。

业务侧还有定时查询时，可将查询放到独立文件，合并列表后一次注册。

```go
files := append(eventEntity.LoggerIgnoreFiles(), "internal/data/background_poll.go")
postgresConfig.WithLoggerIgnoreFiles(files)
```

首次建表或结构调整由应用在受控初始化流程中开启 `WithAutoMigrate(true)`；普通启动关闭自动建表。`WithTables` 设置完整集合，多库实体应合并后调用一次。库本身不执行 SQL 迁移，不维护迁移版本表，也不提供表结构校验 API；`NewApplication` 不执行表结构门控。数据库约束在写入时生效。

### 注入 NATS 连接

每个服务一个运行账号，每个进程创建一条 `*nats.Conn`。普通 NATS 消息、事件和回执并发使用这条连接。服务内各实例共享一个事件 Consumer，按需另建一个回执 Consumer。

`messaging/nats` 由服务启动时解密读取。`tls` 填本机证书路径，地址需匹配服务端证书。生产配置使用加密版本。

```json
{
  "address": "tls://nats:4222",
  "username": "fulfillment",
  "password": "replace-me",
  "tls": {
    "ca_cert": "certs/nats/ca.pem",
    "client_cert": "certs/nats/service.pem",
    "client_cert_key": "certs/nats/service-key.pem"
  }
}
```

`natsx.New` 自动使用 `_INBOX.<username>` 接收协议应答。应用可以直接使用已有连接，也可以用下面的 Wire provider 创建连接。

```go
func NewNATS(cfg *natsx.Config) (*nats.Conn, func(), error) {
    if cfg == nil {
        return nil, func() {}, nil
    }
    nc, err := natsx.New(cfg)
    if err != nil {
        return nil, nil, err
    }
    return nc, nc.Close, nil
}
```

业务服务在 `internal/event/model` 显式声明契约常量。事件类型采用 `<product>.<service>.v<major>.<event>`。环境、租户由 SDK 装入主题，发布方的 `app.id` 只用于信封溯源和回执寻址。订阅方无需配置上游 ID。配置中心只提供 `messaging/nats`。

构建器从事件名提取 `payload_version`。例如 `demo.order.v1.created` 的载荷版本为 `v1`。入站信封若填写该字段，必须与事件名一致。`aggregate_version` 记录同一业务聚合的变更进度，独立于载荷版本。

```go
const (
    product = "demo"
    orderCreated = "demo.order.v1.created"
)

orderCreatedDesc := event.EventDescriptor{
    EventType: orderCreated,
    Semantics: event.SemanticsAppendFact,
    ScopePolicy: event.ScopePolicyTenantOnly,
}
catalog, err := adapter.RegisterEvents(
    adapter.DeclarePublish(dispatchedDesc),
    adapter.SubscribeResult("fulfillment.dispatch", orderCreatedDesc, dispatchHandler),
)
if err != nil {
    return nil, err
}
opts := adapter.BindingOptions{
    Product: product, Service: serviceConfig.Name, FetchBatch: 1,
    Receipts: adapter.ReceiptOptions{Publish: true, Receive: true, FetchBatch: 1},
}
bindings, err := catalog.Bindings(appConfig.Env, opts)
if err != nil {
    return nil, err
}
bindings.WithAutoMigrate(false)
return adapter.NewApplication(bindings, appConfig, tx, nc, catalog, serverLogger)
```

`Bindings` 只生成本地参数。每产品使用独立 NATS Account，每个环境共享 `<PRODUCT>_<ENV>_EVENTS` 和 `<PRODUCT>_<ENV>_RECEIPTS`。回执主题 `rcpt.<env>.<source_service>` 的最后一段取原事件 `SourceAppId`。生产环境下示例的事件过滤主题为 `evt.prod.demo.order.v1.created.*`。服务 `fulfillment` 使用 `FULFILLMENT` 和 `FULFILLMENT_RECEIPTS`。每个事件类型只注册一个处理器，不同类型可以来自不同服务，业务订阅各自去重和回执。

### 启动时自动迁移订阅

在 `catalog.Bindings` 返回的 `ApplicationConfig` 上设置 `WithAutoMigrate(bool)`。与 gormx 同样默认关闭，两个开关独立。配置在 `NewApplication` 装配时确定，`Run` 启动时生效。

- `false` 只核验 Stream、Consumer 和精确过滤。缺少订阅或过滤不匹配时启动失败。
- `true` 由 SDK 使用同一条连接，在每个消费者的启动预检中先迁移、再核验。所有预检通过后才启动后台任务。迁移失败时修复原因后可重启，已完成的变更会保留。
- 首次接入或新增订阅时，临时为该服务的一个实例设置 `bindings.WithAutoMigrate(true)` 并正常启动。核验通过后恢复 `false`，其余实例按默认值启动。无需额外的迁移命令或配置中心字段。
- 部署端只准备账号、权限和两个流。首次迁移创建持久 Pull Consumer，使用 DeliverAll、显式 ACK、30 秒 AckWait、MaxDeliver=-1、MaxAckPending=256。先确认留存范围和处理历史事件的业务影响。
- 对同一服务串行执行迁移。相同过滤不写入，新增主题原地扩展，保留 ACK 参数和游标。拒绝缩减过滤和自动重建。移除订阅声明不会删除线上 Consumer。
- 先启动新版消费方并确认就绪，再发布新增事件。已运行旧实例收到合法新类型时延迟重投，不写失败回执。环境错误、路由不符及损坏信封继续隔离。过滤已扩展时旧版本重新启动会被拒绝。扩展不会主动回放原游标之前跳过的历史事件。
- 只增加发布事件时，在既有产品范围内直接发布业务代码。账号和预授权范围见[部署说明](/firefly/deploy/docker/nats/docs/production-initialization.md)。

`NewApplication` 成功后即可使用查询端口。它不读证书、不建立或关闭 NATS 连接。缺少必要的客户端时，构造返回 `adapter.ErrInvalidConfig`。服务的 Wire 入口返回清理函数，在 `main` 中装配成功后立即 `defer cleanup()`，保证各使用方退出后再释放连接。如果后续 provider 装配失败，Wire 也会调用已注册的清理函数。

### 服务日志与链路追踪

构造 `adapter.NewApplication` 时传入服务已有的 `*logger.ServerLogger`。运行时、指标、事件中继、消费、回执和隔离恢复共用服务的 Zap 配置与输出。传入 `nil` 时，事件组件关闭日志输出，数据库日志仍由应用的 GORM 配置控制。

消费端完成路由校验后，每次处理都开启独立的消费 Span，通过 Span Link 关联发布 Span。业务回调调用 `log.WithContextInfo(txCtx, ...)` 时传入收到的事务上下文，回滚后的消费失败日志会保留同一次处理的 `trace_id` 和 `span_id`。手动装配处理器时可使用 `WrapResultHandler`，通过 `NewApplication` 注册的处理器无需额外包装。

从回执排查问题时，先按 `event_id` 查询消费和回执日志，再按 `messaging.message.id` 查找发布和消费 Span。回执中继和归集运行在独立的后台任务中，可通过 `receipt_id` 区分同一事件的多条回执。没有活动 Span 时，日志中省略链路字段。

## 等待指定订阅的回执

只有业务需要同步确认某个订阅的执行结果时才调用 `WaitReceipt`。消费方配置 `receipt.publish_stream`，发布方配置 `receipt.receive_stream` 和 `receipt.receive_consumer`。同一发布服务的实例共享回执归集表，任一实例都能读取其他实例已写入的结果。

低流量下，拉取一批事件和一批回执可能各等待 2 秒。需要在请求内快速确认时，在 `BindingOptions` 和 `ReceiptOptions` 中将 `FetchBatch` 设为 `1`。这样单条消息到达就会处理，代价是积压时拉取次数增加。设为 `0` 时保留默认批量，事件为 16 条，回执为 32 条。该选项不影响 Relay 的发送批量。

在 `InRootTx` 成功返回后，使用外层请求上下文和 `Publish` 返回的 `eventId`。以下示例假设订阅双方已约定 `APPLIED` 表示业务写入完成。

```go
waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
defer cancel()

result, err := appEvents.WaitReceipt(waitCtx, eventId, "fulfillment.dispatch")
if err != nil {
    return err
}
if result.Outcome != event.OutcomeSucceeded || result.ResultCode != "APPLIED" {
    return fmt.Errorf("dispatch result %s/%s", result.Outcome, result.ResultCode)
}
return nil
```

- 调用方设置等待截止时间。传入活跃、跨库或已结束的事务上下文会立即报错。等待期间不持有发布事务。
- 首次立即按 `event_id` 和 `consumer_scope` 查询。仅在该条回执缺失时从 10 ms 开始退避，间隔上限为 200 ms。查询错误直接返回。
- 读取时已有的最新修订会立即返回，包括 `REJECTED` 和 `QUARANTINED`。业务按 `Outcome` 和 `ResultCode` 决定是否完成。受控重驱后可再次查询最新修订。
- 取消或超时只结束本次等待。保留原 `eventId`，后续可重新等待或调用 `QueryPublication` 查证。等待超时不触发重新发布或回滚。

## 跨服务的数据库选择

**当前 SDK 只提供 PostgreSQL 事件存储。** A 和 B 可以各用一个独立的 PostgreSQL 数据库和一个本地事务管理器。事件与回执经 JetStream 传递，两个服务无需互访数据库。

| 服务 | 本地事务 | 提交后 |
| --- | --- | --- |
| A 发布事件 | 业务变更与 `sys_outbox` 一起提交 | Relay 向 JetStream 投递事件 |
| B 成功消费 | Inbox 执行结果、业务变更和已启用的待发回执一起提交 | 确认消费，由回执 Relay 发送结果 |
| A 归集回执 | 按事件和订阅保存回执修订 | `WaitReceipt` 可读到该结果 |

A 调用 `WaitReceipt` 和 `QueryPublication` 读取自己的发布库。B 调用 `QueryExecutionAttempts` 读取自己的消费库。A 提交后，B 拒绝执行或 A 等待超时都不会自动撤销 A 的变更。[双库集成测试](adapter/receipt_integration_test.go)演示了两端如何独立装配。

`NewApplication` 装配时通过 `entity.ValidateDialect` 检查 GORM 方言。传入非 PostgreSQL 连接会返回可用 `errors.Is(err, adapter.ErrInvalidConfig)` 识别的错误。事件协议不依赖数据库方言，但 [Outbox 领取](outbox/relay_queue.go)、[回执持久化](receipt/store.go)和[隔离命令](quarantine/command.go)使用 PostgreSQL 专用 SQL。MySQL 服务需要相应的本地存储实现。将业务表和事件表拆到两个库会失去本地事务的原子性。

## 消费失败后的主动对账

对于允许短暂延迟的 `SNAPSHOT` 投影，发布方在同一事务保存业务事实、递增聚合版本并写 Outbox。消费方通过事件及时更新本地投影，另按周期从权威服务读取完整业务快照。即使某次事件未能执行，或者成功后受管数据又被误删，后续扫描仍可修复。扫描无需先调用 `WaitReceipt`，也不依赖 Outbox 的保留时间。增量变更和不可重复的外部操作不适用这套逻辑。

事件回调和后台任务共用一个业务方法。事件回调传入 Inbox 的事务上下文，后台任务在获取快照后为每个聚合单独开启本地事务。

下例中来源端和接收端使用同一套规则表示。来源端成功读完同一版本的全部规则后才计算摘要，读取失败直接返回错误。接收端在进入 `Sync` 前核对内容。空集有确定的非空摘要，不依赖 Protobuf 重复字段解码后是 `nil` 还是空切片。如果还要将来源数据编译成本地策略，先校验来源数据的完整性，再用本地策略的规范化摘要参与对账。

```go
func (r *Repo) Apply(ctx context.Context, p Projection) (reconcile.Result, error) {
    if p.Snapshot.Digest != ruleDigest(p.Rules) {
        return "", reconcile.ErrInvalidSnapshot
    }
    return reconcile.Sync(ctx, r.manager, p.Snapshot,
        func(txCtx context.Context) (reconcile.State, error) {
            return r.LockAndRead(txCtx, p.Snapshot.Key)
        },
        func(txCtx context.Context) error {
            return r.ReplaceManaged(txCtx, p)
        },
    )
}
```

| 锁内核对结果 | 处理方式 |
| --- | --- |
| 首次写入，或快照版本更高 | 应用完整快照，可跳过缺失的中间版本，返回 `Applied` |
| 同版本、期望摘要和实际摘要均一致 | 跳过写入，返回 `Current` |
| 同版本、上次期望摘要一致，实际数据有偏差 | 修复受管数据，返回 `Repaired` |
| 同版本、两份期望摘要不同 | 返回 `ErrVersionConflict`，告警并核查版本来源 |
| 本地版本更高 | 跳过旧快照，返回 `Superseded`，不能据此报告旧版本已应用 |

所有会修改同一投影的写入方都要按完整业务键串行化，包括首次写入尚无记录的情形。`LockAndRead` 在锁内读取持久化标记，并从受管数据重新计算 `ActualDigest`。从未应用过的聚合只填 `Applied.Key`，实际空集仍有非空摘要。撤权后也要保留版本标记，避免旧事件重新授权。`ReplaceManaged` 同时保存标记和受管数据。写后再次读取，复查不一致返回 `ErrVerificationFailed` 并回滚。嵌套调用以外层事务的提交结果为准，提交未明时重新查证。

### 扫描范围与运行方式

`reconcile.Worker` 启动时立即执行一次 `RunOnce(ctx)`，本轮结束后等待 `Interval` 再执行下一轮。执行失败时先调用 `OnError`。同一实例内的这几轮不会重叠。

```go
worker := reconcile.Worker{
    Interval: time.Minute,
    RunOnce:  repo.ReconcileBatch,
    OnError:  reportError,
}
appEvents, err := adapter.NewApplication(cfg, appConfig, manager, nc, catalog, log,
    adapter.WithWorker("projection.reconcile", worker),
)
```

`ReconcileBatch(ctx context.Context) error` 由业务实现。每轮可以只选一批超期未确认的聚合，逐项获取最新快照并调用上面的 `Apply`。若使用游标，处理成功或已可靠记录失败项后再推进。比如 A 成功、B 失败时，业务可以保存 A 的进度并返回错误，下一轮从 B 继续。

各实例独立运行，Worker 不保存进度，也不分配任务。多实例部署可以只启动一个对账任务，或由业务从共享队列分批领取待核对的键。已有调度器时可以直接调用 `ReconcileBatch`。

通过 `adapter.WithWorker` 托管时，事件功能关闭或启动时 NATS 预检失败都会阻止对账启动。需要独立运行时，可在服务自己的生命周期内调用 `worker.Run(ctx)`。

以[角色授权离线样例](reconcile/authorization_test.go)为例，接入时应明确以下约束。

- App 按租户、应用、角色提供同一版本的完整授权。接口路径、方法等影响策略的元数据变化也要推进版本。清空或删除要保留可查询的有版本空快照，不能只扫描非空关系行，缺失和读取失败不能解释为撤权。
- Permission 对完整策略键排序去重后计算摘要，仅修改来源明确的受管规则。保留人工策略和独立拒绝规则，归属冲突时停止该项并告警。样例用内存中的来源标记演示这条边界，SDK 不推断存量规则的归属。
- 扫描和消费执行相同的合法性校验。处理 `REJECTED` 或 `QUARANTINED` 时保留审计记录并解决原因，禁止换事件 Id 绕过隔离。对账不会改写 Inbox 或原始回执。存储修复后仍需独立保证 Authz 同步，只有实际差异才应触发提交后通知。

## 在 go-layout 中按需接入

模板默认从 `database/postgres` 读取 PostgreSQL 配置。普通服务可以只使用 `gormx/tx`。采用事件的服务在 `internal/conf` 读取 `messaging/nats`，在 `internal/data` 一并注册业务表和事件表，并向仓储和 `NewApplication` 注入同一个 `*tx.Manager`。事件声明和资源绑定在业务组合根中完成。NATS 连接由服务创建并作为 `*nats.Conn` 注入。

### 同一服务既发布又订阅

采用产品流绑定时先对齐本库 v0.1.6 接口。服务在 `internal/event/model`（`em`）定义描述符与订阅，在 `handle`（`eh`）解码并调用消费用例，在 `publish`（`ep`）实现 `biz/repo` 的业务发布和回执读取接口，在 `worker`（`ew`）调度额外的业务核对任务。未使用的子包可只保留 `doc.go`。

Wire 通过 `internal/event/core.go` 注册构造器。按以下依赖顺序装配，消费和核对用例不持有依赖本次构造的 `Application` 的发布器。

```text
仓储 → 消费与核对用例 → 处理器和事件目录 → Application → 发布适配器 → 主动写入用例
```

`internal/event/catalog.go` 集中声明事件。下面的示例中，`h` 是服务定义的处理器，`em` 中的描述符和订阅标识由服务提供。

```go
func NewEventCatalog(h *eh.Orders) (*adapter.Catalog, error) {
    return adapter.RegisterEvents(
        adapter.DeclarePublish(em.Dispatched),
        adapter.SubscribeResult(em.DispatchSubscription, em.Created, h.OnCreated),
    )
}
```

`internal/event/application.go` 注入目录并生成绑定。此处省略构造函数签名，构造期间不启动任务。

```go
bindings, err := catalog.Bindings(appConfig.Env, adapter.BindingOptions{Product: "demo", Service: serviceConfig.Name})
if err != nil {
    return nil, err
}
bindings.WithAutoMigrate(false)
return adapter.NewApplication(bindings, appConfig, manager, nc, catalog, log)
```

主动写入时，业务用例传入事务上下文，由发布适配器调用 `Application.Publish`。提交后才调用 `WaitReceipt`。数据库关联查询与远程核对由 `data` 实现。消费后还要发布新事件时，由消费用例决定新事实，处理器在同一 `txCtx` 内调用发布适配器，失败直接返回错误。可在组合根通过闭包捕获构造完成后才可用的发布适配器，避免让目录构造函数反向依赖运行时。消费事务内不等待下游回执。

### 启动与退出

1. 服务在装配时注册事件目录并生成资源绑定。已接入事件的服务缺少 NATS、事务管理器或所需的 Stream 时启动失败，依赖事件的写入接口不会在运行时静默降级。
2. 在 `internal/server` 中用独立可取消的上下文启动阻塞的 `Application.Run`，同时监听其返回值、启动超时和进程退出信号。预检通过且 `Ready()` 为真后再调用 `SidecarAgent.Run`。Agent 会先启动注册流程，再异步执行 `Serve`。
3. 运行中事件异常退出时取消服务运行上下文，向主流程返回事件错误。启动失败或提前退出也要释放已构造的资源。
4. 正常退出时，先摘流，在 `internal/server` 的 `Shutdown` 中等 `grpcServer.Stop()` 收尾，再停止事件并等待 `Run` 返回，最后由各资源的所有者释放 NATS、出站连接、数据库和遥测资源。这样在途 RPC 仍有机会收到回执。

## 执行与回执边界

`inbox.TxExecutor` 要求完整的 `gormx/tx.SavePointManage`，直接注入应用的 `*tx.Manager`。领取和 STARTED 尝试先在独立短事务中持久化；业务根事务持有执行行锁并验证 claim_token，原子提交业务效果、结果、尝试终态和待发回执。失败、取消和 panic 的归因独立落盘，提交未明先保留真实已提交状态；失效执行者不能覆盖接管后的结果。普通重投新增 DUPLICATE 尝试，复用原结果修订。

`HandlerResult` 的空 Outcome / SUCCEEDED 表示成功；REJECTED 回滚保存点内业务及钩子后提交拒绝；RETRYABLE_ERROR / UNCERTAIN 回滚业务并保留对应尝试。QUARANTINED 由隔离层生成，业务直接返回该值或未知值会得到 ErrInvalidOutcome。

直接装配隔离存储时，调用 `quarantine.NewStore(manager)` 传入应用的事务管理器。隔离终态、执行结果和待发回执在同一根事务提交，回执落库失败时整笔隔离回滚，不能 Term。重驱复用原事件标识。已绑定的订阅沿用原职责，解码失败的消息可经审计指定目标订阅。每个订阅的结果修订独立递增，迟到的旧修订不能覆盖新结果。隔离 API 的 OnQuarantined 回调在事务内执行，不能做网络 I/O。

事件中继使用 `natsjs.NewPublisher`；独立回执控制通道使用 `natsjs.NewReceiptPublisher`，校验 `rcpt.<env>.<source_service>`，仍要求稳定消息 ID、指定 Stream 与真实 PubAck。启动前准备好两类流和运行凭证。首次接入时按上文开启订阅自动迁移。

消费运行器只执行 `TRANSACTIONAL`。契约和表中的 `EFFECT` 字段为后续扩展保留。即使声明了恢复能力，当前 `consumer.NewRunner` 仍拒绝装配该模式。

普通重试得到 `SUCCEEDED` 或 `REJECTED` 后，在保存点之外、同一根事务内将已有的 `RETRY_PENDING` 记录核销为 `RESOLVED`。回执写入失败会一起回滚。隔离回执只携带受控原因码，详细异常保留在消费方的 `last_error`。

回执中继在发送前检查租约。剩余时间不足一次发送时，PostgreSQL 队列会尝试续租。过期或失去所有权的记录留给下一轮领取。发布成功而写回失败时，回执可能按原 `receipt_id` 再次投递。接收端只接受更高的结果修订，并保留首次接收时间。观察回调仅供通知，可靠查询以归集表为准。

`RelayWorker.RunOnce` 返回领取数量和写回错误。投递失败且已安排重试时，服务日志记录一条警告。独立使用回执 Worker 时可设置 `OnError func(context.Context, receipt.Failure)`，获取处理阶段、可用的事件和回执标识以及错误。未设置回调时，Worker 不写日志。

## 指标和历史记录保留

`Application` 默认每 10 秒采集一次。Outbox 仅统计 `PENDING`、`SENDING`、`DEAD`，Inbox 仅统计 `UNKNOWN` 和 `UNCERTAIN`。`inbox_unknown_count` 汇总后两种状态。`outbox.Queue` 和 `inbox.Store` 的 `CountByStatus(ctx)` 统计全部状态，传入状态参数时仅统计指定状态。多实例共享库时，各实例采集的是同一组记录。监控看板按库和服务取单个实例的值或最大值，直接求和会重复计数。

默认不开启自动清理。先确定消息可重放的最长期限、业务对账周期和审计要求，再按小批次归档或清理。仍允许无限期重放时，持续保留对应的幂等记录。

| 记录 | 清理前提 |
| --- | --- |
| 发布 Outbox | 只清理已过保留期的 `SENT`，先确认对账和发布详情查询不再需要原始事件。`PurgeSentBefore` 按批执行。自行装配 Relay 时，同时设置正值的 `CleanupInterval` 和 `SentRetention` 才会定时清理。 |
| 待发回执 | 仅归档已确认发送且超过排障窗口的 `SENT`。保留待发、在途和失败记录。 |
| 已收回执 | 覆盖等待、重驱、对账和旧回执可能重投的期限。过早删除会丢失最高修订号。 |
| Inbox 与执行尝试 | 保留 Inbox 终态用于重放去重。完成的尝试可按审计要求归档，仍可能重试的事件须保留最新尝试序号。 |
| 隔离与命令审计 | 只处理超过重放和审计期限的 `RESOLVED` 记录，连同关联命令一起归档。清理时先处理引用隔离记录的命令。 |

## 验证命令

测试分层、配置变量、预建资源及跳过条件见 [test.md](test.md)。未提供配置时，仅依赖对应基础设施的用例显示 SKIP；配置或实际连接错误仍会失败。

```bash
# 单元测试、竞态、静态检查与构建
go test -race -count=1 ./...
go vet ./...
go build ./...

# PostgreSQL + NATS 集成测试（先按 test.md 准备本地配置文件）
go test -tags=integration -race -p=1 -count=1 -v ./...
```

基础设施测试读取本库根目录的 `conf/test.json`；示例、证书目录和其他配置路径的用法见 [test.md](test.md)。缺少配置只跳过对应集成用例，配置或执行错误仍正常失败。
