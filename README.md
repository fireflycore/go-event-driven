# go-event-driven

Firefly 内部事件总线 Go SDK，专注**事件发布 → 业务执行 → 可靠回执 → 持久化记录与恢复**。

- 本地物理事务唯一由 `github.com/fireflycore/gormx/tx` 拥有，业务写入与 `sys_outbox` 共用同一事务，业务消费效果、执行记录与待发回执共用同一事务。
- 不包含分布式事务/Saga 协调能力（由独立事务组件承担）；不实现事件级来源白名单或租户消息 ACL，仅保留格式、环境与路由一致性核验、敏感凭证禁入以及基础设施连接安全。

## 目录结构

- `event/`：不可变事件信封、Subject 规范、语义描述符（`SNAPSHOT` / `APPEND_FACT` / `DELTA` / `INVALIDATION`）、结构化执行结果与确定性拒绝（`HandlerResult` / `RejectionError`）。
- `outbox/`：与业务共用 `gormx/tx` 根事务的发布记录与不可变内容摘要防冲突校验（`AppendWithId` / `GetByEventId`）。
- `inbox/`：逻辑订阅执行记录、独立尝试记录（`AttemptTracker`）、`gormx/tx.InSavePoint` 确定拒绝隔离、同事务待发回执落盘与状态查询（`QueryExecutions` / `ListAttempts`）。
- `receipt/`：独立控制通道（`rcpt.<env>.<source_service>`）待发回执中继（`RelayWorker`）与发布方幂等修订归集（`ReceiverWorker` / `PGReceiverStore`）。
- `relay/`：事务外事件中继器，PubAck 丢失后以原 `event_id` 退避重试。
- `consumer/`：共享进度拉取运行器、心跳续期、确认边界及隔离接管。
- `reconcile/` 提供可选的完整快照对账和周期修复，复用业务本地事务。
- `quarantine/`：毒消息与重试耗尽持久化隔离及受控重驱命令审计。
- `natsjs/`：基于官方 `nats.go/jetstream` 的预建 Stream/Consumer 绑定核验与连接管理。
- `entity/`：7 张事件、执行、回执与隔离表的 GORM 实体及统一 `Models()` 注册入口，主键、索引、状态约束和审计外键由实体标签声明。
- `adapter/` 提供应用注册与装配、`Publish` / `WaitReceipt` / `QueryPublication` / `QueryExecutions`、配置结构和[多实例示例](adapter/component_example_test.go)。

## 统一注册与配置示例

在应用的数据层将事件实体与业务实体合并，一次注册到 gormx：

```go
import eventEntity "github.com/fireflycore/go-event-driven/entity"

tables := append(businessModels, eventEntity.Models()...)
postgresConfig.WithTables(tables)
postgresConfig.DisableForeignKeyConstraintWhenMigrating = false
postgresConfig.WithAutoMigrate(false)
db, err := gormx.NewPostgres(postgresConfig)
```

首次建表或结构调整由应用在受控初始化流程中开启 `WithAutoMigrate(true)`；普通启动关闭自动建表。`WithTables` 设置完整集合，多库实体应合并后调用一次。库本身不执行 SQL 迁移，不维护迁移版本表，也不提供表结构校验 API；`NewApplication` 不执行表结构门控。数据库约束在写入时生效。

```go
catalog, err := adapter.RegisterEvents(
    adapter.DeclarePublish(orderCreatedDesc),
    adapter.SubscribeResult("dispatch", "fulfillment.dispatch", orderCreatedDesc, dispatchHandler),
    adapter.ObserveResults(func(ctx context.Context, r *receipt.Envelope) {
        // 可选通知；通用回执归集已由框架持久化。
    }),
)
appEvents, err := adapter.NewApplication(cfg, appConfig, txMgr, catalog, serverLogger)
```

配置经应用既有配置中心读取适配（建议 `group=messaging`、`key=events`）解码为 `adapter.ApplicationConfig` 后注入，核心包不直接调用 config RPC 或 Consul。

契约注册统一使用 `RegisterEvents`，发布声明使用 `DeclarePublish`；实际发布动作通过 `Application.Publish`。结构化回调在注册时一次装配 `WrapResultHandler`，其错误 Span 分类与事务执行结果一致。成功状态统一为 SUCCEEDED；`inbox_unknown_count` 同时统计 UNKNOWN 与 UNCERTAIN。

## 等待指定订阅的回执

只有业务需要同步确认某个订阅的执行结果时才调用 `WaitReceipt`。消费方配置 `receipt.publish_stream`，发布方配置 `receipt.receive_stream` 和 `receipt.receive_consumer`。同一发布服务的实例共享回执归集表，任一实例都能读取其他实例已写入的结果。

低流量下，拉取一批事件和一批回执可能各等待 2 秒。需要在请求内快速确认时，将消费方的 `subscriptions.<组名>.fetch_batch` 和发布方的 `receipt.fetch_batch` 都设为 `1`。这样单条消息到达就会处理，代价是积压时拉取次数增加。省略或设为 `0` 时保留默认批量，事件为 16 条，回执为 32 条。该选项不影响 Relay 的发送批量。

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

启用事件时，`NewApplication` 在读取 NATS 凭证、建立连接前检查 GORM 方言。传入非 PostgreSQL 连接会返回可用 `errors.Is(err, adapter.ErrInvalidConfig)` 识别的错误。事件协议不依赖数据库方言，但 [Inbox 领取](inbox/attempt.go)、[回执持久化](receipt/store.go)和[隔离命令](quarantine/command.go)使用 PostgreSQL 专用 SQL。MySQL 服务需要相应的本地存储实现。将业务表和事件表拆到两个库会失去本地事务的原子性。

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
appEvents, err := adapter.NewApplication(cfg, appConfig, manager, catalog, log,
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

模板默认从 `database/postgres` 读取 PostgreSQL 配置。普通服务可以只使用 `gormx/tx`。采用事件的服务在 `internal/conf` 额外读取 `messaging/events`，在 `internal/data` 一并注册业务表和事件表，并向仓储和 `NewApplication` 注入同一个 `*tx.Manager`。

### 同一服务既发布又订阅

按以下顺序组织 Wire 依赖。消费用例只依赖仓储及业务规则。主动发布用例在 `internal/biz` 定义所需的业务接口，由 `internal/event` 实现。这样 Biz 无需反向导入事件包。

```text
仓储 → 消费用例 → internal/event.NewEvents → 主动发布用例
```

例如在组合根用 `wire.Bind(new(biz.OrderPublisher), new(*event.Events))` 绑定发布接口。仅换成接口仍然可能出现构造环，关键在于消费用例的构造函数不依赖这个发布接口。

在 `NewEvents` 中先保存消费用例，再用方法值注册处理器，最后构造 `Application`。构造期间不启动 Worker。下例省略服务自己的事件描述符和配置参数定义。

```go
e := &Events{apply: apply}
catalog, err := adapter.RegisterEvents(
    adapter.DeclarePublish(dispatched),
    adapter.Subscribe("dispatch", "fulfillment.dispatch", created, e.onCreated),
)
if err != nil {
    return nil, err
}
e.app, err = adapter.NewApplication(cfg, appConfig, manager, catalog, log)
if err != nil {
    return nil, err
}
return e, nil
```

消费后还要发布下游事件时，消费用例决定是否产生新事实并返回结果。`e.onCreated` 在同一个 `txCtx` 中完成业务调用和 `e.app.Publish`，写入失败直接返回错误。这样消费用例无需依赖正在构造的 `Application`。不要在消费事务内等待下游回执。

### 启动与退出

1. 依赖事件的服务先检查 `appEvents.Status().Enabled`。禁用时 `Ready()` 也会返回真，单独检查就绪状态无法发现漏配。
2. 在 `cmd/server` 中用独立可取消的上下文启动阻塞的 `Application.Run`，同时监听其返回值、启动超时和进程退出信号。预检通过且 `Ready()` 为真后再调用 `SidecarAgent.Run`。Agent 会先启动注册流程，再异步执行 `Serve`。
3. 运行中事件异常退出时取消服务运行上下文，向主流程返回事件错误。启动失败或提前退出也要释放已构造的资源。
4. 正常退出时，先摘流，在 `internal/server` 的 `Shutdown` 中等 `grpcServer.Stop()` 收尾，再停止事件并等待 `Run` 返回，最后释放出站连接、数据库和遥测资源。这样在途 RPC 仍有机会收到回执。

## 执行与回执边界

`inbox.TxExecutor` 要求完整的 `gormx/tx.SavePointManage`，直接注入应用的 `*tx.Manager`。领取和 STARTED 尝试先在独立短事务中持久化；业务根事务持有执行行锁并验证 claim_token，原子提交业务效果、结果、尝试终态和待发回执。失败、取消和 panic 的归因独立落盘，提交未明先保留真实已提交状态；失效执行者不能覆盖接管后的结果。普通重投新增 DUPLICATE 尝试，复用原结果修订。

`HandlerResult` 的空 Outcome / SUCCEEDED 表示成功；REJECTED 回滚保存点内业务及钩子后提交拒绝；RETRYABLE_ERROR / UNCERTAIN 回滚业务并保留对应尝试。QUARANTINED 由隔离层生成，业务直接返回该值或未知值会得到 ErrInvalidOutcome。

组合根通过 `quarantine.WithTransactionManager(manager)` 共享本地事务所有者。隔离终态、执行结果和待发回执在同一根事务提交，回执落库失败时整笔隔离回滚，不能 Term。受控重驱复用原 event_id 和 consumer_scope，将持久化 result_revision 递增；迟到的旧修订不能覆盖新结果。隔离 API 的 OnQuarantined 回调在事务内执行，不能做网络 I/O。

事件中继使用 `natsjs.NewPublisher`；独立回执控制通道使用 `natsjs.NewReceiptPublisher`，校验 `rcpt.<env>.<source_service>`，仍要求稳定消息 ID、指定 Stream 与真实 PubAck。两类 Stream/Consumer 和运行凭证须预先配置。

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
