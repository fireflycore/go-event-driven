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
- `quarantine/`：毒消息与重试耗尽持久化隔离及受控重驱命令审计。
- `natsjs/`：基于官方 `nats.go/jetstream` 的预建 Stream/Consumer 绑定核验与连接管理。
- `entity/`：7 张事件、执行、回执与隔离表的 GORM 实体及统一 `Models()` 注册入口，主键、索引、状态约束和审计外键由实体标签声明。
- `adapter/`：应用统一入口 `RegisterEvents` / `NewApplication`、`Publish` / `QueryPublication` / `QueryExecutions`、配置结构（`group=messaging, key=events`）与多应用多实例组件示例（`adapter/component_example_test.go`）。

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
