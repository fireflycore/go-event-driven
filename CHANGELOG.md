# 更新记录

## v0.1.7

- 更新至 go-micro v1.7.7、go-utils v0.3.11 和 gormx v1.1.4，统一 OpenTelemetry SDK v1.47.0、GORM v1.31.2 和 pgx v5.14.0。NATS Go 客户端保持 v1.56.0。
- 补充同一服务发布和订阅事件时的分层装配示例，说明事务内发布、提交后等待回执及运行时的启动和退出顺序。
- 从 v0.1.6 升级时，事件类型、主题、消费者绑定和数据库结构保持不变。仍在使用 v0.1.5 或更早版本的服务，请先按 v0.1.6 的迁移说明处理旧事件和回执。

## v0.1.6

**升级前请先排空旧事件和回执。** 本版的主题、事件类型、资源命名和注册接口与 v0.1.5 不兼容。暂停旧版发布入口，等待事件和回执的待发队列、消费者积压及未确认消息清零，再切换账号、流和业务服务。旧版隔离记录如需重放，请在切换前处理。

### 事件与订阅

- 业务在代码中声明完整的 `product.service.vN.event`，例如 `lhdht.app.v1.authorization_changed`。SDK 生成 `evt.<env>.<product>.<service>.vN.<event>.<scope>`。发布方 `app.id` 用于信封溯源和回执寻址，订阅方无需配置上游应用 ID。
- `EventDescriptor` 和 `SubjectParts` 统一使用 `EventType`，移除分散的路由字段。按类型查询契约使用 `Registry.LookupByEventType`，移除 `LookupByRoute`。
- `catalog.Bindings(env, adapter.BindingOptions{Product: product, Service: service})` 生成产品和环境共用的事件流与回执流绑定。`ApplicationConfig.Subscription` 替代 `Subscriptions`。移除 `SubscriptionGroup`，调用 `adapter.Subscribe` 或 `adapter.SubscribeResult` 时省去分组参数。
- 每个服务共用一个持久事件消费者，按需另设回执消费者。逻辑订阅仍独立去重和归集回执。已运行实例收到路由合法但尚未注册的新事件时延迟重投，不扣减业务失败预算。

### 迁移与核验

- `WithAutoMigrate(false)` 默认只读核验。首次接入或扩展订阅时，对一个实例临时开启 `WithAutoMigrate(true)`。SDK 在启动预检中创建消费者或原地增加过滤主题，保留确认进度，拒绝缩减过滤和更换回执地址。此开关不创建流、不迁移数据库。
- 新版消费方就绪后再启用发布方。扩展过滤不会补发旧游标之前跳过的事件。详见[启动时自动迁移订阅](README.md#启动时自动迁移订阅)。

### 修复

- 信封中的 `payload_version` 可省略，填写时须与事件契约主版本一致。聚合版本独立校验。
- 区分 JetStream 流容量不足、单条消息过大和其他存储失败，避免误报 `ErrStreamFull`。
- Outbox 和隔离记录保存错误摘要时，在 2048 字节内保留完整 UTF-8 字符，避免截断中文导致 PostgreSQL 拒写。

## v0.1.5

- 升级至 `gormx v1.1.3`。事件发布、Inbox 保存点和回执的事务边界保持不变。
- 统一消费与 Inbox 的事务变量命名，补充业务用例通过 `tx.Transaction` 复用同一事务管理器的接入说明。

## v0.1.4

- 将 `gormx` 升级至 `v1.1.2`。服务开启 SQL 子 Span 后，`entity.LoggerIgnoreFiles()` 同时过滤事件轮询和定时统计的普通成功日志与子 Span，慢 SQL 和错误仍按日志级别记录。
- `gormx` 已移除 `otelgorm`。需要保留 SQL 子 Span 或连接池指标的服务，请在数据层分别调用 `WithSQLSpan` 和 `RegisterPoolMetrics`。事件协议和事务行为保持不变。

## v0.1.3

- 新增 `entity.LoggerIgnoreFiles()`，供业务数据层按需过滤事件轮询和定时统计的普通成功 SQL 日志。
- 将 `gormx` 升级至 `v1.1.1`。原有 `logger_ignore_files` 配置请改为在创建数据库连接前调用 `WithLoggerIgnoreFiles` 注册。

## v0.1.2

- 将 `go-utils` 升级至 `v0.3.10`，将 `gormx` 升级至 `v1.0.10`。事件协议和绑定方式保持不变。

## v0.1.1

- 事件和回执绑定由业务代码声明，新增 `SubscriptionGroup` 与 `Catalog.Bindings`，按环境和服务名生成预建 Stream、durable Consumer 及回执绑定。
- 运行时继续接收调用方生成的 `ApplicationConfig`，配置中心只需提供 `messaging/nats`，不再要求 `messaging/events`。

## v0.1.0

- `natsx.New(cfg)` 返回单个 `*nats.Conn`。每个服务进程用一套账号和双向 TLS 证书建立一条连接，响应前缀由用户名生成。
- `adapter.NewApplication` 第四个参数改为服务注入的 `*nats.Conn`。删除角色映射、角色文件和 `NATSRoles()`。同一连接可同时执行事件和回执的收发。
- 将连接配置迁至 `messaging/nats`。事件开关和业务绑定由业务代码及部署资源管理，升级前先准备服务账号和回执资源，见[注入示例](README.md#注入-nats-连接)。

## v0.0.9

- 数据库、事务管理器和消息客户端在构造时校验。底层组件需要通过构造函数创建，调用时传入非空的 `context.Context`。
- 消费失败和隔离回执复用已装配的订阅处理器。等待回执期间正常的空查询不再触发 GORM 的记录不存在日志。
- 事件和回执日志统一使用服务传入的 `*logger.ServerLogger`。回执错误按处理阶段记录，已安排重试时记录警告。应用未注入日志时不向全局日志输出。
- `NewApplication` 管理的消费 Span 覆盖业务事务、错误处理与消息确认。发布和消费 Span 均携带 `messaging.message.id`，消费失败日志可按 `event_id`、`consumer_scope` 和当前链路标识检索。
- **应用装配接口变更**。使用 `adapter.NewApplication(bindings, appConfig, manager, clients, catalog, log, options...)`，其中 `clients` 为服务提供的 `natsx.Clients`。开关由服务处理，禁用事件时跳过构造。服务配置可以嵌入 `natsx.Config` 与 `adapter.ApplicationConfig` 以沿用原有 JSON 字段，见 [注入示例](README.md#注入-nats-连接)。
- `natsx.New` 负责按角色建立连接，支持通过 `clients[role].Conn()` 复用原生 NATS 连接。事件组件装配失败、预检失败和正常退出都保留外部连接。原 `natsjs` 的连接与证书配置移至 `natsx`。
- 存储入口改为 `outbox.NewQueue(manager)`、`quarantine.NewStore(manager)`、`inbox.NewStore(db)`、`receipt.NewOutboxQueue(db)` 和 `receipt.NewReceiverStore(db)`。使用服务的事务管理器或 `*gorm.DB`。当前表结构和部分领取语句仍要求 PostgreSQL。版本上限常量改为 `event.MaxSignedVersion`。
- 发布详情查询移到 `outbox.Queue.GetByEventId`，执行、尝试和状态查询移到 `inbox.Store`。状态统计按需传入状态参数。回执中继依赖 `receipt.RelayQueue.ClaimBatch` 读取投递列，完整领取仍可用 `ClaimPending`。回执归集只依赖 `receipt.Writer.SaveReceived`。
- 手动装配时通过 `Metrics.RelayHooks()`、`Metrics.ConsumerHooks()`、`Metrics.QuarantineWorkerHooks()` 获取回调，统一使用 `MetricsConfig.Logger`。

## v0.0.8

- 订阅组和回执接收可分别设置 `fetch_batch`。设为 1 时收到单条消息即可处理，未配置时保留原有拉取批量。
- 新增可选的 `reconcile.Sync`，消费与对账共用完整快照的版本判断、受管数据修复和事务内复查。`reconcile.Worker` 按间隔调用业务提供的 `RunOnce`，由业务决定每批范围和进度。
- 新增 `Application.WaitReceipt`，在发布事务提交后按事件和逻辑订阅等待持久化回执。支持跨实例读取、退避查询、取消和超时，沿用现有回执表与复合主键。
- 启用事件时，`NewApplication` 在加载 NATS 凭证和建立连接前检查 PostgreSQL 方言。其他方言返回 `ErrInvalidConfig`。
- 新增双库回执集成测试，分开校验发布库的 Outbox 和已收回执、消费库的业务写入和执行记录及待发回执。

## v0.0.7

- 将 gormx 依赖从 `v1.0.8` 升级至 `v1.0.9`，同步模块校验和。
- 应用可通过 gormx 配置 SQL 日志级别及来源文件过滤；默认保持 Info，过滤普通成功 SQL 时保留慢 SQL 和错误诊断。

## v0.0.6

- 表结构统一收敛到 `entity`，通过 `entity.Models()` 与业务实体一并注册到 gormx；移除 SQL 迁移包、版本表及结构校验门控，实体标签保留主键、索引、状态约束与审计外键。
- 统一公共字段、接口和函数的 `ID` 命名为 `Id`，例如 `EventId`、`NewEventId`、`AppendWithId` 和 `GetByEventId`；SQL 列、JSON 键与消息头保持不变。
- 同步测试中的调用名称和接入示例。

## v0.0.5

- 通过 `RegisterEvents` 集中注册事件与回调，形成发布、执行、回执和查询的内部事件总线。
- 持久记录执行归属、尝试与结果修订；业务效果、结果及待发回执同事务提交，重复投递不重复提交业务效果。
- 独立 `rcpt.<env>.<source_service>` 控制通道，支持失败重试、隔离重驱和回执修订防旧覆新。
- 移除 Saga 协调、RPC Saga 桥接及旧混合迁移，提供全新事件基线；不承担旧 API、旧数据和在途事务兼容。
- 提供可选 PostgreSQL/NATS 集成测试，包含回执闭环、两实例重复投递与运行时重建恢复；配置方法见 `test.md`。
