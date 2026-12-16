# 测试

在本库根目录运行单元测试，不需要数据库或消息服务：

```bash
go test -race -count=1 ./...
```

单独验证 `WaitReceipt` 可运行 `go test -race -count=1 -run '^TestWaitReceipt' ./adapter`。用例通过内存 SQL 驱动和虚拟时间检查复合主键查询、三类回执、退避、取消、超时后重查、跨库隔离、查询失败及事务上下文边界。

## 离线验证快照对账

```bash
go test -race -shuffle=on -count=20 ./reconcile ./inbox
```

- [授权样例](reconcile/authorization_test.go)从 V1 授权 A、B 开始，模拟 V2 写入失败，后台直接用 V3 补齐 A、D，跳过迟到的 V2。再模拟同版本规则缺失和多余。最后 V4 撤权事件和首次对账都失败，恢复后仅靠周期对账清空受管授权，下一轮无重复写入。仅有版本、丢失全部或部分规则的快照均被拒绝。带有来源端空集摘要时，`nil` 和空切片都能表达同一份撤权快照。冻结和人工规则始终保留。
- [快照测试](reconcile/snapshot_test.go)覆盖跨租户键、版本溢出和冲突、读写失败、写后复查和提交未明。[周期测试](reconcile/worker_test.go)通过虚拟时间验证启动即运行、慢任务不重叠、失败上报和运行时取消。业务回调记录处理进度，首轮在 B 失败，下一轮从 B 继续，实际顺序为 A、B、B、C。
- [Inbox 测试](inbox/transactional_test.go)中的 `TestReconcileSharesInboxTransaction` 使用 gormx 和内存 SQL 驱动，检查消费事务、待发回执与提交后钩子的边界。以上用例不连接真实服务，也不验证生产仓储的锁和策略归属。

## 准备连接配置和证书

复制配置示例，填写测试环境的 PostgreSQL、NATS 连接信息：

```bash
cp conf/test.example.json conf/test.json
```

示例目录如下，实际目录和文件名可按配置调整：

```text
go-event-driven/
  conf/
    test.json
    certs/postgres/
      ca.pem
      client.pem
      client-key.pem
    certs/nats/
      ca.pem
      publisher.pem
      publisher-key.pem
      publisher.json
      consumer.pem
      consumer-key.pem
      consumer.json
```

配置格式见 [conf/test.example.json](conf/test.example.json)。证书路径和 `nats.cert_dir` 相对配置文件所在目录。PostgreSQL 不使用 TLS 时删除 `postgres.tls`；NATS 用例由测试端通过 `natsx.New` 建立双向 TLS 连接，再向事件组件注入客户端。

NATS 角色 JSON 提供账号及该角色允许使用的 Reply Inbox 前缀：

```json
{
  "user": "test_publisher",
  "password": "replace-me",
  "inbox_prefix": "_INBOX.test_publisher"
}
```

`consumer.json` 使用对应消费账号。预先准备 `nats.stream` / `nats.consumer` 指定的 JetStream 对象，Subject 和权限须匹配 `env`、`provider_app_id`；例如示例配置对应 `evt.test.test_app.>`。消费对象使用显式 ACK 和持续重投。发布 ACL 用例要求发布账号能够发布和查询绑定，但不能创建 Stream。

## 运行集成测试

```bash
# 共享 NATS 对象时串行运行各包。
go test -tags=integration -race -p=1 -count=1 -v ./...
```

| 测试包 | 所需配置 |
| --- | --- |
| `entity`、`relay`、`inbox`、`quarantine` | `postgres`，一个数据库 |
| `outbox` | `postgres`，另需不同的 `secondary_database` |
| `natsjs` | `nats`，仅 publisher 角色 |
| `consumer`、`adapter` | `postgres` 和 NATS 发布/消费角色 |
| `adapter` 的 `TestRemoteApplicationReceiptAcrossDatabases` | 在回执配置基础上另需 `postgres.secondary_database`，必须与 `postgres.database` 不同 |

数据库账号需有创建/删除测试 schema、建表和读写权限；测试只清理自己创建的 schema。测试在隔离 schema 中按 `entity.Models()` 执行 GORM AutoMigrate，覆盖实体主键、索引、状态约束、审计外键和重复初始化保留数据。测试不自动部署数据库或消息服务。

回执闭环另需填写 `nats.receipt_stream`、`nats.receipt_consumer`，预建独立控制 Stream，Subject 为 `rcpt.<env>.<provider_app_id>`。事件和回执 Stream 均使用 Limits 保留策略、DiscardNew；两个 durable pull consumer 使用显式 ACK、`MaxDeliver=-1`，测试期间不自动过期。

默认复用 publisher/consumer；使用独立角色时，配置 `receipt_publish_role` / `receipt_receive_role`，并在同一 NATS 证书目录放置 `<角色>.pem`、`<角色>-key.pem`、`<角色>.json`。发送角色需要控制 Subject 发布及对应 Stream INFO 权限，接收角色需要对应 Stream/Consumer INFO、NEXT、ACK 和自身 Inbox 权限；运行账号不需要创建或修改资源的权限。

`TestApplicationBorrowsNATSOnFailure` 验证外部客户端在装配和预检失败后仍然可用。多实例测试让同一服务的两个事件实例共享连接，停止第一个实例后继续由第二个实例接收和确认消息。

仅运行回执验收

```bash
go test -tags=integration -race -count=1 -v -run 'TestRemoteApplication.*Receipt' ./adapter
```

覆盖发布、执行与回执持久化闭环，两实例共享消费时的失败回滚、重试与重复投递，以及运行时重建后恢复待发事件和未读回执。测试通过 `WaitReceipt` 等待指定订阅，与 `QueryPublication` 对照回执标识，并在第二个实例上读取同一事件的结果。运行时重建用例不代表跨地区网络或宿主机崩溃验收通过。

双库用例让发布服务使用 `postgres.database`，消费服务使用 `postgres.secondary_database`，两端分别初始化临时 schema 和事务管理器。用例按事件标识检查两边的记录归属，并核对执行实例、结果修订和回执编号。未配置第二个数据库时，其他单库回执用例仍可运行。

```bash
go test -tags=integration -race -count=1 -v -run '^TestRemoteApplicationReceiptAcrossDatabases$' ./adapter
```

配置可放在其他目录：

```bash
TEST_CONFIG=config/test.json go test -tags=integration -race -p=1 -count=1 -v ./...
```

`TEST_CONFIG` 的相对路径以库根目录为准，证书路径仍相对配置文件。默认配置不存在、缺少对应资源配置或必需连接字段时，只跳过相关集成用例，其他测试继续执行；格式、证书、连接、绑定、权限或断言错误仍会失败。真实配置和证书目录已加入 `.gitignore`。
