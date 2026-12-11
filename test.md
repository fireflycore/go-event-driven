# 测试

在本库根目录运行单元测试，不需要数据库或消息服务：

```bash
go test -race -count=1 ./...
```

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

配置格式见 [conf/test.example.json](conf/test.example.json)。证书路径和 `nats.cert_dir` 相对配置文件所在目录。PostgreSQL 不使用 TLS 时删除 `postgres.tls`；NATS 用例通过现有客户端使用双向 TLS。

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

数据库账号需有创建/删除测试 schema、建表和读写权限；测试只清理自己创建的 schema。测试在隔离 schema 中按 `entity.Models()` 执行 GORM AutoMigrate，覆盖实体主键、索引、状态约束、审计外键和重复初始化保留数据。测试不自动部署数据库或消息服务。

回执闭环另需填写 `nats.receipt_stream`、`nats.receipt_consumer`，预建独立控制 Stream，Subject 为 `rcpt.<env>.<provider_app_id>`。事件和回执 Stream 均使用 Limits 保留策略、DiscardNew；两个 durable pull consumer 使用显式 ACK、`MaxDeliver=-1`，测试期间不自动过期。

默认复用 publisher/consumer；使用独立角色时，配置 `receipt_publish_role` / `receipt_receive_role`，并在同一 NATS 证书目录放置 `<角色>.pem`、`<角色>-key.pem`、`<角色>.json`。发送角色需要控制 Subject 发布及对应 Stream INFO 权限，接收角色需要对应 Stream/Consumer INFO、NEXT、ACK 和自身 Inbox 权限；运行账号不需要创建或修改资源的权限。

仅运行回执验收：

```bash
go test -tags=integration -race -count=1 -v -run 'TestRemoteApplication.*Receipt' ./adapter
```

覆盖发布、执行与回执持久化闭环，两实例共享消费时的失败回滚、重试与重复投递，以及运行时重建后恢复待发事件和未读回执。运行时重建用例不代表跨地区网络或宿主机崩溃验收通过。

配置可放在其他目录：

```bash
TEST_CONFIG=config/test.json go test -tags=integration -race -p=1 -count=1 -v ./...
```

`TEST_CONFIG` 的相对路径以库根目录为准，证书路径仍相对配置文件。默认配置不存在、缺少对应资源配置或必需连接字段时，只跳过相关集成用例，其他测试继续执行；格式、证书、连接、绑定、权限或断言错误仍会失败。真实配置和证书目录已加入 `.gitignore`。
