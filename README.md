# go-event-driven

Firefly 事件基础库。当前提供事件信封、描述注册、固定路由、数据库记录模型和显式 PostgreSQL 迁移；Outbox Store、Relay、Consumer 与恢复 Worker 待后续实现。

## 基础库边界

- 信封使用本库 `event.Envelope`，不引用统一 Proto 仓库、业务生成代码或 Protobuf runtime，也不要求 Buf/protoc。
- 领域载荷由调用方或应用适配层编码为 `[]byte`，本库按原样复制、存储和传递，不反射领域消息、不解析业务字段。
- 注册表按稳定 `event_type` 绑定路由、版本和消费语义。消费方根据相同事件类型选择自己的载荷解码器，业务 Schema 演进由应用管理。
- `source_app_id` 使用部署绑定的服务身份。应用适配层负责核对载荷与提供方、租户、完整聚合键一致，再调用基础库。
- 本库不读取 Consul 凭证；运行时参数由组合根注入。基础库和同步运行时保持单向依赖边界。

## 构建事件

调用方可以使用标准库 JSON 编码普通业务结构；本库不依赖该业务类型：

```go
registry := event.NewRegistry()
err := registry.Register(event.EventDescriptor{
    EventType:    "example.user.disabled.v1",
    MajorVersion: 1,
    Domain:       "user",
    EventName:    "disabled",
    Semantics:    event.SemanticsSnapshot,
    ScopePolicy:  event.ScopePolicyTenantOnly,
})
if err != nil {
    return err
}
builder, err := event.NewBuilder(event.ProducerIdentity{
    Env:          "it_m1",
    ServiceAppID: "firefly_it",
}, registry)
if err != nil {
    return err
}
payload, err := json.Marshal(struct {
    UserID string `json:"user_id"`
    Active bool   `json:"active"`
}{
    UserID: "u1",
    Active: false,
})
if err != nil {
    return err
}
prepared, err := builder.Build("example.user.disabled.v1", payload, event.BuildInput{
    Scope: event.TenantScope("tenant1"),
    Aggregate: event.AggregateRef{
        Type:    "user",
        ID:      "u1",
        Version: 12,
    },
})
```

代码片段使用 `encoding/json` 与 `github.com/fireflycore/go-event-driven/event`。聚合版本由调用方数据层在业务事务内原子产生；SDK 不负责递增源版本。多维聚合需包含全部身份维度，并配置 `MinAggregateKeyParts` 校验。

`prepared` 来自 Builder，包含 `EventID`、确定的 `Subject`、完整 `EnvelopeBytes` 和投影用索引字段。落盘前 `outbox.NewRecordFromPrepared` 核对原始快照，拒绝被修改的路由、信封或索引字段；记录防御性复制编码字节。Relay 重试须复用已落盘字节和原 ID，不重新 Build。

## 信封编码

`event.MarshalEnvelope` / `UnmarshalEnvelope` 使用本库版本化 JSON 格式：

- 字段使用 `snake_case`，`spec_version` 为 `1.0`。
- `payload` 是 Base64 字符串，解码后得到原始业务字节，不把领域载荷强制为 JSON。
- `aggregate_version` 与 `base_version` 是十进制字符串，避免 JavaScript 等语言的浮点整数精度损失。数据库版本上限为 `math.MaxInt64`，顺序事件的聚合版本必须大于 0。
- 全局事实须显式使用 `GlobalScope()`；租户事实使用 `TenantScope(id)`，不能缺省为全局。
- 扩展字段默认拒绝，需通过 `WithExtensionWhitelist` 明确配置；敏感鉴权键仍被拒绝。载荷本身的内容由应用负责审查。

消费时先解析信封，再结合部署允许的来源/环境、Subject 与注册描述做绑定校验；本库的字段校验不能代替部署权限。`ValidateSubscription` 仅检查声明条件，不创建或执行 Worker；DELTA 首批禁用，其他恢复能力在实际接线时仍需验证执行器。

## 迁移与测试

`migrations.Migrations()` 提供嵌入 SQL 和校验和，`migrations.Apply(ctx, db)` 显式应用，`VerifyApplied` 只读核对；构造组件不会执行 AutoMigrate。迁移使用连接的 `search_path`，迁移角色应配置目标 schema，并与运行角色访问相同的表。

```bash
go test -race -count=1 ./...
go vet ./...
```

远程 PostgreSQL 集成测试要求显式配置：

```bash
export FIREFLY_IT_PG_ADDR=192.168.1.100:10112
export FIREFLY_IT_PG_DB=firefly_event_it
export FIREFLY_IT_PG_CERT_DIR=/opt/certs/postgres
# 通过私有测试配置注入 FIREFLY_IT_PG_USER 和 FIREFLY_IT_PG_PASSWORD。
go test -race -tags=integration -count=1 -v ./migrations
```

证书目录读取 `ca.pem`、`client.pem`、`client-key.pem`，也可分别指定 `FIREFLY_IT_PG_CA_CERT`、`FIREFLY_IT_PG_CLIENT_CERT`、`FIREFLY_IT_PG_CLIENT_KEY`。支持 `FIREFLY_IT_PG_DSN` 替代地址和账号字段，证书仍独立配置。缺少集成测试配置时直接失败。

迁移测试创建本轮独占 schema 并在结束时清理，不修改共享 public 表；普通单元测试无需远端。开发机不启动基础设施，连接已有测试服务器，不安装 Docker 或 Testcontainers。
