package natsjs

import "errors"

var (
	// ErrInvalidConfig 表示 NATS 客户端、TLS、凭证或 Publisher 绑定配置不完整或非法。
	ErrInvalidConfig = errors.New("natsjs: invalid configuration")

	// ErrStreamNotFound 表示目标预建 Stream 不存在；运行期 Worker 禁止自动创建 Stream。
	ErrStreamNotFound = errors.New("natsjs: bound stream not found")

	// ErrStreamPolicyMismatch 表示目标 Stream 保留或丢弃策略不符合要求（需 LimitsPolicy + DiscardNew）。
	ErrStreamPolicyMismatch = errors.New("natsjs: stream retention or discard policy mismatch")

	// ErrStreamFull 表示目标 Stream 达到配额并以 DiscardNew 拒绝写入，Relay 应走退避重试。
	ErrStreamFull = errors.New("natsjs: stream rejected message due to capacity limit (DiscardNew)")

	// ErrPermissionDenied 表示连接或操作被 NATS 最小运行凭证 ACL 明确拒绝。
	ErrPermissionDenied = errors.New("natsjs: authorization or permission violation")
)
