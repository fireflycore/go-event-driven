package consumer

import "errors"

var (
	// ErrNilSource 表示创建 Consumer Runner 时未提供有效的消息拉取源。
	ErrNilSource = errors.New("consumer: nil delivery source")

	// ErrNilRegistry 表示创建 Consumer Runner 时未提供有效的 event.Registry。
	ErrNilRegistry = errors.New("consumer: nil event registry")

	// ErrNilTxExecutor 表示创建 Consumer Runner 时未提供有效的 gormx/tx 执行器。
	ErrNilTxExecutor = errors.New("consumer: nil tx executor")

	// ErrInvalidConfig 表示 Consumer Runner 配置非法。
	ErrInvalidConfig = errors.New("consumer: invalid config")

	// ErrInvalidBinding 表示订阅路由绑定缺少必需字段（例如 AllowedEnv / AllowedSourceAppIDs / Handler）。
	ErrInvalidBinding = errors.New("consumer: invalid route binding")

	// ErrDuplicateBinding 表示同一 event_type 在同一 Runner 中重复绑定。
	ErrDuplicateBinding = errors.New("consumer: duplicate event_type binding")

	// ErrHandlerModeNotEnabled 表示该语义或 Handler 模式尚未在当前 Runner 装配实际恢复执行器，禁止虚报已支持。
	ErrHandlerModeNotEnabled = errors.New("consumer: semantics or handler mode not enabled in current runner")

	// ErrUnboundEvent 表示收到的消息 event_type 未在当前 Runner 订阅路由中注册。
	ErrUnboundEvent = errors.New("consumer: event_type not bound to runner")

	// ErrUntrustedOrigin 表示消息 Subject 的环境槽位或提供方身份不在允许的部署绑定白名单中。
	ErrUntrustedOrigin = errors.New("consumer: untrusted event env or source_app_id")
)
