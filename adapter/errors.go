package adapter

import "errors"

var (
	// ErrNilAppConfig 表示未提供 go-micro/app.Config 部署配置。
	ErrNilAppConfig = errors.New("adapter: nil app config")

	// ErrNilOutbox 表示未提供底层 outbox.Outbox 实例。
	ErrNilOutbox = errors.New("adapter: nil outbox")

	// ErrNilHandler 表示未提供业务事务消费处理函数。
	ErrNilHandler = errors.New("adapter: nil transactional handler")

	// ErrInvalidConsumerScope 表示消费职责标识为空或包含空白字符。
	ErrInvalidConsumerScope = errors.New("adapter: invalid consumer_scope")

	// ErrServiceAppMismatch 表示当前 service.Context 中的 ServiceAppId 与部署绑定身份不一致。
	ErrServiceAppMismatch = errors.New("adapter: service.Context service_app_id does not match deployed identity")

	// ErrInvalidConfig 表示生命周期或指标配置不合法。
	ErrInvalidConfig = errors.New("adapter: invalid config")

	// ErrInvalidWorker 表示注册了空名称或空实例的托管 Worker / 预检 / 清理项。
	ErrInvalidWorker = errors.New("adapter: invalid managed worker or hook")

	// ErrDuplicateName 表示同一 Runtime 内重复注册了同名的 Worker、预检或清理项。
	ErrDuplicateName = errors.New("adapter: duplicate registration name")

	// ErrAlreadyStarted 表示 Runtime 已启动或已停止，不允许重复 Start。
	ErrAlreadyStarted = errors.New("adapter: runtime already started")

	// ErrPrecheckFailed 表示启动前门控预检失败，已拒绝拉起后台 Worker。
	ErrPrecheckFailed = errors.New("adapter: startup precheck failed")

	// ErrShutdownTimeout 表示在 GracePeriod 内仍有托管 Worker 未完成在途收尾。
	ErrShutdownTimeout = errors.New("adapter: graceful shutdown timed out")
)
