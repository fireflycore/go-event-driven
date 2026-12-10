package outbox

import "errors"

var (
	// ErrNilTxAccessor 表示创建 Outbox Store 时未提供有效的 gormx/tx 事务访问器。
	ErrNilTxAccessor = errors.New("outbox: nil tx accessor")

	// ErrNilBuilder 表示创建 Outbox Store 时未提供有效的 event.Builder。
	ErrNilBuilder = errors.New("outbox: nil event builder")

	// ErrNilPreparedEvent 表示 AppendPrepared 或记录构造时传入了空的 PreparedEvent。
	ErrNilPreparedEvent = errors.New("outbox: nil prepared event")

	// ErrConflictingOption 表示单次 Append 调用传入了互相冲突的选项（例如同时指定租户与全局作用域）。
	ErrConflictingOption = errors.New("outbox: conflicting append option")

	// ErrInvalidOption 表示传入了非法选项参数（例如空的扩展键或无效配置）。
	ErrInvalidOption = errors.New("outbox: invalid append option")

	// ErrEventContentConflict 表示同一 event_id 已本地受理，但本次写入的事件内容摘要不一致。
	ErrEventContentConflict = errors.New("outbox: event_id already exists with different content")

	// ErrNotFound 表示按 event_id 未查询到发布记录。
	ErrNotFound = errors.New("outbox: publication record not found")
)
