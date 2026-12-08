package relay

import "errors"

var (
	// ErrNilQueue 表示创建 Relay Worker 时未提供有效的 outbox.RelayQueue。
	ErrNilQueue = errors.New("relay: nil outbox queue")

	// ErrNilPublisher 表示创建 Relay Worker 时未提供有效的 Publisher。
	ErrNilPublisher = errors.New("relay: nil publisher")

	// ErrInvalidConfig 表示 Relay Worker 配置项非法（例如发布超时不小于租约时长）。
	ErrInvalidConfig = errors.New("relay: invalid config")
)
