package consumer

import (
	"fmt"
	"time"
)

const (
	// defaultBatchSize 限制一次从消息系统拉取的事件数。
	defaultBatchSize = 16
	// defaultFetchMaxWait 为单批拉取的等待上限，还受实际 AckWait 限制。
	defaultFetchMaxWait = 2 * time.Second
	// defaultRetryDelay 为拉取失败或暂态故障设置重试间隔。
	defaultRetryDelay = 1 * time.Second
	// defaultProcessTimeout 限制单条事件的事务处理时间。
	defaultProcessTimeout = 25 * time.Second
	// defaultGracePeriod 为处理结束后的确认或隔离预留时间。
	defaultGracePeriod = 10 * time.Second
	// defaultHeartbeatInterval 为处理中的消息设置进度通知间隔上限。
	defaultHeartbeatInterval = 5 * time.Second
)

// Config 配置消费运行器的拉取批次、等待超时、失败延迟重投及优雅退出时限。
type Config struct {
	// BatchSize 是一次拉取的最大消息数，须符合服务端批量与待确认上限。
	BatchSize int
	// FetchMaxWait 是单次拉取的最长等待时间。
	FetchMaxWait time.Duration
	// RetryDelay 是拉取失败或暂态故障后的重试间隔。
	RetryDelay time.Duration
	// ProcessTimeout 限制单条消息的事务处理时间。
	ProcessTimeout time.Duration
	// GracePeriod 限制父请求结束后完成隔离或消息确认的时间。
	GracePeriod time.Duration
	// HeartbeatInterval 是处理期间发送进度确认的间隔上限，实际值还受 AckWait 限制。
	HeartbeatInterval time.Duration
}

// DefaultConfig 返回默认消费运行器配置。
func DefaultConfig() Config {
	return Config{
		BatchSize:         defaultBatchSize,
		FetchMaxWait:      defaultFetchMaxWait,
		RetryDelay:        defaultRetryDelay,
		ProcessTimeout:    defaultProcessTimeout,
		GracePeriod:       defaultGracePeriod,
		HeartbeatInterval: defaultHeartbeatInterval,
	}
}

func (c Config) withDefaults() Config {
	if c.BatchSize == 0 {
		c.BatchSize = defaultBatchSize
	}
	if c.FetchMaxWait == 0 {
		c.FetchMaxWait = defaultFetchMaxWait
	}
	if c.RetryDelay == 0 {
		c.RetryDelay = defaultRetryDelay
	}
	if c.ProcessTimeout == 0 {
		c.ProcessTimeout = defaultProcessTimeout
	}
	if c.GracePeriod == 0 {
		c.GracePeriod = defaultGracePeriod
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = defaultHeartbeatInterval
	}
	return c
}

// Validate 校验消费运行器配置。
func (c Config) Validate() error {
	if c.BatchSize <= 0 {
		return fmt.Errorf("%w: batch_size must be > 0", ErrInvalidConfig)
	}
	if c.FetchMaxWait <= 0 {
		return fmt.Errorf("%w: fetch_max_wait must be > 0", ErrInvalidConfig)
	}
	if c.RetryDelay <= 0 {
		return fmt.Errorf("%w: retry_delay must be > 0", ErrInvalidConfig)
	}
	if c.ProcessTimeout <= 0 {
		return fmt.Errorf("%w: process_timeout must be > 0", ErrInvalidConfig)
	}
	if c.GracePeriod <= 0 {
		return fmt.Errorf("%w: grace_period must be > 0", ErrInvalidConfig)
	}
	if c.HeartbeatInterval <= 0 {
		return fmt.Errorf("%w: heartbeat_interval must be > 0", ErrInvalidConfig)
	}
	return nil
}
