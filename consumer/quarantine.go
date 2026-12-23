package consumer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"strings"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/gormx/tx"
)

const (
	// defaultMaxBusinessFailures 为触发持久化隔离的累计业务失败次数。
	defaultMaxBusinessFailures = int32(5)
	// defaultQuarantineBaseDelay 为首次业务失败后的基础重投延迟。
	defaultQuarantineBaseDelay = 1 * time.Second
	// defaultQuarantineMaxDelay 限制连续失败后的重投延迟。
	defaultQuarantineMaxDelay = 60 * time.Second
	// defaultQuarantineJitter 为退避时间加入随机浮动，降低集中重投的概率。
	defaultQuarantineJitter = 0.2
)

// QuarantineConfig 配置消费端持久化失败预算与隔离接管策略。
type QuarantineConfig struct {
	// DefaultScope 用于解码/路由失败前尚无法确定具体业务路由时的隔离作用域标识。
	DefaultScope string
	// MaxBusinessFailures 允许的最大业务失败次数；达到该值后先提交 QUARANTINED，再 Term/ACK。
	MaxBusinessFailures int32
	// BaseRetryDelay 是首次业务失败后的基础退避时间。
	BaseRetryDelay time.Duration
	// MaxRetryDelay 限制多次失败后的最长退避时间。
	MaxRetryDelay time.Duration
	// JitterFraction 控制退避时间的随机浮动比例，零值使用默认比例。
	JitterFraction float64
	// IsTransientError 可选自定义暂态故障判定（返回 true 时不累计业务失败预算，仅延迟重投）。
	IsTransientError func(error) bool
}

// DefaultQuarantineConfig 返回推荐的失败预算配置。
func DefaultQuarantineConfig(defaultScope string) QuarantineConfig {
	return QuarantineConfig{
		DefaultScope:        defaultScope,
		MaxBusinessFailures: defaultMaxBusinessFailures,
		BaseRetryDelay:      defaultQuarantineBaseDelay,
		MaxRetryDelay:       defaultQuarantineMaxDelay,
		JitterFraction:      defaultQuarantineJitter,
	}
}

func (c QuarantineConfig) withDefaults() QuarantineConfig {
	if c.MaxBusinessFailures == 0 {
		c.MaxBusinessFailures = defaultMaxBusinessFailures
	}
	if c.BaseRetryDelay == 0 {
		c.BaseRetryDelay = defaultQuarantineBaseDelay
	}
	if c.MaxRetryDelay == 0 {
		c.MaxRetryDelay = defaultQuarantineMaxDelay
	}
	if c.JitterFraction == 0 {
		c.JitterFraction = defaultQuarantineJitter
	}
	return c
}

// Validate 校验失败预算配置。
func (c QuarantineConfig) Validate() error {
	if strings.TrimSpace(c.DefaultScope) == "" || strings.ContainsAny(c.DefaultScope, " \t\r\n") {
		return fmt.Errorf("%w: quarantine default_scope is required without whitespace", ErrInvalidConfig)
	}
	if c.MaxBusinessFailures <= 0 {
		return fmt.Errorf("%w: max_business_failures must be > 0", ErrInvalidConfig)
	}
	if c.BaseRetryDelay <= 0 || c.MaxRetryDelay < c.BaseRetryDelay {
		return fmt.Errorf("%w: invalid quarantine retry delay bounds", ErrInvalidConfig)
	}
	if c.JitterFraction < 0 || c.JitterFraction > 0.5 {
		return fmt.Errorf("%w: quarantine jitter_fraction must be in [0, 0.5]", ErrInvalidConfig)
	}
	return nil
}

func (c QuarantineConfig) nextRetryDelay(failureCount int32) time.Duration {
	if failureCount < 1 {
		failureCount = 1
	}
	delay := c.BaseRetryDelay
	for i := int32(1); i < failureCount; i++ {
		if delay >= c.MaxRetryDelay/2 {
			delay = c.MaxRetryDelay
			break
		}
		delay *= 2
	}
	if delay > c.MaxRetryDelay {
		delay = c.MaxRetryDelay
	}
	if c.JitterFraction <= 0 {
		return delay
	}
	factor := 1.0 + (rand.Float64()*2.0-1.0)*c.JitterFraction
	res := time.Duration(float64(delay) * factor)
	if res < c.BaseRetryDelay/2 {
		return c.BaseRetryDelay / 2
	}
	if res > c.MaxRetryDelay {
		return c.MaxRetryDelay
	}
	return res
}

func (c QuarantineConfig) isTransient(err error) bool {
	if err == nil {
		return false
	}
	if c.IsTransientError != nil && c.IsTransientError(err) {
		return true
	}
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, sql.ErrConnDone) ||
		errors.Is(err, inbox.ErrInboxNotDone) ||
		errors.Is(err, inbox.ErrClaimContended) ||
		errors.Is(err, inbox.ErrStaleClaim) ||
		errors.Is(err, event.ErrRetryableOutcome) ||
		errors.Is(err, event.ErrUncertainOutcome) ||
		tx.IsCommitUncertain(err) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "connection refused") ||
		strings.Contains(lower, "connection reset") ||
		strings.Contains(lower, "deadlock detected") ||
		strings.Contains(lower, "could not obtain lock") ||
		strings.Contains(lower, "too many connections")
}

// WithQuarantine 启用持久化失败预算与隔离接管。
// 仅在隔离记录成功提交至数据库后才执行 Term/ACK；数据库不可用时保留未确认并退避重投。
func WithQuarantine(store quarantine.IntakeStore, cfg QuarantineConfig) RunnerOption {
	return func(r *Runner) {
		if store != nil {
			r.quarantineStore = store
			r.quarantineCfg = cfg.withDefaults()
		}
	}
}
