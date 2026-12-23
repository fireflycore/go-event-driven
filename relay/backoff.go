package relay

import (
	"math/rand/v2"
	"time"
)

// Backoff 根据当前已失败次数（从 1 开始）计算下一次重试等待间隔。
type Backoff interface {
	// NextDelay 根据累计失败次数计算下一次发送前的等待时间。
	NextDelay(attempt int32) time.Duration
}

// ExponentialBackoff 实现带限幅与随机抖动的指数退避策略。
type ExponentialBackoff struct {
	// BaseDelay 是首次失败的基础等待时间。
	BaseDelay time.Duration
	// MaxDelay 限制最长重试间隔。
	MaxDelay time.Duration
	// JitterFraction 是等待间隔上下浮动的比例，零表示不加抖动。
	JitterFraction float64
}

// DefaultBackoff 返回默认指数退避（基础 500ms、上限 60s、±20% 抖动）。
func DefaultBackoff() ExponentialBackoff {
	return ExponentialBackoff{
		BaseDelay:      500 * time.Millisecond,
		MaxDelay:       60 * time.Second,
		JitterFraction: 0.2,
	}
}

// NextDelay 计算第 attempt 次失败后的退避间隔（attempt >= 1）。
func (b ExponentialBackoff) NextDelay(attempt int32) time.Duration {
	base := b.BaseDelay
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	maxDelay := b.MaxDelay
	if maxDelay < base {
		maxDelay = base
	}
	if attempt < 1 {
		attempt = 1
	}

	delay := base
	for i := int32(1); i < attempt; i++ {
		if delay >= maxDelay/2 {
			delay = maxDelay
			break
		}
		delay *= 2
	}
	if delay > maxDelay {
		delay = maxDelay
	}

	jitter := b.JitterFraction
	if jitter <= 0 {
		return delay
	}
	if jitter > 0.5 {
		jitter = 0.5
	}
	// 在 [1-jitter, 1+jitter] 范围内均匀抖动，避免多实例或背压拒绝时同步重试风暴。
	factor := 1.0 + (rand.Float64()*2.0-1.0)*jitter
	result := time.Duration(float64(delay) * factor)
	if result < base/2 {
		return base / 2
	}
	if result > maxDelay {
		return maxDelay
	}
	return result
}
