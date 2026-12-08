package adapter

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/outbox"
	"go.uber.org/zap"
)

// CollectOnce 执行单次只读采集并原子刷新内存快照；部分后端失败时保留其上次值并聚合错误返回。
func (m *Metrics) CollectOnce(ctx context.Context) (MetricsSnapshot, error) {
	if m == nil {
		return MetricsSnapshot{}, ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	collectCtx, cancel := context.WithTimeout(ctx, m.cfg.CollectTimeout)
	defer cancel()

	next := m.Snapshot()
	if next.Consumers == nil {
		next.Consumers = make(map[string]natsjs.ConsumerStats, len(m.cfg.Consumers))
	}

	var errs error
	if m.cfg.OutboxCounter != nil {
		counts, err := m.cfg.OutboxCounter.CountByStatus(collectCtx)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("outbox metrics: %w", err))
		} else {
			next.OutboxPending = counts[outbox.StatusPending]
			next.OutboxSending = counts[outbox.StatusSending]
			next.OutboxDead = counts[outbox.StatusDead]
		}
	}

	if m.cfg.InboxCounter != nil {
		counts, err := m.cfg.InboxCounter.CountByStatus(collectCtx)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("inbox metrics: %w", err))
		} else {
			next.InboxUnknown = counts[inbox.StatusUnknown]
		}
	}

	if m.cfg.Quarantine != nil {
		openCount, err := m.cfg.Quarantine.CountOpen(collectCtx)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("quarantine metrics: %w", err))
		} else {
			next.Quarantine = openCount
		}
	}

	if m.cfg.SagaManualRequired != nil {
		manualCount, err := m.cfg.SagaManualRequired.CountManualRequired(collectCtx)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("saga metrics: %w", err))
		} else {
			next.SagaManualRequired = manualCount
		}
	}

	for name, inspector := range m.cfg.Consumers {
		st, err := inspector.InspectStats(collectCtx)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("consumer %q metrics: %w", name, err))
			continue
		}
		next.Consumers[name] = st
	}

	next.CollectedAt = time.Now().UTC()

	m.mu.Lock()
	m.snapshot = cloneMetricsSnapshot(next)
	m.mu.Unlock()

	return next, errs
}

// Run 实现 Runnable，周期采集 M1 观测快照直到 ctx 取消，可直接注册进 Runtime 托管运行。
func (m *Metrics) Run(ctx context.Context) error {
	if m == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ticker := time.NewTicker(m.cfg.CollectInterval)
	defer ticker.Stop()

	if _, err := m.CollectOnce(ctx); err != nil && ctx.Err() == nil && m.cfg.Logger != nil {
		m.cfg.Logger.WithContextWarn(ctx, "event metrics initial collection partial failure", zap.Error(err))
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if _, err := m.CollectOnce(ctx); err != nil && ctx.Err() == nil && m.cfg.Logger != nil {
				m.cfg.Logger.WithContextWarn(ctx, "event metrics collection partial failure", zap.Error(err))
			}
		}
	}
}

// Snapshot 返回最近一次采样的防御性拷贝，供管理接口（如 /info）或测试读取。
func (m *Metrics) Snapshot() MetricsSnapshot {
	if m == nil {
		return MetricsSnapshot{}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return cloneMetricsSnapshot(m.snapshot)
}

// Close 注销 OTel ObservableGauge 回调。
func (m *Metrics) Close() error {
	if m == nil || m.reg == nil {
		return nil
	}
	return m.reg.Unregister()
}

func cloneMetricsSnapshot(in MetricsSnapshot) MetricsSnapshot {
	out := in
	if in.Consumers != nil {
		out.Consumers = make(map[string]natsjs.ConsumerStats, len(in.Consumers))
		for k, v := range in.Consumers {
			out.Consumers[k] = v
		}
	}
	return out
}
