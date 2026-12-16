package adapter

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/outbox"
	"go.uber.org/zap"
)

// CollectOnce 执行单次只读采集并原子刷新内存快照；部分后端失败时保留其上次值并聚合错误返回。
func (m *Metrics) CollectOnce(ctx context.Context) (MetricsSnapshot, error) {
	collectCtx, cancel := context.WithTimeout(ctx, m.cfg.CollectTimeout)
	defer cancel()

	next := m.Snapshot()
	var errs error
	if m.cfg.OutboxCounter != nil {
		counts, err := m.cfg.OutboxCounter.CountByStatus(collectCtx, outbox.StatusPending, outbox.StatusSending, outbox.StatusDead)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("outbox metrics: %w", err))
		} else {
			next.OutboxPending = counts[outbox.StatusPending]
			next.OutboxSending = counts[outbox.StatusSending]
			next.OutboxDead = counts[outbox.StatusDead]
		}
	}

	if m.cfg.InboxCounter != nil {
		counts, err := m.cfg.InboxCounter.CountByStatus(collectCtx, inbox.StatusUnknown, inbox.StatusUncertain)
		if err != nil {
			errs = errors.Join(errs, fmt.Errorf("inbox metrics: %w", err))
		} else {
			next.InboxUnknown = counts[inbox.StatusUnknown] + counts[inbox.StatusUncertain]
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

// Run 实现 Runnable，周期采集事件总线观测快照直到 ctx 取消，可直接注册进 Runtime 托管运行。
func (m *Metrics) Run(ctx context.Context) error {
	ticker := time.NewTicker(m.cfg.CollectInterval)
	defer ticker.Stop()

	for {
		if _, err := m.CollectOnce(ctx); err != nil && ctx.Err() == nil {
			m.cfg.Logger.WithContextWarn(ctx, "event metrics collection partial failure", zap.Error(err))
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// Snapshot 返回最近一次采样的防御性拷贝，供管理接口（如 /info）或测试读取。
func (m *Metrics) Snapshot() MetricsSnapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return cloneMetricsSnapshot(m.snapshot)
}

// Close 注销 OTel ObservableGauge 回调。
func (m *Metrics) Close() error {
	return m.reg.Unregister()
}

func cloneMetricsSnapshot(in MetricsSnapshot) MetricsSnapshot {
	in.Consumers = maps.Clone(in.Consumers)
	return in
}
