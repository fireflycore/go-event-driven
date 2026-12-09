package saga

import (
	"context"
	"fmt"
	"time"
)

const (
	defaultRecoveryPollInterval = 500 * time.Millisecond
	defaultRecoveryStepTimeout  = 15 * time.Second
)

// RecoveryWorkerConfig 配置后台 Saga 恢复扫描器参数。
type RecoveryWorkerConfig struct {
	PollInterval time.Duration
	// StepTimeout 分别限制抢占、准备/本地推进及结果保存的数据库操作，
	// 不限制整轮扫描或 RPC 调用；RPC 使用步骤 Timeout 并响应服务级 Context 取消。
	StepTimeout time.Duration
}

// DefaultRecoveryWorkerConfig 返回默认的后台 Saga 恢复扫描器配置。
func DefaultRecoveryWorkerConfig() RecoveryWorkerConfig {
	return RecoveryWorkerConfig{
		PollInterval: defaultRecoveryPollInterval,
		StepTimeout:  defaultRecoveryStepTimeout,
	}
}

func (c RecoveryWorkerConfig) withDefaults() RecoveryWorkerConfig {
	if c.PollInterval == 0 {
		c.PollInterval = defaultRecoveryPollInterval
	}
	if c.StepTimeout == 0 {
		c.StepTimeout = defaultRecoveryStepTimeout
	}
	return c
}

// Validate 校验恢复扫描器配置。
func (c RecoveryWorkerConfig) Validate() error {
	if c.PollInterval <= 0 {
		return fmt.Errorf("%w: recovery poll_interval must be > 0", ErrInvalidConfig)
	}
	if c.StepTimeout <= 0 {
		return fmt.Errorf("%w: recovery step_timeout must be > 0", ErrInvalidConfig)
	}
	return nil
}

// RecoveryHooks 提供后台恢复扫描器的可观测日志/指标回调。
type RecoveryHooks struct {
	OnError func(ctx context.Context, err error)
}

// RecoveryWorkerOption 配置 RecoveryWorker 可选参数。
type RecoveryWorkerOption func(*RecoveryWorker)

// WithRecoveryHooks 注入恢复扫描器的观测回调。
func WithRecoveryHooks(hooks RecoveryHooks) RecoveryWorkerOption {
	return func(w *RecoveryWorker) {
		w.hooks = hooks
	}
}

// RecoveryWorker 在服务级 Context 下持续扫描到期/租约过期的未终结 Saga 实例并推进本地步骤、
// 超时查证、补偿重发及多实例崩溃接管，完全与前台请求生命周期解耦。
type RecoveryWorker struct {
	orchestrator *Orchestrator
	cfg          RecoveryWorkerConfig
	hooks        RecoveryHooks
}

// NewRecoveryWorker 创建后台 Saga 恢复 Worker。
func NewRecoveryWorker(orchestrator *Orchestrator, cfg RecoveryWorkerConfig, opts ...RecoveryWorkerOption) (*RecoveryWorker, error) {
	if orchestrator == nil {
		return nil, fmt.Errorf("%w: nil orchestrator", ErrInvalidConfig)
	}
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	w := &RecoveryWorker{
		orchestrator: orchestrator,
		cfg:          cfg,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(w)
		}
	}
	return w, nil
}

// ProcessOnce 执行单轮到期 Saga 抢占与推进。
func (w *RecoveryWorker) ProcessOnce(ctx context.Context) (int, error) {
	if w == nil || w.orchestrator == nil {
		return 0, ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return w.orchestrator.processDueOnce(ctx, w.cfg.StepTimeout)
}

// Run 实现与 adapter.Runnable 兼容的托管主循环，直到服务级 ctx 取消后优雅退出。
func (w *RecoveryWorker) Run(ctx context.Context) error {
	if w == nil || w.orchestrator == nil {
		return ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}

	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	wakeup := w.orchestrator.WakeupChannel()
	w.drainDue(ctx)

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-wakeup:
			w.drainDue(ctx)
		case <-ticker.C:
			w.drainDue(ctx)
		}
	}
}

func (w *RecoveryWorker) drainDue(ctx context.Context) {
	for ctx.Err() == nil {
		n, err := w.ProcessOnce(ctx)
		if err != nil && ctx.Err() == nil && w.hooks.OnError != nil {
			w.hooks.OnError(ctx, err)
		}
		if n == 0 {
			return
		}
	}
}
