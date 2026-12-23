package adapter

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/fireflycore/go-micro/logger"
)

const (
	// defaultRuntimeGracePeriod 限制停止任务和释放资源的总耗时。
	defaultRuntimeGracePeriod = 15 * time.Second
	// defaultRuntimePrecheckTimeout 为每个启动检查单独分配超时时间。
	defaultRuntimePrecheckTimeout = 10 * time.Second
)

// RuntimeState 描述事件后台运行时的托管生命周期状态。
type RuntimeState string

const (
	// StateIdle 运行时已装配，尚未启动。
	StateIdle RuntimeState = "IDLE"
	// StateStarting 正在执行启动预检，后台任务尚未开始。
	StateStarting RuntimeState = "STARTING"
	// StateRunning 预检已通过，运行时已启动后台任务。
	StateRunning RuntimeState = "RUNNING"
	// StateStopping 已请求停止，正在等待任务退出及资源释放。
	StateStopping RuntimeState = "STOPPING"
	// StateStopped 已正常退出，当前运行时不可再次启动。
	StateStopped RuntimeState = "STOPPED"
	// StateFailed 启动、运行或清理过程中出现错误。
	StateFailed RuntimeState = "FAILED"
)

// Runnable 抽象可受 Runtime 托管的后台事件 Worker。
// *relay.Worker、*consumer.Runner、*quarantine.Worker 与 *adapter.Metrics 均直接实现本接口。
type Runnable interface {
	// Run 运行到上下文取消或任务失败，返回值由运行时汇总。
	Run(ctx context.Context) error
}

var (
	_ Runnable = (*relay.Worker)(nil)
	_ Runnable = (*consumer.Runner)(nil)
	_ Runnable = (*quarantine.Worker)(nil)
)

// PrecheckFunc 表示启动后台 Worker 前必须通过的检查（如按需迁移订阅并核验绑定）。
type PrecheckFunc func(ctx context.Context) error

// CleanupFunc 表示所有后台 Worker 退出完成后的资源收尾函数（如注销指标）。
type CleanupFunc func(ctx context.Context) error

// RuntimeConfig 配置事件生命周期托管器。
type RuntimeConfig struct {
	// GracePeriod 是停止流程等待任务退出与清理资源的总时限。
	GracePeriod time.Duration
	// PrecheckTimeout 是每个启动预检项的独立超时。
	PrecheckTimeout time.Duration
	// Logger 由服务注入，记录预检失败及任务异常退出。
	Logger *logger.ServerLogger
}

// DefaultRuntimeConfig 返回默认托管器配置。
func DefaultRuntimeConfig() RuntimeConfig {
	return RuntimeConfig{
		GracePeriod:     defaultRuntimeGracePeriod,
		PrecheckTimeout: defaultRuntimePrecheckTimeout,
	}
}

func (c RuntimeConfig) withDefaults() RuntimeConfig {
	if c.GracePeriod == 0 {
		c.GracePeriod = defaultRuntimeGracePeriod
	}
	if c.PrecheckTimeout == 0 {
		c.PrecheckTimeout = defaultRuntimePrecheckTimeout
	}
	return c
}

// Validate 校验 RuntimeConfig。
func (c RuntimeConfig) Validate() error {
	if c.GracePeriod <= 0 {
		return fmt.Errorf("%w: grace_period must be > 0", ErrInvalidConfig)
	}
	if c.PrecheckTimeout <= 0 {
		return fmt.Errorf("%w: precheck_timeout must be > 0", ErrInvalidConfig)
	}
	return nil
}

// namedPrecheck 将启动检查与失败时使用的诊断名称关联。
type namedPrecheck struct {
	// name 是注册时用于去重和报告错误的名称。
	name string
	// fn 在启动前检查依赖是否可用。
	fn PrecheckFunc
}

// namedWorker 按名称登记任务，供运行时跟踪各自的状态。
type namedWorker struct {
	// name 是注册时用于去重和报告错误的名称。
	name string
	// worker 在运行时启动后执行，收到取消信号时退出。
	worker Runnable
}

// namedCleanup 保存退出时按注册逆序执行的清理项。
type namedCleanup struct {
	// name 是注册时用于去重和报告错误的名称。
	name string
	// fn 在停止时释放已装配的资源。
	fn CleanupFunc
}

// RuntimeOption 向 Runtime 注册启动门控、后台 Worker 或退出清理项。
type RuntimeOption func(*Runtime) error

// WithPrecheck 注册启动前门控检查（按注册顺序串行执行，任一失败拒绝拉起任何 Worker）。
func WithPrecheck(name string, fn PrecheckFunc) RuntimeOption {
	return func(r *Runtime) error {
		trimmed := strings.TrimSpace(name)
		if trimmed == "" || fn == nil {
			return fmt.Errorf("%w: precheck requires non-empty name and func", ErrInvalidWorker)
		}
		if _, dup := r.precheckNames[trimmed]; dup {
			return fmt.Errorf("%w: precheck %q", ErrDuplicateName, trimmed)
		}
		r.precheckNames[trimmed] = struct{}{}
		r.prechecks = append(r.prechecks, namedPrecheck{
			name: trimmed,
			fn:   fn,
		})
		return nil
	}
}

// WithWorker 注册后台事件 Worker（例如 relay.Worker、consumer.Runner、quarantine.Worker、adapter.Metrics）。
func WithWorker(name string, worker Runnable) RuntimeOption {
	return func(r *Runtime) error {
		trimmed := strings.TrimSpace(name)
		if trimmed == "" || worker == nil {
			return fmt.Errorf("%w: worker requires non-empty name and instance", ErrInvalidWorker)
		}
		if _, dup := r.workerNames[trimmed]; dup {
			return fmt.Errorf("%w: worker %q", ErrDuplicateName, trimmed)
		}
		r.workerNames[trimmed] = struct{}{}
		r.workers = append(r.workers, namedWorker{
			name:   trimmed,
			worker: worker,
		})
		r.workerStates[trimmed] = WorkerStatus{
			Name:  trimmed,
			State: StateIdle,
		}
		return nil
	}
}

// WithCleanup 注册退出清理函数；在全部 Worker 完成退出后按 LIFO 逆序执行。
func WithCleanup(name string, fn CleanupFunc) RuntimeOption {
	return func(r *Runtime) error {
		trimmed := strings.TrimSpace(name)
		if trimmed == "" || fn == nil {
			return fmt.Errorf("%w: cleanup requires non-empty name and func", ErrInvalidWorker)
		}
		if _, dup := r.cleanupNames[trimmed]; dup {
			return fmt.Errorf("%w: cleanup %q", ErrDuplicateName, trimmed)
		}
		r.cleanupNames[trimmed] = struct{}{}
		r.cleanups = append(r.cleanups, namedCleanup{
			name: trimmed,
			fn:   fn,
		})
		return nil
	}
}

// WorkerStatus 表示单个托管 Worker 的实时运行状态快照。
type WorkerStatus struct {
	// Name 是任务注册时指定的名称。
	Name string `json:"name"`
	// State 表示该任务当前的运行状态。
	State RuntimeState `json:"state"`
	// LastError 记录导致任务异常退出的错误。
	LastError string `json:"last_error,omitempty"`
}

// RuntimeStatus 表示事件托管运行时的状态快照，可直接暴露至 go-layout /ready 或 /info 端点。
type RuntimeStatus struct {
	// State 表示运行时整体状态。
	State RuntimeState `json:"state"`
	// StartedAt 是通过预检后开始执行任务的时间，未启动时为空。
	StartedAt *time.Time `json:"started_at,omitempty"`
	// Workers 按注册顺序列出各任务的状态。
	Workers []WorkerStatus `json:"workers"`
}
