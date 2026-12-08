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
	defaultRuntimeGracePeriod     = 15 * time.Second
	defaultRuntimePrecheckTimeout = 10 * time.Second
)

// RuntimeState 描述事件后台运行时的托管生命周期状态。
type RuntimeState string

const (
	StateIdle     RuntimeState = "IDLE"
	StateStarting RuntimeState = "STARTING"
	StateRunning  RuntimeState = "RUNNING"
	StateStopping RuntimeState = "STOPPING"
	StateStopped  RuntimeState = "STOPPED"
	StateFailed   RuntimeState = "FAILED"
)

// Runnable 抽象可受 Runtime 托管的后台事件 Worker。
// *relay.Worker、*consumer.Runner、*quarantine.Worker 与 *adapter.Metrics 均直接实现本接口。
type Runnable interface {
	Run(ctx context.Context) error
}

var (
	_ Runnable = (*relay.Worker)(nil)
	_ Runnable = (*consumer.Runner)(nil)
	_ Runnable = (*quarantine.Worker)(nil)
)

// PrecheckFunc 表示启动后台 Worker 前必须通过的只读门控检查（如迁移核验、Broker 绑定核验）。
type PrecheckFunc func(ctx context.Context) error

// CleanupFunc 表示所有后台 Worker 退出完成后的资源收尾函数（如关闭 NATS 连接、注销指标）。
type CleanupFunc func(ctx context.Context) error

// RuntimeConfig 配置事件生命周期托管器。
type RuntimeConfig struct {
	GracePeriod     time.Duration
	PrecheckTimeout time.Duration
	Logger          *logger.ServerLogger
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

type namedPrecheck struct {
	name string
	fn   PrecheckFunc
}

type namedWorker struct {
	name   string
	worker Runnable
}

type namedCleanup struct {
	name string
	fn   CleanupFunc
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
	Name      string       `json:"name"`
	State     RuntimeState `json:"state"`
	LastError string       `json:"last_error,omitempty"`
}

// RuntimeStatus 表示事件托管运行时的状态快照，可直接暴露至 go-layout /ready 或 /info 端点。
type RuntimeStatus struct {
	State     RuntimeState   `json:"state"`
	StartedAt *time.Time     `json:"started_at,omitempty"`
	Workers   []WorkerStatus `json:"workers"`
}
