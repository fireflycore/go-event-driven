package adapter

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/migrations"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/fireflycore/go-micro/logger"
	"go.uber.org/zap"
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

// MigrationsPrecheck 构造启动前只读迁移核验门控（不执行 AutoMigrate）。
func MigrationsPrecheck(db *sql.DB) PrecheckFunc {
	return func(ctx context.Context) error {
		return migrations.VerifyApplied(ctx, db)
	}
}

// PublisherBindingPrecheck 构造启动前 NATS Stream 只读绑定核验门控。
func PublisherBindingPrecheck(pub *natsjs.Publisher) PrecheckFunc {
	return func(ctx context.Context) error {
		if pub == nil {
			return fmt.Errorf("%w: nil natsjs publisher", ErrInvalidWorker)
		}
		_, err := pub.VerifyBinding(ctx)
		return err
	}
}

// ConsumerBindingPrecheck 构造启动前 NATS Pull Consumer 只读绑定核验门控。
func ConsumerBindingPrecheck(cons *natsjs.PullConsumer) PrecheckFunc {
	return func(ctx context.Context) error {
		if cons == nil {
			return fmt.Errorf("%w: nil natsjs pull consumer", ErrInvalidWorker)
		}
		_, err := cons.VerifyBinding(ctx)
		return err
	}
}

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

// Runtime 统一托管事件相关后台 Worker，适配 go-layout / sidecar-agent 的 Serve 与 Shutdown 生命周期。
// 遵循“先门控预检 -> 启动后台协程 -> 退出先停领取并等在途提交/ACK 完成 -> 再按逆序关闭连接”的顺序不变量。
type Runtime struct {
	cfg RuntimeConfig

	prechecks     []namedPrecheck
	precheckNames map[string]struct{}
	workers       []namedWorker
	workerNames   map[string]struct{}
	cleanups      []namedCleanup
	cleanupNames  map[string]struct{}

	mu           sync.RWMutex
	state        RuntimeState
	startedAt    *time.Time
	workerStates map[string]WorkerStatus

	runCancel     context.CancelFunc
	startCancel   context.CancelFunc
	startDone     chan struct{}
	stopped       chan struct{}
	stopRequested bool
	fatalErr      error
	wg            sync.WaitGroup
	stopOnce      sync.Once
	stopErr       error
}

// NewRuntime 创建事件后台生命周期托管器（构造不访问数据库或 Broker）。
func NewRuntime(cfg RuntimeConfig, opts ...RuntimeOption) (*Runtime, error) {
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	r := &Runtime{
		cfg:           cfg,
		precheckNames: make(map[string]struct{}),
		workerNames:   make(map[string]struct{}),
		cleanupNames:  make(map[string]struct{}),
		state:         StateIdle,
		stopped:       make(chan struct{}),
		workerStates:  make(map[string]WorkerStatus),
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(r); err != nil {
			return nil, err
		}
	}
	return r, nil
}

// Start 执行启动前门控预检并拉起全部后台 Worker（非阻塞），适用于 sidecar-agent Serve 钩子。
// 任一门控失败时绝不拉起任何后台协程。
func (r *Runtime) Start(parentCtx context.Context) error {
	if r == nil {
		return ErrInvalidConfig
	}
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	r.mu.Lock()
	if r.state != StateIdle || r.stopRequested {
		r.mu.Unlock()
		return ErrAlreadyStarted
	}
	startCtx, cancelStart := context.WithCancel(parentCtx)
	r.startCancel = cancelStart
	r.startDone = make(chan struct{})
	startDone := r.startDone
	r.state = StateStarting
	r.mu.Unlock()
	defer close(startDone)
	defer cancelStart()

	for _, pc := range r.prechecks {
		pcCtx, cancel := context.WithTimeout(startCtx, r.cfg.PrecheckTimeout)
		err := pc.fn(pcCtx)
		cancel()
		if err != nil {
			r.mu.Lock()
			if !r.stopRequested {
				r.state = StateFailed
			}
			r.mu.Unlock()
			if r.cfg.Logger != nil {
				r.cfg.Logger.WithContextError(parentCtx, "event runtime precheck failed", zap.String("precheck", pc.name), zap.Error(err))
			}
			return fmt.Errorf("%w: %s: %w", ErrPrecheckFailed, pc.name, err)
		}
	}

	r.mu.Lock()
	// Stop can cancel startup while a precheck is in flight. Never revive a stopped runtime.
	if r.stopRequested || startCtx.Err() != nil {
		if !r.stopRequested {
			r.state = StateFailed
		}
		r.mu.Unlock()
		return context.Canceled
	}
	runCtx, runCancel := context.WithCancel(context.WithoutCancel(parentCtx))
	r.runCancel = runCancel
	now := time.Now().UTC()
	r.startedAt = &now
	r.state = StateRunning
	// Reserve all workers before publishing RUNNING; Stop waits for startup to finish before Wait.
	r.wg.Add(len(r.workers))
	for _, w := range r.workers {
		r.workerStates[w.name] = WorkerStatus{
			Name:  w.name,
			State: StateRunning,
		}
	}
	r.mu.Unlock()

	for _, item := range r.workers {
		w := item
		go func() {
			defer r.wg.Done()
			err := r.runWorkerSafely(runCtx, w)
			if err == nil && runCtx.Err() == nil {
				err = fmt.Errorf("worker %q exited before shutdown", w.name)
			}
			r.mu.Lock()
			st := WorkerStatus{
				Name:  w.name,
				State: StateStopped,
			}
			fatal := err != nil && !r.stopRequested && parentCtx.Err() == nil && runCtx.Err() == nil
			if fatal {
				st.State = StateFailed
				st.LastError = err.Error()
				r.fatalErr = errors.Join(r.fatalErr, fmt.Errorf("worker %q: %w", w.name, err))
				r.state = StateFailed
			}
			r.workerStates[w.name] = st
			r.mu.Unlock()
			if fatal {
				runCancel()
				if r.cfg.Logger != nil {
					r.cfg.Logger.WithContextError(context.WithoutCancel(runCtx), "managed event worker exited", zap.String("worker", w.name), zap.Error(err))
				}
			}
		}()
	}
	// Start and Run share the same supervisor; the nonblocking Start API cannot hide fatal exits.
	go func() {
		select {
		case <-parentCtx.Done():
			runCancel()
		case <-runCtx.Done():
		}
		_ = r.Stop(context.Background())
	}()
	return nil
}

// Run starts the runtime and waits for supervised shutdown, including fatal worker exits.
func (r *Runtime) Run(ctx context.Context) error {
	if err := r.Start(ctx); err != nil {
		return err
	}
	<-r.stopped
	r.mu.RLock()
	defer r.mu.RUnlock()
	return errors.Join(r.fatalErr, r.stopErr)
}

// Stop cancels startup and acquisition, waits within one shutdown budget, then cleans up in reverse order.
func (r *Runtime) Stop(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.stopOnce.Do(func() {
		if ctx == nil {
			ctx = context.Background()
		}
		stopCtx, cancel := context.WithTimeout(ctx, r.cfg.GracePeriod)
		defer cancel()
		r.mu.Lock()
		r.stopRequested = true
		cancelStart := r.startCancel
		startDone := r.startDone
		cancelRun := r.runCancel
		if r.state != StateFailed {
			r.state = StateStopping
		}
		r.mu.Unlock()
		if cancelStart != nil {
			cancelStart()
		}
		if cancelRun != nil {
			cancelRun()
		}
		var errs error
		if startDone != nil {
			select {
			case <-startDone:
			case <-stopCtx.Done():
				errs = errors.Join(errs, fmt.Errorf("%w: startup did not exit", ErrShutdownTimeout))
			}
		}
		done := make(chan struct{})
		go func() {
			r.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-stopCtx.Done():
			errs = errors.Join(errs, fmt.Errorf("%w: workers did not exit", ErrShutdownTimeout))
		}
		for i := len(r.cleanups) - 1; i >= 0; i-- {
			cl := r.cleanups[i]
			if err := cl.fn(stopCtx); err != nil {
				errs = errors.Join(errs, fmt.Errorf("cleanup %q: %w", cl.name, err))
			}
		}
		r.mu.Lock()
		r.stopErr = errs
		if r.fatalErr != nil || r.state == StateFailed || errs != nil {
			r.state = StateFailed
		} else {
			r.state = StateStopped
		}
		r.mu.Unlock()
		close(r.stopped)
	})
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.stopErr
}

// Status 返回当前托管运行时及所有注册 Worker 的状态快照。
func (r *Runtime) Status() RuntimeStatus {
	if r == nil {
		return RuntimeStatus{
			State: StateStopped,
		}
	}
	r.mu.RLock()
	defer r.mu.RUnlock()

	workers := make([]WorkerStatus, 0, len(r.workers))
	for _, w := range r.workers {
		if st, ok := r.workerStates[w.name]; ok {
			workers = append(workers, st)
		}
	}
	var startedCopy *time.Time
	if r.startedAt != nil {
		t := *r.startedAt
		startedCopy = &t
	}
	return RuntimeStatus{
		State:     r.state,
		StartedAt: startedCopy,
		Workers:   workers,
	}
}

func (r *Runtime) runWorkerSafely(ctx context.Context, w namedWorker) (retErr error) {
	defer func() {
		if rec := recover(); rec != nil {
			retErr = fmt.Errorf("worker panicked: %v", rec)
		}
	}()
	return w.worker.Run(ctx)
}
