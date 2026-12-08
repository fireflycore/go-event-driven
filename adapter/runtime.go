package adapter

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
)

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
