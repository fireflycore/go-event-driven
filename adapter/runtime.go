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
// 启动前先完成预检，停止时等待在途任务提交和确认，再逆序释放资源。
type Runtime struct {
	// cfg 保存已校验的预检超时、停止时限和日志配置。
	cfg RuntimeConfig

	// prechecks 按注册顺序在启动后台任务前执行。
	prechecks []namedPrecheck
	// precheckNames 在装配时检查预检名称是否重复。
	precheckNames map[string]struct{}
	// workers 保存运行时负责启动和停止的后台任务。
	workers []namedWorker
	// workerNames 在装配时检查后台任务名称是否重复。
	workerNames map[string]struct{}
	// cleanups 在停止时按注册的逆序释放资源。
	cleanups []namedCleanup
	// cleanupNames 在装配时检查清理项名称是否重复。
	cleanupNames map[string]struct{}

	// mu 保护运行状态、取消函数与停止结果。
	mu sync.RWMutex
	// state 表示运行时当前的生命周期阶段。
	state RuntimeState
	// startedAt 在全部预检通过后记录启动时间。
	startedAt *time.Time
	// workerStates 按名称保存每个任务最近一次状态。
	workerStates map[string]WorkerStatus

	// runCancel 通知所有正在运行的任务停止。
	runCancel context.CancelFunc
	// startCancel 允许停止流程中断尚未完成的预检。
	startCancel context.CancelFunc
	// startDone 在启动流程结束时关闭，避免停止流程与任务注册并发。
	startDone chan struct{}
	// stopped 在资源清理结束后关闭，唤醒等待退出的调用方。
	stopped chan struct{}
	// stopRequested 阻止预检结束后重新启动已请求停止的运行时。
	stopRequested bool
	// fatalErr 汇总导致运行时停止的后台任务错误。
	fatalErr error
	// wg 等待已启动的后台任务退出。
	wg sync.WaitGroup
	// stopOnce 保证并发停止请求只执行一次清理。
	stopOnce sync.Once
	// stopErr 记录退出超时及各清理项的错误。
	stopErr error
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
	// 预检期间可能已收到停止请求，启动任务前需在同一把锁下确认。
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
	// 释放锁前登记全部任务，避免停止流程提前结束等待。
	r.wg.Add(len(r.workers))
	for _, w := range r.workers {
		r.workerStates[w.name] = WorkerStatus{
			Name:  w.name,
			State: StateRunning,
		}
	}
	r.mu.Unlock()

	for _, w := range r.workers {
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
	// 即使只调用 Start，任务异常退出时也要停止其他任务并清理资源。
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

// Run 启动后台任务并等待全部清理完成，返回任务和清理错误。
func (r *Runtime) Run(ctx context.Context) error {
	if err := r.Start(ctx); err != nil {
		// 重复调用 Run 不能停止已经由其他调用方启动的任务。
		if errors.Is(err, ErrAlreadyStarted) {
			return err
		}
		return errors.Join(err, r.Stop(context.Background()))
	}
	<-r.stopped
	r.mu.RLock()
	defer r.mu.RUnlock()
	return errors.Join(r.fatalErr, r.stopErr)
}

// Stop 取消启动和消息领取，在同一时限内等待任务退出并逆序清理资源。
func (r *Runtime) Stop(ctx context.Context) error {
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

// Ready 仅读取就绪标记，避免在每次业务请求中复制全部任务状态。
func (r *Runtime) Ready() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.state == StateRunning
}

// Status 返回当前托管运行时及所有注册 Worker 的状态快照。
func (r *Runtime) Status() RuntimeStatus {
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
