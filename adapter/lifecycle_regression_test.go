package adapter

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestApplicationRunPrecheckFailure(t *testing.T) {
	failure := errors.New("binding unavailable")
	cleaned := false
	rt, err := NewRuntime(DefaultRuntimeConfig(),
		WithPrecheck("binding", func(context.Context) error { return failure }),
		WithCleanup("connection", func(context.Context) error {
			cleaned = true
			return nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	app := &Application{runtime: rt, metrics: &Metrics{}}
	err = app.Run(t.Context())
	if !errors.Is(err, ErrPrecheckFailed) || !errors.Is(err, failure) || app.Ready() || !cleaned {
		t.Fatalf("err=%v status=%+v cleaned=%v", err, app.Status(), cleaned)
	}
}

// 应用入口需要向托管服务报告后台异常，并在正常停机时等待资源回收。
func TestApplicationRunLifecycle(t *testing.T) {
	t.Run("worker failed", func(t *testing.T) {
		testApplicationRun(t, errors.New("receiver failed"))
	})
	t.Run("graceful stop", func(t *testing.T) {
		testApplicationRun(t, nil)
	})
}

func testApplicationRun(t *testing.T, workerErr error) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		prechecked := make(chan struct{})
		failed := make(chan struct{})
		cleanups := 0
		rt, err := NewRuntime(DefaultRuntimeConfig(),
			WithPrecheck("binding", func(context.Context) error {
				<-prechecked
				return nil
			}),
			WithWorker("receiver", funcWorker{fn: func(ctx context.Context) error {
				select {
				case <-failed:
					return workerErr
				case <-ctx.Done():
					return nil
				}
			}}),
			WithCleanup("connection", func(context.Context) error {
				cleanups++
				return nil
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		app := &Application{runtime: rt, metrics: &Metrics{}}
		done := make(chan error, 1)
		go func() { done <- app.Run(t.Context()) }()
		synctest.Wait()
		if !app.Status().Enabled || app.Ready() {
			t.Fatal("event runtime must be enabled but not ready during precheck")
		}
		close(prechecked)
		synctest.Wait()
		if !app.Ready() {
			t.Fatal("event runtime not ready after successful precheck")
		}

		if workerErr != nil {
			close(failed)
		} else if err := app.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, workerErr) || app.Ready() || cleanups != 1 {
			t.Fatalf("err=%v status=%+v cleanups=%d", err, app.Status(), cleanups)
		}
	})
}

func TestStopDuringStartupCannotReviveWorkers(t *testing.T) {
	entered := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	var workers atomic.Int32
	var cleaned atomic.Bool
	rt, err := NewRuntime(DefaultRuntimeConfig(),
		WithPrecheck("blocked", func(ctx context.Context) error {
			close(entered)
			<-ctx.Done()
			close(canceled)
			<-release
			return nil
		}),
		WithWorker("must-not-start", funcWorker{
			fn: func(ctx context.Context) error {
				workers.Add(1)
				<-ctx.Done()
				return nil
			},
		}),
		WithCleanup("connection", func(context.Context) error {
			cleaned.Store(true)
			return nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	startResult := make(chan error, 1)
	go func() { startResult <- rt.Start(context.Background()) }()
	<-entered
	stopResult := make(chan error, 1)
	go func() { stopResult <- rt.Stop(context.Background()) }()
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not cancel startup")
	}
	if cleaned.Load() {
		t.Fatal("resources cleaned while startup was using them")
	}
	close(release)
	if err := <-startResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("startup must remain canceled: %v", err)
	}
	if err := <-stopResult; err != nil {
		t.Fatal(err)
	}
	if workers.Load() != 0 || !cleaned.Load() || rt.Status().State != StateStopped {
		t.Fatalf("runtime revived or failed to clean: %+v workers=%d cleaned=%v", rt.Status(), workers.Load(), cleaned.Load())
	}
	if err := rt.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestStartSupervisesFatalWorkerAndCleansUp(t *testing.T) {
	cleaned := make(chan struct{})
	rt, err := NewRuntime(DefaultRuntimeConfig(),
		WithWorker("fatal", funcWorker{
			fn: func(context.Context) error { return errors.New("fatal failure") },
		}),
		WithCleanup("connection", func(context.Context) error {
			close(cleaned)
			return nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-cleaned:
	case <-time.After(2 * time.Second):
		t.Fatal("Start API did not supervise fatal worker")
	}
	if err := rt.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if rt.Status().State != StateFailed {
		t.Fatalf("fatal worker still reported healthy: %+v", rt.Status())
	}
}

func TestRepeatedRunDoesNotStopActiveRuntime(t *testing.T) {
	rt, err := NewRuntime(DefaultRuntimeConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer rt.Stop(context.Background())
	if err := rt.Run(t.Context()); !errors.Is(err, ErrAlreadyStarted) || !rt.Ready() {
		t.Fatalf("second Run affected the active runtime: err=%v, state=%s", err, rt.Status().State)
	}
}
