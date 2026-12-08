package adapter

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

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
