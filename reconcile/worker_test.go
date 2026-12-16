package reconcile_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fireflycore/go-event-driven/adapter"
	"github.com/fireflycore/go-event-driven/reconcile"
)

func TestWorkerRetriesFromBusinessProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		failure := errors.New("role B locked")
		roles := []string{"A", "B", "C"}
		var starts []time.Duration
		var visits []string
		var failures []error
		next := 0
		worker := reconcile.Worker{
			Interval: time.Second,
			RunOnce: func(ctx context.Context) error {
				starts = append(starts, time.Since(start))
				for next < len(roles) {
					visits = append(visits, roles[next])
					if roles[next] == "B" && len(starts) == 1 {
						time.Sleep(2500 * time.Millisecond)
						return failure
					}
					next++
				}
				return nil
			},
			OnError: func(err error) { failures = append(failures, err) },
		}
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		if err := worker.Run(ctx); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(starts, []time.Duration{0, 3500 * time.Millisecond}) {
			t.Fatalf("expected a full interval after completion, got %v", starts)
		}
		if !slices.Equal(visits, []string{"A", "B", "B", "C"}) {
			t.Fatalf("unexpected attempts %v", visits)
		}
		if len(failures) != 1 || failures[0] != failure {
			t.Fatalf("unexpected failures %v", failures)
		}
	})
}

func TestWorkerStopsWithRuntime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var runs int
		var stopped error
		worker := reconcile.Worker{
			Interval: time.Hour,
			RunOnce: func(ctx context.Context) error {
				runs++
				<-ctx.Done()
				stopped = ctx.Err()
				return stopped
			},
			OnError: func(err error) { t.Errorf("reported shutdown as a failure: %v", err) },
		}
		runtime, err := adapter.NewRuntime(adapter.DefaultRuntimeConfig(), adapter.WithWorker("reconcile", worker))
		if err != nil {
			t.Fatal(err)
		}
		if err := runtime.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := runtime.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(stopped, context.Canceled) || runs != 1 {
			t.Fatalf("expected one canceled run, got runs=%d err=%v", runs, stopped)
		}
	})
}

func TestWorkerRequiresCompleteConfiguration(t *testing.T) {
	valid := reconcile.Worker{
		Interval: time.Second,
		RunOnce: func(context.Context) error {
			t.Fatal("unexpected run")
			return nil
		},
		OnError: func(error) {},
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := valid.Run(ctx); err != nil {
		t.Fatal(err)
	}
	for _, omit := range []func(*reconcile.Worker){
		func(w *reconcile.Worker) { w.Interval = 0 },
		func(w *reconcile.Worker) { w.RunOnce = nil },
		func(w *reconcile.Worker) { w.OnError = nil },
	} {
		worker := valid
		omit(&worker)
		if err := worker.Run(ctx); err == nil {
			t.Fatal("accepted incomplete configuration")
		}
	}
}
