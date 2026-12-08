package quarantine_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/quarantine"
)

type memRecoveryStore struct {
	mu           sync.Mutex
	records      map[string]*quarantine.Record
	order        []string
	now          func() time.Time
	forceRenewNo bool
}

func newMemRecoveryStore(now func() time.Time) *memRecoveryStore {
	return &memRecoveryStore{
		records: make(map[string]*quarantine.Record),
		now:     now,
	}
}

func (s *memRecoveryStore) add(rec quarantine.Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := rec
	s.records[rec.ID] = &copied
	s.order = append(s.order, rec.ID)
}

func (s *memRecoveryStore) ClaimRetryingBatch(_ context.Context, limit int, lease time.Duration) ([]quarantine.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now().UTC()
	var out []quarantine.Record
	for _, id := range s.order {
		if len(out) >= limit {
			break
		}
		rec := s.records[id]
		if rec == nil || rec.Status != quarantine.StatusRetrying {
			continue
		}
		if rec.LockedUntil != nil && rec.LockedUntil.After(now) {
			continue
		}
		rec.ClaimToken++
		lockUntil := now.Add(lease)
		rec.LockedUntil = &lockUntil
		out = append(out, *rec)
	}
	return out, nil
}

func (s *memRecoveryStore) RenewRetryingLease(_ context.Context, id string, claimToken int64, lease time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.forceRenewNo {
		return false, nil
	}
	rec := s.records[id]
	if rec == nil || rec.Status != quarantine.StatusRetrying || rec.ClaimToken != claimToken {
		return false, nil
	}
	lockUntil := s.now().UTC().Add(lease)
	rec.LockedUntil = &lockUntil
	return true, nil
}

func (s *memRecoveryStore) MarkRedriveSucceeded(_ context.Context, id string, claimToken int64, _ *string, resolvedAt time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.records[id]
	if rec == nil || rec.Status != quarantine.StatusRetrying || rec.ClaimToken != claimToken {
		return false, nil
	}
	rec.Status = quarantine.StatusResolved
	rec.LockedUntil = nil
	t := resolvedAt
	rec.ResolvedAt = &t
	return true, nil
}

func (s *memRecoveryStore) MarkRedriveFailed(_ context.Context, id string, claimToken int64, _ *string, lastErr string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := s.records[id]
	if rec == nil || rec.Status != quarantine.StatusRetrying || rec.ClaimToken != claimToken {
		return false, nil
	}
	rec.Status = quarantine.StatusQuarantined
	rec.FailureCount++
	rec.LockedUntil = nil
	rec.LastError = lastErr
	return true, nil
}

func TestWorkerConfigValidationAndSelectiveRecovery(t *testing.T) {
	now := time.Date(2026, 12, 8, 7, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		return now
	}
	store := newMemRecoveryStore(nowFn)
	noop := func(context.Context, quarantine.Record) error { return nil }

	if _, err := quarantine.NewWorker(nil, noop, quarantine.DefaultWorkerConfig()); !errors.Is(err, quarantine.ErrNilStore) {
		t.Fatalf("expected ErrNilStore, got %v", err)
	}
	if _, err := quarantine.NewWorker(store, nil, quarantine.DefaultWorkerConfig()); !errors.Is(err, quarantine.ErrNilReplayer) {
		t.Fatalf("expected ErrNilReplayer, got %v", err)
	}
	badCfg := quarantine.DefaultWorkerConfig()
	badCfg.ReplayTimeout = badCfg.LeaseDuration
	if _, err := quarantine.NewWorker(store, noop, badCfg); !errors.Is(err, quarantine.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig when ReplayTimeout >= LeaseDuration, got %v", err)
	}

	// 同表存在 RETRY_PENDING、QUARANTINED 与两条 RETRYING（一条成功、一条失败）。
	store.add(quarantine.Record{
		ID:            "q-retry-pending",
		ConsumerScope: "scope.a",
		Status:        quarantine.StatusRetryPending,
	})
	store.add(quarantine.Record{
		ID:            "q-unapproved",
		ConsumerScope: "scope.a",
		Status:        quarantine.StatusQuarantined,
	})
	store.add(quarantine.Record{
		ID:            "q-ok",
		ConsumerScope: "scope.a",
		Status:        quarantine.StatusRetrying,
	})
	store.add(quarantine.Record{
		ID:            "q-fail",
		ConsumerScope: "scope.a",
		Status:        quarantine.StatusRetrying,
	})

	var replayed []string
	var resolvedCount, failedCount int
	worker, err := quarantine.NewWorker(
		store,
		func(_ context.Context, rec quarantine.Record) error {
			replayed = append(replayed, rec.ID)
			if rec.ID == "q-fail" {
				return errors.New("still failing")
			}
			return nil
		},
		quarantine.WorkerConfig{
			BatchSize:     10,
			PollInterval:  time.Second,
			LeaseDuration: 30 * time.Second,
			ReplayTimeout: 5 * time.Second,
			GracePeriod:   2 * time.Second,
		},
		quarantine.WithWorkerClock(nowFn),
		quarantine.WithWorkerHooks(quarantine.WorkerHooks{
			OnResolved: func(context.Context, quarantine.Record) {
				resolvedCount++
			},
			OnFailed: func(context.Context, quarantine.Record, error) {
				failedCount++
			},
		}),
	)
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}

	n, err := worker.ProcessOnce(context.Background())
	if err != nil || n != 2 {
		t.Fatalf("expected only 2 RETRYING records claimed, got n=%d err=%v", n, err)
	}
	if len(replayed) != 2 || resolvedCount != 1 || failedCount != 1 {
		t.Fatalf("unexpected replay outcome: replayed=%v resolved=%d failed=%d", replayed, resolvedCount, failedCount)
	}

	// 再次扫描不得重复执行 q-retry-pending、q-unapproved 或退回 QUARANTINED 的 q-fail。
	n2, err := worker.ProcessOnce(context.Background())
	if err != nil || n2 != 0 {
		t.Fatalf("second ProcessOnce must claim 0 records, got n=%d err=%v", n2, err)
	}
	if store.records["q-ok"].Status != quarantine.StatusResolved {
		t.Fatalf("expected q-ok RESOLVED, got %s", store.records["q-ok"].Status)
	}
	if store.records["q-fail"].Status != quarantine.StatusQuarantined {
		t.Fatalf("expected q-fail back to QUARANTINED, got %s", store.records["q-fail"].Status)
	}
}

func TestWorkerSkipsReplayWhenLeaseRenewLosesFence(t *testing.T) {
	baseNow := time.Date(2026, 12, 8, 7, 30, 0, 0, time.UTC)
	store := newMemRecoveryStore(func() time.Time {
		return baseNow
	})
	store.forceRenewNo = true
	store.add(quarantine.Record{
		ID:            "q-fence",
		ConsumerScope: "scope.a",
		Status:        quarantine.StatusRetrying,
	})

	replayed := false
	var fencePhase string
	worker, err := quarantine.NewWorker(
		store,
		func(context.Context, quarantine.Record) error {
			replayed = true
			return nil
		},
		quarantine.WorkerConfig{
			BatchSize:     1,
			PollInterval:  time.Second,
			LeaseDuration: 3 * time.Second,
			ReplayTimeout: 2 * time.Second,
			GracePeriod:   time.Second,
		},
		quarantine.WithWorkerClock(func() time.Time {
			// 让剩余租约 (1s) <= ReplayTimeout (2s) 触发续租检查。
			return baseNow.Add(2 * time.Second)
		}),
		quarantine.WithWorkerHooks(quarantine.WorkerHooks{
			OnFenceLost: func(_ context.Context, _ quarantine.Record, phase string) {
				fencePhase = phase
			},
		}),
	)
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}
	if _, err := worker.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("ProcessOnce failed: %v", err)
	}
	if replayed {
		t.Fatal("must not replay after RenewRetryingLease lost ownership")
	}
	if fencePhase != "renew_lease" {
		t.Fatalf("expected fence phase renew_lease, got %q", fencePhase)
	}
}
