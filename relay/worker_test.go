package relay_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/relay"
)

type memQueueRecord struct {
	rec         outbox.ClaimedRecord
	status      outbox.Status
	nextRetryAt time.Time
	sentAt      time.Time
	lastError   string
}

type memRelayQueue struct {
	mu           sync.Mutex
	records      map[string]*memQueueRecord
	order        []string
	now          func() time.Time
	forceRenewNo bool
	forceSentNo  bool
	forceRetryNo bool
}

func newMemRelayQueue(now func() time.Time) *memRelayQueue {
	return &memRelayQueue{
		records: make(map[string]*memQueueRecord),
		now:     now,
	}
}

func (q *memRelayQueue) addPending(id, subject string, body []byte, nextRetryAt time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.records[id] = &memQueueRecord{
		rec: outbox.ClaimedRecord{
			ID:            id,
			Subject:       subject,
			EventType:     "lhdht.user.disabled.v1",
			EnvelopeBytes: append([]byte(nil), body...),
		},
		status:      outbox.StatusPending,
		nextRetryAt: nextRetryAt,
	}
	q.order = append(q.order, id)
}

func (q *memRelayQueue) ClaimBatch(_ context.Context, limit int, lease time.Duration) ([]outbox.ClaimedRecord, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.now().UTC()
	var claimed []outbox.ClaimedRecord
	for _, id := range q.order {
		if len(claimed) >= limit {
			break
		}
		item := q.records[id]
		if item == nil {
			continue
		}
		eligiblePending := item.status == outbox.StatusPending && !item.nextRetryAt.After(now)
		eligibleExpired := item.status == outbox.StatusSending && !item.rec.LockedUntil.After(now)
		if !eligiblePending && !eligibleExpired {
			continue
		}
		item.status = outbox.StatusSending
		item.rec.ClaimToken++
		item.rec.LockedUntil = now.Add(lease)
		claimed = append(claimed, item.rec)
	}
	return claimed, nil
}

func (q *memRelayQueue) RenewLease(_ context.Context, id string, claimToken int64, lease time.Duration) (bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.forceRenewNo {
		return false, nil
	}
	item := q.records[id]
	if item == nil || item.status != outbox.StatusSending || item.rec.ClaimToken != claimToken {
		return false, nil
	}
	item.rec.LockedUntil = q.now().UTC().Add(lease)
	return true, nil
}

func (q *memRelayQueue) MarkSent(_ context.Context, id string, claimToken int64, sentAt time.Time) (bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.forceSentNo {
		return false, nil
	}
	item := q.records[id]
	if item == nil || item.status != outbox.StatusSending || item.rec.ClaimToken != claimToken {
		return false, nil
	}
	item.status = outbox.StatusSent
	item.sentAt = sentAt
	item.rec.LockedUntil = time.Time{}
	item.lastError = ""
	return true, nil
}

func (q *memRelayQueue) MarkRetryOrDead(
	_ context.Context,
	id string,
	claimToken int64,
	nextRetryAt time.Time,
	maxRetries int32,
	lastErr string,
) (outbox.Status, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.forceRetryNo {
		return "", false, nil
	}
	item := q.records[id]
	if item == nil || item.status != outbox.StatusSending || item.rec.ClaimToken != claimToken {
		return "", false, nil
	}
	item.rec.RetryCount++
	item.lastError = lastErr
	item.rec.LockedUntil = time.Time{}
	if item.rec.RetryCount >= maxRetries {
		item.status = outbox.StatusDead
		return outbox.StatusDead, true, nil
	}
	item.status = outbox.StatusPending
	item.nextRetryAt = nextRetryAt
	return outbox.StatusPending, true, nil
}

func (q *memRelayQueue) PurgeSentBefore(_ context.Context, before time.Time, limit int) (int64, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	var deleted int64
	for _, id := range q.order {
		if int(deleted) >= limit {
			break
		}
		item := q.records[id]
		if item == nil {
			continue
		}
		if item.status == outbox.StatusSent && item.sentAt.Before(before) {
			delete(q.records, id)
			deleted++
		}
	}
	return deleted, nil
}

func TestConfigValidationAndBackoff(t *testing.T) {
	q := newMemRelayQueue(time.Now)
	pub := relay.PublisherFunc(func(context.Context, relay.Message) error {
		return nil
	})

	if _, err := relay.NewWorker(nil, pub, relay.DefaultConfig()); !errors.Is(err, relay.ErrNilQueue) {
		t.Fatalf("expected ErrNilQueue, got %v", err)
	}
	if _, err := relay.NewWorker(q, nil, relay.DefaultConfig()); !errors.Is(err, relay.ErrNilPublisher) {
		t.Fatalf("expected ErrNilPublisher, got %v", err)
	}

	badLease := relay.DefaultConfig()
	badLease.PublishTimeout = 30 * time.Second
	badLease.LeaseDuration = 30 * time.Second
	if _, err := relay.NewWorker(q, pub, badLease); !errors.Is(err, relay.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig when PublishTimeout >= LeaseDuration, got %v", err)
	}

	badCleanup := relay.DefaultConfig()
	badCleanup.CleanupInterval = time.Minute
	badCleanup.SentRetention = 0
	if _, err := relay.NewWorker(q, pub, badCleanup); !errors.Is(err, relay.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig when CleanupInterval set without SentRetention, got %v", err)
	}

	backoff := relay.ExponentialBackoff{
		BaseDelay:      100 * time.Millisecond,
		MaxDelay:       1 * time.Second,
		JitterFraction: 0.2,
	}
	for attempt := int32(1); attempt <= 10; attempt++ {
		d := backoff.NextDelay(attempt)
		if d < 50*time.Millisecond || d > time.Second {
			t.Fatalf("attempt %d produced out-of-bounds delay %s", attempt, d)
		}
	}
}

func TestWorkerWakeupDeliveryRetryDeadAndPurge(t *testing.T) {
	currentTime := time.Date(2026, 12, 7, 15, 0, 0, 0, time.UTC)
	var timeMu sync.Mutex
	nowFn := func() time.Time {
		timeMu.Lock()
		defer timeMu.Unlock()
		return currentTime
	}
	advance := func(d time.Duration) {
		timeMu.Lock()
		defer timeMu.Unlock()
		currentTime = currentTime.Add(d)
	}

	q := newMemRelayQueue(nowFn)
	wakeup := outbox.NewWakeupSignal()

	var publishedIDs []string
	var pubMu sync.Mutex
	publishedCh := make(chan string, 4)

	var failOnce atomic.Bool
	failOnce.Store(true)
	alwaysFailID := "id-dead"

	pub := relay.PublisherFunc(func(_ context.Context, msg relay.Message) error {
		if msg.EventID == alwaysFailID {
			return errors.New("stream full DiscardNew")
		}
		if msg.EventID == "id-retry" && failOnce.CompareAndSwap(true, false) {
			return errors.New("transient network error")
		}
		pubMu.Lock()
		publishedIDs = append(publishedIDs, msg.EventID)
		pubMu.Unlock()
		publishedCh <- msg.EventID
		return nil
	})

	var retryCount, deadCount atomic.Int32
	cfg := relay.Config{
		BatchSize:        10,
		PollInterval:     30 * time.Second, // 足够长以确认由 WakeupSignal 驱动而非轮询
		LeaseDuration:    10 * time.Second,
		PublishTimeout:   2 * time.Second,
		MaxRetries:       2,
		SentRetention:    time.Hour,
		CleanupBatchSize: 100,
		GracePeriod:      2 * time.Second,
	}
	worker, err := relay.NewWorker(
		q,
		pub,
		cfg,
		relay.WithWakeup(wakeup.C()),
		relay.WithBackoff(relay.ExponentialBackoff{
			BaseDelay:      time.Second,
			MaxDelay:       time.Second,
			JitterFraction: 0,
		}),
		relay.WithClock(nowFn),
		relay.WithHooks(relay.Hooks{
			OnRetry: func(context.Context, outbox.ClaimedRecord, time.Time, error) {
				retryCount.Add(1)
			},
			OnDead: func(context.Context, outbox.ClaimedRecord, error) {
				deadCount.Add(1)
			},
		}),
	)
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- worker.Run(runCtx)
	}()

	// 写入 1 条正常事件并通过 WakeupSignal 毫秒级唤醒投递。
	q.addPending("id-ok", "evt.it_m1.firefly_it.user.disabled.v1.t1", []byte("ok"), nowFn())
	wakeup.Notify()

	select {
	case gotID := <-publishedCh:
		if gotID != "id-ok" {
			t.Fatalf("expected id-ok, got %s", gotID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for wakeup-driven publish")
	}
	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Worker.Run returned error: %v", err)
	}

	// 验证退避重试（失败 1 次后到期重试成功）和超限转 DEAD。
	q.addPending("id-retry", "evt.it_m1.firefly_it.user.disabled.v1.t1", []byte("retry"), nowFn())
	q.addPending(alwaysFailID, "evt.it_m1.firefly_it.user.disabled.v1.t1", []byte("dead"), nowFn())

	if _, err := worker.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("ProcessOnce #1 failed: %v", err)
	}
	// 尚未到退避时间，不应被重复抢占。
	if n, err := worker.ProcessOnce(context.Background()); err != nil || n != 0 {
		t.Fatalf("expected 0 eligible before backoff expires, got n=%d err=%v", n, err)
	}

	// 推进时钟越过退避期：id-retry 成功 SENT，id-dead 达 MaxRetries=2 转 DEAD。
	advance(2 * time.Second)
	if _, err := worker.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("ProcessOnce #2 failed: %v", err)
	}

	q.mu.Lock()
	retryStatus := q.records["id-retry"].status
	deadStatus := q.records[alwaysFailID].status
	q.mu.Unlock()
	if retryStatus != outbox.StatusSent {
		t.Fatalf("expected id-retry SENT, got %s", retryStatus)
	}
	if deadStatus != outbox.StatusDead {
		t.Fatalf("expected id-dead DEAD, got %s", deadStatus)
	}
	if retryCount.Load() != 2 || deadCount.Load() != 1 {
		t.Fatalf("unexpected hook counts: retry=%d dead=%d", retryCount.Load(), deadCount.Load())
	}

	// 推进时钟越过 SentRetention，清理只删除 SENT，绝不删除 DEAD。
	advance(2 * time.Hour)
	deleted, err := worker.PurgeOnce(context.Background())
	if err != nil {
		t.Fatalf("PurgeOnce failed: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("expected 2 SENT records purged, got %d", deleted)
	}
	q.mu.Lock()
	_, deadStillExists := q.records[alwaysFailID]
	q.mu.Unlock()
	if !deadStillExists {
		t.Fatal("PurgeOnce must never delete DEAD records")
	}
}

func TestWorkerFenceLostAndGracefulMarkSent(t *testing.T) {
	now := time.Date(2026, 12, 7, 16, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		return now
	}

	t.Run("renew lease fence lost skips publish", func(t *testing.T) {
		q := newMemRelayQueue(nowFn)
		q.addPending("id-fence-renew", "evt.it_m1.firefly_it.user.disabled.v1.t1", []byte("x"), now)
		q.forceRenewNo = true

		published := false
		var fencePhase string
		// LeaseDuration=3s, PublishTimeout=2s，抢占后若推进时间至剩余 <= 2s 会触发续租检查。
		clockNow := now
		w, err := relay.NewWorker(
			q,
			relay.PublisherFunc(func(context.Context, relay.Message) error {
				published = true
				return nil
			}),
			relay.Config{
				BatchSize:      1,
				PollInterval:   time.Second,
				LeaseDuration:  3 * time.Second,
				PublishTimeout: 2 * time.Second,
				MaxRetries:     3,
				GracePeriod:    time.Second,
			},
			relay.WithClock(func() time.Time {
				// 第一次调用（ClaimBatch）在外部直接用 nowFn，Worker 内检查剩余租约返回 +2s，触发 RenewLease。
				return clockNow
			}),
			relay.WithHooks(relay.Hooks{
				OnFenceLost: func(_ context.Context, _ outbox.ClaimedRecord, phase string) {
					fencePhase = phase
				},
			}),
		)
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}
		clockNow = now.Add(2 * time.Second)
		if _, err := w.ProcessOnce(context.Background()); err != nil {
			t.Fatalf("ProcessOnce failed: %v", err)
		}
		if published {
			t.Fatal("must not publish after RenewLease lost ownership")
		}
		if fencePhase != "renew_lease" {
			t.Fatalf("expected fence phase renew_lease, got %q", fencePhase)
		}
	})

	t.Run("mark sent succeeds during graceful shutdown even if parent ctx canceled", func(t *testing.T) {
		q := newMemRelayQueue(nowFn)
		q.addPending("id-grace", "evt.it_m1.firefly_it.user.disabled.v1.t1", []byte("g"), now)

		ctx, cancel := context.WithCancel(context.Background())
		w, err := relay.NewWorker(
			q,
			relay.PublisherFunc(func(context.Context, relay.Message) error {
				// 模拟在获得 PubAck 瞬间收到服务退出信号。
				cancel()
				return nil
			}),
			relay.Config{
				BatchSize:      1,
				PollInterval:   time.Second,
				LeaseDuration:  10 * time.Second,
				PublishTimeout: 2 * time.Second,
				MaxRetries:     3,
				GracePeriod:    2 * time.Second,
			},
			relay.WithClock(nowFn),
		)
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}
		if _, err := w.ProcessOnce(ctx); err != nil {
			t.Fatalf("ProcessOnce failed: %v", err)
		}
		q.mu.Lock()
		status := q.records["id-grace"].status
		q.mu.Unlock()
		if status != outbox.StatusSent {
			t.Fatalf("expected id-grace marked SENT during grace period, got %s", status)
		}
	})
}
