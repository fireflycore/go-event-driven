package receipt_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/receipt"
)

type memOutboxQueue struct {
	mu        sync.Mutex
	records   map[string]*receipt.PendingRecord
	writeErr  error
	afterSent func()
}

func (m *memOutboxQueue) ClaimBatch(_ context.Context, limit int, lease time.Duration, now time.Time) ([]receipt.PendingRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []receipt.PendingRecord
	for _, r := range m.records {
		if (r.Status == receipt.OutboxStatusPending && !r.NextRetryAt.After(now)) ||
			(r.Status == receipt.OutboxStatusSending && r.LockedUntil != nil && !r.LockedUntil.After(now)) {
			r.Status = receipt.OutboxStatusSending
			r.ClaimToken++
			lu := now.Add(lease)
			r.LockedUntil = &lu
			out = append(out, *r)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (m *memOutboxQueue) MarkSent(_ context.Context, id string, token int64, sentAt time.Time) (bool, error) {
	m.mu.Lock()
	if m.afterSent != nil {
		defer m.afterSent()
		m.afterSent = nil
	}
	defer m.mu.Unlock()
	if m.writeErr != nil {
		return false, m.writeErr
	}
	r, ok := m.records[id]
	if !ok || r.Status != receipt.OutboxStatusSending || r.ClaimToken != token {
		return false, nil
	}
	r.Status = receipt.OutboxStatusSent
	r.SentAt = &sentAt
	r.LockedUntil = nil
	return true, nil
}

func (m *memOutboxQueue) MarkRetry(_ context.Context, id string, token int64, nextRetryAt time.Time, lastErr string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writeErr != nil {
		return false, m.writeErr
	}
	r, ok := m.records[id]
	if !ok || r.Status != receipt.OutboxStatusSending || r.ClaimToken != token {
		return false, nil
	}
	r.Status = receipt.OutboxStatusPending
	r.RetryCount++
	r.NextRetryAt = nextRetryAt
	r.LockedUntil = nil
	r.LastError = lastErr
	return true, nil
}

type flakyPublisher struct {
	mu       sync.Mutex
	failLeft int
	sentIds  []string
	sentData [][]byte
	subjects []string
}

func (p *flakyPublisher) Publish(_ context.Context, subject, msgId string, data []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sentIds = append(p.sentIds, msgId)
	p.subjects = append(p.subjects, subject)
	p.sentData = append(p.sentData, append([]byte(nil), data...))
	if p.failLeft > 0 {
		p.failLeft--
		return errors.New("simulated PubAck lost")
	}
	return nil
}

type memReceiverStore struct {
	mu   sync.Mutex
	rows map[string]receipt.ReceivedRecord
}

func (s *memReceiverStore) SaveReceived(_ context.Context, env *receipt.Envelope, now time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := env.EventId + "|" + env.SubscriptionId
	if existing, ok := s.rows[key]; ok {
		if env.ResultRevision <= existing.ResultRevision {
			return false, nil
		}
	}
	s.rows[key] = receipt.ReceivedRecord{
		ReceiptId:      env.ReceiptId,
		EventId:        env.EventId,
		EventType:      env.EventType,
		SubscriptionId: env.SubscriptionId,
		ResultRevision: env.ResultRevision,
		Outcome:        env.Outcome,
		ResultCode:     env.ResultCode,
		ResultSummary:  env.Summary,
		ResultRef:      env.ResultRef,
		OccurredAt:     time.UnixMilli(env.OccurredAtMs).UTC(),
		ReceivedAt:     now,
		UpdatedAt:      now,
	}
	return true, nil
}

func (s *memReceiverStore) ListByEventId(_ context.Context, eventId string) ([]receipt.ReceivedRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []receipt.ReceivedRecord
	for _, r := range s.rows {
		if r.EventId == eventId {
			out = append(out, r)
		}
	}
	return out, nil
}

type stubDelivery struct {
	subject string
	data    []byte
	acked   bool
	naked   bool
	termed  bool
	ackErr  error
}

func (d *stubDelivery) Subject() string                                   { return d.subject }
func (d *stubDelivery) Data() []byte                                      { return d.data }
func (d *stubDelivery) Ack(context.Context) error                         { d.acked = true; return d.ackErr }
func (d *stubDelivery) NakWithDelay(context.Context, time.Duration) error { d.naked = true; return nil }
func (d *stubDelivery) Term(context.Context) error                        { d.termed = true; return nil }

type emptySource struct{}

func (emptySource) Fetch(context.Context, int, time.Duration) ([]receipt.Delivery, error) {
	return nil, nil
}

func TestReceiptStoresRequireDatabase(t *testing.T) {
	if _, err := receipt.NewOutboxQueue(nil); err == nil {
		t.Fatal("outbox queue accepted a missing database")
	}
	if _, err := receipt.NewReceiverStore(nil); err == nil {
		t.Fatal("receiver store accepted a missing database")
	}
}

func TestReceiptRelayRetryAndRevisionMonotonicity(t *testing.T) {
	evId, _ := event.NewEventId()
	r1Id, _ := event.NewEventId()
	r2Id, _ := event.NewEventId()
	subj, err := receipt.BuildSubject("dev", "order_svc")
	if err != nil {
		t.Fatal(err)
	}
	if subj != "rcpt.dev.order_svc" {
		t.Fatalf("unexpected receipt subject: %s", subj)
	}

	envRev2 := &receipt.Envelope{
		ReceiptId:        r2Id,
		EventId:          evId,
		EventType:        "demo.order.created.v1",
		SubscriptionId:   "billing.charge",
		ResultRevision:   2,
		Outcome:          event.OutcomeSucceeded,
		ResultCode:       "CHARGED",
		Summary:          "charged on redrive",
		ResultRef:        "chg:2",
		SourceService:    "order_svc",
		ExecutorService:  "billing_svc",
		ExecutorInstance: "billing-1",
		ExecutorRegion:   "cn-east-1",
		OccurredAtMs:     time.Now().UTC().UnixMilli(),
	}
	rawRev2, err := receipt.MarshalEnvelope(envRev2)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Relay retries with identical receipt_id after PubAck loss.
	queue := &memOutboxQueue{
		records: map[string]*receipt.PendingRecord{
			r2Id: {
				ReceiptId:      r2Id,
				EventId:        evId,
				EventType:      envRev2.EventType,
				SubscriptionId: envRev2.SubscriptionId,
				ResultRevision: 2,
				Outcome:        event.OutcomeSucceeded,
				SourceService:  "order_svc",
				TargetSubject:  subj,
				PayloadBytes:   rawRev2,
				Status:         receipt.OutboxStatusPending,
				NextRetryAt:    time.Now().Add(-time.Second),
				CreatedAt:      time.Now().Add(-time.Second),
			},
		},
	}
	pub := &flakyPublisher{failLeft: 1}
	cfg := receipt.DefaultRelayConfig()
	cfg.RetryBackoff = time.Nanosecond
	relayWorker, err := receipt.NewRelayWorker(queue, pub, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	var reported receipt.Failure
	relayWorker.OnError = func(_ context.Context, failure receipt.Failure) { reported = failure }
	if n, err := relayWorker.RunOnce(context.Background()); err != nil || n != 1 {
		t.Fatalf("first run: n=%d err=%v", n, err)
	}
	if reported.Err == nil || reported.Stage != "retry_scheduled" || reported.EventId != evId || reported.ReceiptId != r2Id {
		t.Fatalf("missing retry context: %+v", reported)
	}
	if queue.records[r2Id].Status != receipt.OutboxStatusPending || queue.records[r2Id].RetryCount != 1 {
		t.Fatalf("expected pending retry after PubAck loss: %+v", queue.records[r2Id])
	}
	time.Sleep(time.Millisecond)
	if n, err := relayWorker.RunOnce(context.Background()); err != nil || n != 1 {
		t.Fatalf("second run: n=%d err=%v", n, err)
	}
	if queue.records[r2Id].Status != receipt.OutboxStatusSent {
		t.Fatalf("expected SENT after retry: %+v", queue.records[r2Id])
	}
	if len(pub.sentIds) != 2 || pub.sentIds[0] != r2Id || pub.sentIds[1] != r2Id {
		t.Fatalf("retry must preserve original receipt_id: %v", pub.sentIds)
	}

	// 2. Receiver deduplicates redeliveries and rejects stale older revision from overwriting newer revision.
	store := &memReceiverStore{rows: make(map[string]receipt.ReceivedRecord)}
	observed := 0
	receiver, err := receipt.NewReceiverWorker(emptySource{}, store, receipt.ReceiverConfig{
		ExpectedEnv:     "dev",
		ExpectedService: "order_svc",
	}, func(_ context.Context, _ *receipt.Envelope) {
		observed++
	})
	if err != nil {
		t.Fatal(err)
	}

	var failures []receipt.Failure
	receiver.OnError = func(_ context.Context, failure receipt.Failure) { failures = append(failures, failure) }

	// First receive rev 2 with ACK failure (simulating receiver ACK lost) -> persisted!
	d1 := &stubDelivery{
		subject: subj,
		data:    rawRev2,
		ackErr:  errors.New("ack lost"),
	}
	if err := receiver.ProcessDelivery(context.Background(), d1); err == nil {
		t.Fatal("expected ack error propagated")
	}

	if len(failures) != 1 || failures[0].Stage != "ack" || failures[0].Err != d1.ackErr ||
		failures[0].EventId != evId || failures[0].ReceiptId != r2Id {
		t.Fatalf("missing ACK context: %+v", failures)
	}

	// Redelivery of rev 2 -> idempotent no-op update, ACK succeeds, observer not double-fired!
	d2 := &stubDelivery{
		subject: subj,
		data:    rawRev2,
	}
	if err := receiver.ProcessDelivery(context.Background(), d2); err != nil {
		t.Fatalf("redelivery failed: %v", err)
	}
	if !d2.acked || observed != 0 {
		t.Fatalf("expected acked without duplicate observation: acked=%v observed=%d", d2.acked, observed)
	}

	// Late older rev 1 (REJECTED) arrives -> must NOT overwrite rev 2 (SUCCEEDED)!
	envRev1 := &receipt.Envelope{
		ReceiptId:      r1Id,
		EventId:        evId,
		EventType:      envRev2.EventType,
		SubscriptionId: envRev2.SubscriptionId,
		ResultRevision: 1,
		Outcome:        event.OutcomeRejected,
		ResultCode:     "OLD_REJECT",
		SourceService:  "order_svc",
		OccurredAtMs:   time.Now().UTC().UnixMilli(),
	}
	rawRev1, _ := receipt.MarshalEnvelope(envRev1)
	d3 := &stubDelivery{
		subject: subj,
		data:    rawRev1,
	}
	if err := receiver.ProcessDelivery(context.Background(), d3); err != nil {
		t.Fatalf("late rev 1 delivery failed: %v", err)
	}
	list, _ := store.ListByEventId(context.Background(), evId)
	if len(list) != 1 || list[0].ResultRevision != 2 || list[0].Outcome != event.OutcomeSucceeded {
		t.Fatalf("late rev 1 must not overwrite rev 2: %+v", list)
	}
}

func TestRelayReportsWriteFailure(t *testing.T) {
	fault := errors.New("database unavailable")
	for _, failures := range []int{0, 1} {
		queue := &memOutboxQueue{
			records:  map[string]*receipt.PendingRecord{"a": {ReceiptId: "a", Status: receipt.OutboxStatusPending}},
			writeErr: fault,
		}
		worker, err := receipt.NewRelayWorker(queue, &flakyPublisher{failLeft: failures}, receipt.DefaultRelayConfig(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := worker.RunOnce(t.Context()); n != 1 || !errors.Is(err, fault) {
			t.Errorf("publish failures=%d claimed=%d err=%v", failures, n, err)
		}
	}
}

type publishFunc func(context.Context, string, string, []byte) error

func (f publishFunc) Publish(ctx context.Context, subject, id string, data []byte) error {
	return f(ctx, subject, id, data)
}

func TestRelaySkipsReceiptsTakenByAnotherWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := receipt.DefaultRelayConfig()
		queue := &memOutboxQueue{records: make(map[string]*receipt.PendingRecord)}
		for range cfg.BatchSize {
			id, err := event.NewEventId()
			if err != nil {
				t.Fatal(err)
			}
			queue.records[id] = &receipt.PendingRecord{ReceiptId: id, Status: receipt.OutboxStatusPending}
		}
		sent := make(map[string]int)
		pub := publishFunc(func(_ context.Context, _, id string, _ []byte) error {
			sent[id]++
			return nil
		})
		first, err := receipt.NewRelayWorker(queue, pub, cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		second, err := receipt.NewRelayWorker(queue, pub, cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		// 第一次写回完成后暂停，期间另一实例接管剩余租约。
		queue.afterSent = func() {
			time.Sleep(cfg.Lease + time.Second)
			if n, err := second.RunOnce(t.Context()); err != nil || n != cfg.BatchSize-1 {
				t.Fatalf("takeover: n=%d err=%v", n, err)
			}
		}
		if _, err := first.RunOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		for id, record := range queue.records {
			if sent[id] != 1 || record.Status != receipt.OutboxStatusSent {
				t.Fatalf("%s published %d times, status=%s", id, sent[id], record.Status)
			}
		}
	})
}

type renewingQueue struct {
	*memOutboxQueue
	renewals int
	lost     bool
}

func (q *renewingQueue) RenewLease(_ context.Context, id string, token int64, now, until time.Time) (bool, error) {
	q.renewals++
	r := q.records[id]
	if q.lost || r.ClaimToken != token || !r.LockedUntil.After(now) {
		return false, nil
	}
	r.LockedUntil = &until
	return true, nil
}

func TestRelayRenewsBeforePublishingLateBatchItems(t *testing.T) {
	for _, lost := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			cfg := receipt.DefaultRelayConfig()
			q := &renewingQueue{
				memOutboxQueue: &memOutboxQueue{
					records: map[string]*receipt.PendingRecord{
						"a": {ReceiptId: "a", Status: receipt.OutboxStatusPending},
						"b": {ReceiptId: "b", Status: receipt.OutboxStatusPending},
					},
					afterSent: func() { time.Sleep(cfg.Lease - time.Second) },
				},
				lost: lost,
			}
			pub := &flakyPublisher{}
			worker, err := receipt.NewRelayWorker(q, pub, cfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			n, err := worker.RunOnce(t.Context())
			want := 2
			if lost {
				want = 1
			}
			if n != 2 || q.renewals != 1 || len(pub.sentIds) != want || (err != nil) != lost {
				t.Fatalf("lost=%t n=%d renewals=%d sent=%v err=%v", lost, n, q.renewals, pub.sentIds, err)
			}
		})
	}
}

func TestRelayReportsLostWriteOnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	q := &memOutboxQueue{records: map[string]*receipt.PendingRecord{
		"a": {ReceiptId: "a", Status: receipt.OutboxStatusPending},
		"b": {ReceiptId: "b", Status: receipt.OutboxStatusPending},
	}}
	calls := 0
	pub := publishFunc(func(_ context.Context, _, id string, _ []byte) error {
		calls++
		q.records[id].ClaimToken++
		cancel()
		return nil
	})
	worker, err := receipt.NewRelayWorker(q, pub, receipt.DefaultRelayConfig(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var reports []receipt.Failure
	worker.OnError = func(_ context.Context, failure receipt.Failure) { reports = append(reports, failure) }
	if err := worker.Run(ctx); err != nil || calls != 1 || len(reports) != 1 || reports[0].Err == nil {
		t.Fatalf("calls=%d reports=%v err=%v", calls, reports, err)
	}
}
