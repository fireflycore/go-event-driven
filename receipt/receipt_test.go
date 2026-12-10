package receipt_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/receipt"
)

type memOutboxQueue struct {
	mu      sync.Mutex
	records map[string]*receipt.PendingRecord
}

func (m *memOutboxQueue) ClaimPending(_ context.Context, limit int, lease time.Duration, now time.Time) ([]receipt.PendingRecord, error) {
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
	defer m.mu.Unlock()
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
	sentIDs  []string
	sentData [][]byte
	subjects []string
}

func (p *flakyPublisher) Publish(_ context.Context, subject, msgID string, data []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sentIDs = append(p.sentIDs, msgID)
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
	key := env.EventID + "|" + env.SubscriptionID
	if existing, ok := s.rows[key]; ok {
		if env.ResultRevision <= existing.ResultRevision {
			return false, nil
		}
	}
	s.rows[key] = receipt.ReceivedRecord{
		ReceiptID:      env.ReceiptID,
		EventID:        env.EventID,
		EventType:      env.EventType,
		SubscriptionID: env.SubscriptionID,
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

func (s *memReceiverStore) ListByEventID(_ context.Context, eventID string) ([]receipt.ReceivedRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []receipt.ReceivedRecord
	for _, r := range s.rows {
		if r.EventID == eventID {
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

func TestReceiptRelayRetryAndRevisionMonotonicity(t *testing.T) {
	evID, _ := event.NewEventID()
	r1ID, _ := event.NewEventID()
	r2ID, _ := event.NewEventID()
	subj, err := receipt.BuildSubject("dev", "order_svc")
	if err != nil {
		t.Fatal(err)
	}
	if subj != "rcpt.dev.order_svc" {
		t.Fatalf("unexpected receipt subject: %s", subj)
	}

	envRev2 := &receipt.Envelope{
		ReceiptID:        r2ID,
		EventID:          evID,
		EventType:        "demo.order.created.v1",
		SubscriptionID:   "billing.charge",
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
			r2ID: {
				ReceiptID:      r2ID,
				EventID:        evID,
				EventType:      envRev2.EventType,
				SubscriptionID: envRev2.SubscriptionID,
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
	if n, err := relayWorker.RunOnce(context.Background()); err != nil || n != 1 {
		t.Fatalf("first run: n=%d err=%v", n, err)
	}
	if queue.records[r2ID].Status != receipt.OutboxStatusPending || queue.records[r2ID].RetryCount != 1 {
		t.Fatalf("expected pending retry after PubAck loss: %+v", queue.records[r2ID])
	}
	time.Sleep(time.Millisecond)
	if n, err := relayWorker.RunOnce(context.Background()); err != nil || n != 1 {
		t.Fatalf("second run: n=%d err=%v", n, err)
	}
	if queue.records[r2ID].Status != receipt.OutboxStatusSent {
		t.Fatalf("expected SENT after retry: %+v", queue.records[r2ID])
	}
	if len(pub.sentIDs) != 2 || pub.sentIDs[0] != r2ID || pub.sentIDs[1] != r2ID {
		t.Fatalf("retry must preserve original receipt_id: %v", pub.sentIDs)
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

	// First receive rev 2 with ACK failure (simulating receiver ACK lost) -> persisted!
	d1 := &stubDelivery{
		subject: subj,
		data:    rawRev2,
		ackErr:  errors.New("ack lost"),
	}
	if err := receiver.ProcessDelivery(context.Background(), d1); err == nil {
		t.Fatal("expected ack error propagated")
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
		ReceiptID:      r1ID,
		EventID:        evID,
		EventType:      envRev2.EventType,
		SubscriptionID: envRev2.SubscriptionID,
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
	list, _ := store.ListByEventID(context.Background(), evID)
	if len(list) != 1 || list[0].ResultRevision != 2 || list[0].Outcome != event.OutcomeSucceeded {
		t.Fatalf("late rev 1 must not overwrite rev 2: %+v", list)
	}
}
