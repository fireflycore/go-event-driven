package outbox_test

import (
	"bytes"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/outbox"
)

func TestNewRecordFromPrepared(t *testing.T) {
	reg := event.NewRegistry()
	if err := reg.Register(event.EventDescriptor{
		EventType:    "lhdht.user.disabled.v1",
		MajorVersion: 1,
		Domain:       "user",
		EventName:    "disabled",
		Semantics:    event.SemanticsSnapshot,
		ScopePolicy:  event.ScopePolicyTenantOnly,
	}); err != nil {
		t.Fatalf("register failed: %v", err)
	}

	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          "it_m1",
		ServiceAppID: "firefly_it",
	}, reg)
	if err != nil {
		t.Fatalf("NewBuilder failed: %v", err)
	}

	prepared, err := builder.Build("lhdht.user.disabled.v1", []byte("payload"), event.BuildInput{
		Scope: event.TenantScope("t1"),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			ID:      "a:u1",
			Version: math.MaxInt64,
		},
	})
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	now := time.Date(2026, 12, 7, 13, 0, 0, 0, time.UTC)
	rec, err := outbox.NewRecordFromPrepared(prepared, now)
	if err != nil {
		t.Fatalf("NewRecordFromPrepared failed: %v", err)
	}
	if rec.TableName() != outbox.TableName || rec.ID != prepared.EventID || rec.Subject != prepared.Subject ||
		rec.AggregateVersion != math.MaxInt64 || rec.Status != outbox.StatusPending || !bytes.Equal(rec.EnvelopeBytes, prepared.EnvelopeBytes) {
		t.Fatalf("unexpected outbox record: %+v", rec)
	}

	// 防御性拷贝：修改原始切片不影响 Record。
	origFirst := prepared.EnvelopeBytes[0]
	prepared.EnvelopeBytes[0] ^= 0xff
	if rec.EnvelopeBytes[0] != origFirst {
		t.Fatal("Record.EnvelopeBytes must be defensively copied")
	}
	prepared.EnvelopeBytes[0] = origFirst

	// 溢出拒绝：AggregateVersion 超过 math.MaxInt64 必须报错。
	prepared.AggregateVersion = uint64(math.MaxInt64) + 1
	if _, err := outbox.NewRecordFromPrepared(prepared, now); !errors.Is(err, event.ErrVersionOverflow) {
		t.Fatalf("expected ErrVersionOverflow, got %v", err)
	}
}

func TestNewRecordRejectsModifiedPreparedSnapshot(t *testing.T) {
	reg := event.NewRegistry()
	if err := reg.Register(event.EventDescriptor{
		EventType:    "sample.user.disabled.v1",
		Domain:       "user",
		EventName:    "disabled",
		MajorVersion: 1,
		Semantics:    event.SemanticsSnapshot,
		ScopePolicy:  event.ScopePolicyTenantOnly,
	}); err != nil {
		t.Fatal(err)
	}
	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          "it_m1",
		ServiceAppID: "firefly_it",
	}, reg)
	if err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*event.PreparedEvent){
		"event ID":          func(p *event.PreparedEvent) { p.EventID, _ = event.NewEventID() },
		"event type":        func(p *event.PreparedEvent) { p.EventType = "sample.user.created.v1" },
		"aggregate ID":      func(p *event.PreparedEvent) { p.AggregateID = "another-user" },
		"aggregate version": func(p *event.PreparedEvent) { p.AggregateVersion++ },
		"payload object":    func(p *event.PreparedEvent) { p.Envelope.Payload[0] ^= 1 },
		"encoded payload": func(p *event.PreparedEvent) {
			p.EnvelopeBytes = bytes.Replace(p.EnvelopeBytes, []byte(`"aggregate_version":"1"`), []byte(`"aggregate_version":"2"`), 1)
		},
		"tenant route": func(p *event.PreparedEvent) { p.Subject = strings.Replace(p.Subject, ".t1", ".t2", 1) },
		"environment route": func(p *event.PreparedEvent) {
			p.Subject = strings.Replace(p.Subject, ".it_m1.", ".prod.", 1)
		},
	} {
		t.Run(name, func(t *testing.T) {
			prepared, err := builder.Build("sample.user.disabled.v1", []byte("payload"), event.BuildInput{
				Scope: event.TenantScope("t1"),
				Aggregate: event.AggregateRef{
					Type:    "user",
					ID:      "u1",
					Version: 1,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			mutate(prepared)
			if _, err := outbox.NewRecordFromPrepared(prepared, time.Now()); !errors.Is(err, event.ErrEnvelopeMismatch) {
				t.Fatalf("modified %s must be rejected before persistence: %v", name, err)
			}
		})
	}
}
