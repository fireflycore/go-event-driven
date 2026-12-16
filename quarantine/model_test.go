package quarantine_test

import (
	"errors"
	"testing"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/gormx/tx"
)

func TestStoreRequiresTransactionManager(t *testing.T) {
	if _, err := quarantine.NewStore(nil); !errors.Is(err, tx.ErrNilDB) {
		t.Fatalf("missing quarantine transaction manager: %v", err)
	}
}

func TestRecoveryKeys(t *testing.T) {
	id, err := event.NewEventId()
	if err != nil {
		t.Fatalf("NewEventId failed: %v", err)
	}
	key, err := quarantine.EventRecoveryKey(id)
	if err != nil {
		t.Fatalf("EventRecoveryKey failed: %v", err)
	}
	if key != "event:"+id {
		t.Fatalf("got %q, want %q", key, "event:"+id)
	}
	if _, err := quarantine.EventRecoveryKey("bad-id"); !errors.Is(err, event.ErrInvalidEventId) {
		t.Fatalf("expected ErrInvalidEventId, got %v", err)
	}

	originKey, err := quarantine.OriginRecoveryKey("it_m1:FF_IT_M1_EVENTS:1:42")
	if err != nil {
		t.Fatalf("OriginRecoveryKey failed: %v", err)
	}
	if originKey != "origin:it_m1:FF_IT_M1_EVENTS:1:42" {
		t.Fatalf("unexpected origin key: %q", originKey)
	}
	if _, err := quarantine.OriginRecoveryKey("has space"); err == nil {
		t.Fatal("expected error for origin_ref with whitespace")
	}
}
