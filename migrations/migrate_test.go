package migrations_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/fireflycore/go-event-driven/migrations"
)

func TestEmbeddedMigrationsMetadata(t *testing.T) {
	list, err := migrations.Migrations()
	if err != nil {
		t.Fatalf("Migrations() failed: %v", err)
	}
	if len(list) != 1 {
		t.Fatalf("expected single pure-event baseline migration, got %d", len(list))
	}
	if list[0].Version != 1 {
		t.Fatalf("expected first migration version=1, got %d", list[0].Version)
	}
	if len(list[0].Checksum) != 64 {
		t.Fatalf("expected sha256 hex checksum, got %q", list[0].Checksum)
	}
	for _, table := range []string{
		"sys_outbox",
		"sys_inbox",
		"sys_event_execution_attempt",
		"sys_event_receipt_outbox",
		"sys_event_receipt_received",
		"sys_event_quarantine",
		"sys_event_quarantine_command",
	} {
		if !strings.Contains(list[0].SQL, "CREATE TABLE "+table) {
			t.Fatalf("expected baseline migration to create table %s", table)
		}
	}
	for _, forbidden := range []string{"sys_saga_instance", "sys_saga_step", "sys_saga_participant_step"} {
		if strings.Contains(list[0].SQL, forbidden) {
			t.Fatalf("pure event baseline must not contain saga table %s", forbidden)
		}
	}

	if _, err := migrations.Apply(context.Background(), nil); !errors.Is(err, migrations.ErrNilDB) {
		t.Fatalf("Apply(nil) expected ErrNilDB, got %v", err)
	}
	if _, err := migrations.Applied(context.Background(), nil); !errors.Is(err, migrations.ErrNilDB) {
		t.Fatalf("Applied(nil) expected ErrNilDB, got %v", err)
	}
	if err := migrations.VerifyApplied(context.Background(), nil); !errors.Is(err, migrations.ErrNilDB) {
		t.Fatalf("VerifyApplied(nil) expected ErrNilDB, got %v", err)
	}
}
