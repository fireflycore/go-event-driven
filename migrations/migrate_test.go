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
	if len(list) == 0 {
		t.Fatal("expected at least one embedded migration")
	}
	if list[0].Version != 1 {
		t.Fatalf("expected first migration version=1, got %d", list[0].Version)
	}
	if len(list[0].Checksum) != 64 {
		t.Fatalf("expected sha256 hex checksum, got %q", list[0].Checksum)
	}
	for _, table := range []string{"sys_outbox", "sys_inbox", "sys_event_quarantine", "sys_event_quarantine_command"} {
		if !strings.Contains(list[0].SQL, "CREATE TABLE "+table) {
			t.Fatalf("expected migration 0001 to create table %s", table)
		}
	}
	if len(list) < 3 || list[2].Version != 3 {
		t.Fatalf("expected migration 0003 for saga tables, got %+v", list)
	}
	for _, table := range []string{"sys_saga_instance", "sys_saga_step", "sys_saga_participant_step"} {
		if !strings.Contains(list[2].SQL, "CREATE TABLE "+table) {
			t.Fatalf("expected migration 0003 to create table %s", table)
		}
	}
	if len(list) < 4 || list[3].Version != 4 {
		t.Fatalf("expected migration 0004 for saga transport decoupling, got %+v", list)
	}
	for _, token := range []string{"ADD COLUMN transport", "ADD COLUMN rpc_binding", "ADD COLUMN dispatch_token"} {
		if !strings.Contains(list[3].SQL, token) {
			t.Fatalf("expected migration 0004 to contain %q", token)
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
