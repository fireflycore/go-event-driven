//go:build integration

package adapter

import (
	"maps"
	"testing"

	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/gormx/tx"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestMetricsCountOnlyRelevantStatusesPostgres(t *testing.T) {
	db := eventtest.OpenPostgres(t, eventtest.LoadPostgres(t), "")
	db.SetMaxOpenConns(1)
	orm, err := gorm.Open(postgres.New(postgres.Config{Conn: db}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	manager, err := tx.NewManager(orm)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	for _, stmt := range []string{
		`CREATE TEMP TABLE sys_outbox(status text)`,
		`INSERT INTO pg_temp.sys_outbox VALUES ('PENDING'),('PENDING'),('SENDING'),('DEAD'),('SENT')`,
		`CREATE TEMP TABLE sys_inbox(status text)`,
		`INSERT INTO pg_temp.sys_inbox VALUES ('SUCCEEDED'),('REJECTED'),('UNKNOWN'),('UNCERTAIN'),('UNCERTAIN')`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	queue, err := outbox.NewQueue(manager)
	if err != nil {
		t.Fatal(err)
	}
	store, err := inbox.NewStore(orm)
	if err != nil {
		t.Fatal(err)
	}
	out, err := queue.CountByStatus(ctx, outbox.StatusPending, outbox.StatusSending, outbox.StatusDead)
	if err != nil || !maps.Equal(out, map[outbox.Status]int64{
		outbox.StatusPending: 2, outbox.StatusSending: 1, outbox.StatusDead: 1,
	}) {
		t.Fatalf("outbox metrics: %v %v", out, err)
	}
	in, err := store.CountByStatus(ctx, inbox.StatusUnknown, inbox.StatusUncertain)
	if err != nil || !maps.Equal(in, map[inbox.Status]int64{
		inbox.StatusUnknown: 1, inbox.StatusUncertain: 2,
	}) {
		t.Fatalf("inbox metrics: %v %v", in, err)
	}
	empty, err := store.CountByStatus(ctx, inbox.StatusProcessing)
	if err != nil || !maps.Equal(empty, map[inbox.Status]int64{inbox.StatusProcessing: 0}) {
		t.Fatalf("zero-count status: %v %v", empty, err)
	}
	all, err := queue.CountByStatus(ctx)
	if err != nil || all[outbox.StatusSent] != 1 {
		t.Fatalf("full outbox counts: %v %v", all, err)
	}
	executions, err := store.CountByStatus(ctx)
	if err != nil || executions[inbox.StatusSucceeded] != 1 || executions[inbox.StatusRejected] != 1 {
		t.Fatalf("full inbox counts: %v %v", executions, err)
	}
}
