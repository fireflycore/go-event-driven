package reconcile_test

import (
	"context"
	"errors"
	"testing"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/reconcile"
	"github.com/fireflycore/gormx/tx"
)

// 单线程测试只替换整个值。回调只能通过事务上下文拿到副本。
type memoryTx[T any] struct {
	committed T
	commitErr error
}

func (m *memoryTx[T]) InTx(ctx context.Context, fn func(context.Context) error) error {
	draft := m.committed
	if err := fn(context.WithValue(ctx, m, &draft)); err != nil {
		return err
	}
	if m.commitErr != nil {
		return m.commitErr
	}
	m.committed = draft
	return nil
}

func (m *memoryTx[T]) draft(ctx context.Context) *T {
	return ctx.Value(m).(*T)
}

func (*memoryTx[T]) AfterCommit(context.Context, func(context.Context)) {
	panic("unexpected after-commit hook")
}

func snapshot(version uint64, digest string) reconcile.Snapshot {
	return reconcile.Snapshot{
		Key:     "tenant-1:app-2:role-3",
		Version: version,
		Digest:  digest,
	}
}

func TestSyncRequiresTransactionAndCallbacks(t *testing.T) {
	ctx := t.Context()
	want := snapshot(1, "a")
	mgr := &memoryTx[reconcile.State]{}
	read := func(context.Context) (reconcile.State, error) {
		t.Fatal("read despite missing dependency")
		return reconcile.State{}, nil
	}
	write := func(context.Context) error {
		t.Fatal("write despite missing dependency")
		return nil
	}
	if _, err := reconcile.Sync(ctx, nil, want, read, write); err == nil {
		t.Fatal("accepted nil transaction manager")
	}
	if _, err := reconcile.Sync(ctx, mgr, want, nil, write); err == nil {
		t.Fatal("accepted nil reader")
	}
	if _, err := reconcile.Sync(ctx, mgr, want, read, nil); err == nil {
		t.Fatal("accepted nil writer")
	}
}

func TestSyncVersionAndActualState(t *testing.T) {
	want := snapshot(3, "a+b")
	for _, tc := range []struct {
		name    string
		applied reconcile.Snapshot
		actual  string
		result  reconcile.Result
	}{
		{
			name:    "first snapshot",
			applied: snapshot(0, ""),
			actual:  "empty",
			result:  reconcile.Applied,
		},
		{
			name:    "skip missing intermediate snapshot",
			applied: snapshot(1, "a"),
			actual:  "a",
			result:  reconcile.Applied,
		},
		{
			name:    "advance marker even if content matches",
			applied: snapshot(2, "a+b"),
			actual:  "a+b",
			result:  reconcile.Applied,
		},
		{
			name:    "no change",
			applied: want,
			actual:  "a+b",
			result:  reconcile.Current,
		},
		{
			name:    "missing managed row",
			applied: want,
			actual:  "a",
			result:  reconcile.Repaired,
		},
		{
			name:    "extra managed row",
			applied: want,
			actual:  "a+b+c",
			result:  reconcile.Repaired,
		},
		{
			name:    "never repair drift using a stale snapshot",
			applied: snapshot(4, "empty"),
			actual:  "a",
			result:  reconcile.Superseded,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := reconcile.State{
				Applied:      tc.applied,
				ActualDigest: tc.actual,
			}
			mgr := &memoryTx[reconcile.State]{committed: before}
			after := reconcile.State{
				Applied:      want,
				ActualDigest: want.Digest,
			}
			reads, writes := 0, 0
			got, err := reconcile.Sync(t.Context(), mgr, want, func(ctx context.Context) (reconcile.State, error) {
				reads++
				return *mgr.draft(ctx), nil
			}, func(ctx context.Context) error {
				writes++
				*mgr.draft(ctx) = after
				return nil
			})
			if err != nil || got != tc.result {
				t.Fatalf("result=%q err=%v, want %q", got, err, tc.result)
			}
			if got == reconcile.Current || got == reconcile.Superseded {
				if reads != 1 || writes != 0 || mgr.committed != before {
					t.Fatalf("unexpected change: reads=%d writes=%d state=%+v", reads, writes, mgr.committed)
				}
			} else if reads != 2 || writes != 1 || mgr.committed != after {
				t.Fatalf("expected one verified write: reads=%d writes=%d state=%+v", reads, writes, mgr.committed)
			}
		})
	}
}

func TestSyncRejectsInvalidOrConflictingSnapshots(t *testing.T) {
	want := snapshot(2, "a")
	wrongKey := want
	wrongKey.Key = "tenant-2:app-2:role-3"
	emptyKey := want
	emptyKey.Key = " "
	for _, tc := range []struct {
		name    string
		want    reconcile.Snapshot
		applied reconcile.Snapshot
		err     error
	}{
		{
			name: "empty key",
			want: emptyKey,
			err:  reconcile.ErrInvalidSnapshot,
		},
		{
			name: "unknown content",
			want: snapshot(2, ""),
			err:  reconcile.ErrInvalidSnapshot,
		},
		{
			name: "zero version",
			want: snapshot(0, "a"),
			err:  event.ErrInvalidAggregateVersion,
		},
		{
			name: "incoming version overflow",
			want: snapshot(event.MaxSignedVersion+1, "a"),
			err:  event.ErrVersionOverflow,
		},
		{
			name:    "local version overflow",
			want:    want,
			applied: snapshot(event.MaxSignedVersion+1, "a"),
			err:     event.ErrVersionOverflow,
		},
		{
			name:    "other tenant",
			want:    want,
			applied: wrongKey,
			err:     reconcile.ErrInvalidSnapshot,
		},
		{
			name:    "partial marker without version",
			want:    want,
			applied: snapshot(0, "a"),
			err:     reconcile.ErrInvalidSnapshot,
		},
		{
			name:    "partial marker without digest",
			want:    want,
			applied: snapshot(1, " "),
			err:     reconcile.ErrInvalidSnapshot,
		},
		{
			name:    "version conflict even when actual content matches incoming",
			want:    want,
			applied: snapshot(2, "b"),
			err:     reconcile.ErrVersionConflict,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := &memoryTx[reconcile.State]{}
			got, err := reconcile.Sync(t.Context(), mgr, tc.want, func(context.Context) (reconcile.State, error) {
				if tc.applied.Key == "" {
					t.Fatal("read with invalid input")
				}
				return reconcile.State{
					Applied:      tc.applied,
					ActualDigest: want.Digest,
				}, nil
			}, func(context.Context) error {
				t.Fatal("invalid or conflicting snapshot must never be written")
				return nil
			})
			if got != "" || !errors.Is(err, tc.err) {
				t.Fatalf("result=%q err=%v, want %v", got, err, tc.err)
			}
		})
	}
}

func TestSyncFailureNeverReportsSuccess(t *testing.T) {
	before := reconcile.State{
		Applied:      snapshot(1, "a"),
		ActualDigest: "a",
	}
	want := snapshot(2, "b")
	failure := errors.New("storage unavailable")
	cases := map[string]error{
		"canceled":               context.Canceled,
		"read":                   failure,
		"canceled during read":   context.Canceled,
		"unknown actual content": reconcile.ErrInvalidSnapshot,
		"write":                  failure,
		"read back":              failure,
		"marker only":            reconcile.ErrVerificationFailed,
		"content only":           reconcile.ErrVerificationFailed,
		"commit":                 tx.ErrCommitUncertain,
	}
	for stage, expected := range cases {
		t.Run(stage, func(t *testing.T) {
			mgr := &memoryTx[reconcile.State]{committed: before}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if stage == "canceled" {
				cancel()
			}
			if stage == "commit" {
				mgr.commitErr = tx.ErrCommitUncertain
			}
			written := false
			got, err := reconcile.Sync(ctx, mgr, want, func(ctx context.Context) (reconcile.State, error) {
				state := *mgr.draft(ctx)
				switch stage {
				case "canceled":
					t.Fatal("started after cancellation")
				case "canceled during read":
					cancel()
				case "read":
					return reconcile.State{}, failure
				case "read back":
					if written {
						return reconcile.State{}, failure
					}
				case "unknown actual content":
					state.ActualDigest = ""
				}
				return state, nil
			}, func(ctx context.Context) error {
				if ctx.Err() != nil {
					t.Fatal("wrote after cancellation")
				}
				written = true
				state := mgr.draft(ctx)
				if stage != "content only" {
					state.Applied = want
				}
				if stage == "write" {
					return failure
				}
				if stage != "marker only" {
					state.ActualDigest = want.Digest
				}
				return nil
			})
			if got != "" || !errors.Is(err, expected) || mgr.committed != before {
				t.Fatalf("result=%q err=%v state=%+v, want error %v", got, err, mgr.committed, expected)
			}
		})
	}
}
