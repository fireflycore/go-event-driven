package reconcile_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fireflycore/go-event-driven/reconcile"
)

// 离线样例只模拟一个角色。规则字符串代表完整的策略键，来源由业务独立持久化。
type roleProjection struct {
	applied reconcile.Snapshot
	owner   map[string]string
}

type roleGrants struct {
	// snapshot 由权威方在成功读完同一版本的全部规则后生成。
	snapshot reconcile.Snapshot
	rules    []string
}

func fullGrants(version uint64, rules ...string) roleGrants {
	return roleGrants{
		snapshot: snapshot(version, ruleDigest(rules)),
		rules:    rules,
	}
}

func ruleDigest(rules []string) string {
	sorted := append([]string{}, rules...)
	slices.Sort(sorted)
	data, _ := json.Marshal(slices.Compact(sorted))
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

func syncGrants(ctx context.Context, mgr *memoryTx[roleProjection], grants roleGrants) (reconcile.Result, error) {
	// repeated 字段解码后可能为 nil。只有来源端确认的空集摘要才允许清空。
	want := grants.snapshot
	if want.Digest != ruleDigest(grants.rules) {
		return "", reconcile.ErrInvalidSnapshot
	}
	return reconcile.Sync(ctx, mgr, want, func(ctx context.Context) (reconcile.State, error) {
		local := mgr.draft(ctx)
		var actual []string
		for rule, owner := range local.owner {
			if owner == "app" {
				actual = append(actual, rule)
			}
		}
		return reconcile.State{
			Applied:      local.applied,
			ActualDigest: ruleDigest(actual),
		}, nil
	}, func(ctx context.Context) error {
		local := mgr.draft(ctx)
		remaining := maps.Clone(local.owner)
		maps.DeleteFunc(remaining, func(_ string, owner string) bool { return owner == "app" })
		for _, rule := range grants.rules {
			if owner, exists := remaining[rule]; exists && owner != "app" {
				return fmt.Errorf("rule %q is owned by %q", rule, owner)
			}
			remaining[rule] = "app"
		}
		local.owner = remaining
		local.applied = want
		return nil
	})
}

func TestRoleAuthorizationConverges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mgr := &memoryTx[roleProjection]{
			committed: roleProjection{
				applied: snapshot(0, ""),
				owner: map[string]string{
					"deny A":  "freeze",
					"allow X": "manual",
				},
			},
		}
		check := func(version uint64, rules ...string) {
			t.Helper()
			expected := map[string]string{
				"deny A":  "freeze",
				"allow X": "manual",
			}
			for _, rule := range rules {
				expected[rule] = "app"
			}
			if mgr.committed.applied != snapshot(version, ruleDigest(rules)) || !maps.Equal(mgr.committed.owner, expected) {
				t.Fatalf("expected version %d and policies %v, got %+v", version, expected, mgr.committed)
			}
		}
		v1 := fullGrants(1, "allow B", "allow A", "allow A")
		if result, err := syncGrants(t.Context(), mgr, v1); err != nil || result != reconcile.Applied {
			t.Fatalf("initial snapshot: %q %v", result, err)
		}
		check(1, "allow A", "allow B")

		v2 := fullGrants(2, "allow C")
		mgr.commitErr = errors.New("storage unavailable")
		if result, err := syncGrants(t.Context(), mgr, v2); result != "" || !errors.Is(err, mgr.commitErr) {
			t.Fatalf("failed event: %q %v", result, err)
		}
		check(1, "allow A", "allow B")

		// 无需再收到事件。后台按最新事实修复，下一轮也检测已应用版本的实际偏差。
		mgr.commitErr = nil
		v3 := fullGrants(3, "allow A", "allow D")
		if result, err := syncGrants(t.Context(), mgr, v3); err != nil || result != reconcile.Applied {
			t.Fatalf("latest snapshot: %q %v", result, err)
		}
		check(3, "allow A", "allow D")
		if result, err := syncGrants(t.Context(), mgr, v2); err != nil || result != reconcile.Superseded {
			t.Fatalf("late v2: %q %v", result, err)
		}
		check(3, "allow A", "allow D")
		delete(mgr.committed.owner, "allow D")
		mgr.committed.owner["allow E"] = "app"
		if result, err := syncGrants(t.Context(), mgr, v3); err != nil || result != reconcile.Repaired {
			t.Fatalf("drift repair: %q %v", result, err)
		}
		check(3, "allow A", "allow D")
		// 只收到版本、整批缺失或仅收到部分规则，都不能据此撤权。
		for _, invalid := range []roleGrants{
			{snapshot: snapshot(4, "")},
			{snapshot: snapshot(4, ruleDigest([]string{"allow A"}))},
			{
				snapshot: snapshot(4, ruleDigest([]string{"allow A", "allow B"})),
				rules:    []string{"allow A"},
			},
		} {
			if result, err := syncGrants(t.Context(), mgr, invalid); !errors.Is(err, reconcile.ErrInvalidSnapshot) || result != "" {
				t.Fatalf("accepted incomplete snapshot: %q %v", result, err)
			}
			check(3, "allow A", "allow D")
		}
		if result, err := syncGrants(t.Context(), mgr, fullGrants(4, "allow X")); err == nil || result != "" {
			t.Fatalf("accepted ownership conflict: %q %v", result, err)
		}
		check(3, "allow A", "allow D")

		// 最后一次操作是撤权。事件和第一次扫描都失败，此后 App 没有新写入。
		v4 := fullGrants(4)
		unavailable := errors.New("storage unavailable during revocation")
		mgr.commitErr = unavailable
		if result, err := syncGrants(t.Context(), mgr, v4); result != "" || !errors.Is(err, unavailable) {
			t.Fatalf("failed revocation: %q %v", result, err)
		}
		check(3, "allow A", "allow D")
		var results []reconcile.Result
		failures := 0
		worker := reconcile.Worker{
			Interval: time.Minute,
			RunOnce: func(ctx context.Context) error {
				result, err := syncGrants(ctx, mgr, v4)
				results = append(results, result)
				return err
			},
			OnError: func(err error) {
				if !errors.Is(err, unavailable) {
					t.Fatal(err)
				}
				failures++
				check(3, "allow A", "allow D")
				mgr.commitErr = nil
			},
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute+time.Second)
		defer cancel()
		if err := worker.Run(ctx); err != nil {
			t.Fatal(err)
		}
		if failures != 1 || !slices.Equal(results, []reconcile.Result{"", reconcile.Applied, reconcile.Current}) {
			t.Fatalf("unexpected revocation retries: failures=%d results=%q", failures, results)
		}
		check(4)
		// 同一份空快照解码成空切片或 nil 均为同一个版本、同一份事实。
		v4.rules = []string{}
		if result, err := syncGrants(t.Context(), mgr, v4); err != nil || result != reconcile.Current {
			t.Fatalf("empty repeated field: %q %v", result, err)
		}
		if result, err := syncGrants(t.Context(), mgr, v3); err != nil || result != reconcile.Superseded {
			t.Fatalf("late grant after revocation: %q %v", result, err)
		}
		check(4)
	})
}
