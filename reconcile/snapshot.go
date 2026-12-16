// Package reconcile 用完整的权威快照核对和修复本地受管数据。
package reconcile

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/gormx/tx"
)

var (
	// ErrInvalidSnapshot 表示快照不完整、对账范围不符或本地版本记录损坏。
	ErrInvalidSnapshot = errors.New("reconcile: invalid snapshot")
	// ErrVersionConflict 表示同一业务版本有两个不同的期望值，不能自动选择其一。
	ErrVersionConflict = errors.New("reconcile: conflicting digests for the same version")
	// ErrVerificationFailed 表示写入后版本记录或实际受管数据仍与期望不符。
	ErrVerificationFailed = errors.New("reconcile: snapshot verification failed")
)

// Snapshot 描述一个聚合在指定业务版本下应有的完整投影。
type Snapshot struct {
	// Key 为不含空白字符的完整隔离键，包含租户和聚合标识等维度。
	Key string
	// Version 为权威方单调递增的聚合版本，与回执修订号无关。
	Version uint64
	// Digest 为业务规范化后的期望数据摘要，不含空白字符。明确清空也有非空摘要。
	Digest string
}

// State 由业务仓储在同一事务、同一聚合锁下读取。
type State struct {
	// Applied 是上次成功写入的快照标记。首次初始化只填 Key。
	Applied Snapshot
	// ActualDigest 从当前受管数据重新计算，不能复用 Applied.Digest。
	ActualDigest string
}

// Result 表示本次本地核对结果。嵌套事务最终是否提交由外层决定。
type Result string

const (
	// Applied 表示首次应用或已推进到更高版本。
	Applied Result = "APPLIED"
	// Current 表示版本和实际数据均已一致。
	Current Result = "CURRENT"
	// Repaired 表示版本未变，已修复受管数据偏差。
	Repaired Result = "REPAIRED"
	// Superseded 表示本地已有更新版本，本次没有验证该新版本的内容。
	Superseded Result = "SUPERSEDED"
)

// Sync 核对一个完整快照。后台对账开启本地事务，事件回调复用 Inbox 的事务。
// read 必须先锁定完整业务键再读取，首次写入也须能锁定。write 同时写受管数据和快照标记。
// 两个回调只访问本地事务，远程读取与快照编译应在调用前完成。
func Sync(
	ctx context.Context,
	manager tx.TxManager,
	want Snapshot,
	read func(context.Context) (State, error),
	write func(context.Context) error,
) (Result, error) {
	if ctx == nil || manager == nil || read == nil || write == nil {
		return "", errors.New("reconcile: context, transaction manager, read and write are required")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if !validToken(want.Key) || !validToken(want.Digest) {
		return "", ErrInvalidSnapshot
	}
	if err := event.ValidateAggregateVersion(want.Version, true); err != nil {
		return "", err
	}

	var result Result
	err := manager.InTx(ctx, func(txCtx context.Context) error {
		state, err := read(txCtx)
		if err != nil {
			return err
		}
		if err := txCtx.Err(); err != nil {
			return err
		}
		have := state.Applied
		if have.Key != want.Key || !validToken(state.ActualDigest) ||
			(have.Version == 0 && have.Digest != "") ||
			(have.Version > 0 && !validToken(have.Digest)) {
			return ErrInvalidSnapshot
		}
		if err := event.ValidateAggregateVersion(have.Version, false); err != nil {
			return err
		}

		switch {
		case have.Version > want.Version:
			result = Superseded
			return nil
		case have.Version < want.Version:
			result = Applied
		case have.Digest != want.Digest:
			return fmt.Errorf("%w: version %d", ErrVersionConflict, want.Version)
		case state.ActualDigest == want.Digest:
			result = Current
			return nil
		default:
			result = Repaired
		}

		if err := write(txCtx); err != nil {
			return err
		}
		after, err := read(txCtx)
		if err != nil {
			return err
		}
		if after.Applied != want || after.ActualDigest != want.Digest {
			return ErrVerificationFailed
		}
		return txCtx.Err()
	})
	if err != nil {
		return "", err
	}
	return result, nil
}

func validToken(s string) bool {
	return s != "" && !strings.ContainsFunc(s, unicode.IsSpace)
}
