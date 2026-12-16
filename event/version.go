package event

import (
	"fmt"
	"math"
)

// MaxSignedVersion 是可用有符号 64 位整数存储的最大版本号。
const MaxSignedVersion uint64 = math.MaxInt64

// ToSignedVersion 将 Go uint64 版本安全映射为 BIGINT（int64）。
func ToSignedVersion(v uint64) (int64, error) {
	if v > MaxSignedVersion {
		return 0, fmt.Errorf("%w: value %d exceeds %d", ErrVersionOverflow, v, MaxSignedVersion)
	}
	return int64(v), nil
}

// FromSignedVersion 将数据库读取的 BIGINT（int64）还原为 uint64 版本号。
func FromSignedVersion(v int64) (uint64, error) {
	if v < 0 {
		return 0, fmt.Errorf("%w: negative database version %d", ErrInvalidAggregateVersion, v)
	}
	return uint64(v), nil
}

// ValidateAggregateVersion 校验版本号能否存入 int64，有顺序要求时版本号必须大于零。
func ValidateAggregateVersion(v uint64, ordered bool) error {
	if _, err := ToSignedVersion(v); err != nil {
		return err
	}
	if ordered && v == 0 {
		return fmt.Errorf("%w: ordered event requires aggregate_version > 0", ErrInvalidAggregateVersion)
	}
	return nil
}
