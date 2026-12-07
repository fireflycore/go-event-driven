package event

import (
	"fmt"
	"math"
)

// MaxSafePGVersion 是 Go uint64 版本号可无损映射到 PostgreSQL BIGINT 的最大安全值。
// 任何超过 math.MaxInt64 的 uint64 必须显式拒绝，禁止静默强转溢出为负数。
const MaxSafePGVersion uint64 = math.MaxInt64

// ToSignedVersion 将 Go uint64 版本安全映射为 PostgreSQL BIGINT（int64）。
func ToSignedVersion(v uint64) (int64, error) {
	if v > MaxSafePGVersion {
		return 0, fmt.Errorf("%w: value %d exceeds %d", ErrVersionOverflow, v, MaxSafePGVersion)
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

// ValidateAggregateVersion 校验聚合版本号是否在 PG 安全范围内；
// 当 ordered 为 true 时，明确拒绝 0（防止 Go 零 值被误当成有效顺序版本）。
func ValidateAggregateVersion(v uint64, ordered bool) error {
	if _, err := ToSignedVersion(v); err != nil {
		return err
	}
	if ordered && v == 0 {
		return fmt.Errorf("%w: ordered event requires aggregate_version > 0", ErrInvalidAggregateVersion)
	}
	return nil
}
