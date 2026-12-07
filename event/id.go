package event

import (
	"fmt"

	"github.com/google/uuid"
)

// NewEventID 生成标准小写连字符格式的 UUIDv7 字符串，用作全局唯一 event_id。
func NewEventID() (string, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidEventID, err)
	}
	return id.String(), nil
}

// ValidateEventID 校验 id 是否为规范（36 字符小写连字符）的 RFC 4122 UUIDv7。
func ValidateEventID(id string) error {
	if len(id) != 36 {
		return fmt.Errorf("%w: must be canonical 36-char lowercase UUIDv7", ErrInvalidEventID)
	}
	parsed, err := uuid.Parse(id)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidEventID, err)
	}
	if parsed == uuid.Nil {
		return fmt.Errorf("%w: nil UUID", ErrInvalidEventID)
	}
	if parsed.String() != id {
		return fmt.Errorf("%w: non-canonical representation %q", ErrInvalidEventID, id)
	}
	if parsed.Variant() != uuid.RFC4122 || parsed.Version() != 7 {
		return fmt.Errorf("%w: expected RFC4122 v7, got variant=%s version=%d", ErrInvalidEventID, parsed.Variant(), parsed.Version())
	}
	return nil
}
