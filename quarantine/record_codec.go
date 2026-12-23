package quarantine

import (
	"encoding/json"
	"fmt"

	"github.com/fireflycore/go-event-driven/event"
)

func marshalSafeHeaders(headers map[string]string) (string, error) {
	if len(headers) == 0 {
		return "{}", nil
	}
	if err := event.ValidateEnvelopeExtensions(headers); err != nil {
		return "", fmt.Errorf("%w: unsafe header rejected: %v", ErrInvalidInput, err)
	}
	raw, err := json.Marshal(headers)
	if err != nil {
		return "", fmt.Errorf("%w: marshal safe_headers: %v", ErrInvalidInput, err)
	}
	return string(raw), nil
}
