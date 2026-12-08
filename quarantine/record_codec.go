package quarantine

import (
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/fireflycore/go-event-driven/event"
)

const maxQuarantineErrorLen = 2048

const selectQuarantineColumns = `
	SELECT id,
	       consumer_scope,
	       recovery_key,
	       event_id,
	       origin_ref,
	       subject,
	       raw_payload,
	       safe_headers::text,
	       payload_digest,
	       reason_code,
	       status,
	       failure_count,
	       claim_token,
	       locked_until,
	       next_retry_at,
	       last_error,
	       last_command_id,
	       created_at,
	       updated_at,
	       resolved_at,
	       target_consumer_scope
	FROM sys_event_quarantine`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanQuarantineRecord(r rowScanner) (Record, error) {
	var rec Record
	var eventID, lastCmdID sql.NullString
	var status string
	var lockedUntil, nextRetryAt, resolvedAt sql.NullTime
	if err := r.Scan(
		&rec.ID,
		&rec.ConsumerScope,
		&rec.RecoveryKey,
		&eventID,
		&rec.OriginRef,
		&rec.Subject,
		&rec.RawPayload,
		&rec.SafeHeaders,
		&rec.PayloadDigest,
		&rec.ReasonCode,
		&status,
		&rec.FailureCount,
		&rec.ClaimToken,
		&lockedUntil,
		&nextRetryAt,
		&rec.LastError,
		&lastCmdID,
		&rec.CreatedAt,
		&rec.UpdatedAt,
		&resolvedAt,
		&rec.TargetConsumerScope,
	); err != nil {
		return Record{}, err
	}
	rec.Status = Status(status)
	if eventID.Valid {
		v := eventID.String
		rec.EventID = &v
	}
	if lastCmdID.Valid {
		v := lastCmdID.String
		rec.LastCommandID = &v
	}
	if lockedUntil.Valid {
		t := lockedUntil.Time
		rec.LockedUntil = &t
	}
	if nextRetryAt.Valid {
		t := nextRetryAt.Time
		rec.NextRetryAt = &t
	}
	if resolvedAt.Valid {
		t := resolvedAt.Time
		rec.ResolvedAt = &t
	}
	return rec, nil
}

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

func truncateErr(s string) string {
	if len(s) <= maxQuarantineErrorLen {
		return s
	}
	return s[:maxQuarantineErrorLen]
}
