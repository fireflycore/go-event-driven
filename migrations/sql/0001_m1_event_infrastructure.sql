-- Migration 0001: M1 Event-Driven Infrastructure Tables
-- Tables: sys_outbox, sys_inbox, sys_event_quarantine, sys_event_quarantine_command
-- Notes:
--   1. All table names are schema-unqualified so callers/tests can target an isolated search_path schema.
--   2. Go uint64 version fields map to PostgreSQL BIGINT with CHECK (>= 0); SDK rejects values > math.MaxInt64.
--   3. sys_outbox is a mutable delivery queue table in M1 storing immutable envelope_bytes and deterministic subject.

CREATE TABLE sys_outbox (
    id                UUID        PRIMARY KEY,
    subject           TEXT        NOT NULL CHECK (btrim(subject) <> ''),
    event_type        TEXT        NOT NULL CHECK (btrim(event_type) <> ''),
    aggregate_type    TEXT        NOT NULL CHECK (btrim(aggregate_type) <> ''),
    aggregate_id      TEXT        NOT NULL CHECK (btrim(aggregate_id) <> ''),
    aggregate_version BIGINT      NOT NULL CHECK (aggregate_version >= 0),
    envelope_bytes    BYTEA       NOT NULL CHECK (octet_length(envelope_bytes) > 0),
    status            TEXT        NOT NULL DEFAULT 'PENDING'
                                  CHECK (status IN ('PENDING', 'SENDING', 'SENT', 'DEAD')),
    claim_token       BIGINT      NOT NULL DEFAULT 0 CHECK (claim_token >= 0),
    retry_count       INTEGER     NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    next_retry_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_until      TIMESTAMPTZ,
    last_error        TEXT        NOT NULL DEFAULT '',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at           TIMESTAMPTZ,

    CONSTRAINT chk_sys_outbox_sending_lease
        CHECK (status <> 'SENDING' OR (claim_token > 0 AND locked_until IS NOT NULL)),
    CONSTRAINT chk_sys_outbox_sent_timestamp
        CHECK (status <> 'SENT' OR sent_at IS NOT NULL)
);

CREATE INDEX idx_sys_outbox_dispatch
    ON sys_outbox (status, next_retry_at, locked_until);

CREATE INDEX idx_sys_outbox_sent_cleanup
    ON sys_outbox (sent_at)
    WHERE status = 'SENT';

CREATE INDEX idx_sys_outbox_aggregate
    ON sys_outbox (aggregate_type, aggregate_id, aggregate_version);

CREATE TABLE sys_inbox (
    consumer_scope         TEXT        NOT NULL CHECK (btrim(consumer_scope) <> ''),
    event_id               UUID        NOT NULL,
    handler_mode           TEXT        NOT NULL CHECK (handler_mode IN ('TRANSACTIONAL', 'EFFECT')),
    status                 TEXT        NOT NULL
                                       CHECK (status IN ('PROCESSING', 'DONE', 'UNKNOWN', 'RETRY_PENDING', 'FAILED')),
    claim_token            BIGINT      NOT NULL DEFAULT 0 CHECK (claim_token >= 0),
    locked_until           TIMESTAMPTZ,
    processed_at           TIMESTAMPTZ,
    last_error             TEXT        NOT NULL DEFAULT '',
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- EffectHandler persistent recovery fields (R09)
    effect_key             TEXT,
    request_digest         TEXT,
    effect_request         BYTEA,
    effect_port_id         TEXT,
    effect_schema_version  INTEGER     CHECK (effect_schema_version IS NULL OR effect_schema_version > 0),
    recovery_policy        TEXT        CHECK (
        recovery_policy IS NULL OR
        recovery_policy IN ('IDEMPOTENT_QUERY_OR_RETRY', 'PAUSE_FOR_VERIFICATION', 'ALLOW_DUPLICATE_RETRY')
    ),
    next_retry_at          TIMESTAMPTZ,
    recovery_attempt_count INTEGER     NOT NULL DEFAULT 0 CHECK (recovery_attempt_count >= 0),
    external_result_ref    TEXT        NOT NULL DEFAULT '',

    PRIMARY KEY (consumer_scope, event_id),

    CONSTRAINT chk_sys_inbox_done_processed_at
        CHECK (status <> 'DONE' OR processed_at IS NOT NULL),
    CONSTRAINT chk_sys_inbox_effect_required_fields
        CHECK (
            handler_mode <> 'EFFECT' OR (
                effect_key IS NOT NULL AND btrim(effect_key) <> '' AND
                request_digest IS NOT NULL AND btrim(request_digest) <> '' AND
                effect_request IS NOT NULL AND
                effect_port_id IS NOT NULL AND btrim(effect_port_id) <> '' AND
                effect_schema_version IS NOT NULL AND
                recovery_policy IS NOT NULL
            )
        ),
    CONSTRAINT chk_sys_inbox_effect_processing_lease
        CHECK (handler_mode <> 'EFFECT' OR status <> 'PROCESSING' OR (claim_token > 0 AND locked_until IS NOT NULL)),
    CONSTRAINT chk_sys_inbox_retry_pending_time
        CHECK (status <> 'RETRY_PENDING' OR next_retry_at IS NOT NULL)
);

CREATE INDEX idx_sys_inbox_recovery
    ON sys_inbox (handler_mode, status, next_retry_at, locked_until);

CREATE INDEX idx_sys_inbox_effect_key
    ON sys_inbox (consumer_scope, effect_key)
    WHERE effect_key IS NOT NULL;

CREATE INDEX idx_sys_inbox_done_cleanup
    ON sys_inbox (processed_at)
    WHERE status = 'DONE';

CREATE TABLE sys_event_quarantine (
    id              UUID        PRIMARY KEY,
    consumer_scope  TEXT        NOT NULL CHECK (btrim(consumer_scope) <> ''),
    recovery_key    TEXT        NOT NULL CHECK (recovery_key ~ '^(event:|origin:).+'),
    event_id        UUID,
    origin_ref      TEXT        NOT NULL CHECK (btrim(origin_ref) <> ''),
    subject         TEXT        NOT NULL CHECK (btrim(subject) <> ''),
    raw_payload     BYTEA       NOT NULL,
    safe_headers    JSONB       NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(safe_headers) = 'object'),
    payload_digest  TEXT        NOT NULL CHECK (btrim(payload_digest) <> ''),
    reason_code     TEXT        NOT NULL CHECK (btrim(reason_code) <> ''),
    status          TEXT        NOT NULL
                                CHECK (status IN ('RETRY_PENDING', 'QUARANTINED', 'RETRYING', 'RESOLVED')),
    failure_count   INTEGER     NOT NULL DEFAULT 1 CHECK (failure_count >= 0),
    claim_token     BIGINT      NOT NULL DEFAULT 0 CHECK (claim_token >= 0),
    locked_until    TIMESTAMPTZ,
    next_retry_at   TIMESTAMPTZ,
    last_error      TEXT        NOT NULL DEFAULT '',
    last_command_id UUID,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at     TIMESTAMPTZ,

    CONSTRAINT uq_sys_event_quarantine_scope_key
        UNIQUE (consumer_scope, recovery_key),
    CONSTRAINT chk_sys_event_quarantine_event_recovery_key
        CHECK (event_id IS NULL OR recovery_key = 'event:' || event_id::text),
    CONSTRAINT chk_sys_event_quarantine_resolved_at
        CHECK (status <> 'RESOLVED' OR resolved_at IS NOT NULL),
    CONSTRAINT chk_sys_event_quarantine_lease_token
        CHECK (locked_until IS NULL OR claim_token > 0)
);

CREATE INDEX idx_sys_event_quarantine_schedule
    ON sys_event_quarantine (status, next_retry_at, locked_until);

CREATE INDEX idx_sys_event_quarantine_event_id
    ON sys_event_quarantine (consumer_scope, event_id)
    WHERE event_id IS NOT NULL;

CREATE INDEX idx_sys_event_quarantine_resolved_cleanup
    ON sys_event_quarantine (resolved_at)
    WHERE status = 'RESOLVED';

-- Quarantine controlled recovery command idempotency and immutable audit log (R11).
CREATE TABLE sys_event_quarantine_command (
    id                      UUID        PRIMARY KEY,
    quarantine_id           UUID        NOT NULL REFERENCES sys_event_quarantine (id) ON DELETE RESTRICT,
    command_idempotency_key TEXT        NOT NULL CHECK (btrim(command_idempotency_key) <> ''),
    action                  TEXT        NOT NULL CHECK (action IN ('REDRIVE', 'MARK_RESOLVED')),
    expected_status         TEXT        NOT NULL
                                        CHECK (expected_status IN ('RETRY_PENDING', 'QUARANTINED', 'RETRYING', 'RESOLVED')),
    expected_claim_token    BIGINT      NOT NULL CHECK (expected_claim_token >= 0),
    actor_user_id           TEXT        NOT NULL CHECK (btrim(actor_user_id) <> ''),
    reason                  TEXT        NOT NULL CHECK (btrim(reason) <> ''),
    execution_status        TEXT        NOT NULL DEFAULT 'ACCEPTED'
                                        CHECK (execution_status IN ('ACCEPTED', 'SUCCEEDED', 'FAILED')),
    execution_detail        TEXT        NOT NULL DEFAULT '',
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at            TIMESTAMPTZ,

    CONSTRAINT uq_sys_event_quarantine_cmd_idempotency
        UNIQUE (command_idempotency_key)
);

CREATE INDEX idx_sys_event_quarantine_cmd_qid
    ON sys_event_quarantine_command (quarantine_id, created_at DESC);
