-- Migration 0001: Internal Event Bus Baseline (Pure Event Publish -> Execute -> Receipt & Recovery)
-- Tables:
--   1. sys_outbox                   (Publication facts & broker delivery queue)
--   2. sys_inbox                    (Logical subscription execution record & claim arbitration)
--   3. sys_event_execution_attempt  (Per-attempt execution trace, durable across rolled-back tx)
--   4. sys_event_receipt_outbox     (Consumer-side pending business receipts, same tx as execution)
--   5. sys_event_receipt_received   (Publisher-side idempotent receipt collection with revision CAS)
--   6. sys_event_quarantine         (Persistent poison/exhausted failure quarantine)
--   7. sys_event_quarantine_command (Controlled redrive/resolve audit & idempotency)
-- Notes:
--   - Pure event baseline: contains NO sys_saga_* tables.
--   - All table names are schema-unqualified to support isolated search_path schemas.

CREATE TABLE sys_outbox (
    id                UUID        PRIMARY KEY,                                              -- 事件全局唯一标识（event_id）
    subject           TEXT        NOT NULL CHECK (btrim(subject) <> ''),                    -- 投递目标 NATS Subject
    event_type        TEXT        NOT NULL CHECK (btrim(event_type) <> ''),                 -- 逻辑事件类型名
    payload_version   TEXT        NOT NULL DEFAULT 'v1' CHECK (btrim(payload_version) <> ''), -- 载荷结构版本号
    source_service    TEXT        NOT NULL DEFAULT '',                                      -- 发布方稳定服务名
    source_instance   TEXT        NOT NULL DEFAULT '',                                      -- 发布方实例标识
    source_region     TEXT        NOT NULL DEFAULT '',                                      -- 发布方所在地区标识
    aggregate_type    TEXT        NOT NULL CHECK (btrim(aggregate_type) <> ''),             -- 聚合根类型名
    aggregate_id      TEXT        NOT NULL CHECK (btrim(aggregate_id) <> ''),               -- 聚合根业务标识
    aggregate_version BIGINT      NOT NULL CHECK (aggregate_version >= 0),                  -- 聚合版本号（追加事实可为 0）
    content_digest    TEXT        NOT NULL DEFAULT '',                                      -- 事件内容规范摘要（同 ID 冲突校验）
    envelope_bytes    BYTEA       NOT NULL CHECK (octet_length(envelope_bytes) > 0),        -- 不可变规范信封序列化字节
    status            TEXT        NOT NULL DEFAULT 'PENDING'
                                  CHECK (status IN ('PENDING', 'SENDING', 'SENT', 'DEAD')), -- 中继投递状态
    claim_token       BIGINT      NOT NULL DEFAULT 0 CHECK (claim_token >= 0),              -- 中继 worker 领取令牌（防并发覆盖）
    retry_count       INTEGER     NOT NULL DEFAULT 0 CHECK (retry_count >= 0),              -- 已重试投递次数
    next_retry_at     TIMESTAMPTZ NOT NULL DEFAULT now(),                                   -- 下一次允许投递时间
    locked_until      TIMESTAMPTZ,                                                          -- 当前发送租约过期时间
    last_error        TEXT        NOT NULL DEFAULT '',                                      -- 最近一次发送错误说明
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),                                   -- 本地事务写入时间
    sent_at           TIMESTAMPTZ,                                                          -- Broker 确认受理（PubAck）时间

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
    consumer_scope         TEXT        NOT NULL CHECK (btrim(consumer_scope) <> ''),        -- 逻辑订阅职责标识（subscription_id）
    event_id               UUID        NOT NULL,                                            -- 消费的事件唯一标识
    event_type             TEXT        NOT NULL DEFAULT '',                                 -- 事件类型名
    handler_mode           TEXT        NOT NULL CHECK (handler_mode IN ('TRANSACTIONAL', 'EFFECT')), -- 处理器执行模式
    status                 TEXT        NOT NULL                                             -- 当前执行与结果状态
                                       CHECK (status IN ('PROCESSING', 'SUCCEEDED', 'REJECTED', 'UNKNOWN', 'UNCERTAIN', 'RETRY_PENDING', 'RETRYABLE_FAILED', 'QUARANTINED', 'FAILED')),
    result_revision        BIGINT      NOT NULL DEFAULT 0 CHECK (result_revision >= 0),     -- 结果修订号（单调递增供回执 CAS）
    result_code            TEXT        NOT NULL DEFAULT '',                                 -- 结构化结果码或业务拒绝码
    result_summary         TEXT        NOT NULL DEFAULT '',                                 -- 精简可读结果摘要
    result_ref             TEXT        NOT NULL DEFAULT '',                                 -- 关联业务单号或后台任务引用
    claim_token            BIGINT      NOT NULL DEFAULT 0 CHECK (claim_token >= 0),         -- 执行租约令牌（防旧 worker 覆盖）
    owner_instance         TEXT        NOT NULL DEFAULT '',                                 -- 当前或最近执行的实例标识
    owner_region           TEXT        NOT NULL DEFAULT '',                                 -- 当前或最近执行的地区标识
    locked_until           TIMESTAMPTZ,                                                     -- 执行租约过期时间
    processed_at           TIMESTAMPTZ,                                                     -- 业务结果落库完成时间
    last_error             TEXT        NOT NULL DEFAULT '',                                 -- 最近一次执行错误信息
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),                              -- 记录创建时间
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT now(),                              -- 记录最近更新时间

    -- EffectHandler 持久化恢复字段
    effect_key             TEXT,                                                            -- 外部副作用幂等键
    request_digest         TEXT,                                                            -- 外部请求规范摘要
    effect_request         BYTEA,                                                           -- 持久化外部请求快照
    effect_port_id         TEXT,                                                            -- 目标副作用端口标识
    effect_schema_version  INTEGER     CHECK (effect_schema_version IS NULL OR effect_schema_version > 0), -- 外部请求结构版本
    recovery_policy        TEXT        CHECK (                                              -- 外部副作用未明结果恢复策略
        recovery_policy IS NULL OR
        recovery_policy IN ('IDEMPOTENT_QUERY_OR_RETRY', 'PAUSE_FOR_VERIFICATION', 'ALLOW_DUPLICATE_RETRY')
    ),
    next_retry_at          TIMESTAMPTZ,                                                     -- 下一次恢复扫描时间
    recovery_attempt_count INTEGER     NOT NULL DEFAULT 0 CHECK (recovery_attempt_count >= 0), -- 已恢复尝试次数
    external_result_ref    TEXT        NOT NULL DEFAULT '',                                 -- 外部系统返回的确认引用

    PRIMARY KEY (consumer_scope, event_id),

    CONSTRAINT chk_sys_inbox_done_processed_at
        CHECK (status NOT IN ('SUCCEEDED', 'REJECTED') OR processed_at IS NOT NULL),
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

CREATE INDEX idx_sys_inbox_query
    ON sys_inbox (consumer_scope, status, updated_at DESC);

CREATE INDEX idx_sys_inbox_effect_key
    ON sys_inbox (consumer_scope, effect_key)
    WHERE effect_key IS NOT NULL;

CREATE TABLE sys_event_execution_attempt (
    id                UUID        PRIMARY KEY,                                              -- 单次尝试记录唯一标识
    consumer_scope    TEXT        NOT NULL CHECK (btrim(consumer_scope) <> ''),             -- 所属逻辑订阅标识
    event_id          UUID        NOT NULL,                                                 -- 所属事件唯一标识
    attempt_no        INTEGER     NOT NULL CHECK (attempt_no > 0),                          -- 订阅内尝试递增序号
    claim_token       BIGINT      NOT NULL CHECK (claim_token > 0),                         -- 本次尝试持有的租约令牌
    executor_instance TEXT        NOT NULL DEFAULT '',                                      -- 执行实例标识
    executor_region   TEXT        NOT NULL DEFAULT '',                                      -- 执行所在地区标识
    status            TEXT        NOT NULL CHECK (status IN ('STARTED', 'SUCCEEDED', 'REJECTED', 'FAILED', 'UNCERTAIN', 'DUPLICATE')), -- 本次尝试状态
    error_message     TEXT        NOT NULL DEFAULT '',                                      -- 失败或拒绝时的错误详情
    started_at        TIMESTAMPTZ NOT NULL DEFAULT now(),                                   -- 尝试开始时间
    finished_at       TIMESTAMPTZ,                                                          -- 尝试结束时间
    duration_ms       BIGINT      NOT NULL DEFAULT 0 CHECK (duration_ms >= 0),              -- 执行耗时（毫秒）
    CONSTRAINT uq_sys_event_attempt_sequence UNIQUE (consumer_scope, event_id, attempt_no)
);

CREATE INDEX idx_sys_event_attempt_lookup
    ON sys_event_execution_attempt (consumer_scope, event_id, attempt_no DESC);

CREATE TABLE sys_event_receipt_outbox (
    receipt_id        UUID        PRIMARY KEY,                                              -- 回执全局唯一标识
    event_id          UUID        NOT NULL,                                                 -- 对应原事件标识
    event_type        TEXT        NOT NULL CHECK (btrim(event_type) <> ''),                 -- 对应原事件类型
    consumer_scope    TEXT        NOT NULL CHECK (btrim(consumer_scope) <> ''),             -- 产出回执的逻辑订阅标识
    result_revision   BIGINT      NOT NULL CHECK (result_revision > 0),                     -- 结果修订号（与 sys_inbox 对齐）
    outcome           TEXT        NOT NULL CHECK (outcome IN ('SUCCEEDED', 'REJECTED', 'QUARANTINED')), -- 回执结果分类
    result_code       TEXT        NOT NULL DEFAULT '',                                      -- 业务结果码或拒绝码
    result_summary    TEXT        NOT NULL DEFAULT '',                                      -- 结果摘要
    result_ref        TEXT        NOT NULL DEFAULT '',                                      -- 业务单号或任务引用
    source_service    TEXT        NOT NULL CHECK (btrim(source_service) <> ''),             -- 原发布方稳定服务名
    target_subject    TEXT        NOT NULL CHECK (btrim(target_subject) <> ''),             -- 隔离回执控制主题（rcpt.<env>.<source_service>）
    payload_bytes     BYTEA       NOT NULL CHECK (octet_length(payload_bytes) > 0),         -- 回执消息序列化字节
    status            TEXT        NOT NULL DEFAULT 'PENDING'
                                  CHECK (status IN ('PENDING', 'SENDING', 'SENT', 'DEAD')), -- 回执中继状态
    claim_token       BIGINT      NOT NULL DEFAULT 0 CHECK (claim_token >= 0),              -- 回执发送领取令牌
    retry_count       INTEGER     NOT NULL DEFAULT 0 CHECK (retry_count >= 0),              -- 已重试发送次数
    next_retry_at     TIMESTAMPTZ NOT NULL DEFAULT now(),                                   -- 下一次允许重试时间
    locked_until      TIMESTAMPTZ,                                                          -- 当前发送租约过期时间
    last_error        TEXT        NOT NULL DEFAULT '',                                      -- 最近一次发送错误说明
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),                                   -- 回执入库时间（与业务同事务）
    sent_at           TIMESTAMPTZ,                                                          -- 回执投递确认时间

    CONSTRAINT uq_sys_event_receipt_outbox_revision
        UNIQUE (consumer_scope, event_id, result_revision),
    CONSTRAINT chk_sys_event_receipt_outbox_sending
        CHECK (status <> 'SENDING' OR (claim_token > 0 AND locked_until IS NOT NULL)),
    CONSTRAINT chk_sys_event_receipt_outbox_sent
        CHECK (status <> 'SENT' OR sent_at IS NOT NULL)
);

CREATE INDEX idx_sys_event_receipt_outbox_dispatch
    ON sys_event_receipt_outbox (status, next_retry_at, locked_until);

CREATE TABLE sys_event_receipt_received (
    receipt_id        UUID        NOT NULL,                                                 -- 最新已接受的回执唯一标识
    event_id          UUID        NOT NULL,                                                 -- 原发布事件标识
    event_type        TEXT        NOT NULL CHECK (btrim(event_type) <> ''),                 -- 原发布事件类型
    consumer_scope    TEXT        NOT NULL CHECK (btrim(consumer_scope) <> ''),             -- 回执来源逻辑订阅标识
    result_revision   BIGINT      NOT NULL CHECK (result_revision > 0),                     -- 单调修订号（旧修订不可覆盖新结果）
    outcome           TEXT        NOT NULL CHECK (outcome IN ('SUCCEEDED', 'REJECTED', 'QUARANTINED')), -- 已接收的结果分类
    result_code       TEXT        NOT NULL DEFAULT '',                                      -- 业务结果码或拒绝码
    result_summary    TEXT        NOT NULL DEFAULT '',                                      -- 结果摘要
    result_ref        TEXT        NOT NULL DEFAULT '',                                      -- 业务单号或任务引用
    executor_service  TEXT        NOT NULL DEFAULT '',                                      -- 执行消费的服务名
    executor_instance TEXT        NOT NULL DEFAULT '',                                      -- 执行消费的实例标识
    executor_region   TEXT        NOT NULL DEFAULT '',                                      -- 执行消费的地区标识
    occurred_at       TIMESTAMPTZ NOT NULL,                                                 -- 消费侧结果产生时间
    received_at       TIMESTAMPTZ NOT NULL DEFAULT now(),                                   -- 发布侧首次收到时间
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),                                   -- 发布侧最近更新修订时间

    PRIMARY KEY (event_id, consumer_scope)
);

CREATE INDEX idx_sys_event_receipt_received_event
    ON sys_event_receipt_received (event_id, received_at ASC);

CREATE TABLE sys_event_quarantine (
    id                    UUID        PRIMARY KEY,                                          -- 隔离记录唯一标识
    consumer_scope        TEXT        NOT NULL CHECK (btrim(consumer_scope) <> ''),         -- 所属逻辑订阅标识
    target_consumer_scope TEXT        NOT NULL DEFAULT '',                                  -- 定向重放目标订阅标识（可为空）
    recovery_key          TEXT        NOT NULL CHECK (recovery_key ~ '^(event:|origin:).+'), -- 去重恢复键（event:<id> 或 origin:<ref>）
    event_id              UUID,                                                             -- 可解析出的原事件标识（坏消息可为空）
    origin_ref            TEXT        NOT NULL CHECK (btrim(origin_ref) <> ''),             -- Broker 原始流与序号引用
    subject               TEXT        NOT NULL CHECK (btrim(subject) <> ''),                -- 原始投递主题
    raw_payload           BYTEA       NOT NULL,                                             -- 原始消息体字节快照
    safe_headers          JSONB       NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(safe_headers) = 'object'), -- 脱敏后的安全消息头
    payload_digest        TEXT        NOT NULL CHECK (btrim(payload_digest) <> ''),         -- 原始消息体 SHA-256 摘要
    reason_code           TEXT        NOT NULL CHECK (btrim(reason_code) <> ''),            -- 隔离原因分类码
    status                TEXT        NOT NULL                                              -- 当前隔离处理状态
                                      CHECK (status IN ('RETRY_PENDING', 'QUARANTINED', 'RETRYING', 'RESOLVED')),
    failure_count         INTEGER     NOT NULL DEFAULT 1 CHECK (failure_count >= 0),        -- 累计失败次数
    claim_token           BIGINT      NOT NULL DEFAULT 0 CHECK (claim_token >= 0),          -- 重放/处理租约令牌
    locked_until          TIMESTAMPTZ,                                                      -- 当前处理租约过期时间
    next_retry_at         TIMESTAMPTZ,                                                      -- 自动退避重放时间
    last_error            TEXT        NOT NULL DEFAULT '',                                  -- 最近一次错误详情
    last_command_id       UUID,                                                             -- 最近一次人工控制命令标识
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),                               -- 首次隔离时间
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),                               -- 最近更新时间
    resolved_at           TIMESTAMPTZ,                                                      -- 解决或归档时间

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

CREATE TABLE sys_event_quarantine_command (
    id                      UUID        PRIMARY KEY,                                        -- 控制命令唯一标识
    quarantine_id           UUID        NOT NULL REFERENCES sys_event_quarantine (id) ON DELETE RESTRICT, -- 目标隔离记录标识
    target_consumer_scope   TEXT        NOT NULL DEFAULT '',                                -- 定向重放目标订阅标识
    command_idempotency_key TEXT        NOT NULL CHECK (btrim(command_idempotency_key) <> ''), -- 人工操作幂等键
    action                  TEXT        NOT NULL CHECK (action IN ('REDRIVE', 'MARK_RESOLVED')), -- 操作动作（重放/标记解决）
    expected_status         TEXT        NOT NULL                                            -- 乐观并发期望原状态
                                        CHECK (expected_status IN ('RETRY_PENDING', 'QUARANTINED', 'RETRYING', 'RESOLVED')),
    expected_claim_token    BIGINT      NOT NULL CHECK (expected_claim_token >= 0),         -- 乐观并发期望租约令牌
    actor_user_id           TEXT        NOT NULL CHECK (btrim(actor_user_id) <> ''),        -- 发起操作的操作人标识
    reason                  TEXT        NOT NULL CHECK (btrim(reason) <> ''),               -- 操作审计原因说明
    execution_status        TEXT        NOT NULL DEFAULT 'ACCEPTED'
                                        CHECK (execution_status IN ('ACCEPTED', 'SUCCEEDED', 'FAILED')), -- 命令执行状态
    execution_detail        TEXT        NOT NULL DEFAULT '',                                -- 命令执行结果或失败说明
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),                             -- 命令受理时间
    completed_at            TIMESTAMPTZ,                                                    -- 命令执行完成时间

    CONSTRAINT uq_sys_event_quarantine_cmd_idempotency
        UNIQUE (command_idempotency_key)
);

CREATE INDEX idx_sys_event_quarantine_cmd_qid
    ON sys_event_quarantine_command (quarantine_id, created_at DESC);
