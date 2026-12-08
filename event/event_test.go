package event_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/google/uuid"
)

func TestPlainPayloadAndJSONWireContract(t *testing.T) {
	reg := event.NewRegistry()
	if err := reg.Register(event.EventDescriptor{
		EventType:    "sample.user.disabled.v1",
		Domain:       "user",
		EventName:    "disabled",
		MajorVersion: 1,
		Semantics:    event.SemanticsSnapshot,
		ScopePolicy:  event.ScopePolicyTenantOnly,
	}); err != nil {
		t.Fatal(err)
	}
	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          "it_m1",
		ServiceAppID: "firefly_it",
	}, reg,
		event.WithExtensionWhitelist("region"))
	if err != nil {
		t.Fatal(err)
	}
	type snapshot struct {
		UserID string `json:"user_id"`
		Active bool   `json:"active"`
	}
	value := snapshot{
		UserID: "u1",
		Active: false,
	}
	jsonPayload, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	for name, original := range map[string][]byte{
		"ordinary Go struct": jsonPayload,
		"opaque binary":      {0, 0xff, 0xfe, 17},
		"empty payload":      {},
	} {
		t.Run(name, func(t *testing.T) {
			payload := bytes.Clone(original)
			extensions := map[string]string{"region": "cn"}
			prepared, err := builder.Build("sample.user.disabled.v1", payload, event.BuildInput{
				Scope: event.TenantScope("t1"),
				Aggregate: event.AggregateRef{
					Type:    "user",
					ID:      "u1",
					Version: math.MaxInt64,
				},
				Extensions: extensions,
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(payload) > 0 {
				payload[0] ^= 0xff
			}
			extensions["region"] = "changed"
			if !bytes.Equal(prepared.Envelope.Payload, original) || prepared.Envelope.Extensions["region"] != "cn" {
				t.Fatal("builder must own copies of payload and extensions")
			}
			if err := prepared.Validate(); err != nil {
				t.Fatalf("input changes must not affect the encoded snapshot: %v", err)
			}
			decoded, err := event.UnmarshalEnvelope(prepared.EnvelopeBytes)
			if err != nil || !bytes.Equal(decoded.Payload, original) || decoded.AggregateVersion != math.MaxInt64 {
				t.Fatalf("opaque payload / max version roundtrip failed: envelope=%+v err=%v", decoded, err)
			}
			var wire map[string]json.RawMessage
			if err := json.Unmarshal(prepared.EnvelopeBytes, &wire); err != nil {
				t.Fatal(err)
			}
			if string(wire["aggregate_version"]) != `"9223372036854775807"` {
				t.Fatalf("version must be a decimal string to avoid floating point loss: %s", wire["aggregate_version"])
			}
			if name == "ordinary Go struct" {
				var restored snapshot
				if err := json.Unmarshal(decoded.Payload, &restored); err != nil || restored != value {
					t.Fatalf("caller-owned payload codec failed: restored=%+v err=%v", restored, err)
				}
			}
			decoded.AggregateVersion = 0
			if _, err := event.MarshalEnvelope(decoded); !errors.Is(err, event.ErrInvalidAggregateVersion) {
				t.Fatalf("zero ordered version must fail on envelope encoding too: %v", err)
			}
		})
	}
}

func TestUUIDv7Validation(t *testing.T) {
	id, err := event.NewEventID()
	if err != nil {
		t.Fatalf("NewEventID failed: %v", err)
	}
	if err := event.ValidateEventID(id); err != nil {
		t.Fatalf("ValidateEventID(%q) failed: %v", id, err)
	}

	v4 := uuid.New().String()
	cases := []struct {
		name string
		id   string
	}{
		{"empty", ""},
		{"nil uuid", uuid.Nil.String()},
		{"uuidv4", v4},
		{"uppercase", strings.ToUpper(id)},
		{"no hyphens", strings.ReplaceAll(id, "-", "")},
		{"garbage", "not-a-uuid"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := event.ValidateEventID(tc.id); !errors.Is(err, event.ErrInvalidEventID) {
				t.Fatalf("expected ErrInvalidEventID for %q, got %v", tc.id, err)
			}
		})
	}
}

func TestSubjectBuildParseAndInjectionDefense(t *testing.T) {
	validTenant := event.SubjectParts{
		Env:           "it_m1",
		ProviderAppID: "firefly_it",
		Domain:        "user",
		EventName:     "disabled",
		MajorVersion:  1,
		Scope:         event.TenantScope("tenant-001"),
	}
	sub, err := event.BuildSubject(validTenant)
	if err != nil {
		t.Fatalf("BuildSubject tenant failed: %v", err)
	}
	if want := "evt.it_m1.firefly_it.user.disabled.v1.tenant-001"; sub != want {
		t.Fatalf("got %q, want %q", sub, want)
	}
	parsed, err := event.ParseSubject(sub)
	if err != nil {
		t.Fatalf("ParseSubject failed: %v", err)
	}
	if parsed.Env != "it_m1" || parsed.ProviderAppID != "firefly_it" || parsed.Domain != "user" ||
		parsed.EventName != "disabled" || parsed.MajorVersion != 1 || parsed.Scope.IsGlobal() ||
		parsed.Scope.TenantID() != "tenant-001" {
		t.Fatalf("unexpected parsed subject: %+v", parsed)
	}

	validGlobal := validTenant
	validGlobal.Scope = event.GlobalScope()
	globalSub, err := event.BuildSubject(validGlobal)
	if err != nil {
		t.Fatalf("BuildSubject global failed: %v", err)
	}
	if want := "evt.it_m1.firefly_it.user.disabled.v1._global"; globalSub != want {
		t.Fatalf("got %q, want %q", globalSub, want)
	}
	parsedGlobal, err := event.ParseSubject(globalSub)
	if err != nil {
		t.Fatalf("ParseSubject global failed: %v", err)
	}
	if !parsedGlobal.Scope.IsGlobal() || parsedGlobal.Scope.TenantID() != "" {
		t.Fatalf("expected global scope, got %+v", parsedGlobal.Scope)
	}

	// 未显式声明作用域必须报错，禁止静默降级为 global。
	missingScope := validTenant
	missingScope.Scope = event.Scope{}
	if _, err := event.BuildSubject(missingScope); !errors.Is(err, event.ErrScopeRequired) {
		t.Fatalf("expected ErrScopeRequired, got %v", err)
	}

	// 租户保留词与非法注入拒绝。
	badTenants := []string{"", "global", "GLOBAL", "_global", "_internal", "a.b", "a*", "a>", "a b", "a\tb"}
	for _, bad := range badTenants {
		p := validTenant
		p.Scope = event.TenantScope(bad)
		if _, err := event.BuildSubject(p); !errors.Is(err, event.ErrInvalidTenantID) {
			t.Fatalf("expected ErrInvalidTenantID for tenant %q, got %v", bad, err)
		}
	}

	// 槽位注入点号、通配符、空白与非法版本拒绝。
	badSubjects := []string{
		"",
		"evt.it_m1.firefly_it.user.disabled.v1", // 6 槽位
		"evt.it_m1.firefly_it.user.disabled.v1.t1.extra", // 8 槽位
		"msg.it_m1.firefly_it.user.disabled.v1.t1",       // 非 evt 前缀
		"evt.it_m1.firefly_it.user.*.v1.t1",              // 通配符 *
		"evt.it_m1.firefly_it.user.>.v1.t1",              // 通配符 >
		"evt.it_m1.firefly_it.user.disabled.v0.t1",       // v0 非法
		"evt.it_m1.firefly_it.user.disabled.v01.t1",      // 前导零非法
		"evt.it_m1.firefly_it.user.disabled.1.t1",        // 缺少 v 前缀
		"evt.it m1.firefly_it.user.disabled.v1.t1",       // 含空白
		"evt.it_m1.firefly_it.user.disabled.v1.global",   // global 非合法租户
	}
	for _, raw := range badSubjects {
		if _, err := event.ParseSubject(raw); !errors.Is(err, event.ErrInvalidSubject) {
			t.Fatalf("ParseSubject(%q) expected ErrInvalidSubject, got %v", raw, err)
		}
	}

	// 槽位自身包含点号/通配符/空白。
	for _, badSlot := range []string{"a.b", "a*", "a>", "a b", "Upper", "_lead"} {
		p := validTenant
		p.Domain = badSlot
		if _, err := event.BuildSubject(p); !errors.Is(err, event.ErrInvalidSubject) {
			t.Fatalf("BuildSubject with bad domain %q expected ErrInvalidSubject, got %v", badSlot, err)
		}
	}
}

func TestDescriptorRegistryConflictsAndCapabilities(t *testing.T) {
	reg := event.NewRegistry()

	snapshotDesc := event.EventDescriptor{
		EventType:            "lhdht.user.disabled.v1",
		MajorVersion:         1,
		Domain:               "user",
		EventName:            "disabled",
		Semantics:            event.SemanticsSnapshot,
		ScopePolicy:          event.ScopePolicyTenantOnly,
		AggregateType:        "app_user",
		MinAggregateKeyParts: 2,
	}
	if err := reg.Register(snapshotDesc); err != nil {
		t.Fatalf("register snapshot descriptor failed: %v", err)
	}

	// 重复注册相同事件描述必须拒绝。
	if err := reg.Register(snapshotDesc); !errors.Is(err, event.ErrDuplicateDescriptor) {
		t.Fatalf("expected ErrDuplicateDescriptor, got %v", err)
	}

	// 同一 event_type 的不同描述必须拒绝。
	conflictType := snapshotDesc
	conflictType.SchemaDigest = "different-schema"
	if err := reg.Register(conflictType); !errors.Is(err, event.ErrDescriptorConflict) {
		t.Fatalf("expected ErrDescriptorConflict on event_type, got %v", err)
	}

	// 不同事件类型映射到相同 (domain, event_name, major_version) 路由必须拒绝。
	conflictRoute := snapshotDesc
	conflictRoute.EventType = "other.user.disabled.v1"
	if err := reg.Register(conflictRoute); !errors.Is(err, event.ErrDescriptorConflict) {
		t.Fatalf("expected ErrDescriptorConflict on route, got %v", err)
	}

	// 路由与 event_type 不一致、版本 0、缺失 ScopePolicy 必须拒绝。
	invalidDescs := []event.EventDescriptor{
		{

			EventType:    "lhdht.user.updated.v1",
			MajorVersion: 0,
			Domain:       "user",
			EventName:    "updated",
			Semantics:    event.SemanticsSnapshot,
			ScopePolicy:  event.ScopePolicyTenantOnly,
		},
		{

			EventType:    "lhdht.user.created.v1",
			MajorVersion: 1,
			Domain:       "user",
			EventName:    "updated",
			Semantics:    event.SemanticsSnapshot,
			ScopePolicy:  event.ScopePolicyTenantOnly,
		},
		{

			EventType:    "lhdht.user.updated.v1",
			MajorVersion: 1,
			Domain:       "user",
			EventName:    "updated",
			Semantics:    event.SemanticsSnapshot,
		},
	}
	for _, d := range invalidDescs {
		if err := reg.Register(d); !errors.Is(err, event.ErrInvalidDescriptor) {
			t.Fatalf("expected ErrInvalidDescriptor for %+v, got %v", d, err)
		}
	}

	// 注册 DELTA 与 INVALIDATION 描述（保留语义描述，订阅门控由 ValidateSubscription 把关）。
	if err := reg.Register(event.EventDescriptor{
		EventType:    "lhdht.role.grant_changed.v1",
		MajorVersion: 1,
		Domain:       "role",
		EventName:    "grant_changed",
		Semantics:    event.SemanticsDelta,
		ScopePolicy:  event.ScopePolicyTenantOnly,
	}); err != nil {
		t.Fatalf("register delta descriptor failed: %v", err)
	}
	if err := reg.Register(event.EventDescriptor{
		EventType:    "lhdht.policy.invalidated.v1",
		MajorVersion: 1,
		Domain:       "policy",
		EventName:    "invalidated",
		Semantics:    event.SemanticsInvalidation,
		ScopePolicy:  event.ScopePolicyAny,
	}); err != nil {
		t.Fatalf("register invalidation descriptor failed: %v", err)
	}

	// 1. SNAPSHOT + TRANSACTIONAL + MaxDeliver=-1（M1 首批可用路径）通过。
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "authz.user_projection",
		EventType:     "lhdht.user.disabled.v1",
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities: event.SubscriptionCapabilities{
			MaxDeliver: -1,
		},
	}); err != nil {
		t.Fatalf("expected SNAPSHOT subscription accepted, got %v", err)
	}

	// 2. DELTA 在 M1 明确拒绝（即便调用方自称有恢复器）。
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "authz.role_delta",
		EventType:     "lhdht.role.grant_changed.v1",
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities: event.SubscriptionCapabilities{
			HasDeltaGapRecovery: true,
			MaxDeliver:          -1,
		},
	}); !errors.Is(err, event.ErrUnsupportedSemantics) {
		t.Fatalf("expected ErrUnsupportedSemantics for DELTA in M1, got %v", err)
	}

	// 3. INVALIDATION 缺少水位快照端口时必须拒绝；补齐后允许。
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "authz.policy_sync",
		EventType:     "lhdht.policy.invalidated.v1",
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities: event.SubscriptionCapabilities{
			MaxDeliver: -1,
		},
	}); !errors.Is(err, event.ErrMissingCapability) {
		t.Fatalf("expected ErrMissingCapability for INVALIDATION without snapshot port, got %v", err)
	}
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "authz.policy_sync",
		EventType:     "lhdht.policy.invalidated.v1",
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities: event.SubscriptionCapabilities{
			HasWatermarkedSnapshotPort: true,
			MaxDeliver:                 -1,
		},
	}); err != nil {
		t.Fatalf("expected INVALIDATION with watermarked snapshot port accepted, got %v", err)
	}

	// 4. EffectHandler 缺少结果分类/恢复策略/恢复执行器任一项必须拒绝。
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "notify.email",
		EventType:     "lhdht.user.disabled.v1",
		HandlerMode:   event.HandlerModeEffect,
		Capabilities: event.SubscriptionCapabilities{
			HasEffectResultClassifier: true,
			HasEffectRecoveryPolicy:   true,
			HasEffectRecoveryExecutor: false,
			MaxDeliver:                -1,
		},
	}); !errors.Is(err, event.ErrMissingCapability) {
		t.Fatalf("expected ErrMissingCapability for incomplete EFFECT handler, got %v", err)
	}

	// 5. 有限 MaxDeliver 缺少 advisory 持久化接收或原消息恢复必须拒绝。
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "authz.user_projection",
		EventType:     "lhdht.user.disabled.v1",
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities: event.SubscriptionCapabilities{
			MaxDeliver:                      5,
			HasPersistentMaxDeliverAdvisory: true,
			HasOriginalMessageRecovery:      false,
		},
	}); !errors.Is(err, event.ErrMissingCapability) {
		t.Fatalf("expected ErrMissingCapability for finite MaxDeliver without recovery, got %v", err)
	}
}

func TestEnvelopeRoundTripBoundariesAndExtensions(t *testing.T) {
	reg := event.NewRegistry()
	desc := event.EventDescriptor{
		EventType:            "lhdht.user.disabled.v1",
		MajorVersion:         1,
		Domain:               "user",
		EventName:            "disabled",
		Semantics:            event.SemanticsSnapshot,
		ScopePolicy:          event.ScopePolicyTenantOnly,
		AggregateType:        "app_user",
		MinAggregateKeyParts: 2,
	}
	if err := reg.Register(desc); err != nil {
		t.Fatalf("register failed: %v", err)
	}

	// 白名单配置本身也必须拦截敏感头。
	if _, err := event.NewBuilder(
		event.ProducerIdentity{
			Env:          "it_m1",
			ServiceAppID: "firefly_it",
		},
		reg,
		event.WithExtensionWhitelist("x-firefly-authz-sign"),
	); !errors.Is(err, event.ErrSensitiveExtensionRejected) {
		t.Fatalf("expected ErrSensitiveExtensionRejected for sensitive whitelist entry, got %v", err)
	}

	fixedNow := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	builder, err := event.NewBuilder(
		event.ProducerIdentity{
			Env:          "it_m1",
			ServiceAppID: "firefly_it",
		},
		reg,
		event.WithExtensionWhitelist("region", "source_channel"),
		event.WithClock(func() time.Time { return fixedNow }),
	)
	if err != nil {
		t.Fatalf("NewBuilder failed: %v", err)
	}

	payloadMsg := []byte("user-disabled-snapshot-v12")
	prepared, err := builder.Build("lhdht.user.disabled.v1", payloadMsg, event.BuildInput{
		Scope: event.TenantScope("tenant_alpha"),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			ID:      "app-console:user-42",
			Version: 12,
		},
		Attribution: event.Attribution{
			InvokeAppID:   "gateway-web",
			ActorUserID:   "admin-001",
			TraceID:       "0123456789abcdef0123456789abcdef",
			SpanID:        "0123456789abcdef",
			CorrelationID: "corr-99",
			CausationID:   "cmd-88",
		},
		Extensions: map[string]string{
			"region": "cn-northwest",
		},
	})
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	if wantSub := "evt.it_m1.firefly_it.user.disabled.v1.tenant_alpha"; prepared.Subject != wantSub {
		t.Fatalf("unexpected subject: got %q want %q", prepared.Subject, wantSub)
	}
	if err := event.ValidateEventID(prepared.EventID); err != nil {
		t.Fatalf("invalid generated event_id: %v", err)
	}

	// Envelope JSON 与原始领域字节往返校验。
	decoded, err := event.UnmarshalEnvelope(prepared.EnvelopeBytes)
	if err != nil {
		t.Fatalf("UnmarshalEnvelope failed: %v", err)
	}
	if decoded.EventID != prepared.EventID ||
		decoded.EventType != "lhdht.user.disabled.v1" ||
		decoded.SpecVersion != event.SpecVersionV1 ||
		decoded.SourceAppID != "firefly_it" ||
		decoded.InvokeAppID != "gateway-web" ||
		decoded.ActorUserID != "admin-001" ||
		decoded.TenantID != "tenant_alpha" ||
		decoded.AggregateType != "app_user" ||
		decoded.AggregateID != "app-console:user-42" ||
		decoded.AggregateVersion != 12 ||
		decoded.OccurredAtMs != fixedNow.UnixMilli() ||
		decoded.Extensions["region"] != "cn-northwest" {
		t.Fatalf("envelope round-trip mismatch: %+v", decoded)
	}

	if string(decoded.Payload) != "user-disabled-snapshot-v12" {
		t.Fatalf("payload mismatch: got %q", decoded.Payload)
	}

	// 绑定核验：正常通过，篡改 tenant_id 或 source_app_id 必须报错。
	registeredDesc, err := reg.LookupByEventType("lhdht.user.disabled.v1")
	if err != nil {
		t.Fatalf("LookupByEventType failed: %v", err)
	}
	if err := event.ValidateEnvelopeBinding(decoded, registeredDesc, prepared.Subject); err != nil {
		t.Fatalf("ValidateEnvelopeBinding failed: %v", err)
	}
	decoded.TenantID = "tenant_other"
	if err := event.ValidateEnvelopeBinding(decoded, registeredDesc, prepared.Subject); !errors.Is(err, event.ErrEnvelopeMismatch) {
		t.Fatalf("expected ErrEnvelopeMismatch on forged tenant_id, got %v", err)
	}

	// 未注册消息必须拒绝。
	if _, err := builder.Build("lhdht.user.unregistered.v1", []byte("unknown"), event.BuildInput{
		Scope: event.TenantScope("tenant_alpha"),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			ID:      "a:b",
			Version: 1,
		},
	}); !errors.Is(err, event.ErrUnregisteredEvent) {
		t.Fatalf("expected ErrUnregisteredEvent, got %v", err)
	}

	// 聚合键缺失隔离维度必须拒绝。
	if _, err := builder.Build("lhdht.user.disabled.v1", payloadMsg, event.BuildInput{
		Scope: event.TenantScope("tenant_alpha"),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			ID:      "user-42",
			Version: 1,
		},
	}); !errors.Is(err, event.ErrInvalidAggregate) {
		t.Fatalf("expected ErrInvalidAggregate for missing app dimension, got %v", err)
	}

	// 顺序事件 aggregate_version = 0 必须拒绝。
	if _, err := builder.Build("lhdht.user.disabled.v1", payloadMsg, event.BuildInput{
		Scope: event.TenantScope("tenant_alpha"),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			ID:      "app:user-42",
			Version: 0,
		},
	}); !errors.Is(err, event.ErrInvalidAggregateVersion) {
		t.Fatalf("expected ErrInvalidAggregateVersion for version=0, got %v", err)
	}

	// 超出 PG BIGINT 上限（math.MaxInt64）必须拒绝，禁止静默溢出。
	if _, err := builder.Build("lhdht.user.disabled.v1", payloadMsg, event.BuildInput{
		Scope: event.TenantScope("tenant_alpha"),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			ID:      "app:user-42",
			Version: uint64(math.MaxInt64) + 1,
		},
	}); !errors.Is(err, event.ErrVersionOverflow) {
		t.Fatalf("expected ErrVersionOverflow, got %v", err)
	}
	if _, err := event.FromSignedVersion(-1); !errors.Is(err, event.ErrInvalidAggregateVersion) {
		t.Fatalf("expected ErrInvalidAggregateVersion for negative signed version, got %v", err)
	}

	// 非白名单扩展与在线敏感头拒绝。
	if _, err := builder.Build("lhdht.user.disabled.v1", payloadMsg, event.BuildInput{
		Scope: event.TenantScope("tenant_alpha"),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			ID:      "app:user-42",
			Version: 1,
		},
		Extensions: map[string]string{"arbitrary_header": "x"},
	}); !errors.Is(err, event.ErrExtensionNotAllowed) {
		t.Fatalf("expected ErrExtensionNotAllowed, got %v", err)
	}
	for _, sensitiveKey := range []string{"authorization", "x-firefly-authz-sign", "x-firefly-user-authority", "access_token", "client_secret"} {
		if _, err := builder.Build("lhdht.user.disabled.v1", payloadMsg, event.BuildInput{
			Scope: event.TenantScope("tenant_alpha"),
			Aggregate: event.AggregateRef{
				Type:    "app_user",
				ID:      "app:user-42",
				Version: 1,
			},
			Extensions: map[string]string{
				sensitiveKey: "secret-val",
			},
		}); !errors.Is(err, event.ErrSensitiveExtensionRejected) {
			t.Fatalf("expected ErrSensitiveExtensionRejected for %q, got %v", sensitiveKey, err)
		}
	}

	// 禁止在仅租户事件上使用全局作用域。
	if _, err := builder.Build("lhdht.user.disabled.v1", payloadMsg, event.BuildInput{
		Scope: event.GlobalScope(),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			ID:      "app:user-42",
			Version: 1,
		},
	}); !errors.Is(err, event.ErrScopeRequired) {
		t.Fatalf("expected ErrScopeRequired when global scope forbidden, got %v", err)
	}
}

func TestSagaCommandAndReplySemanticsGates(t *testing.T) {
	reg := event.NewRegistry()
	cmdDesc := event.EventDescriptor{
		EventType:     "demo.saga.step_cmd.v1",
		MajorVersion:  1,
		Domain:        "saga",
		EventName:     "step_cmd",
		Semantics:     event.SemanticsCommand,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: "saga_step",
	}
	replyDesc := event.EventDescriptor{
		EventType:     "demo.saga.step_reply.v1",
		MajorVersion:  1,
		Domain:        "saga",
		EventName:     "step_reply",
		Semantics:     event.SemanticsReply,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: "saga_step",
	}
	if err := reg.Register(cmdDesc); err != nil {
		t.Fatalf("register command descriptor: %v", err)
	}
	if err := reg.Register(replyDesc); err != nil {
		t.Fatalf("register reply descriptor: %v", err)
	}

	// COMMAND 缺少 HasSagaArbitration 必须拒绝。
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "demo.participant",
		EventType:     cmdDesc.EventType,
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities:  event.SubscriptionCapabilities{MaxDeliver: -1},
	}); !errors.Is(err, event.ErrMissingCapability) {
		t.Fatalf("expected ErrMissingCapability for COMMAND without HasSagaArbitration, got %v", err)
	}

	// REPLY 缺少 HasSagaOrchestrator 必须拒绝。
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "demo.orchestrator",
		EventType:     replyDesc.EventType,
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities:  event.SubscriptionCapabilities{MaxDeliver: -1},
	}); !errors.Is(err, event.ErrMissingCapability) {
		t.Fatalf("expected ErrMissingCapability for REPLY without HasSagaOrchestrator, got %v", err)
	}

	// 具备对应能力后放行。
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "demo.participant",
		EventType:     cmdDesc.EventType,
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities:  event.SubscriptionCapabilities{HasSagaArbitration: true, MaxDeliver: -1},
	}); err != nil {
		t.Fatalf("expected COMMAND with HasSagaArbitration accepted, got %v", err)
	}
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "demo.orchestrator",
		EventType:     replyDesc.EventType,
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities:  event.SubscriptionCapabilities{HasSagaOrchestrator: true, MaxDeliver: -1},
	}); err != nil {
		t.Fatalf("expected REPLY with HasSagaOrchestrator accepted, got %v", err)
	}
}
