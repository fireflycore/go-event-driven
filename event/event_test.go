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
		EventType:   "sample.user.v1.disabled",
		Semantics:   event.SemanticsSnapshot,
		ScopePolicy: event.ScopePolicyTenantOnly,
	}); err != nil {
		t.Fatal(err)
	}
	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          "it_m1",
		ServiceAppId: "firefly_it",
	}, reg,
		event.WithExtensionWhitelist("region"))
	if err != nil {
		t.Fatal(err)
	}
	type snapshot struct {
		UserId string `json:"user_id"`
		Active bool   `json:"active"`
	}
	value := snapshot{
		UserId: "u1",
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
			prepared, err := builder.Build("sample.user.v1.disabled", payload, event.BuildInput{
				Scope: event.TenantScope("t1"),
				Aggregate: event.AggregateRef{
					Type:    "user",
					Id:      "u1",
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
			// SNAPSHOT 描述符绑定核验仍严格拒绝 0 版本，APPEND_FACT 则允许 0 版本。
			desc, err := reg.LookupByEventType("sample.user.v1.disabled")
			if err != nil {
				t.Fatal(err)
			}
			decoded.AggregateVersion = 0
			if err := event.ValidateEnvelopeBinding(decoded, desc, prepared.Subject); !errors.Is(err, event.ErrInvalidAggregateVersion) {
				t.Fatalf("zero ordered version must fail on SNAPSHOT binding validation: %v", err)
			}
		})
	}
}

func TestUUIDv7Validation(t *testing.T) {
	id, err := event.NewEventId()
	if err != nil {
		t.Fatalf("NewEventId failed: %v", err)
	}
	if err := event.ValidateEventId(id); err != nil {
		t.Fatalf("ValidateEventId(%q) failed: %v", id, err)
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
			if err := event.ValidateEventId(tc.id); !errors.Is(err, event.ErrInvalidEventId) {
				t.Fatalf("expected ErrInvalidEventId for %q, got %v", tc.id, err)
			}
		})
	}
}

func TestSubjectBuildParseAndInjectionDefense(t *testing.T) {
	validTenant := event.SubjectParts{
		Env:       "it_m1",
		EventType: "lhdht.user.v1.disabled",
		Scope:     event.TenantScope("tenant-001"),
	}
	sub, err := event.BuildSubject(validTenant)
	if err != nil {
		t.Fatalf("BuildSubject tenant failed: %v", err)
	}
	if want := "evt.it_m1.lhdht.user.v1.disabled.tenant-001"; sub != want {
		t.Fatalf("got %q, want %q", sub, want)
	}
	parsed, err := event.ParseSubject(sub)
	if err != nil {
		t.Fatalf("ParseSubject failed: %v", err)
	}
	if parsed.Env != "it_m1" || parsed.EventType != "lhdht.user.v1.disabled" || parsed.Scope.IsGlobal() ||
		parsed.Scope.TenantId() != "tenant-001" {
		t.Fatalf("unexpected parsed subject: %+v", parsed)
	}

	validGlobal := validTenant
	validGlobal.Scope = event.GlobalScope()
	globalSub, err := event.BuildSubject(validGlobal)
	if err != nil {
		t.Fatalf("BuildSubject global failed: %v", err)
	}
	if want := "evt.it_m1.lhdht.user.v1.disabled._global"; globalSub != want {
		t.Fatalf("got %q, want %q", globalSub, want)
	}
	parsedGlobal, err := event.ParseSubject(globalSub)
	if err != nil {
		t.Fatalf("ParseSubject global failed: %v", err)
	}
	if !parsedGlobal.Scope.IsGlobal() || parsedGlobal.Scope.TenantId() != "" {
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
		if _, err := event.BuildSubject(p); !errors.Is(err, event.ErrInvalidTenantId) {
			t.Fatalf("expected ErrInvalidTenantId for tenant %q, got %v", bad, err)
		}
	}

	// 槽位注入点号、通配符、空白与非法版本拒绝。
	badSubjects := []string{
		"",
		"evt.it_m1.lhdht.user.v1.disabled", // 6 槽位
		"evt.it_m1.lhdht.user.v1.disabled.t1.extra",    // 8 槽位
		"msg.it_m1.lhdht.user.v1.disabled.t1",          // 非 evt 前缀
		"evt.it_m1.lhdht.user.v1.*.t1",                 // 通配符 *
		"evt.it_m1.lhdht.user.v1.>.t1",                 // 通配符 >
		"evt.it_m1.lhdht.user.disabled.v1.t1",          // 旧版路由
		"evt.it_m1.lhdht.user.v4294967296.disabled.t1", // 超过 uint32
		"evt.it_m1.lhdht.user.v0.disabled.t1",          // v0 非法
		"evt.it_m1.lhdht.user.v01.disabled.t1",         // 前导零非法
		"evt.it_m1.lhdht.user.1.disabled.t1",           // 缺少 v 前缀
		"evt.it m1.lhdht.user.v1.disabled.t1",          // 含空白
		"evt.it_m1.lhdht.user.v1.disabled.global",      // global 非合法租户
	}
	for _, raw := range badSubjects {
		if _, err := event.ParseSubject(raw); !errors.Is(err, event.ErrInvalidSubject) {
			t.Fatalf("ParseSubject(%q) expected ErrInvalidSubject, got %v", raw, err)
		}
	}

	// 槽位自身包含点号/通配符/空白。
	for _, badSlot := range []string{"a.b", "a*", "a>", "a b", "Upper", "_lead"} {
		p := validTenant
		p.EventType = "lhdht." + badSlot + ".v1.disabled"
		if _, err := event.BuildSubject(p); !errors.Is(err, event.ErrInvalidSubject) {
			t.Fatalf("BuildSubject with bad domain %q expected ErrInvalidSubject, got %v", badSlot, err)
		}
	}
}

// 同一契约跨部署时保持订阅主题，回执仍能按当次发布方寻址。
func TestContractRouteIndependentOfSourceAppId(t *testing.T) {
	desc := event.EventDescriptor{
		EventType:   "lhdht.app.v2.authorization_changed",
		Semantics:   event.SemanticsSnapshot,
		ScopePolicy: event.ScopePolicyTenantOnly,
	}
	reg := event.NewRegistry()
	if err := reg.Register(desc); err != nil {
		t.Fatal(err)
	}
	for _, source := range []string{"app_first", "app_second"} {
		builder, err := event.NewBuilder(event.ProducerIdentity{Env: "prod", ServiceAppId: source}, reg)
		if err != nil {
			t.Fatal(err)
		}
		prepared, err := builder.Build(desc.EventType, []byte("snapshot"), event.BuildInput{
			Scope:     event.TenantScope("tenant"),
			Aggregate: event.AggregateRef{Type: "app_authorization", Id: "a:b", Version: 1},
		})
		if err != nil {
			t.Fatal(err)
		}
		if prepared.Subject != "evt.prod.lhdht.app.v2.authorization_changed.tenant" ||
			prepared.Envelope.SourceAppId != source || prepared.Envelope.PayloadVersion != "v2" {
			t.Fatalf("unexpected contract or identity: %s, %+v", prepared.Subject, prepared.Envelope)
		}
		if err := event.ValidateEnvelopeBinding(prepared.Envelope, desc, prepared.Subject); err != nil {
			t.Fatal(err)
		}
	}
}

func TestEnvelopeContractVersion(t *testing.T) {
	id, err := event.NewEventId()
	if err != nil {
		t.Fatal(err)
	}
	env := event.Envelope{
		EventId: id, EventType: "lhdht.app.v2.authorization_changed",
		SpecVersion: event.SpecVersionV1, SourceAppId: "app",
		AggregateType: "app_authorization", AggregateId: "a:b", AggregateVersion: 7,
		OccurredAtMs: time.Now().UnixMilli(),
	}
	if err := event.ValidateEnvelope(&env); err != nil {
		t.Fatalf("omitted payload version: %v", err)
	}
	env.PayloadVersion = "v1"
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := event.UnmarshalEnvelope(raw); !errors.Is(err, event.ErrEnvelopeMismatch) {
		t.Errorf("conflicting payload version: %v", err)
	}
	env.EventType = "lhdht.app.authorization_changed"
	if _, err := event.MarshalEnvelope(&env); !errors.Is(err, event.ErrInvalidDescriptor) {
		t.Errorf("missing contract version: %v", err)
	}
}

func TestDescriptorRegistryConflictsAndCapabilities(t *testing.T) {
	reg := event.NewRegistry()

	snapshotDesc := event.EventDescriptor{
		EventType:            "lhdht.user.v1.disabled",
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

	// 完整命名空间参与路由，其他产品的同名事件可以独立注册。
	other := snapshotDesc
	other.EventType = "other.user.v1.disabled"
	if err := reg.Register(other); err != nil {
		t.Fatal(err)
	}

	// 非法版本、缺少产品名、缺失 ScopePolicy 必须拒绝。
	invalidDescs := []event.EventDescriptor{
		{
			EventType:   "lhdht.user.v0.updated",
			Semantics:   event.SemanticsSnapshot,
			ScopePolicy: event.ScopePolicyTenantOnly,
		},
		{
			EventType:   "user.v1.created",
			Semantics:   event.SemanticsSnapshot,
			ScopePolicy: event.ScopePolicyTenantOnly,
		},
		{
			EventType: "lhdht.user.v1.updated",
			Semantics: event.SemanticsSnapshot,
		},
	}
	for _, d := range invalidDescs {
		if err := reg.Register(d); !errors.Is(err, event.ErrInvalidDescriptor) {
			t.Fatalf("expected ErrInvalidDescriptor for %+v, got %v", d, err)
		}
	}

	// 注册 DELTA 与 INVALIDATION 描述（保留语义描述，订阅门控由 ValidateSubscription 把关）。
	if err := reg.Register(event.EventDescriptor{
		EventType:   "lhdht.role.v1.grant_changed",
		Semantics:   event.SemanticsDelta,
		ScopePolicy: event.ScopePolicyTenantOnly,
	}); err != nil {
		t.Fatalf("register delta descriptor failed: %v", err)
	}
	if err := reg.Register(event.EventDescriptor{
		EventType:   "lhdht.policy.v1.invalidated",
		Semantics:   event.SemanticsInvalidation,
		ScopePolicy: event.ScopePolicyAny,
	}); err != nil {
		t.Fatalf("register invalidation descriptor failed: %v", err)
	}

	// 1. SNAPSHOT + TRANSACTIONAL + MaxDeliver=-1（M1 首批可用路径）通过。
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "authz.user_projection",
		EventType:     "lhdht.user.v1.disabled",
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities: event.SubscriptionCapabilities{
			MaxDeliver: -1,
		},
	}); err != nil {
		t.Fatalf("expected SNAPSHOT subscription accepted, got %v", err)
	}

	// 2. DELTA 缺少缺口恢复能力时拒绝；声明后允许。
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "authz.role_delta",
		EventType:     "lhdht.role.v1.grant_changed",
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities: event.SubscriptionCapabilities{
			MaxDeliver: -1,
		},
	}); !errors.Is(err, event.ErrMissingCapability) {
		t.Fatalf("expected ErrMissingCapability for DELTA without gap recovery, got %v", err)
	}
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "authz.role_delta",
		EventType:     "lhdht.role.v1.grant_changed",
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities: event.SubscriptionCapabilities{
			HasDeltaGapRecovery: true,
			MaxDeliver:          -1,
		},
	}); err != nil {
		t.Fatalf("expected DELTA with gap recovery accepted, got %v", err)
	}

	// 3. INVALIDATION 缺少水位快照端口时必须拒绝；补齐后允许。
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "authz.policy_sync",
		EventType:     "lhdht.policy.v1.invalidated",
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities: event.SubscriptionCapabilities{
			MaxDeliver: -1,
		},
	}); !errors.Is(err, event.ErrMissingCapability) {
		t.Fatalf("expected ErrMissingCapability for INVALIDATION without snapshot port, got %v", err)
	}
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "authz.policy_sync",
		EventType:     "lhdht.policy.v1.invalidated",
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
		EventType:     "lhdht.user.v1.disabled",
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
		EventType:     "lhdht.user.v1.disabled",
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
		EventType:            "lhdht.user.v1.disabled",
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
			ServiceAppId: "firefly_it",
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
			ServiceAppId: "firefly_it",
		},
		reg,
		event.WithExtensionWhitelist("region", "source_channel"),
		event.WithClock(func() time.Time { return fixedNow }),
	)
	if err != nil {
		t.Fatalf("NewBuilder failed: %v", err)
	}

	payloadMsg := []byte("user-disabled-snapshot-v12")
	prepared, err := builder.Build("lhdht.user.v1.disabled", payloadMsg, event.BuildInput{
		Scope: event.TenantScope("tenant_alpha"),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			Id:      "app-console:user-42",
			Version: 12,
		},
		Attribution: event.Attribution{
			InvokeAppId:   "gateway-web",
			ActorUserId:   "admin-001",
			TraceId:       "0123456789abcdef0123456789abcdef",
			SpanId:        "0123456789abcdef",
			CorrelationId: "corr-99",
			CausationId:   "cmd-88",
		},
		Extensions: map[string]string{
			"region": "cn-northwest",
		},
	})
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	if wantSub := "evt.it_m1.lhdht.user.v1.disabled.tenant_alpha"; prepared.Subject != wantSub {
		t.Fatalf("unexpected subject: got %q want %q", prepared.Subject, wantSub)
	}
	if err := event.ValidateEventId(prepared.EventId); err != nil {
		t.Fatalf("invalid generated event_id: %v", err)
	}

	// Envelope JSON 与原始领域字节往返校验。
	decoded, err := event.UnmarshalEnvelope(prepared.EnvelopeBytes)
	if err != nil {
		t.Fatalf("UnmarshalEnvelope failed: %v", err)
	}
	if decoded.EventId != prepared.EventId ||
		decoded.EventType != "lhdht.user.v1.disabled" ||
		decoded.SpecVersion != event.SpecVersionV1 ||
		decoded.SourceAppId != "firefly_it" ||
		decoded.InvokeAppId != "gateway-web" ||
		decoded.ActorUserId != "admin-001" ||
		decoded.TenantId != "tenant_alpha" ||
		decoded.AggregateType != "app_user" ||
		decoded.AggregateId != "app-console:user-42" ||
		decoded.AggregateVersion != 12 ||
		decoded.OccurredAtMs != fixedNow.UnixMilli() ||
		decoded.Extensions["region"] != "cn-northwest" {
		t.Fatalf("envelope round-trip mismatch: %+v", decoded)
	}

	if string(decoded.Payload) != "user-disabled-snapshot-v12" {
		t.Fatalf("payload mismatch: got %q", decoded.Payload)
	}

	// 绑定核验：正常通过，篡改 tenant_id 或契约命名空间 必须报错。
	registeredDesc, err := reg.LookupByEventType("lhdht.user.v1.disabled")
	if err != nil {
		t.Fatalf("LookupByEventType failed: %v", err)
	}
	if err := event.ValidateEnvelopeBinding(decoded, registeredDesc, prepared.Subject); err != nil {
		t.Fatalf("ValidateEnvelopeBinding failed: %v", err)
	}
	if err := event.ValidateEnvelopeBinding(decoded, registeredDesc, "evt.it_m1.other.user.v1.disabled.tenant_alpha"); !errors.Is(err, event.ErrEnvelopeMismatch) {
		t.Fatalf("expected ErrEnvelopeMismatch on wrong namespace, got %v", err)
	}
	decoded.TenantId = "tenant_other"
	if err := event.ValidateEnvelopeBinding(decoded, registeredDesc, prepared.Subject); !errors.Is(err, event.ErrEnvelopeMismatch) {
		t.Fatalf("expected ErrEnvelopeMismatch on forged tenant_id, got %v", err)
	}

	// 未注册消息必须拒绝。
	if _, err := builder.Build("lhdht.user.v1.unregistered", []byte("unknown"), event.BuildInput{
		Scope: event.TenantScope("tenant_alpha"),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			Id:      "a:b",
			Version: 1,
		},
	}); !errors.Is(err, event.ErrUnregisteredEvent) {
		t.Fatalf("expected ErrUnregisteredEvent, got %v", err)
	}

	// 聚合键缺失隔离维度必须拒绝。
	if _, err := builder.Build("lhdht.user.v1.disabled", payloadMsg, event.BuildInput{
		Scope: event.TenantScope("tenant_alpha"),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			Id:      "user-42",
			Version: 1,
		},
	}); !errors.Is(err, event.ErrInvalidAggregate) {
		t.Fatalf("expected ErrInvalidAggregate for missing app dimension, got %v", err)
	}

	// 顺序事件 aggregate_version = 0 必须拒绝。
	if _, err := builder.Build("lhdht.user.v1.disabled", payloadMsg, event.BuildInput{
		Scope: event.TenantScope("tenant_alpha"),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			Id:      "app:user-42",
			Version: 0,
		},
	}); !errors.Is(err, event.ErrInvalidAggregateVersion) {
		t.Fatalf("expected ErrInvalidAggregateVersion for version=0, got %v", err)
	}

	// 超出 int64 上限（math.MaxInt64）必须拒绝，禁止静默溢出。
	if _, err := builder.Build("lhdht.user.v1.disabled", payloadMsg, event.BuildInput{
		Scope: event.TenantScope("tenant_alpha"),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			Id:      "app:user-42",
			Version: uint64(math.MaxInt64) + 1,
		},
	}); !errors.Is(err, event.ErrVersionOverflow) {
		t.Fatalf("expected ErrVersionOverflow, got %v", err)
	}
	if _, err := event.FromSignedVersion(-1); !errors.Is(err, event.ErrInvalidAggregateVersion) {
		t.Fatalf("expected ErrInvalidAggregateVersion for negative signed version, got %v", err)
	}

	// 非白名单扩展与在线敏感头拒绝。
	if _, err := builder.Build("lhdht.user.v1.disabled", payloadMsg, event.BuildInput{
		Scope: event.TenantScope("tenant_alpha"),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			Id:      "app:user-42",
			Version: 1,
		},
		Extensions: map[string]string{"arbitrary_header": "x"},
	}); !errors.Is(err, event.ErrExtensionNotAllowed) {
		t.Fatalf("expected ErrExtensionNotAllowed, got %v", err)
	}
	for _, sensitiveKey := range []string{"authorization", "x-firefly-authz-sign", "x-firefly-user-authority", "access_token", "client_secret"} {
		if _, err := builder.Build("lhdht.user.v1.disabled", payloadMsg, event.BuildInput{
			Scope: event.TenantScope("tenant_alpha"),
			Aggregate: event.AggregateRef{
				Type:    "app_user",
				Id:      "app:user-42",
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
	if _, err := builder.Build("lhdht.user.v1.disabled", payloadMsg, event.BuildInput{
		Scope: event.GlobalScope(),
		Aggregate: event.AggregateRef{
			Type:    "app_user",
			Id:      "app:user-42",
			Version: 1,
		},
	}); !errors.Is(err, event.ErrScopeRequired) {
		t.Fatalf("expected ErrScopeRequired when global scope forbidden, got %v", err)
	}
}

func TestAppendFactAndStructuredResultContracts(t *testing.T) {
	reg := event.NewRegistry()
	appendDesc := event.EventDescriptor{
		EventType:     "demo.order.v1.audit_logged",
		Semantics:     event.SemanticsAppendFact,
		ScopePolicy:   event.ScopePolicyAny,
		AggregateType: "order",
	}
	deltaDesc := event.EventDescriptor{
		EventType:     "demo.order.v1.balance_changed",
		Semantics:     event.SemanticsDelta,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: "order",
	}
	if err := reg.Register(appendDesc); err != nil {
		t.Fatalf("register append_fact descriptor: %v", err)
	}
	if err := reg.Register(deltaDesc); err != nil {
		t.Fatalf("register delta descriptor: %v", err)
	}

	// APPEND_FACT 允许订阅且不要求 SNAPSHOT 跳旧或强版本 > 0。
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "demo.audit_writer",
		EventType:     appendDesc.EventType,
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities:  event.SubscriptionCapabilities{MaxDeliver: -1},
	}); err != nil {
		t.Fatalf("expected APPEND_FACT accepted, got %v", err)
	}

	// DELTA 具备 HasDeltaGapRecovery 后放行。
	if _, err := reg.ValidateSubscription(event.SubscriptionDescriptor{
		ConsumerScope: "demo.balance_projector",
		EventType:     deltaDesc.EventType,
		HandlerMode:   event.HandlerModeTransactional,
		Capabilities: event.SubscriptionCapabilities{
			HasDeltaGapRecovery: true,
			MaxDeliver:          -1,
		},
	}); err != nil {
		t.Fatalf("expected DELTA with HasDeltaGapRecovery accepted, got %v", err)
	}

	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          "dev",
		ServiceAppId: "order_svc",
		InstanceId:   "order-1",
		HomeRegion:   "cn-east-1",
	}, reg)
	if err != nil {
		t.Fatalf("new builder: %v", err)
	}
	prepared, err := builder.Build(appendDesc.EventType, []byte(`{"op":"create"}`), event.BuildInput{
		Scope: event.GlobalScope(),
		Aggregate: event.AggregateRef{
			Type:    "order",
			Id:      "ord-1",
			Version: 0,
		},
	})
	if err != nil {
		t.Fatalf("build append_fact event: %v", err)
	}
	if prepared.Envelope.SourceInstanceId != "order-1" || prepared.Envelope.SourceRegion != "cn-east-1" || prepared.Envelope.PayloadVersion != "v1" {
		t.Fatalf("unexpected source metadata: %+v", prepared.Envelope)
	}

	rej := event.NewRejection("QUOTA_EXCEEDED", "daily quota exceeded", "quota:ord-1")
	got, ok := event.AsRejection(rej)
	if !ok || got.Code != "QUOTA_EXCEEDED" || got.ResultRef != "quota:ord-1" {
		t.Fatalf("unexpected rejection extraction: %+v ok=%v", got, ok)
	}
	accepted := event.TaskAcceptedResult("background job queued", "job:42")
	if accepted.Outcome != event.OutcomeSucceeded || accepted.ResultCode != "TASK_ACCEPTED" || accepted.ResultRef != "job:42" {
		t.Fatalf("unexpected task accepted result: %+v", accepted)
	}
}
