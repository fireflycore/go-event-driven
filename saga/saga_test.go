package saga_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/saga"
)

func noopLocalExec(context.Context, saga.LocalStepRequest) (saga.StepOutput, error) {
	return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
}

func noopLocalComp(context.Context, saga.LocalCompensateRequest) error {
	return nil
}

func TestWorkflowDAGValidationAndCycleDetection(t *testing.T) {
	// 1. 合法并行汇合流程 A -> (B || C) -> D。
	parallel := saga.Workflow{
		Name:               "demo.parallel",
		Version:            1,
		StateSchemaVersion: 1,
		ScopePolicy:        event.ScopePolicyTenantOnly,
		Steps: []saga.StepSpec{
			{
				Name:            "A",
				Kind:            saga.StepKindLocal,
				LocalExecute:    noopLocalExec,
				LocalCompensate: noopLocalComp,
			},
			{
				Name:                "D",
				DependsOn:           []string{"B", "C"},
				Participant:         "svc_d",
				ExpectedSourceAppID: "svc_d_app",
				CommandEventType:    "demo.saga.step_d_cmd.v1",
				ReplyEventType:      "demo.saga.step_d_reply.v1",
			},
			{
				Name:                "B",
				DependsOn:           []string{"A"},
				Participant:         "svc_b",
				ExpectedSourceAppID: "svc_b_app",
				CommandEventType:    "demo.saga.step_b_cmd.v1",
				ReplyEventType:      "demo.saga.step_b_reply.v1",
			},
			{
				Name:                "C",
				DependsOn:           []string{"A"},
				Participant:         "svc_c",
				ExpectedSourceAppID: "svc_c_app",
				CommandEventType:    "demo.saga.step_c_cmd.v1",
				ReplyEventType:      "demo.saga.step_c_reply.v1",
			},
		},
	}
	if err := parallel.Validate(); err != nil {
		t.Fatalf("expected valid parallel DAG, got %v", err)
	}

	// 2. 环形依赖必须拒绝。
	cyclic := saga.Workflow{
		Name:    "demo.cyclic",
		Version: 1,
		Steps: []saga.StepSpec{
			{
				Name:             "A",
				DependsOn:        []string{"B"},
				Participant:      "svc_a",
				CommandEventType: "demo.saga.a_cmd.v1",
				ReplyEventType:   "demo.saga.a_reply.v1",
			},
			{
				Name:             "B",
				DependsOn:        []string{"A"},
				Participant:      "svc_b",
				CommandEventType: "demo.saga.b_cmd.v1",
				ReplyEventType:   "demo.saga.b_reply.v1",
			},
		},
	}
	if err := cyclic.Validate(); !errors.Is(err, saga.ErrCyclicWorkflow) {
		t.Fatalf("expected ErrCyclicWorkflow, got %v", err)
	}

	// 3. 自依赖拒绝。
	selfDep := saga.Workflow{
		Name:    "demo.self",
		Version: 1,
		Steps: []saga.StepSpec{
			{
				Name:            "A",
				DependsOn:       []string{"A"},
				LocalExecute:    noopLocalExec,
				LocalCompensate: noopLocalComp,
			},
		},
	}
	if err := selfDep.Validate(); !errors.Is(err, saga.ErrCyclicWorkflow) {
		t.Fatalf("expected ErrCyclicWorkflow on self-dependency, got %v", err)
	}

	// 4. 缺失前置节点或缺少本地补偿方法拒绝。
	for name, wf := range map[string]saga.Workflow{
		"missing version": {
			Name:  "demo.v0",
			Steps: []saga.StepSpec{{Name: "A", LocalExecute: noopLocalExec, LocalCompensate: noopLocalComp}},
		},
		"unknown dependency": {
			Name:    "demo.missing_dep",
			Version: 1,
			Steps: []saga.StepSpec{{
				Name:            "A",
				DependsOn:       []string{"Z"},
				LocalExecute:    noopLocalExec,
				LocalCompensate: noopLocalComp,
			}},
		},
		"local missing compensate": {
			Name:    "demo.no_comp",
			Version: 1,
			Steps:   []saga.StepSpec{{Name: "A", LocalExecute: noopLocalExec}},
		},
		"remote missing reply type": {
			Name:    "demo.no_reply",
			Version: 1,
			Steps: []saga.StepSpec{{
				Name:             "B",
				Participant:      "svc_b",
				CommandEventType: "demo.saga.b_cmd.v1",
			}},
		},
		"duplicate step id": {
			Name:    "demo.dup_step_id",
			Version: 1,
			Steps: []saga.StepSpec{
				{Name: "A", StepID: "shared", LocalExecute: noopLocalExec, LocalCompensate: noopLocalComp},
				{Name: "B", StepID: "shared", LocalExecute: noopLocalExec, LocalCompensate: noopLocalComp},
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := wf.Validate(); err == nil {
				t.Fatalf("expected validation failure for %s", name)
			}
		})
	}
}

func TestProtocolValidationAndDigests(t *testing.T) {
	sagaID, err := event.NewEventID()
	if err != nil {
		t.Fatal(err)
	}
	scope := event.TenantScope("tenant_a")
	d1 := saga.ComputeStepDigest("wf.test", 1, "B", scope, []byte(`{"x":1}`))
	d2 := saga.ComputeStepDigest("wf.test", 1, "B", scope, []byte(`{"x":1}`))
	d3 := saga.ComputeStepDigest("wf.test", 1, "B", scope, []byte(`{"x":2}`))
	d4 := saga.ComputeStepDigest("wf.test", 1, "B", event.TenantScope("tenant_b"), []byte(`{"x":1}`))
	if d1 != d2 {
		t.Fatalf("step digest must be deterministic: %s != %s", d1, d2)
	}
	if d1 == d3 || d1 == d4 {
		t.Fatalf("step digest must distinguish payload and tenant")
	}

	cmd := saga.CommandMessage{
		ProtocolVersion:   saga.ProtocolVersionV1,
		SagaID:            sagaID,
		OperationID:       "op-001",
		WorkflowName:      "wf.test",
		WorkflowVersion:   1,
		StepName:          "B",
		StepID:            "B",
		Participant:       "svc_b",
		OrchestratorAppID: "app_a",
		TenantID:          "tenant_a",
		Phase:             saga.PhaseForward,
		Attempt:           1,
		RequestDigest:     d1,
		Payload:           []byte(`{"x":1}`),
		ReplyEventType:    "demo.saga.b_reply.v1",
	}
	rawCmd, err := saga.MarshalCommand(cmd)
	if err != nil {
		t.Fatalf("MarshalCommand failed: %v", err)
	}
	gotCmd, err := saga.UnmarshalCommand(rawCmd)
	if err != nil {
		t.Fatalf("UnmarshalCommand failed: %v", err)
	}
	if gotCmd.OperationID != "op-001" || gotCmd.Phase != saga.PhaseForward || gotCmd.RequestDigest != d1 {
		t.Fatalf("unexpected decoded command: %+v", gotCmd)
	}

	// 全局与租户冲突必须拒绝。
	badCmd := cmd
	badCmd.GlobalScope = true
	if _, err := saga.MarshalCommand(badCmd); !errors.Is(err, saga.ErrInvalidProtocol) {
		t.Fatalf("expected ErrInvalidProtocol for global+tenant conflict, got %v", err)
	}

	reply := saga.ReplyMessage{
		ProtocolVersion:   saga.ProtocolVersionV1,
		SagaID:            sagaID,
		OperationID:       "op-001",
		WorkflowName:      "wf.test",
		WorkflowVersion:   1,
		StepName:          "B",
		StepID:            "B",
		Participant:       "svc_b",
		OrchestratorAppID: "app_a",
		TenantID:          "tenant_a",
		Phase:             saga.PhaseForward,
		Outcome:           saga.OutcomeSucceeded,
		RequestDigest:     d1,
		Ownership:         saga.OwnershipCreated,
		ResourceVersion:   2,
		ResultPayload:     []byte(`{"id":"r1"}`),
		ReplyAttempt:      1,
	}
	rawReply, err := saga.MarshalReply(reply)
	if err != nil {
		t.Fatalf("MarshalReply failed: %v", err)
	}
	gotReply, err := saga.UnmarshalReply(rawReply)
	if err != nil {
		t.Fatalf("UnmarshalReply failed: %v", err)
	}
	if gotReply.Outcome != saga.OutcomeSucceeded || gotReply.Ownership != saga.OwnershipCreated || gotReply.ResourceVersion != 2 {
		t.Fatalf("unexpected decoded reply: %+v", gotReply)
	}

	badReply := reply
	badReply.Outcome = "BOGUS"
	if _, err := saga.MarshalReply(badReply); !errors.Is(err, saga.ErrInvalidProtocol) {
		t.Fatalf("expected ErrInvalidProtocol for bad outcome, got %v", err)
	}
}

func TestFailureClassificationHelpers(t *testing.T) {
	rej := saga.Reject("NO_STOCK", "inventory empty")
	if !saga.IsBusinessRejection(rej) || saga.IsUnknownOutcome(rej) || saga.IsCompensationFailure(rej) {
		t.Fatalf("wrong classification for business rejection: %v", rej)
	}
	if detail, ok := saga.AsBusinessRejection(rej); !ok || detail.Code != "NO_STOCK" {
		t.Fatalf("unexpected rejection details: %+v ok=%v", detail, ok)
	}

	unk := saga.Unknown("DOWNSTREAM_TIMEOUT", "ambiguous result")
	if !saga.IsUnknownOutcome(unk) || saga.IsBusinessRejection(unk) || saga.IsCompensationFailure(unk) {
		t.Fatalf("wrong classification for unknown outcome: %v", unk)
	}

	compFail := saga.FailCompensation("OWNER_CHANGED", "concurrent write took ownership")
	if !saga.IsCompensationFailure(compFail) || saga.IsBusinessRejection(compFail) || saga.IsUnknownOutcome(compFail) {
		t.Fatalf("wrong classification for compensation failure: %v", compFail)
	}

	plain := errors.New("temporary db deadlock")
	if saga.IsBusinessRejection(plain) || saga.IsUnknownOutcome(plain) || saga.IsCompensationFailure(plain) {
		t.Fatalf("plain error must be treated as retryable, not terminal classification")
	}

	cfg := saga.DefaultOrchestratorConfig("app_a")
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default orchestrator config must be valid: %v", err)
	}
	badCfg := cfg
	badCfg.LeaseDuration = -time.Second
	if err := badCfg.Validate(); !errors.Is(err, saga.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for negative lease, got %v", err)
	}
}

func TestRPCWorkflowValidationAndConstructorCompatibility(t *testing.T) {
	// 1. 合法 RPC 步骤无需 CommandEventType / ReplyEventType。
	rpcWF := saga.Workflow{
		Name:    "demo.rpc.parallel",
		Version: 1,
		Steps: []saga.StepSpec{
			{Name: "A", Kind: saga.StepKindLocal, LocalExecute: noopLocalExec, LocalCompensate: noopLocalComp},
			{Name: "B", DependsOn: []string{"A"}, Participant: "svc_b", ExpectedSourceAppID: "svc_b_app", Transport: saga.TransportRPC, RPCBinding: "svc_b.v1"},
			{Name: "C", DependsOn: []string{"A"}, Participant: "svc_c", ExpectedSourceAppID: "svc_c_app", Transport: saga.TransportRPC, RPCBinding: "svc_c.v1"},
			{Name: "D", DependsOn: []string{"B", "C"}, Participant: "svc_d", ExpectedSourceAppID: "svc_d_app", Transport: saga.TransportRPC, RPCBinding: "svc_d.v1"},
		},
	}
	if err := rpcWF.Validate(); err != nil {
		t.Fatalf("expected valid RPC workflow, got %v", err)
	}

	// 2. 非法 RPC/MESSAGE 混合字段组合必须拒绝。
	for name, step := range map[string]saga.StepSpec{
		"rpc missing binding": {
			Name: "B", Participant: "svc_b", ExpectedSourceAppID: "svc_b_app", Transport: saga.TransportRPC,
		},
		"rpc with command event": {
			Name: "B", Participant: "svc_b", ExpectedSourceAppID: "svc_b_app", Transport: saga.TransportRPC, RPCBinding: "svc_b.v1", CommandEventType: "demo.saga.cmd.v1",
		},
		"message with rpc binding": {
			Name: "B", Participant: "svc_b", Transport: saga.TransportMessage, RPCBinding: "svc_b.v1",
			CommandEventType: "demo.saga.cmd.v1", ReplyEventType: "demo.saga.reply.v1",
		},
		"local with transport": {
			Name: "A", Kind: saga.StepKindLocal, Transport: saga.TransportRPC, LocalExecute: noopLocalExec, LocalCompensate: noopLocalComp,
		},
		"unsupported transport": {
			Name: "B", Participant: "svc_b", Transport: saga.StepTransport("GRPC_MAGIC"),
		},
	} {
		t.Run(name, func(t *testing.T) {
			wf := saga.Workflow{Name: "demo.invalid", Version: 1, Steps: []saga.StepSpec{step}}
			if err := wf.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", name)
			}
		})
	}

	// 3. ValidateRPCCommand 不要求 ReplyEventType，但仍严格校摘要与协议字段；ValidateCommandMessage 仍强制 ReplyEventType。
	sagaID, err := event.NewEventID()
	if err != nil {
		t.Fatal(err)
	}
	scope := event.TenantScope("tenant_rpc")
	payload := []byte(`{"item":"book","qty":2}`)
	cmd := saga.CommandMessage{
		ProtocolVersion:   saga.ProtocolVersionV1,
		SagaID:            sagaID,
		OperationID:       "rpc-op-1",
		WorkflowName:      "demo.rpc.parallel",
		WorkflowVersion:   1,
		StepName:          "B",
		StepID:            "B",
		Participant:       "svc_b",
		OrchestratorAppID: "order_app",
		TenantID:          "tenant_rpc",
		Phase:             saga.PhaseForward,
		Attempt:           1,
		RequestDigest:     saga.ComputeStepDigest("demo.rpc.parallel", 1, "B", scope, payload),
		Payload:           payload,
	}
	if err := saga.ValidateRPCCommand(cmd); err != nil {
		t.Fatalf("ValidateRPCCommand should accept command without ReplyEventType: %v", err)
	}
	if err := saga.ValidateCommandMessage(cmd); !errors.Is(err, saga.ErrInvalidProtocol) {
		t.Fatalf("ValidateCommandMessage must still require ReplyEventType, got %v", err)
	}

	// 4. 旧构造函数对 nil Outbox 仍返回 ErrNilOutbox（不静默放行）。
	if _, err := saga.NewOrchestrator(nil, nil, saga.DefaultOrchestratorConfig("app")); !errors.Is(err, saga.ErrNilTxManager) {
		t.Fatalf("expected ErrNilTxManager, got %v", err)
	}
	if _, err := saga.NewParticipant(nil, nil, "scope"); !errors.Is(err, saga.ErrNilTxManager) {
		t.Fatalf("expected ErrNilTxManager, got %v", err)
	}
}

func TestRPCWorkflowRequiresExpectedSourceIdentity(t *testing.T) {
	for _, source := range []string{"", " \t", "invalid identity"} {
		t.Run(source, func(t *testing.T) {
			wf := saga.Workflow{Name: "rpc.identity", Version: 1, Steps: []saga.StepSpec{{
				Name: "remote", Participant: "inventory.reserve", Transport: saga.TransportRPC,
				RPCBinding: "inventory.v1", ExpectedSourceAppID: source,
			}}}
			if err := wf.Validate(); !errors.Is(err, saga.ErrInvalidStep) {
				t.Fatalf("RPC source %q must be rejected: %v", source, err)
			}
		})
	}
	// 已发布的消息路径仍可由订阅绑定限制来源，不强迫旧流程填写该可选字段。
	messageWF := saga.Workflow{Name: "message.identity", Version: 1, Steps: []saga.StepSpec{{
		Name: "remote", Participant: "inventory.reserve", CommandEventType: "inventory.cmd.v1", ReplyEventType: "inventory.reply.v1",
	}}}
	if err := messageWF.Validate(); err != nil {
		t.Fatalf("legacy MESSAGE source remains optional: %v", err)
	}
}
