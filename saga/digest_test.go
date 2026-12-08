package saga_test

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/saga"
)

func digestTestCommand(t *testing.T, payload []byte) saga.CommandMessage {
	t.Helper()
	id, err := event.NewEventID()
	if err != nil {
		t.Fatal(err)
	}
	cmd := saga.CommandMessage{
		ProtocolVersion: saga.ProtocolVersionV1, SagaID: id, OperationID: "digest-op",
		WorkflowName: "wf.digest", WorkflowVersion: 1, StepName: "B", StepID: "B",
		Participant: "svc_b", OrchestratorAppID: "firefly_it", TenantID: "t1",
		Phase: saga.PhaseForward, Attempt: 1, Payload: payload,
		ReplyEventType: "demo.saga.step_b_reply.v1",
	}
	cmd.RequestDigest = saga.ComputeStepDigest(cmd.WorkflowName, cmd.WorkflowVersion, cmd.StepID, cmd.Scope(), payload)
	return cmd
}

func TestCommandDigestBindsPayloadInEveryPhase(t *testing.T) {
	for _, phase := range []saga.ActionPhase{saga.PhaseForward, saga.PhaseProbe, saga.PhaseCompensate} {
		t.Run(string(phase), func(t *testing.T) {
			cmd := digestTestCommand(t, []byte(`{"amount":1}`))
			cmd.Phase = phase
			cmd.Payload = []byte(`{"amount":999}`)
			if _, err := saga.MarshalCommand(cmd); !errors.Is(err, saga.ErrRequestDigestMismatch) {
				t.Fatalf("sender accepted changed input: %v", err)
			}
			// 不可信发送者可以绕过 MarshalCommand，接收端仍须独立校验。
			raw, err := json.Marshal(cmd)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := saga.UnmarshalCommand(raw); !errors.Is(err, saga.ErrRequestDigestMismatch) {
				t.Fatalf("receiver accepted changed input: %v", err)
			}
		})
	}
}

func TestDigestSurvivesJSONWireEncoding(t *testing.T) {
	for _, pair := range [][2]string{
		{` { "b": [1, 2], "a": "<>&" } `, `{"a":"\u003c\u003e\u0026","b":[1,2]}`},
		{`{"text":"中\u6587","n":9007199254740993}`, `{"n":9007199254740993,"text":"中文"}`},
		{"", "null"},
	} {
		cmd := digestTestCommand(t, []byte(pair[0]))
		other := digestTestCommand(t, []byte(pair[1]))
		if cmd.RequestDigest != other.RequestDigest {
			t.Fatalf("equivalent JSON has different digest: %q / %q", pair[0], pair[1])
		}
		raw, err := saga.MarshalCommand(cmd)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := saga.UnmarshalCommand(raw); err != nil {
			t.Fatalf("wire roundtrip rejected valid JSON: %v", err)
		}
		if a, b := saga.ComputeSagaDigest("wf", 1, cmd.Scope(), []byte(pair[0])), saga.ComputeSagaDigest("wf", 1, cmd.Scope(), []byte(pair[1])); a != b {
			t.Fatal("Saga idempotency does not use the same JSON normalization")
		}
	}
	// 数字不经过 float64；大整数的变化必须改变摘要。
	first := digestTestCommand(t, []byte(`{"n":9007199254740992}`))
	second := digestTestCommand(t, []byte(`{"n":9007199254740993}`))
	if first.RequestDigest == second.RequestDigest {
		t.Fatal("large integer inputs collided")
	}
	// 非 JSON 字节的既有 base64 消息编码规则也必须与摘要一致。
	input := []byte("opaque bytes")
	wire, _ := json.Marshal(input)
	if saga.ComputeStepDigest("wf", 1, "B", event.TenantScope("t1"), input) != saga.ComputeStepDigest("wf", 1, "B", event.TenantScope("t1"), wire) {
		t.Fatal("opaque byte encoding changed digest on the wire")
	}
}
