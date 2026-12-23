package natsjs

import (
	"context"
	"errors"
	"testing"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type fakeStream struct {
	jetstream.Stream
	info *jetstream.StreamInfo
}

func (f fakeStream) CachedInfo() *jetstream.StreamInfo {
	return f.info
}

func (f fakeStream) Info(context.Context, ...jetstream.StreamInfoOpt) (*jetstream.StreamInfo, error) {
	return f.info, nil
}

type fakeStreamClient struct {
	streamInfo    *jetstream.StreamInfo
	streamErr     error
	pubAck        *jetstream.PubAck
	pubErr        error
	lastSubject   string
	lastPayload   []byte
	lastOptCount  int
	streamQueried string
}

func (f *fakeStreamClient) Stream(_ context.Context, name string) (jetstream.Stream, error) {
	f.streamQueried = name
	if f.streamErr != nil {
		return nil, f.streamErr
	}
	return fakeStream{
		info: f.streamInfo,
	}, nil
}

func (f *fakeStreamClient) Publish(
	_ context.Context,
	subject string,
	payload []byte,
	opts ...jetstream.PublishOpt,
) (*jetstream.PubAck, error) {
	f.lastSubject = subject
	f.lastPayload = append([]byte(nil), payload...)
	f.lastOptCount = len(opts)
	if f.pubErr != nil {
		return nil, f.pubErr
	}
	return f.pubAck, nil
}

func TestPublisherVerifyBindingAndErrorClassification(t *testing.T) {
	validInfo := &jetstream.StreamInfo{
		Config: jetstream.StreamConfig{
			Name:      "FF_IT_M1_EVENTS",
			Retention: jetstream.LimitsPolicy,
			Discard:   jetstream.DiscardNew,
		},
	}
	client := &fakeStreamClient{
		streamInfo: validInfo,
		pubAck: &jetstream.PubAck{
			Stream:   "FF_IT_M1_EVENTS",
			Sequence: 1,
		},
	}
	pub, err := newPublisherWithClient(client, DefaultPublisherConfig("FF_IT_M1_EVENTS", "evt.it_m1.firefly_it."))
	if err != nil {
		t.Fatalf("newPublisherWithClient failed: %v", err)
	}

	// 1. VerifyBinding 成功，且仅查询目标 Stream INFO。
	info, err := pub.VerifyBinding(context.Background())
	if err != nil {
		t.Fatalf("VerifyBinding failed: %v", err)
	}
	if client.streamQueried != "FF_IT_M1_EVENTS" || info.Config.Discard != jetstream.DiscardNew {
		t.Fatalf("unexpected stream info: %+v", info)
	}

	// 2. DiscardOld 不满足策略必须报错。
	client.streamInfo = &jetstream.StreamInfo{
		Config: jetstream.StreamConfig{
			Name:      "FF_IT_M1_EVENTS",
			Retention: jetstream.LimitsPolicy,
			Discard:   jetstream.DiscardOld,
		},
	}
	if _, err := pub.VerifyBinding(context.Background()); !errors.Is(err, ErrStreamPolicyMismatch) {
		t.Fatalf("expected ErrStreamPolicyMismatch for DiscardOld, got %v", err)
	}

	// 3. Stream 不存在明确返回 ErrStreamNotFound（绝不自动创建）。
	client.streamErr = jetstream.ErrStreamNotFound
	if _, err := pub.VerifyBinding(context.Background()); !errors.Is(err, ErrStreamNotFound) {
		t.Fatalf("expected ErrStreamNotFound, got %v", err)
	}
	client.streamErr = nil
	client.streamInfo = validInfo

	// 4. 正常发布携带 EventId 与 ExpectedStream 选项并原样传递 EnvelopeBytes。
	id, err := event.NewEventId()
	if err != nil {
		t.Fatalf("NewEventId failed: %v", err)
	}
	msg := relay.Message{
		EventId:       id,
		Subject:       "evt.it_m1.firefly_it.user.disabled.v1.tenant1",
		EventType:     "lhdht.user.disabled.v1",
		EnvelopeBytes: []byte(`{"spec_version":"1.0"}`),
	}
	if err := pub.Publish(context.Background(), msg); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if client.lastSubject != msg.Subject || string(client.lastPayload) != string(msg.EnvelopeBytes) || client.lastOptCount != 2 {
		t.Fatalf("unexpected publish invocation: subject=%q optCount=%d", client.lastSubject, client.lastOptCount)
	}

	// 5. 跨前缀越权 Subject 在客户端预检拦截。
	badPrefixMsg := msg
	badPrefixMsg.Subject = "evt.it_m1.other_app.user.disabled.v1.tenant1"
	if err := pub.Publish(context.Background(), badPrefixMsg); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("expected ErrPermissionDenied for disallowed prefix, got %v", err)
	}

	// 6. DiscardNew 配额拒绝准确归类为 ErrStreamFull。
	client.pubErr = &jetstream.APIError{
		Code:        503,
		ErrorCode:   10077,
		Description: "maximum bytes exceeded",
	}
	if err := pub.Publish(context.Background(), msg); !errors.Is(err, ErrStreamFull) {
		t.Fatalf("expected ErrStreamFull, got %v", err)
	}

	// 7. 权限拒绝准确归类为 ErrPermissionDenied。
	client.pubErr = nats.ErrAuthorization
	if err := pub.Publish(context.Background(), msg); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("expected ErrPermissionDenied, got %v", err)
	}
}

func TestStreamCapacityErrors(t *testing.T) {
	for _, tc := range []struct {
		code        int
		errCode     jetstream.ErrorCode
		description string
		full        bool
	}{
		{503, 10077, "maximum messages exceeded", true},
		{503, 10077, "maximum bytes exceeded", true},
		{503, 10077, "maximum messages per subject exceeded", true},
		{503, 10077, "storage failure", false},
		{400, 10054, "message size exceeds maximum allowed", false},
		{400, 10078, "invalid stream configuration", false},
		{400, 10079, "invalid discard policy", false},
	} {
		err := &jetstream.APIError{Code: tc.code, ErrorCode: tc.errCode, Description: tc.description}
		if got := errors.Is(classifyPublishError(err), ErrStreamFull); got != tc.full {
			t.Errorf("%q classified as full=%t, want %t", tc.description, got, tc.full)
		}
	}
}
