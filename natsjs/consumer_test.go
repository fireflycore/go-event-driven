package natsjs

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type fakeBoundConsumer struct {
	jetstream.Consumer
	info *jetstream.ConsumerInfo
}

func (f fakeBoundConsumer) CachedInfo() *jetstream.ConsumerInfo {
	return f.info
}

func (f fakeBoundConsumer) Info(context.Context) (*jetstream.ConsumerInfo, error) {
	return f.info, nil
}

type fakeConsumerStream struct {
	jetstream.Stream
	streamInfo   *jetstream.StreamInfo
	consumerInfo *jetstream.ConsumerInfo
	consumerErr  error
}

func (f fakeConsumerStream) CachedInfo() *jetstream.StreamInfo {
	return f.streamInfo
}

func (f fakeConsumerStream) Info(context.Context, ...jetstream.StreamInfoOpt) (*jetstream.StreamInfo, error) {
	return f.streamInfo, nil
}

func (f fakeConsumerStream) Consumer(context.Context, string) (jetstream.Consumer, error) {
	if f.consumerErr != nil {
		return nil, f.consumerErr
	}
	return fakeBoundConsumer{
		info: f.consumerInfo,
	}, nil
}

type fakeConsumerStreamClient struct {
	stream fakeConsumerStream
	err    error
}

func (f *fakeConsumerStreamClient) Stream(context.Context, string) (jetstream.Stream, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.stream, nil
}

func TestPullConsumerVerifyBindingPolicies(t *testing.T) {
	cfg := DefaultConsumerConfig("FF_IT_M1_EVENTS", "FF_IT_M1_SNAPSHOT", "it_m1")

	badCfg := DefaultConsumerConfig("FF_IT_M1_EVENTS", "BAD.*", "it_m1")
	if err := badCfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for wildcard consumer name, got %v", err)
	}

	client := &fakeConsumerStreamClient{
		stream: fakeConsumerStream{
			streamInfo: &jetstream.StreamInfo{
				Created: time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC),
			},
			consumerInfo: &jetstream.ConsumerInfo{
				Name: "FF_IT_M1_SNAPSHOT",
				Config: jetstream.ConsumerConfig{
					AckPolicy:  jetstream.AckExplicitPolicy,
					AckWait:    30 * time.Second,
					MaxDeliver: -1,
				},
			},
		},
	}

	pc, err := newPullConsumerWithClient(client, cfg)
	if err != nil {
		t.Fatalf("newPullConsumerWithClient failed: %v", err)
	}
	info, err := pc.VerifyBinding(context.Background())
	if err != nil {
		t.Fatalf("VerifyBinding failed: %v", err)
	}
	if info.Name != "FF_IT_M1_SNAPSHOT" {
		t.Fatalf("unexpected consumer info: %+v", info)
	}

	// 预检后读取投递配置不应再次请求消息服务。
	client.err = errors.New("unexpected stream lookup")
	if policy, err := pc.DeliveryPolicy(t.Context()); err != nil || policy.AckWait != 30*time.Second {
		t.Fatalf("cached policy: %+v err=%v", policy, err)
	}
	client.err = nil

	// 非显式 ACK 策略拒绝。
	client.stream.consumerInfo = &jetstream.ConsumerInfo{
		Name: "FF_IT_M1_SNAPSHOT",
		Config: jetstream.ConsumerConfig{
			AckPolicy:  jetstream.AckNonePolicy,
			MaxDeliver: -1,
		},
	}
	if _, err := pc.VerifyBinding(context.Background()); !errors.Is(err, ErrConsumerPolicyMismatch) {
		t.Fatalf("expected ErrConsumerPolicyMismatch for AckNone, got %v", err)
	}

	// 未配置 advisory 接收层时的有限 MaxDeliver 拒绝。
	client.stream.consumerInfo = &jetstream.ConsumerInfo{
		Name: "FF_IT_M1_SNAPSHOT",
		Config: jetstream.ConsumerConfig{
			AckPolicy:  jetstream.AckExplicitPolicy,
			AckWait:    30 * time.Second,
			MaxDeliver: 5,
		},
	}
	if _, err := pc.VerifyBinding(context.Background()); !errors.Is(err, ErrConsumerPolicyMismatch) {
		t.Fatalf("expected ErrConsumerPolicyMismatch for finite MaxDeliver, got %v", err)
	}

	// 预建 Consumer 不存在明确返回 ErrConsumerNotFound（绝不自动创建）。
	client.stream.consumerErr = jetstream.ErrConsumerNotFound
	if _, err := pc.VerifyBinding(context.Background()); !errors.Is(err, ErrConsumerNotFound) {
		t.Fatalf("expected ErrConsumerNotFound, got %v", err)
	}
}

func TestPullConsumerInspectStats(t *testing.T) {
	now := time.Date(2026, 12, 8, 8, 0, 0, 0, time.UTC)
	ackFloorTime := now.Add(-12 * time.Second)

	client := &fakeConsumerStreamClient{
		stream: fakeConsumerStream{
			streamInfo: &jetstream.StreamInfo{
				Created: now.Add(-1 * time.Hour),
				Config: jetstream.StreamConfig{
					MaxAge: 1 * time.Hour,
				},
			},
			consumerInfo: &jetstream.ConsumerInfo{
				Stream: "FF_IT_M1_EVENTS",
				Name:   "FF_IT_M1_SNAPSHOT",
				Config: jetstream.ConsumerConfig{
					AckPolicy:  jetstream.AckExplicitPolicy,
					AckWait:    30 * time.Second,
					MaxDeliver: -1,
				},
				NumPending:     4,
				NumAckPending:  2,
				NumRedelivered: 1,
				TimeStamp:      now,
				AckFloor: jetstream.SequenceInfo{
					Stream: 10,
					Last:   &ackFloorTime,
				},
			},
		},
	}

	pc, err := newPullConsumerWithClient(client, DefaultConsumerConfig("FF_IT_M1_EVENTS", "FF_IT_M1_SNAPSHOT", "it_m1"))
	if err != nil {
		t.Fatalf("newPullConsumerWithClient failed: %v", err)
	}

	// 1) 无本地追踪记录时回退使用 AckFloor.Last 计算未确认年龄。
	stats, err := pc.InspectStats(context.Background())
	if err != nil {
		t.Fatalf("InspectStats failed: %v", err)
	}
	if stats.Lag != 6 {
		t.Fatalf("expected Lag=6 (4 pending + 2 ack_pending), got %d", stats.Lag)
	}
	if stats.OldestUnackedAge != 12*time.Second {
		t.Fatalf("expected OldestUnackedAge=12s, got %s", stats.OldestUnackedAge)
	}
	if stats.RetentionHeadroom != time.Hour-12*time.Second {
		t.Fatalf("unexpected RetentionHeadroom: %s", stats.RetentionHeadroom)
	}

	// 2) 本地追踪到在途未确认消息（seq > AckFloor.Stream）时优先采用精确发布时间，已过 AckFloor 的自动清理。
	pc.trackUnacked(9, now.Add(-5*time.Minute))
	pc.trackUnacked(11, now.Add(-30*time.Second))
	pc.trackUnacked(12, now.Add(-5*time.Second))

	stats, err = pc.InspectStats(context.Background())
	if err != nil {
		t.Fatalf("InspectStats with tracked unacked failed: %v", err)
	}
	if stats.OldestUnackedAge != 30*time.Second {
		t.Fatalf("expected OldestUnackedAge=30s from seq=11, got %s", stats.OldestUnackedAge)
	}
	if _, stillTracked := pc.unackedTimes[9]; stillTracked {
		t.Fatalf("expected seq=9 <= AckFloor(10) to be evicted")
	}

	// 3) 全部确认后年龄与滞后归零。
	pc.untrackUnacked(11)
	pc.untrackUnacked(12)
	client.stream.consumerInfo.NumPending = 0
	client.stream.consumerInfo.NumAckPending = 0
	stats, err = pc.InspectStats(context.Background())
	if err != nil {
		t.Fatalf("InspectStats empty failed: %v", err)
	}
	if stats.Lag != 0 || stats.OldestUnackedAge != 0 {
		t.Fatalf("expected zero lag and age when caught up, got %+v", stats)
	}
}
