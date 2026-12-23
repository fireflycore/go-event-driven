package natsjs

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var (
	// ErrConsumerNotFound 表示预建 durable Consumer 不存在；运行期 Worker 禁止自动创建 Consumer。
	ErrConsumerNotFound = errors.New("natsjs: bound consumer not found")

	// ErrConsumerPolicyMismatch 表示目标 Consumer 配置不符合要求（例如非显式 ACK 或意外有限 MaxDeliver）。
	ErrConsumerPolicyMismatch = errors.New("natsjs: consumer ack or max_deliver policy mismatch")
)

// consumerStreamClient 限定消费绑定只需读取流和已有消费者。
type consumerStreamClient interface {
	// Stream 按名称取得流句柄及其当前配置。
	Stream(ctx context.Context, stream string) (jetstream.Stream, error)
}

// PullConsumer 实现 consumer.Source，严格绑定预建 durable Pull Consumer，绝不自动创建或修改对象。
type PullConsumer struct {
	// client 用于查询预建的流及其消费者。
	client consumerStreamClient
	// cfg 绑定流、消费者名称和运行环境。
	cfg ConsumerConfig

	// mu 保护绑定快照和本实例跟踪的未确认消息。
	mu sync.RWMutex
	// binding 在预检成功后整体替换，保证投递约束与消费句柄来自同一次绑定。
	binding consumerBinding
	// unackedTimes 按流序号记录本实例尚未确认的消息时间戳。
	unackedTimes map[uint64]time.Time
}

// consumerBinding 保存同一次核验得到的消费者、流身份和投递约束。
type consumerBinding struct {
	// consumer 是预检通过的持久拉取消费者。
	consumer jetstream.Consumer
	// streamCreated 是流的创建时间，防止同名流重建后混淆消息位置。
	streamCreated int64
	// maxAge 是流配置的消息最长保留时间。
	maxAge time.Duration
	// policy 保存服务端实际生效的确认时限和批量限制。
	policy consumer.DeliveryPolicy
}

var _ consumer.Source = (*PullConsumer)(nil)

// NewPullConsumer 创建受控 Pull Consumer 适配器（构造不访问 Broker，不创建对象）。
func NewPullConsumer(js jetstream.JetStream, cfg ConsumerConfig) (*PullConsumer, error) {
	return newPullConsumerWithClient(js, cfg)
}

func newPullConsumerWithClient(client consumerStreamClient, cfg ConsumerConfig) (*PullConsumer, error) {
	if client == nil {
		return nil, fmt.Errorf("%w: nil consumer stream client", ErrInvalidConfig)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &PullConsumer{
		client:       client,
		cfg:          cfg,
		unackedTimes: make(map[uint64]time.Time),
	}, nil
}

// VerifyBinding 仅经 $JS.API.STREAM.INFO 与 $JS.API.CONSUMER.INFO 核验预建对象并缓存绑定句柄。
func (c *PullConsumer) VerifyBinding(ctx context.Context) (*jetstream.ConsumerInfo, error) {
	stream, err := c.client.Stream(ctx, c.cfg.StreamName)
	if err != nil {
		return nil, classifyConsumerError(err)
	}
	streamInfo := stream.CachedInfo()
	if streamInfo == nil {
		streamInfo, err = stream.Info(ctx)
		if err != nil {
			return nil, classifyConsumerError(err)
		}
	}

	cons, err := stream.Consumer(ctx, c.cfg.ConsumerName)
	if err != nil {
		return nil, classifyConsumerError(err)
	}
	consInfo := cons.CachedInfo()
	if consInfo == nil {
		consInfo, err = cons.Info(ctx)
		if err != nil {
			return nil, classifyConsumerError(err)
		}
	}

	if consInfo.Config.AckPolicy != jetstream.AckExplicitPolicy {
		return nil, fmt.Errorf("%w: consumer %q ack_policy=%s, want explicit",
			ErrConsumerPolicyMismatch, c.cfg.ConsumerName, consInfo.Config.AckPolicy)
	}
	if consInfo.Config.MaxDeliver > 0 {
		return nil, fmt.Errorf("%w: consumer %q has finite max_deliver=%d without advisory receiver",
			ErrConsumerPolicyMismatch, c.cfg.ConsumerName, consInfo.Config.MaxDeliver)
	}
	if consInfo.Config.DeliverSubject != "" {
		return nil, fmt.Errorf("%w: bound consumer must use pull delivery", ErrConsumerPolicyMismatch)
	}
	ackWait := consInfo.Config.AckWait
	if len(consInfo.Config.BackOff) > 0 {
		ackWait = consInfo.Config.BackOff[0]
	}
	if ackWait <= 0 {
		return nil, fmt.Errorf("%w: bound consumer ack_wait must be positive", ErrConsumerPolicyMismatch)
	}

	c.mu.Lock()
	c.binding = consumerBinding{
		consumer:      cons,
		streamCreated: streamInfo.Created.UnixNano(),
		maxAge:        streamInfo.Config.MaxAge,
		policy: consumer.DeliveryPolicy{
			AckWait:         ackWait,
			MaxAckPending:   consInfo.Config.MaxAckPending,
			MaxRequestBatch: consInfo.Config.MaxRequestBatch,
		},
	}
	c.mu.Unlock()
	return consInfo, nil
}

// 独立使用 PullConsumer 时首次访问触发只读预检，拉取与指标采集复用同一份绑定。
func (c *PullConsumer) loadBinding(ctx context.Context) (consumerBinding, error) {
	c.mu.RLock()
	binding := c.binding
	c.mu.RUnlock()
	if binding.consumer != nil {
		return binding, nil
	}
	if _, err := c.VerifyBinding(ctx); err != nil {
		return consumerBinding{}, err
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.binding, nil
}

// DeliveryPolicy 返回预建 Consumer 的实际投递约束。
func (c *PullConsumer) DeliveryPolicy(ctx context.Context) (consumer.DeliveryPolicy, error) {
	binding, err := c.loadBinding(ctx)
	return binding.policy, err
}

// Fetch 经 $JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer> 拉取一批消息。
// 若尚未调用 VerifyBinding，将先执行只读绑定核验。
func (c *PullConsumer) Fetch(ctx context.Context, batchSize int, maxWait time.Duration) ([]consumer.Delivery, error) {
	if batchSize <= 0 {
		return nil, fmt.Errorf("%w: batch_size must be > 0", ErrInvalidConfig)
	}
	if maxWait <= 0 {
		return nil, fmt.Errorf("%w: max_wait must be > 0", ErrInvalidConfig)
	}

	binding, err := c.loadBinding(ctx)
	if err != nil {
		return nil, err
	}
	maxWait = min(maxWait, binding.policy.AckWait/3)
	if deadline, ok := ctx.Deadline(); ok {
		maxWait = min(maxWait, time.Until(deadline))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if maxWait <= 0 {
		return nil, context.DeadlineExceeded
	}

	msgBatch, err := binding.consumer.Fetch(batchSize, jetstream.FetchMaxWait(maxWait))
	if err != nil {
		if errors.Is(err, nats.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) {
			return nil, nil
		}
		return nil, classifyConsumerError(err)
	}

	var deliveries []consumer.Delivery
	for msg := range msgBatch.Messages() {
		if msg == nil {
			continue
		}
		var streamSeq, deliveryCount uint64
		if meta, metaErr := msg.Metadata(); metaErr == nil && meta != nil {
			streamSeq = meta.Sequence.Stream
			deliveryCount = meta.NumDelivered
			c.trackUnacked(streamSeq, meta.Timestamp)
		}
		deliveries = append(deliveries, &natsDelivery{
			msg:           msg,
			envSlot:       c.cfg.EnvSlot,
			streamName:    c.cfg.StreamName,
			streamCreated: binding.streamCreated,
			streamSeq:     streamSeq,
			deliveryCount: deliveryCount,
			onDone:        c.untrackUnacked,
		})
	}
	if err := msgBatch.Error(); err != nil {
		if errors.Is(err, nats.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) {
			return deliveries, nil
		}
		return deliveries, classifyConsumerError(err)
	}
	return deliveries, nil
}

func classifyConsumerError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		return fmt.Errorf("%w: %v", ErrConsumerNotFound, err)
	}
	return classifyPublishError(err)
}
