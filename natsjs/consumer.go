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

type consumerStreamClient interface {
	Stream(ctx context.Context, stream string) (jetstream.Stream, error)
}

// PullConsumer 实现 consumer.Source，严格绑定预建 durable Pull Consumer，绝不自动创建或修改对象。
type PullConsumer struct {
	client consumerStreamClient
	cfg    ConsumerConfig

	mu             sync.RWMutex
	boundConsumer  jetstream.Consumer
	streamCreation int64
	streamMaxAge   time.Duration
	unackedTimes   map[uint64]time.Time
	deliveryPolicy consumer.DeliveryPolicy
}

var _ consumer.Source = (*PullConsumer)(nil)

// NewPullConsumer 创建受控 Pull Consumer 适配器（构造不访问 Broker，不创建对象）。
func NewPullConsumer(js jetstream.JetStream, cfg ConsumerConfig) (*PullConsumer, error) {
	if js == nil {
		return nil, fmt.Errorf("%w: nil jetstream client", ErrInvalidConfig)
	}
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
	if c == nil || c.client == nil {
		return nil, fmt.Errorf("%w: nil pull consumer", ErrInvalidConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}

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
	c.boundConsumer = cons
	c.deliveryPolicy = consumer.DeliveryPolicy{
		AckWait:         ackWait,
		MaxAckPending:   consInfo.Config.MaxAckPending,
		MaxRequestBatch: consInfo.Config.MaxRequestBatch,
	}
	if streamInfo != nil {
		c.streamCreation = streamInfo.Created.UTC().UnixNano()
		c.streamMaxAge = streamInfo.Config.MaxAge
	}
	c.mu.Unlock()
	return consInfo, nil
}

// DeliveryPolicy 返回预建 Consumer 的实际投递约束。
func (c *PullConsumer) DeliveryPolicy(ctx context.Context) (consumer.DeliveryPolicy, error) {
	c.mu.RLock()
	bound := c.boundConsumer != nil
	c.mu.RUnlock()
	if !bound {
		if _, err := c.VerifyBinding(ctx); err != nil {
			return consumer.DeliveryPolicy{}, err
		}
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.deliveryPolicy, nil
}

// Fetch 经 $JS.API.CONSUMER.MSG.NEXT.<stream>.<consumer> 拉取一批消息。
// 若尚未调用 VerifyBinding，将先执行只读绑定核验。
func (c *PullConsumer) Fetch(ctx context.Context, batchSize int, maxWait time.Duration) ([]consumer.Delivery, error) {
	if c == nil || c.client == nil {
		return nil, fmt.Errorf("%w: nil pull consumer", ErrInvalidConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if batchSize <= 0 {
		return nil, fmt.Errorf("%w: batch_size must be > 0", ErrInvalidConfig)
	}
	if maxWait <= 0 {
		return nil, fmt.Errorf("%w: max_wait must be > 0", ErrInvalidConfig)
	}

	c.mu.RLock()
	cons := c.boundConsumer
	streamCreated := c.streamCreation
	c.mu.RUnlock()

	if cons == nil {
		if _, err := c.VerifyBinding(ctx); err != nil {
			return nil, err
		}
		c.mu.RLock()
		cons = c.boundConsumer
		streamCreated = c.streamCreation
		c.mu.RUnlock()
	}
	policy, err := c.DeliveryPolicy(ctx)
	if err != nil {
		return nil, err
	}
	maxWait = min(maxWait, policy.AckWait/3)
	if deadline, ok := ctx.Deadline(); ok {
		maxWait = min(maxWait, time.Until(deadline))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if maxWait <= 0 {
		return nil, context.DeadlineExceeded
	}

	msgBatch, err := cons.Fetch(batchSize, jetstream.FetchMaxWait(maxWait))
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
		var streamSeq uint64
		if meta, metaErr := msg.Metadata(); metaErr == nil && meta != nil {
			streamSeq = meta.Sequence.Stream
			c.trackUnacked(streamSeq, meta.Timestamp)
		}
		deliveries = append(deliveries, &natsDelivery{
			msg:           msg,
			envSlot:       c.cfg.EnvSlot,
			streamName:    c.cfg.StreamName,
			streamCreated: streamCreated,
			streamSeq:     streamSeq,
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
