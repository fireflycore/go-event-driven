package receipt

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Publisher 抽象向独立回执控制通道发布消息的能力（使用稳定 receipt_id 作为 NATS Msg-ID）。
type Publisher interface {
	Publish(ctx context.Context, subject, msgID string, data []byte) error
}

// Delivery 抽象独立回执控制通道的单条投递消息。
type Delivery interface {
	Subject() string
	Data() []byte
	Ack(ctx context.Context) error
	NakWithDelay(ctx context.Context, delay time.Duration) error
	Term(ctx context.Context) error
}

// DeliverySource 抽象回执控制通道的拉取源。
type DeliverySource interface {
	Fetch(ctx context.Context, batch int, maxWait time.Duration) ([]Delivery, error)
}

// Observer 可选应用回执观察回调，仅在回执归集提交且修订为新版本时触发，绝不生成二次回执。
type Observer func(ctx context.Context, env *Envelope)

// RelayConfig 配置消费方待发回执中继器。
type RelayConfig struct {
	// PollInterval 为空闲轮询待发回执表的间隔。
	PollInterval time.Duration
	// BatchSize 为单轮最多领取的待发回执条数。
	BatchSize int
	// Lease 为发送回执期间持有的数据库租约时长。
	Lease time.Duration
	// RetryBackoff 为投递失败后的重试退避时长。
	RetryBackoff time.Duration
	// SendTimeout 为单条回执向 Broker 发布的超时时间。
	SendTimeout time.Duration
}

func DefaultRelayConfig() RelayConfig {
	return RelayConfig{
		PollInterval: 500 * time.Millisecond,
		BatchSize:    32,
		Lease:        30 * time.Second,
		RetryBackoff: 2 * time.Second,
		SendTimeout:  5 * time.Second,
	}
}

// RelayWorker 在数据库事务外持续投递 sys_event_receipt_outbox；
// PubAck 丢失或网络故障只使用原 receipt_id 重试，绝不回滚或重做已提交业务。
type RelayWorker struct {
	// queue 为待发回执持久化队列端口。
	queue OutboxQueue
	// pub 为独立回执控制通道发布器。
	pub Publisher
	// cfg 为归一化后的中继运行配置。
	cfg RelayConfig
	// wakeup 用于消费事务提交后非阻塞唤醒发送循环。
	wakeup <-chan struct{}
	// now 为统一 UTC 时钟函数。
	now func() time.Time
}

func NewRelayWorker(queue OutboxQueue, pub Publisher, cfg RelayConfig, wakeup <-chan struct{}) (*RelayWorker, error) {
	if queue == nil {
		return nil, errors.New("receipt: nil outbox queue")
	}
	if pub == nil {
		return nil, errors.New("receipt: nil publisher")
	}
	def := DefaultRelayConfig()
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = def.PollInterval
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = def.BatchSize
	}
	if cfg.Lease <= 0 {
		cfg.Lease = def.Lease
	}
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = def.RetryBackoff
	}
	if cfg.SendTimeout <= 0 {
		cfg.SendTimeout = def.SendTimeout
	}
	return &RelayWorker{
		queue:  queue,
		pub:    pub,
		cfg:    cfg,
		wakeup: wakeup,
		now:    func() time.Time { return time.Now().UTC() },
	}, nil
}

// RunOnce 执行一轮待发回执扫描与投递，返回本轮处理的记录数。
func (w *RelayWorker) RunOnce(ctx context.Context) (int, error) {
	items, err := w.queue.ClaimPending(ctx, w.cfg.BatchSize, w.cfg.Lease, w.now())
	if err != nil {
		return 0, err
	}
	for _, item := range items {
		sendCtx, cancel := context.WithTimeout(ctx, w.cfg.SendTimeout)
		pubErr := w.pub.Publish(sendCtx, item.TargetSubject, item.ReceiptID, item.PayloadBytes)
		cancel()
		if pubErr != nil {
			delay := w.cfg.RetryBackoff * time.Duration(min(int(item.RetryCount)+1, 16))
			_, _ = w.queue.MarkRetry(ctx, item.ReceiptID, item.ClaimToken, w.now().Add(delay), pubErr.Error())
			continue
		}
		_, _ = w.queue.MarkSent(ctx, item.ReceiptID, item.ClaimToken, w.now())
	}
	return len(items), nil
}

// Run 持续轮询并响应事务提交后唤醒，直到 ctx 取消。
func (w *RelayWorker) Run(ctx context.Context) error {
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	for {
		if _, err := w.RunOnce(ctx); err != nil && ctx.Err() != nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-w.wakeup:
		case <-ticker.C:
		}
	}
}

// ReceiverConfig 配置发布方回执接收器。
type ReceiverConfig struct {
	// ExpectedEnv 为当前发布方期望匹配的环境槽位。
	ExpectedEnv string
	// ExpectedService 为当前发布方期望匹配的稳定服务名。
	ExpectedService string
	// FetchBatch 为单次从控制 Consumer 拉取的最大消息数。
	FetchBatch int
	// FetchMaxWait 为单次拉取的最大等待时间。
	FetchMaxWait time.Duration
	// RetryDelay 为入库暂态失败后的 Nak 延迟重试时长。
	RetryDelay time.Duration
}

// ReceiverWorker 监听独立控制回执通道，将回执幂等归集到发布方存储，绝不触发普通业务回调或二次回执。
type ReceiverWorker struct {
	// source 为独立控制回执通道的拉取源。
	source DeliverySource
	// store 为发布方已收回执归集存储端口（带修订 CAS）。
	store ReceiverStore
	// cfg 为归一化后的接收运行配置。
	cfg ReceiverConfig
	// observer 为可选的应用层新修订回执观察回调。
	observer Observer
	// now 为统一 UTC 时钟函数。
	now func() time.Time
}

func NewReceiverWorker(source DeliverySource, store ReceiverStore, cfg ReceiverConfig, observer Observer) (*ReceiverWorker, error) {
	if source == nil {
		return nil, errors.New("receipt: nil delivery source")
	}
	if store == nil {
		return nil, errors.New("receipt: nil receiver store")
	}
	if cfg.FetchBatch <= 0 {
		cfg.FetchBatch = 32
	}
	if cfg.FetchMaxWait <= 0 {
		cfg.FetchMaxWait = 2 * time.Second
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = 2 * time.Second
	}
	return &ReceiverWorker{
		source:   source,
		store:    store,
		cfg:      cfg,
		observer: observer,
		now:      func() time.Time { return time.Now().UTC() },
	}, nil
}

// ProcessDelivery 处理单条控制回执消息：校验控制 Subject 与信封后幂等归集，确认保存后再 ACK。
func (w *ReceiverWorker) ProcessDelivery(ctx context.Context, d Delivery) error {
	if d == nil {
		return nil
	}
	envName, sourceService, err := ParseSubject(d.Subject())
	if err != nil {
		_ = d.Term(ctx)
		return err
	}
	if w.cfg.ExpectedEnv != "" && envName != w.cfg.ExpectedEnv {
		_ = d.Term(ctx)
		return fmt.Errorf("%w: subject env %q != expected %q", ErrInvalidReceiptSubject, envName, w.cfg.ExpectedEnv)
	}
	if w.cfg.ExpectedService != "" && sourceService != w.cfg.ExpectedService {
		_ = d.Term(ctx)
		return fmt.Errorf("%w: subject source_service %q != expected %q", ErrInvalidReceiptSubject, sourceService, w.cfg.ExpectedService)
	}
	env, err := UnmarshalEnvelope(d.Data())
	if err != nil {
		_ = d.Term(ctx)
		return err
	}
	if env.SourceService != sourceService {
		_ = d.Term(ctx)
		return fmt.Errorf("%w: envelope source_service %q != subject %q", ErrInvalidReceipt, env.SourceService, sourceService)
	}
	updated, err := w.store.SaveReceived(ctx, env, w.now())
	if err != nil {
		_ = d.NakWithDelay(ctx, w.cfg.RetryDelay)
		return err
	}
	if err := d.Ack(ctx); err != nil {
		return err
	}
	if updated && w.observer != nil {
		w.safeObserve(ctx, env)
	}
	return nil
}

func (w *ReceiverWorker) safeObserve(ctx context.Context, env *Envelope) {
	defer func() { _ = recover() }()
	w.observer(ctx, env)
}

// Run 持续拉取并归集回执，直到 ctx 取消。
func (w *ReceiverWorker) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		deliveries, err := w.source.Fetch(ctx, w.cfg.FetchBatch, w.cfg.FetchMaxWait)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(w.cfg.RetryDelay):
			}
			continue
		}
		for _, d := range deliveries {
			_ = w.ProcessDelivery(ctx, d)
		}
	}
}
