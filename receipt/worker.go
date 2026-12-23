package receipt

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Publisher 抽象向独立回执控制通道发布消息的能力（使用稳定 receipt_id 作为 NATS Msg-ID）。
type Publisher interface {
	// Publish 以回执 ID 去重，将序列化结果发送至原发布方的控制主题。
	Publish(ctx context.Context, subject, msgId string, data []byte) error
}

// Delivery 抽象独立回执控制通道的单条投递消息。
type Delivery interface {
	// Subject 返回回执主题，用于核对环境和目标服务。
	Subject() string
	// Data 返回尚未解码的回执信封字节。
	Data() []byte
	// Ack 在回执归集成功后确认消息。
	Ack(ctx context.Context) error
	// NakWithDelay 归集暂时失败时请求延迟重投。
	NakWithDelay(ctx context.Context, delay time.Duration) error
	// Term 停止投递无法解码或不属于当前接收方的回执。
	Term(ctx context.Context) error
}

// DeliverySource 抽象回执控制通道的拉取源。
type DeliverySource interface {
	// Fetch 在等待上限内拉取至多 batch 条待确认回执。
	Fetch(ctx context.Context, batch int, maxWait time.Duration) ([]Delivery, error)
}

// Observer 可选应用回执观察回调，仅在回执归集提交且修订为新版本时触发，绝不生成二次回执。
type Observer func(ctx context.Context, env *Envelope)

// 允许已有的自定义队列继续以租约截止时间约束发送。
type leaseRenewer interface {
	// RenewLease 使用领取令牌延长当前回执的发送租约。
	RenewLease(ctx context.Context, id string, token int64, now, until time.Time) (bool, error)
}

// StageRetryScheduled 表示发送失败后已成功安排重试。
const StageRetryScheduled = "retry_scheduled"

// Failure 描述回执处理失败的阶段。批次错误和无法解码的消息没有回执标识。
type Failure struct {
	// Stage 标识失败所处阶段，StageRetryScheduled 表示重试计划已落库。
	Stage string
	// EventId 关联原事件，批次级错误时为空。
	EventId string
	// ReceiptId 关联本次回执，无法解析信封时为空。
	ReceiptId string
	// Err 保留底层错误供应用记录和分类。
	Err error
}

// ErrorHandler 由应用提供，回执组件不自行选择日志输出。
type ErrorHandler func(context.Context, Failure)

func (h ErrorHandler) report(ctx context.Context, failure Failure) {
	if h != nil {
		h(ctx, failure)
	}
}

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

// DefaultRelayConfig 返回待发回执的轮询、租约和重试默认值。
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
	queue RelayQueue
	// pub 为独立回执控制通道发布器。
	pub Publisher
	// cfg 为归一化后的中继运行配置。
	cfg RelayConfig
	// wakeup 用于消费事务提交后非阻塞唤醒发送循环。
	wakeup <-chan struct{}
	// OnError 接收领取、投递和写回错误。
	OnError ErrorHandler
}

// NewRelayWorker 装配消费方的回执中继器，未提供唤醒通道时按周期轮询。
func NewRelayWorker(queue RelayQueue, pub Publisher, cfg RelayConfig, wakeup <-chan struct{}) (*RelayWorker, error) {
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
	}, nil
}

// RunOnce 返回本轮领取数量和错误，逐条通过 OnError 上报。单条写回失败不会阻止同批其他回执投递。
func (w *RelayWorker) RunOnce(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	now := time.Now().UTC()
	items, err := w.queue.ClaimBatch(ctx, w.cfg.BatchSize, w.cfg.Lease, now)
	if err != nil {
		if ctx.Err() == nil {
			w.OnError.report(ctx, Failure{Stage: "claim", Err: err})
		}
		return 0, err
	}
	var failures []error
	until := now.Add(w.cfg.Lease)
	for i := range items {
		if ctx.Err() != nil {
			break
		}
		item := &items[i]
		if err := w.send(ctx, item, until); err != nil {
			w.OnError.report(ctx, Failure{Stage: "send", EventId: item.EventId, ReceiptId: item.ReceiptId, Err: err})
			failures = append(failures, fmt.Errorf("receipt %s: %w", item.ReceiptId, err))
		}
	}
	return len(items), errors.Join(failures...)
}

func (w *RelayWorker) send(ctx context.Context, item *PendingRecord, until time.Time) error {
	if item.LockedUntil != nil {
		until = *item.LockedUntil
	}
	now := time.Now().UTC()
	// 已经过期的行交给下一轮重新领取，旧令牌不能继续投递。
	if !until.After(now) {
		return nil
	}
	if q, ok := w.queue.(leaseRenewer); ok && until.Sub(now) <= w.cfg.SendTimeout {
		until = now.Add(w.cfg.Lease)
		owned, err := q.RenewLease(ctx, item.ReceiptId, item.ClaimToken, now, until)
		if err != nil {
			return fmt.Errorf("renew lease: %w", err)
		}
		if !owned {
			return errors.New("lease lost before publish")
		}
	}

	sendCtx, cancel := context.WithTimeout(ctx, min(w.cfg.SendTimeout, time.Until(until)))
	if err := sendCtx.Err(); err != nil {
		cancel()
		return err
	}
	pubErr := w.pub.Publish(sendCtx, item.TargetSubject, item.ReceiptId, item.PayloadBytes)
	cancel()

	// 退出时也给已发出的回执一次有截止时间的状态写回机会。
	writeCtx, done := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.SendTimeout)
	defer done()
	var owned bool
	var err error
	if pubErr == nil {
		owned, err = w.queue.MarkSent(writeCtx, item.ReceiptId, item.ClaimToken, time.Now().UTC())
	} else {
		delay := w.cfg.RetryBackoff * time.Duration(min(int(item.RetryCount)+1, 16))
		owned, err = w.queue.MarkRetry(writeCtx, item.ReceiptId, item.ClaimToken, time.Now().UTC().Add(delay), pubErr.Error())
	}
	if err != nil {
		return fmt.Errorf("write delivery status: %w", errors.Join(pubErr, err))
	}
	if !owned {
		return errors.New("lease lost during status update")
	}
	if pubErr != nil {
		w.OnError.report(writeCtx, Failure{Stage: StageRetryScheduled, EventId: item.EventId, ReceiptId: item.ReceiptId, Err: pubErr})
	}
	return nil
}

// Run 持续轮询并响应事务提交后唤醒，直到 ctx 取消。
func (w *RelayWorker) Run(ctx context.Context) error {
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	for {
		n, err := w.RunOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err == nil && n == w.cfg.BatchSize {
			continue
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
	// ExpectedService 用于核对回执目标，应用装配时取发布方的应用 ID。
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
	store Writer
	// cfg 为归一化后的接收运行配置。
	cfg ReceiverConfig
	// observer 为可选的应用层新修订回执观察回调。
	observer Observer
	// OnError 接收拉取和处理错误。
	OnError ErrorHandler
}

// NewReceiverWorker 装配发布方的回执接收器，新修订入库且确认消息后才通知观察者。
func NewReceiverWorker(source DeliverySource, store Writer, cfg ReceiverConfig, observer Observer) (*ReceiverWorker, error) {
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
	}, nil
}

// ProcessDelivery 处理单条控制回执消息：校验控制 Subject 与信封后幂等归集，确认保存后再 ACK。
func (w *ReceiverWorker) ProcessDelivery(ctx context.Context, d Delivery) (err error) {
	if d == nil {
		return nil
	}
	failure := Failure{Stage: "validate"}
	defer func() {
		if err != nil && ctx.Err() == nil {
			failure.Err = err
			w.OnError.report(ctx, failure)
		}
	}()
	envName, sourceService, err := ParseSubject(d.Subject())
	if err != nil {
		return errors.Join(err, d.Term(ctx))
	}
	if w.cfg.ExpectedEnv != "" && envName != w.cfg.ExpectedEnv {
		return errors.Join(fmt.Errorf("%w: subject env %q != expected %q", ErrInvalidReceiptSubject, envName, w.cfg.ExpectedEnv), d.Term(ctx))
	}
	if w.cfg.ExpectedService != "" && sourceService != w.cfg.ExpectedService {
		return errors.Join(fmt.Errorf("%w: subject source_service %q != expected %q", ErrInvalidReceiptSubject, sourceService, w.cfg.ExpectedService), d.Term(ctx))
	}
	env, err := UnmarshalEnvelope(d.Data())
	if err != nil {
		return errors.Join(err, d.Term(ctx))
	}
	if env.SourceService != sourceService {
		return errors.Join(fmt.Errorf("%w: envelope source_service %q != subject %q", ErrInvalidReceipt, env.SourceService, sourceService), d.Term(ctx))
	}
	failure.EventId, failure.ReceiptId = env.EventId, env.ReceiptId
	failure.Stage = "save"
	updated, err := w.store.SaveReceived(ctx, env, time.Now().UTC())
	if err != nil {
		return errors.Join(err, d.NakWithDelay(ctx, w.cfg.RetryDelay))
	}
	failure.Stage = "ack"
	if err := d.Ack(ctx); err != nil {
		return err
	}
	if updated && w.observer != nil {
		w.safeObserve(ctx, env)
	}
	return nil
}

func (w *ReceiverWorker) safeObserve(ctx context.Context, env *Envelope) {
	defer func() {
		if recovered := recover(); recovered != nil {
			w.OnError.report(ctx, Failure{
				Stage: "observe", EventId: env.EventId, ReceiptId: env.ReceiptId,
				Err: fmt.Errorf("receipt: observer panic: %v", recovered),
			})
		}
	}()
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
			w.OnError.report(ctx, Failure{Stage: "fetch", Err: err})
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(w.cfg.RetryDelay):
			}
			continue
		}
		for _, d := range deliveries {
			if ctx.Err() != nil {
				return nil
			}
			_ = w.ProcessDelivery(ctx, d)
		}
	}
}
