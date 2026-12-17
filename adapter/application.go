package adapter

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/receipt"
	"github.com/fireflycore/go-micro/app"
	"github.com/fireflycore/go-micro/logger"
	"github.com/fireflycore/gormx/tx"
	"github.com/nats-io/nats.go"
)

// Application 统一持有一个应用的内部事件发布、订阅、回执闭环、故障恢复、查询端口和生命周期。
// 业务层只注册契约与业务端口方法，不接触 NATS 连接、ACK、Subject 或 Consumer 管理。
type Application struct {
	// runtime 托管 Relay、Consumer、回执收发与后台恢复循环的统一生命周期。
	runtime *Runtime
	// metrics 聚合事件发布、消费、隔离及消息积压指标。
	metrics *Metrics
	// outbox 提供业务事务内事件写入与提交后唤醒适配。
	outbox *OutboxAdapter
	// queue 在同一数据库中领取和查询已提交的发布记录。
	queue *outbox.Queue
	// inbox 读取各订阅的执行结果和尝试记录。
	inbox *inbox.Store
	// txManager 用于确认等待回执的上下文已经离开发布事务。
	txManager *tx.Manager
	// receiptStore 供回执接收器写入和发布方查询。
	receiptStore *receipt.ReceiverStore
	// publications 记录已声明允许发布的事件白名单映射。
	publications map[string]event.EventDescriptor
}

// ApplicationStatus 是服务管理接口使用的统一事件运行状态。
type ApplicationStatus struct {
	// Enabled 指示本应用的事件运行时是否已启用。
	Enabled bool `json:"enabled"`
	// Runtime 为当前各托管组件（Relay/Consumer/回执/恢复）的运行态快照。
	Runtime RuntimeStatus `json:"runtime"`
	// Metrics 为当前累计观测指标快照。
	Metrics MetricsSnapshot `json:"metrics"`
}

// PublicationView 汇总单条发布事实与发布方已归集的回执视图。
// 没有期待订阅快照时 ExpectedSubscriptionsKnown 明确为 false，不伪造“全部消费者已完成”。
type PublicationView struct {
	// Publication 为 sys_outbox 中的本地发布记录与投递状态。
	Publication outbox.Record `json:"publication"`
	// Receipts 为发布方已归集的各逻辑订阅执行回执列表。
	Receipts []receipt.ReceivedRecord `json:"receipts"`
	// ExpectedSubscriptionsKnown 标记是否存在权威期待订阅集合快照（无快照时恒为 false）。
	ExpectedSubscriptionsKnown bool `json:"expected_subscriptions_known"`
}

// NewApplication 使用服务提供的事务管理器和 NATS 客户端装配事件运行时。
// 服务禁用事件时跳过构造。数据库和 NATS 连接的生命周期由调用方管理。
// log 复用服务的 Zap 和 OTel 输出，传入 nil 时不写日志。
func NewApplication(
	config ApplicationConfig,
	appConfig *app.Config,
	manager *tx.Manager,
	nc *nats.Conn,
	catalog *Catalog,
	log *logger.ServerLogger,
	options ...RuntimeOption,
) (*Application, error) {
	identity, err := ProducerIdentityFromAppConfig(appConfig)
	if err != nil {
		return nil, err
	}
	identity.InstanceId = cmp.Or(config.InstanceId, identity.InstanceId)
	identity.HomeRegion = config.HomeRegion
	if err := config.validate(catalog, identity); err != nil {
		return nil, err
	}
	if manager == nil {
		return nil, fmt.Errorf("%w: application requires a transaction manager", ErrInvalidConfig)
	}
	if nc == nil {
		return nil, fmt.Errorf("%w: application requires a NATS connection", ErrInvalidConfig)
	}
	a := &Application{txManager: manager, publications: catalog.publications}
	if err := a.assemble(config, identity, nc, catalog, log, options); err != nil {
		return nil, err
	}
	return a, nil
}

// Publish 在当前活跃 gormx 业务事务中写入已声明发布事件，并返回稳定 event_id。
func (a *Application) Publish(txCtx context.Context, eventType string, payload []byte, options ...outbox.AppendOption) (string, error) {
	if _, allowed := a.publications[eventType]; !allowed {
		return "", fmt.Errorf("%w: event %q is not declared for publication", ErrInvalidConfig, eventType)
	}
	return a.outbox.AppendWithId(txCtx, eventType, payload, options...)
}

// Append 在当前活跃 gormx 业务事务中写入已声明发布事件。
func (a *Application) Append(ctx context.Context, eventType string, payload []byte, options ...outbox.AppendOption) error {
	_, err := a.Publish(ctx, eventType, payload, options...)
	return err
}

// QueryPublication 按 event_id 查询持久化发布记录及已归集的订阅回执。
func (a *Application) QueryPublication(ctx context.Context, eventId string) (PublicationView, error) {
	pub, err := a.queue.GetByEventId(ctx, eventId)
	if err != nil {
		return PublicationView{}, err
	}
	receipts, err := a.receiptStore.ListByEventId(ctx, eventId)
	if err != nil {
		return PublicationView{}, err
	}
	return PublicationView{
		Publication: pub,
		Receipts:    receipts,
	}, nil
}

// WaitReceipt 在发布事务提交后，等待指定逻辑订阅的持久化回执。ctx 需设置截止时间。
// 返回已归集的最新修订，包括拒绝和隔离。取消或超时仅结束本次等待，不撤销发布。
func (a *Application) WaitReceipt(ctx context.Context, eventId, subscriptionId string) (receipt.ReceivedRecord, error) {
	if ctx == nil {
		return receipt.ReceivedRecord{}, fmt.Errorf("%w: WaitReceipt requires a context", ErrInvalidConfig)
	}
	if err := inbox.RequireNoTransaction(ctx, a.txManager); err != nil {
		return receipt.ReceivedRecord{}, fmt.Errorf("adapter: wait for receipts outside the transaction: %w", err)
	}
	if err := validateConsumerScope(subscriptionId); err != nil {
		return receipt.ReceivedRecord{}, err
	}
	if err := ctx.Err(); err != nil {
		return receipt.ReceivedRecord{}, err
	}
	if _, ok := ctx.Deadline(); !ok {
		return receipt.ReceivedRecord{}, fmt.Errorf("%w: WaitReceipt requires a context deadline", ErrInvalidConfig)
	}

	// 先查已落库的回执。共享接收进度时，另一实例可能已经归集了结果。
	const maxDelay = 200 * time.Millisecond
	delay := 10 * time.Millisecond
	for {
		rec, err := a.receiptStore.GetBySubscription(ctx, eventId, subscriptionId)
		if err == nil {
			return rec, nil
		}
		// 驱动取消在途查询时可能返回数据库错误，保留调用方的取消或超时语义。
		if ctxErr := ctx.Err(); ctxErr != nil {
			return receipt.ReceivedRecord{}, ctxErr
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return receipt.ReceivedRecord{}, err
		}
		select {
		case <-ctx.Done():
			return receipt.ReceivedRecord{}, ctx.Err()
		case <-time.After(delay):
			delay = min(2*delay, maxDelay)
		}
	}
}

// QueryExecutions 按逻辑订阅、状态与时间范围查询持久化执行记录。
func (a *Application) QueryExecutions(ctx context.Context, filter inbox.ExecutionFilter) ([]inbox.Record, error) {
	return a.inbox.QueryExecutions(ctx, filter)
}

// QueryExecutionAttempts 查询指定订阅与事件的全部独立尝试记录。
func (a *Application) QueryExecutionAttempts(ctx context.Context, subscriptionId, eventId string) ([]inbox.AttemptRecord, error) {
	return a.inbox.ListAttempts(ctx, subscriptionId, eventId)
}

// Run 执行预检并等待后台任务退出。
func (a *Application) Run(ctx context.Context) error {
	return a.runtime.Run(ctx)
}

// Stop 停止事件任务并注销指标，保留服务注入的数据库和 NATS 连接。
func (a *Application) Stop(ctx context.Context) error {
	return a.runtime.Stop(ctx)
}

// Ready 报告预检是否已通过且运行时仍在工作。
func (a *Application) Ready() bool {
	return a.runtime.Ready()
}

// Status 返回当前运行状态和最近一次指标快照。
func (a *Application) Status() ApplicationStatus {
	return ApplicationStatus{
		Enabled: true,
		Runtime: a.runtime.Status(),
		Metrics: a.metrics.Snapshot(),
	}
}
