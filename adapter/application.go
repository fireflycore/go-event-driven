package adapter

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/receipt"
	"github.com/fireflycore/go-micro/app"
	"github.com/fireflycore/go-micro/logger"
	"github.com/fireflycore/gormx/tx"
)

// Application 统一持有一个应用的内部事件发布、订阅、回执闭环、故障恢复、查询端口和生命周期。
// 业务层只注册契约与业务端口方法，不接触 NATS 连接、ACK、Subject 或 Consumer 管理。
type Application struct {
	// runtime 托管 Relay、Consumer、回执收发与后台恢复循环的统一生命周期。
	runtime *Runtime
	// metrics 聚合事件发布、消费、隔离与回执观测指标。
	metrics *Metrics
	// outbox 提供业务事务内事件写入与提交后唤醒适配。
	outbox *OutboxAdapter
	// sqlDB 为只读查询发布、执行、尝试与回执记录复用的数据库连接池。
	sqlDB *sql.DB
	// txManager 用于校验等待回执的上下文已经离开发布事务。
	txManager *tx.Manager
	// receiptStore 为发布方已收回执归集只读查询存储。
	receiptStore *receipt.PGReceiverStore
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

// NewApplication 根据应用身份、同库 gormx 事务管理器与集中注册表装配纯内部事件运行时。
// 构造不自动迁移数据库，不自动创建或修改 Broker 资源；启动前统一只读预检。
func NewApplication(config ApplicationConfig, appConfig *app.Config, manager *tx.Manager, catalog *Catalog, log *logger.ServerLogger, options ...RuntimeOption) (*Application, error) {
	a := &Application{}
	if !config.Enabled {
		return a, nil
	}
	identity, err := ProducerIdentityFromAppConfig(appConfig)
	if err != nil {
		return nil, err
	}
	if config.InstanceId != "" {
		identity.InstanceId = config.InstanceId
	}
	if config.HomeRegion != "" {
		identity.HomeRegion = config.HomeRegion
	}
	if err := config.validate(catalog, identity); err != nil {
		return nil, err
	}
	if manager == nil {
		return nil, fmt.Errorf("%w: application requires a transaction manager", ErrInvalidConfig)
	}
	if err := a.assemble(config, identity, manager, catalog, log, options); err != nil {
		return nil, err
	}
	return a, nil
}

// Publish 在当前活跃 gormx 业务事务中写入已声明发布事件，并返回稳定 event_id。
func (a *Application) Publish(txCtx context.Context, eventType string, payload []byte, options ...outbox.AppendOption) (string, error) {
	if a == nil || a.outbox == nil {
		return "", fmt.Errorf("%w: application event publisher is disabled", ErrInvalidConfig)
	}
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
	if a == nil || a.sqlDB == nil {
		return PublicationView{}, fmt.Errorf("%w: application event storage is not enabled", ErrInvalidConfig)
	}
	pub, err := outbox.GetByEventId(ctx, a.sqlDB, eventId)
	if err != nil {
		return PublicationView{}, err
	}
	var receipts []receipt.ReceivedRecord
	if a.receiptStore != nil {
		receipts, err = a.receiptStore.ListByEventId(ctx, eventId)
		if err != nil {
			return PublicationView{}, err
		}
	}
	return PublicationView{
		Publication:                pub,
		Receipts:                   receipts,
		ExpectedSubscriptionsKnown: false,
	}, nil
}

// WaitReceipt 在发布事务提交后，等待指定逻辑订阅的持久化回执。ctx 需设置截止时间。
// 返回已归集的最新修订，包括拒绝和隔离。取消或超时仅结束本次等待，不撤销发布。
func (a *Application) WaitReceipt(ctx context.Context, eventId, subscriptionId string) (receipt.ReceivedRecord, error) {
	if a == nil || a.receiptStore == nil || a.txManager == nil {
		return receipt.ReceivedRecord{}, fmt.Errorf("%w: application event storage is not enabled", ErrInvalidConfig)
	}
	if ctx == nil {
		return receipt.ReceivedRecord{}, fmt.Errorf("%w: WaitReceipt requires a context", ErrInvalidConfig)
	}
	if err := inbox.RequireNoTransaction(ctx, a.txManager); err != nil {
		return receipt.ReceivedRecord{}, fmt.Errorf("adapter: wait for receipts outside the transaction: %w", err)
	}
	if strings.TrimSpace(subscriptionId) == "" || strings.ContainsAny(subscriptionId, " \t\r\n") {
		return receipt.ReceivedRecord{}, ErrInvalidConsumerScope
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
	if a == nil || a.sqlDB == nil {
		return nil, fmt.Errorf("%w: application event storage is not enabled", ErrInvalidConfig)
	}
	return inbox.QueryExecutions(ctx, a.sqlDB, filter)
}

// QueryExecutionAttempts 查询指定订阅与事件的全部独立尝试记录。
func (a *Application) QueryExecutionAttempts(ctx context.Context, subscriptionId, eventId string) ([]inbox.AttemptRecord, error) {
	if a == nil || a.sqlDB == nil {
		return nil, fmt.Errorf("%w: application event storage is not enabled", ErrInvalidConfig)
	}
	return inbox.ListAttempts(ctx, a.sqlDB, subscriptionId, eventId)
}

// Run 等待应用事件运行时退出并回收所有资源。
func (a *Application) Run(ctx context.Context) (err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if a == nil || a.runtime == nil {
		<-ctx.Done()
		return nil
	}
	defer func() { err = errors.Join(err, a.Stop(context.Background())) }()
	return a.runtime.Run(ctx)
}

// Stop 停止应用全部事件 Worker 并关闭连接。
func (a *Application) Stop(ctx context.Context) error {
	if a == nil || a.runtime == nil {
		return nil
	}
	return a.runtime.Stop(ctx)
}

// Ready 表示应用所有事件预检已经通过，关闭事件能力时不阻塞服务就绪。
func (a *Application) Ready() bool {
	return a == nil || a.runtime == nil || a.runtime.Status().State == StateRunning
}

// Status 返回统一状态，无需随着业务事件增加管理字段。
func (a *Application) Status() ApplicationStatus {
	status := ApplicationStatus{
		Runtime: RuntimeStatus{
			State:   StateStopped,
			Workers: []WorkerStatus{},
		},
	}
	if a == nil {
		return status
	}
	if a.runtime != nil {
		status.Enabled = true
		status.Runtime = a.runtime.Status()
	}
	if a.metrics != nil {
		status.Metrics = a.metrics.Snapshot()
	}
	return status
}
