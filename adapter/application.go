package adapter

import (
	"context"
	"errors"
	"fmt"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/saga"
	"github.com/fireflycore/go-micro/app"
	"github.com/fireflycore/go-micro/logger"
	"github.com/fireflycore/gormx/tx"
)

// Application 统一持有一个应用的发布、订阅、消息驱动 Saga 编排/参与、故障恢复和生命周期。
// 业务只注册契约和方法，不自行管理连接、Runner 或确认消息。
type Application struct {
	runtime          *Runtime
	metrics          *Metrics
	outbox           outbox.Outbox
	publications     map[string]event.EventDescriptor
	sagaOrchestrator *saga.Orchestrator
	sagaParticipants map[string]*saga.Participant
}

// ApplicationStatus 是服务管理接口使用的统一事件状态。
type ApplicationStatus struct {
	Enabled bool            `json:"enabled"`
	Runtime RuntimeStatus   `json:"runtime"`
	Metrics MetricsSnapshot `json:"metrics"`
}

// NewApplication 根据应用身份、同库事务管理器和集中注册表按需装配事件与分布式事务能力。
// 纯 RPC 事务（Enabled=false 且 Transactions.Enabled=true）不要求 Broker 配置、连接或 Outbox。
// 构造不迁移数据库，不创建或修改 Broker 资源；启动前统一只读预检。
func NewApplication(config ApplicationConfig, appConfig *app.Config, manager *tx.Manager, catalog *Catalog, log *logger.ServerLogger, options ...RuntimeOption) (*Application, error) {
	a := &Application{}
	if !config.anyEnabled() {
		return a, nil
	}
	identity, err := ProducerIdentityFromAppConfig(appConfig)
	if err != nil {
		return nil, err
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

// Append 仅允许发布 Catalog 显式声明的事件，并复用当前业务事务。
func (a *Application) Append(ctx context.Context, eventType string, payload []byte, options ...outbox.AppendOption) error {
	if a == nil || a.outbox == nil {
		return fmt.Errorf("%w: application event publisher is disabled", ErrInvalidConfig)
	}
	if _, allowed := a.publications[eventType]; !allowed {
		return fmt.Errorf("%w: event %q is not declared for publication", ErrInvalidConfig, eventType)
	}
	return a.outbox.Append(ctx, eventType, payload, options...)
}

// Saga 返回嵌入本应用的持久化 Saga 编排器；未注册 Saga 流程或禁用事件能力时返回 nil。
func (a *Application) Saga() *saga.Orchestrator {
	if a == nil {
		return nil
	}
	return a.sagaOrchestrator
}

// SagaParticipant 按稳定 participantScope 返回已注册的 Saga 参与方执行器（便于只读审计或故障检查）。
func (a *Application) SagaParticipant(scope string) *saga.Participant {
	if a == nil || a.sagaParticipants == nil {
		return nil
	}
	return a.sagaParticipants[scope]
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
