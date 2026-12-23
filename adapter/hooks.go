package adapter

import (
	"context"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/receipt"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/fireflycore/go-micro/logger"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
)

func receiptErrorHandler(log *logger.ServerLogger, worker string) receipt.ErrorHandler {
	if log == nil {
		return nil
	}
	return func(ctx context.Context, failure receipt.Failure) {
		fields := []zap.Field{
			zap.String("worker", worker),
			zap.String("stage", failure.Stage),
			zap.Error(failure.Err),
		}
		if failure.EventId != "" {
			fields = append(fields, zap.String("event_id", failure.EventId))
		}
		if failure.ReceiptId != "" {
			fields = append(fields, zap.String("receipt_id", failure.ReceiptId))
		}
		if failure.Stage == receipt.StageRetryScheduled {
			log.WithContextWarn(ctx, "receipt relay scheduled retry", fields...)
			return
		}
		log.WithContextError(ctx, "event receipt worker failed", fields...)
	}
}

// RelayHooks 将 relay.Worker 事件回调桥接到 go-micro/logger.ServerLogger 与 OTel 计数器。
// 仅记录路由、事件 Id、claim_token 与诊断错误，绝不记录事件载荷或凭据。
func (m *Metrics) RelayHooks() relay.Hooks {
	log := m.cfg.Logger
	return relay.Hooks{
		OnPublished: func(ctx context.Context, rec outbox.ClaimedRecord) {
			m.relayPublishedCounter.Add(ctx, 1, metric.WithAttributes(
				attribute.String("event.type", rec.EventType),
			))
		},
		OnRetry: func(ctx context.Context, rec outbox.ClaimedRecord, nextRetryAt time.Time, err error) {
			m.relayRetryCounter.Add(ctx, 1, metric.WithAttributes(
				attribute.String("event.type", rec.EventType),
			))
			log.WithContextWarn(ctx, "outbox relay scheduled retry",
				zap.String("event_id", rec.Id),
				zap.String("event_type", rec.EventType),
				zap.String("subject", rec.Subject),
				zap.Int64("claim_token", rec.ClaimToken),
				zap.Int32("retry_count", rec.RetryCount),
				zap.Time("next_retry_at", nextRetryAt),
				zap.Error(err),
			)
		},
		OnDead: func(ctx context.Context, rec outbox.ClaimedRecord, err error) {
			m.relayDeadCounter.Add(ctx, 1, metric.WithAttributes(
				attribute.String("event.type", rec.EventType),
			))
			log.WithContextError(ctx, "outbox record marked DEAD",
				zap.String("event_id", rec.Id),
				zap.String("event_type", rec.EventType),
				zap.String("subject", rec.Subject),
				zap.Int64("claim_token", rec.ClaimToken),
				zap.Int32("retry_count", rec.RetryCount),
				zap.Error(err),
			)
		},
		OnFenceLost: func(ctx context.Context, rec outbox.ClaimedRecord, phase string) {
			m.relayFenceLostCounter.Add(ctx, 1, metric.WithAttributes(
				attribute.String("event.type", rec.EventType),
				attribute.String("phase", phase),
			))
			log.WithContextWarn(ctx, "outbox relay lost CAS fencing ownership",
				zap.String("event_id", rec.Id),
				zap.String("event_type", rec.EventType),
				zap.Int64("claim_token", rec.ClaimToken),
				zap.String("phase", phase),
			)
		},
		OnError: func(ctx context.Context, stage string, err error) {
			log.WithContextError(ctx, "outbox relay stage error",
				zap.String("stage", stage),
				zap.Error(err),
			)
		},
		OnPurged: func(ctx context.Context, deleted int64) {
			log.WithContextInfo(ctx, "outbox relay purged expired SENT records",
				zap.Int64("deleted", deleted),
			)
		},
	}
}

// consumerLogKey 在本次消费上下文中标识日志字段，避免与业务键冲突。
type consumerLogKey struct{}

// consumerLogFields 保存已识别的事件和订阅信息，供后续处理阶段记录日志。
type consumerLogFields struct {
	// eventId 关联同一事件的发布、消费和回执日志。
	eventId string
	// eventType 标识消费的事件契约。
	eventType string
	// scope 标识本次执行的逻辑订阅，重驱时使用获准的目标职责。
	scope string
}

func deliveryFields(ctx context.Context, d consumer.Delivery) []zap.Field {
	var fields []zap.Field
	if d != nil {
		fields = append(fields, zap.String("subject", d.Subject()), zap.String("origin_ref", d.OriginRef()))
	}
	if msg, ok := ctx.Value(consumerLogKey{}).(consumerLogFields); ok {
		fields = append(fields, zap.String("event_id", msg.eventId), zap.String("event_type", msg.eventType),
			zap.String("consumer_scope", msg.scope))
	}
	return fields
}

// ConsumerHooks 将 consumer.Runner 事件回调桥接到 go-micro/logger.ServerLogger 与 OTel 计数器。
func (m *Metrics) ConsumerHooks() consumer.Hooks {
	log := m.cfg.Logger
	return consumer.Hooks{
		OnProcessed: func(ctx context.Context, env *event.Envelope, _ consumer.Delivery) {
			m.consumerProcessedCounter.Add(ctx, 1, metric.WithAttributes(
				attribute.String("event.type", env.EventType),
				attribute.String("event.source_app_id", env.SourceAppId),
			))
		},
		OnDuplicate: func(ctx context.Context, env *event.Envelope, _ consumer.Delivery) {
			m.consumerDuplicateCounter.Add(ctx, 1, metric.WithAttributes(
				attribute.String("event.type", env.EventType),
				attribute.String("event.source_app_id", env.SourceAppId),
			))
		},
		OnQuarantined: func(ctx context.Context, d consumer.Delivery, decision quarantine.FailureDecision, err error) {
			m.consumerQuarantinedCounter.Add(ctx, 1, metric.WithAttributes(
				attribute.String("quarantine.status", string(decision.Status)),
			))
			fields := append(deliveryFields(ctx, d),
				zap.String("quarantine_id", decision.RecordId),
				zap.String("recovery_key", decision.RecoveryKey),
				zap.String("status", string(decision.Status)),
				zap.Int32("failure_count", decision.FailureCount),
				zap.Error(err),
			)
			log.WithContextError(ctx, "consumer quarantined message", fields...)
		},
		OnFailure: func(ctx context.Context, d consumer.Delivery, stage string, err error) {
			m.consumerFailureCounter.Add(ctx, 1, metric.WithAttributes(
				attribute.String("stage", stage),
			))
			fields := append(deliveryFields(ctx, d), zap.String("stage", stage), zap.Error(err))
			log.WithContextWarn(ctx, "consumer processing failure", fields...)
		},
		OnPanic: func(ctx context.Context, d consumer.Delivery, recovered any, _ []byte) {
			m.consumerPanicCounter.Add(ctx, 1)
			fields := append(deliveryFields(ctx, d), zap.Any("recovered", recovered))
			log.WithContextError(ctx, "consumer handler panicked", fields...)
		},
	}
}

// QuarantineWorkerHooks 将 quarantine.Worker 事件回调桥接到 go-micro/logger.ServerLogger 与 OTel 计数器。
func (m *Metrics) QuarantineWorkerHooks() quarantine.WorkerHooks {
	log := m.cfg.Logger
	return quarantine.WorkerHooks{
		OnResolved: func(ctx context.Context, rec quarantine.Record) {
			m.quarantineResolvedCounter.Add(ctx, 1, metric.WithAttributes(
				attribute.String("event.consumer_scope", rec.ConsumerScope),
			))
			log.WithContextInfo(ctx, "quarantine record redriven and resolved",
				zap.String("quarantine_id", rec.Id),
				zap.String("consumer_scope", rec.ConsumerScope),
				zap.String("recovery_key", rec.RecoveryKey),
			)
		},
		OnFailed: func(ctx context.Context, rec quarantine.Record, err error) {
			m.quarantineRedriveFailed.Add(ctx, 1, metric.WithAttributes(
				attribute.String("event.consumer_scope", rec.ConsumerScope),
			))
			log.WithContextWarn(ctx, "quarantine record redrive failed and returned to QUARANTINED",
				zap.String("quarantine_id", rec.Id),
				zap.String("consumer_scope", rec.ConsumerScope),
				zap.String("recovery_key", rec.RecoveryKey),
				zap.Error(err),
			)
		},
		OnFenceLost: func(ctx context.Context, rec quarantine.Record, phase string) {
			log.WithContextWarn(ctx, "quarantine worker lost CAS fencing ownership",
				zap.String("quarantine_id", rec.Id),
				zap.String("consumer_scope", rec.ConsumerScope),
				zap.Int64("claim_token", rec.ClaimToken),
				zap.String("phase", phase),
			)
		},
		OnError: func(ctx context.Context, stage string, err error) {
			log.WithContextError(ctx, "quarantine worker stage error",
				zap.String("stage", stage),
				zap.Error(err),
			)
		},
	}
}
