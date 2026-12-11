package adapter

import (
	"context"
	"time"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/fireflycore/go-micro/logger"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
)

// NewRelayHooks 将 relay.Worker 事件回调桥接到 go-micro/logger.ServerLogger 与 OTel 计数器。
// 仅记录路由、事件 Id、claim_token 与诊断错误，绝不记录事件载荷或凭据。
func NewRelayHooks(log *logger.ServerLogger, m *Metrics) relay.Hooks {
	return relay.Hooks{
		OnPublished: func(ctx context.Context, rec outbox.ClaimedRecord) {
			if m != nil && m.relayPublishedCounter != nil {
				m.relayPublishedCounter.Add(ctx, 1, metric.WithAttributes(
					attribute.String("event.type", rec.EventType),
				))
			}
		},
		OnRetry: func(ctx context.Context, rec outbox.ClaimedRecord, nextRetryAt time.Time, err error) {
			if m != nil && m.relayRetryCounter != nil {
				m.relayRetryCounter.Add(ctx, 1, metric.WithAttributes(
					attribute.String("event.type", rec.EventType),
				))
			}
			if log != nil {
				log.WithContextWarn(ctx, "outbox relay scheduled retry",
					zap.String("event_id", rec.Id),
					zap.String("event_type", rec.EventType),
					zap.String("subject", rec.Subject),
					zap.Int64("claim_token", rec.ClaimToken),
					zap.Int32("retry_count", rec.RetryCount),
					zap.Time("next_retry_at", nextRetryAt),
					zap.Error(err),
				)
			}
		},
		OnDead: func(ctx context.Context, rec outbox.ClaimedRecord, err error) {
			if m != nil && m.relayDeadCounter != nil {
				m.relayDeadCounter.Add(ctx, 1, metric.WithAttributes(
					attribute.String("event.type", rec.EventType),
				))
			}
			if log != nil {
				log.WithContextError(ctx, "outbox record marked DEAD",
					zap.String("event_id", rec.Id),
					zap.String("event_type", rec.EventType),
					zap.String("subject", rec.Subject),
					zap.Int64("claim_token", rec.ClaimToken),
					zap.Int32("retry_count", rec.RetryCount),
					zap.Error(err),
				)
			}
		},
		OnFenceLost: func(ctx context.Context, rec outbox.ClaimedRecord, phase string) {
			if m != nil && m.relayFenceLostCounter != nil {
				m.relayFenceLostCounter.Add(ctx, 1, metric.WithAttributes(
					attribute.String("event.type", rec.EventType),
					attribute.String("phase", phase),
				))
			}
			if log != nil {
				log.WithContextWarn(ctx, "outbox relay lost CAS fencing ownership",
					zap.String("event_id", rec.Id),
					zap.String("event_type", rec.EventType),
					zap.Int64("claim_token", rec.ClaimToken),
					zap.String("phase", phase),
				)
			}
		},
		OnError: func(ctx context.Context, stage string, err error) {
			if log != nil {
				log.WithContextError(ctx, "outbox relay stage error",
					zap.String("stage", stage),
					zap.Error(err),
				)
			}
		},
		OnPurged: func(ctx context.Context, deleted int64) {
			if log != nil && deleted > 0 {
				log.WithContextInfo(ctx, "outbox relay purged expired SENT records",
					zap.Int64("deleted", deleted),
				)
			}
		},
	}
}

// NewConsumerHooks 将 consumer.Runner 事件回调桥接到 go-micro/logger.ServerLogger 与 OTel 计数器。
func NewConsumerHooks(log *logger.ServerLogger, m *Metrics) consumer.Hooks {
	return consumer.Hooks{
		OnProcessed: func(ctx context.Context, env *event.Envelope, _ consumer.Delivery) {
			if m != nil && m.consumerProcessedCounter != nil && env != nil {
				m.consumerProcessedCounter.Add(ctx, 1, metric.WithAttributes(
					attribute.String("event.type", env.EventType),
					attribute.String("event.source_app_id", env.SourceAppId),
				))
			}
		},
		OnDuplicate: func(ctx context.Context, env *event.Envelope, _ consumer.Delivery) {
			if m != nil && m.consumerDuplicateCounter != nil && env != nil {
				m.consumerDuplicateCounter.Add(ctx, 1, metric.WithAttributes(
					attribute.String("event.type", env.EventType),
					attribute.String("event.source_app_id", env.SourceAppId),
				))
			}
		},
		OnQuarantined: func(ctx context.Context, d consumer.Delivery, decision quarantine.FailureDecision, err error) {
			if m != nil && m.consumerQuarantinedCounter != nil {
				m.consumerQuarantinedCounter.Add(ctx, 1, metric.WithAttributes(
					attribute.String("quarantine.status", string(decision.Status)),
				))
			}
			if log != nil {
				var subject, originRef string
				if d != nil {
					subject = d.Subject()
					originRef = d.OriginRef()
				}
				log.WithContextError(ctx, "consumer quarantined message",
					zap.String("quarantine_id", decision.RecordId),
					zap.String("recovery_key", decision.RecoveryKey),
					zap.String("status", string(decision.Status)),
					zap.Int32("failure_count", decision.FailureCount),
					zap.String("subject", subject),
					zap.String("origin_ref", originRef),
					zap.Error(err),
				)
			}
		},
		OnFailure: func(ctx context.Context, d consumer.Delivery, stage string, err error) {
			if m != nil && m.consumerFailureCounter != nil {
				m.consumerFailureCounter.Add(ctx, 1, metric.WithAttributes(
					attribute.String("stage", stage),
				))
			}
			if log != nil {
				var subject, originRef string
				if d != nil {
					subject = d.Subject()
					originRef = d.OriginRef()
				}
				log.WithContextWarn(ctx, "consumer processing failure",
					zap.String("stage", stage),
					zap.String("subject", subject),
					zap.String("origin_ref", originRef),
					zap.Error(err),
				)
			}
		},
		OnPanic: func(ctx context.Context, d consumer.Delivery, recovered any, _ []byte) {
			if m != nil && m.consumerPanicCounter != nil {
				m.consumerPanicCounter.Add(ctx, 1)
			}
			if log != nil {
				var subject, originRef string
				if d != nil {
					subject = d.Subject()
					originRef = d.OriginRef()
				}
				log.WithContextError(ctx, "consumer handler panicked",
					zap.Any("recovered", recovered),
					zap.String("subject", subject),
					zap.String("origin_ref", originRef),
				)
			}
		},
	}
}

// NewQuarantineWorkerHooks 将 quarantine.Worker 事件回调桥接到 go-micro/logger.ServerLogger 与 OTel 计数器。
func NewQuarantineWorkerHooks(log *logger.ServerLogger, m *Metrics) quarantine.WorkerHooks {
	return quarantine.WorkerHooks{
		OnResolved: func(ctx context.Context, rec quarantine.Record) {
			if m != nil && m.quarantineResolvedCounter != nil {
				m.quarantineResolvedCounter.Add(ctx, 1, metric.WithAttributes(
					attribute.String("event.consumer_scope", rec.ConsumerScope),
				))
			}
			if log != nil {
				log.WithContextInfo(ctx, "quarantine record redriven and resolved",
					zap.String("quarantine_id", rec.Id),
					zap.String("consumer_scope", rec.ConsumerScope),
					zap.String("recovery_key", rec.RecoveryKey),
				)
			}
		},
		OnFailed: func(ctx context.Context, rec quarantine.Record, err error) {
			if m != nil && m.quarantineRedriveFailed != nil {
				m.quarantineRedriveFailed.Add(ctx, 1, metric.WithAttributes(
					attribute.String("event.consumer_scope", rec.ConsumerScope),
				))
			}
			if log != nil {
				log.WithContextWarn(ctx, "quarantine record redrive failed and returned to QUARANTINED",
					zap.String("quarantine_id", rec.Id),
					zap.String("consumer_scope", rec.ConsumerScope),
					zap.String("recovery_key", rec.RecoveryKey),
					zap.Error(err),
				)
			}
		},
		OnFenceLost: func(ctx context.Context, rec quarantine.Record, phase string) {
			if log != nil {
				log.WithContextWarn(ctx, "quarantine worker lost CAS fencing ownership",
					zap.String("quarantine_id", rec.Id),
					zap.String("consumer_scope", rec.ConsumerScope),
					zap.Int64("claim_token", rec.ClaimToken),
					zap.String("phase", phase),
				)
			}
		},
		OnError: func(ctx context.Context, stage string, err error) {
			if log != nil {
				log.WithContextError(ctx, "quarantine worker stage error",
					zap.String("stage", stage),
					zap.Error(err),
				)
			}
		},
	}
}
