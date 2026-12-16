package consumer

import (
	"context"
	"errors"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/quarantine"
)

// 无法解码的消息仅凭原始投递位置隔离。存在有效信封时，结果与回执随隔离事务一起提交。
func failureInput(d Delivery, processor *inbox.TransactionalProcessor, env *event.Envelope, reason string, cause error) quarantine.FailureInput {
	in := quarantine.FailureInput{
		ConsumerScope: processor.ConsumerScope(),
		OriginRef:     d.OriginRef(),
		Subject:       d.Subject(),
		RawPayload:    d.Data(),
		ReasonCode:    reason,
		LastError:     cause.Error(),
	}
	if env != nil {
		in.EventId = env.EventId
		in.SafeHeaders = env.Extensions
		in.OnQuarantined = func(txCtx context.Context) error {
			return processor.RecordQuarantinedInTx(txCtx, env, reason, cause)
		}
	}
	return in
}

func (r *Runner) handlePoisonMessage(
	ctx context.Context,
	d Delivery,
	processor *inbox.TransactionalProcessor,
	env *event.Envelope,
	reasonCode string,
	cause error,
) {
	if r.quarantineStore == nil {
		r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
		return
	}
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.GracePeriod)
	in := failureInput(d, processor, env, reasonCode, cause)
	decision, err := r.quarantineStore.QuarantineImmediately(writeCtx, in)
	cancel()
	if err != nil {
		// 隔离未提交，保留消息供后续重投。
		r.reportFailure(ctx, d, "quarantine_write", err)
		r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
		return
	}

	if r.hooks.OnQuarantined != nil {
		r.hooks.OnQuarantined(ctx, d, decision, cause)
	}
	if decision.ShouldTermAck {
		r.termWithGrace(ctx, d)
		return
	}
	r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
}

func (r *Runner) handleBusinessFailure(
	ctx context.Context,
	d Delivery,
	processor *inbox.TransactionalProcessor,
	env *event.Envelope,
	reasonCode string,
	cause error,
) {
	if r.quarantineStore == nil || r.quarantineCfg.isTransient(cause) {
		// 暂态依赖/忙锁故障不扣业务失败预算，仅退避重投。
		r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
		return
	}
	in := failureInput(d, processor, env, reasonCode, cause)
	nextRetry := r.now().UTC().Add(r.quarantineCfg.nextRetryDelay(int32(d.DeliveryCount())))
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.GracePeriod)
	decision, err := r.quarantineStore.RecordBusinessFailure(writeCtx, in, r.quarantineCfg.MaxBusinessFailures, nextRetry)
	cancel()
	if err != nil {
		// 失败次数尚未提交，保留消息供后续重投。
		r.reportFailure(ctx, d, "quarantine_budget", err)
		r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
		return
	}
	if decision.ShouldTermAck {
		if r.hooks.OnQuarantined != nil {
			r.hooks.OnQuarantined(ctx, d, decision, cause)
		}
		r.termWithGrace(ctx, d)
		return
	}
	r.nakWithDelay(ctx, d, r.quarantineCfg.nextRetryDelay(decision.FailureCount))
}

func (r *Runner) nakWithDelay(ctx context.Context, d Delivery, delay time.Duration) {
	nakCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.GracePeriod)
	defer cancel()
	if err := d.NakWithDelay(nakCtx, delay); err != nil && !errors.Is(err, context.Canceled) {
		r.reportFailure(ctx, d, "nak", err)
	}
}

func (r *Runner) termWithGrace(ctx context.Context, d Delivery) {
	termCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.GracePeriod)
	defer cancel()
	if err := d.Term(termCtx); err != nil && !errors.Is(err, context.Canceled) {
		r.reportFailure(ctx, d, "term", err)
	}
}

func (r *Runner) reportFailure(ctx context.Context, d Delivery, stage string, err error) {
	if r.hooks.OnFailure != nil {
		r.hooks.OnFailure(ctx, d, stage, err)
	}
}
