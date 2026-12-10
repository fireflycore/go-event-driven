package consumer

import (
	"context"
	"errors"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/quarantine"
)

func (r *Runner) defaultQuarantineScope() string {
	if r.quarantineSet {
		return r.quarantineCfg.DefaultScope
	}
	return ""
}

func (r *Runner) handlePoisonMessage(
	ctx context.Context,
	d Delivery,
	scope string,
	env *event.Envelope,
	eventID string,
	headers map[string]string,
	reasonCode string,
	cause error,
) {
	if !r.quarantineSet {
		r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
		return
	}
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.GracePeriod)
	decision, err := r.quarantineStore.QuarantineImmediately(writeCtx, quarantine.FailureInput{
		ConsumerScope: scope,
		EventID:       eventID,
		OriginRef:     d.OriginRef(),
		Subject:       d.Subject(),
		RawPayload:    d.Data(),
		SafeHeaders:   headers,
		ReasonCode:    reasonCode,
		LastError:     cause.Error(),
		OnQuarantined: r.quarantineResultWriter(scope, env, reasonCode, cause),
	})
	cancel()
	if err != nil {
		// 铁律：隔离持久化失败绝不 Term/ACK！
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
	scope string,
	env *event.Envelope,
	eventID string,
	headers map[string]string,
	reasonCode string,
	cause error,
) {
	if !r.quarantineSet || r.quarantineCfg.isTransient(cause) {
		// 暂态依赖/忙锁故障不扣业务失败预算，仅退避重投。
		r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
		return
	}
	now := r.now().UTC()
	nextDelay := r.quarantineCfg.nextRetryDelay(int32(d.DeliveryCount()))
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.GracePeriod)
	decision, err := r.quarantineStore.RecordBusinessFailure(
		writeCtx,
		quarantine.FailureInput{
			ConsumerScope: scope,
			EventID:       eventID,
			OriginRef:     d.OriginRef(),
			Subject:       d.Subject(),
			RawPayload:    d.Data(),
			SafeHeaders:   headers,
			ReasonCode:    reasonCode,
			LastError:     cause.Error(),
			OnQuarantined: r.quarantineResultWriter(scope, env, reasonCode, cause),
		},
		r.quarantineCfg.MaxBusinessFailures,
		now.Add(nextDelay),
	)
	cancel()
	if err != nil {
		// 数据库不可用或摘要冲突：严禁 Term/ACK，退避重投。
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

// quarantineResultWriter 只在隔离存储提供的同一根事务内生成执行结果和回执。
func (r *Runner) quarantineResultWriter(scope string, env *event.Envelope, reason string, cause error) func(context.Context) error {
	if env == nil || env.EventID == "" {
		return nil
	}
	return func(txCtx context.Context) error {
		processor, err := inbox.NewTransactionalProcessor(r.txMgr, scope,
			inbox.WithProcessorClock(r.now), inbox.WithReceiptOptions(r.receiptOpts))
		if err != nil {
			return err
		}
		return processor.RecordQuarantinedInTx(txCtx, env, reason, cause)
	}
}
