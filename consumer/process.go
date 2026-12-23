package consumer

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/quarantine"
	"gorm.io/gorm"
)

// ProcessDelivery 处理单条消息并执行显式 ACK / NakWithDelay / 持久化隔离后 Term，包含 panic 隔离保护。
func (r *Runner) ProcessDelivery(ctx context.Context, d Delivery) error {
	if d == nil {
		return nil
	}
	if err := inbox.RequireNoTransaction(ctx, r.tx); err != nil {
		return err
	}
	interval, _, err := r.deliveryTiming(ctx)
	if err != nil {
		return err
	}
	tracked := r.trackDelivery(ctx, d, interval)
	defer tracked.stop()
	return r.processDelivery(tracked.ctx, tracked)
}

func (r *Runner) processDelivery(ctx context.Context, d Delivery) (retErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}

	var res inbox.ProcessResult
	var finish func(inbox.ProcessResult, error)
	var env *event.Envelope
	processor := r.intake

	defer func() {
		if recovered := recover(); recovered != nil {
			if r.hooks.OnPanic != nil {
				r.hooks.OnPanic(ctx, d, recovered, debug.Stack())
			}
			retErr = fmt.Errorf("consumer: handler panicked: %v", recovered)
			r.handleBusinessFailure(ctx, d, processor, env, "HANDLER_PANIC", retErr)
		}
		if finish != nil {
			finish(res, retErr)
		}
	}()

	parts, err := event.ParseSubject(d.Subject())
	if err != nil {
		r.reportFailure(ctx, d, "parse_subject", err)
		r.handlePoisonMessage(ctx, d, processor, nil, "INVALID_SUBJECT", err)
		return err
	}

	env, err = event.UnmarshalEnvelope(d.Data())
	if err != nil {
		r.reportFailure(ctx, d, "unmarshal_envelope", err)
		r.handlePoisonMessage(ctx, d, processor, nil, "DECODE_ERROR", err)
		return err
	}

	if parts.Env != r.env {
		err = fmt.Errorf("%w: unexpected environment %q", ErrUntrustedOrigin, parts.Env)
		r.reportFailure(ctx, d, "verify_origin", err)
		r.handlePoisonMessage(ctx, d, processor, nil, "UNTRUSTED_ORIGIN", err)
		return err
	}

	route, ok := r.routes[env.EventType]
	if !ok {
		if err = event.ValidateEnvelopeRoute(env, parts); err != nil {
			r.reportFailure(ctx, d, "validate_binding", err)
			r.handlePoisonMessage(ctx, d, processor, env, "BINDING_MISMATCH", err)
			return err
		}
		// 订阅迁移可能先于新实例上线。旧实例不占用业务失败预算，也不写失败回执。
		err = fmt.Errorf("%w: %q", ErrUnboundEvent, env.EventType)
		r.reportFailure(ctx, d, "lookup_route", err)
		r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
		return err
	}
	processor = route.processor
	activeScope := processor.ConsumerScope()

	if err := event.ValidateEnvelopeBinding(env, route.desc, d.Subject()); err != nil {
		r.reportFailure(ctx, d, "validate_binding", err)
		r.handlePoisonMessage(ctx, d, processor, env, "BINDING_MISMATCH", err)
		return err
	}

	if r.hooks.StartProcessing != nil {
		ctx, finish = r.hooks.StartProcessing(ctx, activeScope, env)
	}

	var retryKey string
	if r.quarantineStore != nil {
		recoveryKey, keyErr := quarantine.EventRecoveryKey(env.EventId)
		if keyErr != nil {
			r.reportFailure(ctx, d, "resolve_recovery_key", keyErr)
			r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
			return keyErr
		}
		scopes := []string{activeScope}
		if r.quarantineCfg.DefaultScope != activeScope {
			// 新 Handler 上线后，仍尊重旧接收职责下尚未获准重放的隔离记录。
			scopes = append(scopes, r.quarantineCfg.DefaultScope)
		}
		digest := quarantine.PayloadDigest(d.Data())
		for _, scope := range scopes {
			check, checkErr := r.quarantineStore.CheckTakeover(ctx, scope, recoveryKey, digest)
			if checkErr != nil {
				r.reportFailure(ctx, d, "check_takeover", checkErr)
				r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
				return checkErr
			}
			if scope == activeScope && check.Status == quarantine.StatusRetryPending {
				retryKey = recoveryKey
			}
			if check.AlreadyTaken {
				r.termWithGrace(ctx, d)
				return nil
			}
		}
	}

	procCtx, procCancel := context.WithTimeout(ctx, r.cfg.ProcessTimeout)
	defer procCancel()
	if retryKey == "" {
		res, err = processor.ProcessWithResult(procCtx, env, route.handler)
	} else {
		res, err = processor.ProcessRetryWithResult(procCtx, env, route.handler,
			func(txCtx context.Context, db *gorm.DB, at time.Time) error {
				_, err := r.quarantineStore.ResolveRetryPendingInTx(txCtx, db, activeScope, retryKey, at)
				return err
			})
	}
	if err != nil {
		r.reportFailure(ctx, d, "process_tx", err)
		if errors.Is(err, inbox.ErrHandlerModeMismatch) {
			r.handlePoisonMessage(ctx, d, processor, env, "HANDLER_MODE_MISMATCH", err)
			return err
		}
		r.handleBusinessFailure(ctx, d, processor, env, "BUSINESS_FAILURE", err)
		return err
	}

	// 仅在业务结果同事务提交成功，或确认已提交终态并安全去重后发送传输 ACK。
	ackCtx, ackCancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.GracePeriod)
	ackErr := d.Ack(ackCtx)
	ackCancel()
	if ackErr != nil {
		r.reportFailure(ctx, d, "ack", ackErr)
		return ackErr
	}

	if res.Duplicate {
		if r.hooks.OnDuplicate != nil {
			r.hooks.OnDuplicate(ctx, env, d)
		}
		return nil
	}
	if r.hooks.OnProcessed != nil {
		r.hooks.OnProcessed(ctx, env, d)
	}
	return nil
}
