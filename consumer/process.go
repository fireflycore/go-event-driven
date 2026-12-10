package consumer

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/quarantine"
)

// ProcessDelivery 处理单条消息并执行显式 ACK / NakWithDelay / 持久化隔离后 Term，包含 panic 隔离保护。
func (r *Runner) ProcessDelivery(ctx context.Context, d Delivery) (retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if d == nil {
		return nil
	}
	if err := inbox.RequireNoTransaction(ctx, r.txMgr); err != nil {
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
	if ctx.Err() != nil {
		return ctx.Err()
	}

	var activeScope string
	var activeEventID string
	var activeHeaders map[string]string
	var activeEnv *event.Envelope

	defer func() {
		if recovered := recover(); recovered != nil {
			if r.hooks.OnPanic != nil {
				r.hooks.OnPanic(ctx, d, recovered, debug.Stack())
			}
			retErr = fmt.Errorf("consumer: handler panicked: %v", recovered)
			scope := activeScope
			if scope == "" && r.quarantineSet {
				scope = r.quarantineCfg.DefaultScope
			}
			r.handleBusinessFailure(ctx, d, scope, activeEnv, activeEventID, activeHeaders, "HANDLER_PANIC", retErr)
		}
	}()

	parts, err := event.ParseSubject(d.Subject())
	if err != nil {
		r.reportFailure(ctx, d, "parse_subject", err)
		r.handlePoisonMessage(ctx, d, r.defaultQuarantineScope(), nil, "", nil, "INVALID_SUBJECT", err)
		return err
	}

	env, err := event.UnmarshalEnvelope(d.Data())
	if err != nil {
		r.reportFailure(ctx, d, "unmarshal_envelope", err)
		r.handlePoisonMessage(ctx, d, r.defaultQuarantineScope(), nil, "", nil, "DECODE_ERROR", err)
		return err
	}
	activeEnv = env
	activeEventID = env.EventID
	activeHeaders = env.Extensions

	route, ok := r.routes[env.EventType]
	if !ok {
		err = fmt.Errorf("%w: %q", ErrUnboundEvent, env.EventType)
		r.reportFailure(ctx, d, "lookup_route", err)
		r.handlePoisonMessage(ctx, d, r.defaultQuarantineScope(), env, env.EventID, env.Extensions, "UNBOUND_EVENT", err)
		return err
	}
	activeScope = route.binding.Subscription.ConsumerScope

	if err := event.ValidateEnvelopeBinding(env, route.desc, d.Subject()); err != nil {
		r.reportFailure(ctx, d, "validate_binding", err)
		r.handlePoisonMessage(ctx, d, activeScope, env, env.EventID, env.Extensions, "BINDING_MISMATCH", err)
		return err
	}

	// 仅核验路由环境一致性，不实施事件级来源白名单或租户消息 ACL。
	if parts.Env != route.binding.AllowedEnv {
		err = fmt.Errorf("%w: subject env %q != allowed %q", ErrUntrustedOrigin, parts.Env, route.binding.AllowedEnv)
		r.reportFailure(ctx, d, "verify_env", err)
		r.handlePoisonMessage(ctx, d, activeScope, env, env.EventID, env.Extensions, "ENV_MISMATCH", err)
		return err
	}

	var recoveryKey string
	if r.quarantineSet {
		var keyErr error
		recoveryKey, _, keyErr = quarantine.ResolveRecoveryKey(env.EventID, d.OriginRef())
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
		for _, scope := range scopes {
			check, checkErr := r.quarantineStore.CheckTakeover(ctx, scope, recoveryKey, quarantine.PayloadDigest(d.Data()))
			if checkErr != nil {
				r.reportFailure(ctx, d, "check_takeover", checkErr)
				r.nakWithDelay(ctx, d, r.cfg.RetryDelay)
				return checkErr
			}
			if check.AlreadyTaken {
				r.termWithGrace(ctx, d)
				return nil
			}
		}
	}

	handler := route.handler
	if r.quarantineSet {
		baseHandler := handler
		scopeCopy := activeScope
		keyCopy := recoveryKey
		handler = func(txCtx context.Context, e *event.Envelope) (event.HandlerResult, error) {
			res, err := baseHandler(txCtx, e)
			if err != nil {
				return res, err
			}
			// 业务正常重试成功时，在同事务中将 RETRY_PENDING 失败预算记录 CAS 置 RESOLVED。
			txDB, err := r.txMgr.TxDB(txCtx)
			if err != nil {
				return event.HandlerResult{}, err
			}
			if _, err := r.quarantineStore.ResolveRetryPendingInTx(txCtx, txDB, scopeCopy, keyCopy, r.now().UTC()); err != nil {
				return event.HandlerResult{}, err
			}
			return res, nil
		}
	}

	procCtx, procCancel := context.WithTimeout(ctx, r.cfg.ProcessTimeout)
	res, err := route.processor.ProcessWithResult(procCtx, env, handler)
	procCancel()
	if err != nil {
		r.reportFailure(ctx, d, "process_tx", err)
		if errors.Is(err, inbox.ErrHandlerModeMismatch) {
			r.handlePoisonMessage(ctx, d, activeScope, env, env.EventID, env.Extensions, "HANDLER_MODE_MISMATCH", err)
			return err
		}
		r.handleBusinessFailure(ctx, d, activeScope, env, env.EventID, env.Extensions, "BUSINESS_FAILURE", err)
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
