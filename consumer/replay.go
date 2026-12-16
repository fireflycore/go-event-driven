package consumer

import (
	"context"
	"fmt"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/quarantine"
)

// ReplayQuarantined 使用原事件标识重新执行事务型订阅。
// 只有解码失败或未匹配订阅的接收记录，才允许按审计命令切换到指定订阅。
func (r *Runner) ReplayQuarantined(ctx context.Context, rec quarantine.Record) (err error) {
	if err := inbox.RequireNoTransaction(ctx, r.txMgr); err != nil {
		return err
	}
	parts, err := event.ParseSubject(rec.Subject)
	if err != nil {
		return err
	}
	env, err := event.UnmarshalEnvelope(rec.RawPayload)
	if err != nil {
		return err
	}
	if rec.EventId != nil && *rec.EventId != "" && env.EventId != *rec.EventId {
		return fmt.Errorf("%w: replay envelope event_id %q != quarantine event_id %q",
			event.ErrEnvelopeMismatch, env.EventId, *rec.EventId)
	}
	route, ok := r.routes[env.EventType]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnboundEvent, env.EventType)
	}
	targetScope := rec.TargetConsumerScope
	if targetScope == "" {
		targetScope = rec.ConsumerScope
	}
	if targetScope != rec.ConsumerScope {
		if rec.LastCommandId == nil || *rec.LastCommandId == "" ||
			(rec.ReasonCode != "UNBOUND_EVENT" && rec.ReasonCode != "DECODE_ERROR") {
			return fmt.Errorf("%w: scope mapping requires an audited intake redrive", ErrInvalidBinding)
		}
	}
	if route.processor.ConsumerScope() != targetScope {
		return fmt.Errorf("%w: replay consumer_scope %q != route scope %q",
			ErrInvalidBinding, targetScope, route.processor.ConsumerScope())
	}
	if err := event.ValidateEnvelopeBinding(env, route.desc, rec.Subject); err != nil {
		return err
	}
	if parts.Env != route.allowedEnv {
		return fmt.Errorf("%w: subject env %q != allowed %q", ErrUntrustedOrigin, parts.Env, route.allowedEnv)
	}

	var res inbox.ProcessResult
	if r.hooks.StartProcessing != nil {
		var finish func(inbox.ProcessResult, error)
		ctx, finish = r.hooks.StartProcessing(ctx, targetScope, env)
		if finish != nil {
			defer func() { finish(res, err) }()
		}
	}
	procCtx, procCancel := context.WithTimeout(ctx, r.cfg.ProcessTimeout)
	defer procCancel()
	res, err = route.processor.ProcessRedriveWithResult(procCtx, env, route.handler)
	return err
}
