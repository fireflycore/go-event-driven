package consumer

import (
	"context"
	"fmt"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/quarantine"
)

// ReplayQuarantined 作为 quarantine.Worker 的重驱执行器：
// 严格沿用原 consumer_scope、原 event_id 与同一校验/事务 Inbox 处理管线，绝不更换 event_id 绕过去重。
func (r *Runner) ReplayQuarantined(ctx context.Context, rec quarantine.Record) error {
	if ctx == nil {
		ctx = context.Background()
	}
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
	if rec.EventID != nil && *rec.EventID != "" && env.EventID != *rec.EventID {
		return fmt.Errorf("%w: replay envelope event_id %q != quarantine event_id %q",
			event.ErrEnvelopeMismatch, env.EventID, *rec.EventID)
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
		if rec.LastCommandID == nil || *rec.LastCommandID == "" ||
			(rec.ReasonCode != "UNBOUND_EVENT" && rec.ReasonCode != "DECODE_ERROR") {
			return fmt.Errorf("%w: scope mapping requires an audited intake redrive", ErrInvalidBinding)
		}
	}
	if route.binding.Subscription.ConsumerScope != targetScope {
		return fmt.Errorf("%w: replay consumer_scope %q != route scope %q",
			ErrInvalidBinding, targetScope, route.binding.Subscription.ConsumerScope)
	}
	if err := event.ValidateEnvelopeBinding(env, route.desc, rec.Subject); err != nil {
		return err
	}
	if parts.Env != route.binding.AllowedEnv {
		return fmt.Errorf("%w: subject env %q != allowed %q", ErrUntrustedOrigin, parts.Env, route.binding.AllowedEnv)
	}
	if _, trusted := route.allowedSources[parts.ProviderAppID]; !trusted {
		return fmt.Errorf("%w: provider_app_id %q not in allowed list", ErrUntrustedOrigin, parts.ProviderAppID)
	}

	procCtx, procCancel := context.WithTimeout(ctx, r.cfg.ProcessTimeout)
	defer procCancel()
	_, err = route.processor.Process(procCtx, env, route.binding.Handler)
	return err
}
