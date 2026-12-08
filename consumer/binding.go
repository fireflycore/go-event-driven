package consumer

import (
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
)

// RouteBinding 将一条逻辑订阅、允许的来源绑定与事务型业务 Handler 显式装配到 Runner。
type RouteBinding struct {
	Subscription        event.SubscriptionDescriptor
	AllowedEnv          string
	AllowedSourceAppIDs []string
	Handler             inbox.TransactionalHandler
}

type compiledRoute struct {
	desc           event.EventDescriptor
	binding        RouteBinding
	allowedSources map[string]struct{}
	processor      *inbox.TransactionalProcessor
}
