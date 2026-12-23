package consumer

import (
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
)

// RouteBinding 将一条逻辑订阅、环境绑定与事务型业务 Handler 显式装配到 Runner。
type RouteBinding struct {
	// Subscription 为逻辑订阅描述符（含稳定 subscription_id、事件类型与能力声明）。
	Subscription event.SubscriptionDescriptor
	// AllowedEnv 为当前消费实例允许消费的目标环境槽位。
	AllowedEnv string
	// Handler 为仅返回 error 的事务型业务处理函数。
	Handler inbox.TransactionalHandler
	// ResultHandler 为返回结构化 HandlerResult 的事务型业务处理函数（优先于 Handler）。
	ResultHandler inbox.ResultHandler
}

func (b RouteBinding) resolveResultHandler() inbox.ResultHandler {
	if b.ResultHandler != nil {
		return b.ResultHandler
	}
	return b.Handler.WithResult()
}

// compiledRoute 保存已校验的契约和处理器，按事件类型直接分发。
type compiledRoute struct {
	// desc 为匹配事件类型的已注册契约描述符。
	desc event.EventDescriptor
	// handler 为归一化后的结构化结果处理回调。
	handler inbox.ResultHandler
	// processor 为当前订阅独占的事务型 Inbox 执行器。
	processor *inbox.TransactionalProcessor
}
