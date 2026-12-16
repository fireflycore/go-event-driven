package consumer

import (
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
)

// RouteBinding 将一条逻辑订阅、环境绑定与事务型业务 Handler 显式装配到 Runner。
// 内部事件总线不实施事件级来源白名单或租户消息 ACL，仅保留格式、环境与路由一致性核验。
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

type compiledRoute struct {
	// desc 为匹配事件类型的已注册契约描述符。
	desc event.EventDescriptor
	// allowedEnv 限制该订阅可接收的事件环境。
	allowedEnv string
	// handler 为归一化后的结构化结果处理回调。
	handler inbox.ResultHandler
	// processor 为当前订阅独占的事务型 Inbox 执行器。
	processor *inbox.TransactionalProcessor
}
