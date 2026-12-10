package adapter

import (
	"fmt"
	"sort"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/receipt"
)

// Catalog 在应用组合根集中声明发布事件、逻辑订阅回调与可选回执观察器，构造完成后不可变。
type Catalog struct {
	// registry 为集中维护全部事件描述符的不可变注册表。
	registry *event.Registry
	// publications 保存本应用显式声明允许发布的事件类型映射。
	publications map[string]event.EventDescriptor
	// groups 按逻辑订阅组汇总所有已注册订阅条目。
	groups map[string][]subscription
	// receiptObserver 为发布方可选的全局回执观察回调。
	receiptObserver receipt.Observer
	// sealed 标记注册表是否已冻结，冻结后禁止继续变更。
	sealed bool
}

type subscription struct {
	// descriptor 为订阅目标事件的规范契约描述。
	descriptor event.EventDescriptor
	// scope 为稳定的逻辑订阅职责标识（subscription_id）。
	scope string
	// handler 为返回 error 的事务型业务处理回调。
	handler inbox.TransactionalHandler
	// resultHandler 为返回结构化 HandlerResult 的业务处理回调。
	resultHandler inbox.ResultHandler
	// capabilities 为本订阅已装配的恢复与保护能力声明。
	capabilities event.SubscriptionCapabilities
}

// Declaration 描述一个事件发布、逻辑订阅或回执观察声明。
type Declaration func(*Catalog) error

// RegisterEvents 是每个应用唯一的事件契约与回调注册入口（构造后不可变）。
func RegisterEvents(declarations ...Declaration) (*Catalog, error) {
	catalog := &Catalog{
		registry:     event.NewRegistry(),
		publications: make(map[string]event.EventDescriptor),
		groups:       make(map[string][]subscription),
	}
	for _, declaration := range declarations {
		if declaration == nil {
			return nil, fmt.Errorf("%w: nil event declaration", ErrInvalidConfig)
		}
		if err := declaration(catalog); err != nil {
			return nil, err
		}
	}
	catalog.sealed = true
	return catalog, nil
}

// DeclarePublish 声明应用允许发布的事件契约，不包含消费者身份或底层连接。
func DeclarePublish(descriptor event.EventDescriptor) Declaration {
	return func(c *Catalog) error {
		if err := c.register(descriptor); err != nil {
			return err
		}
		if _, exists := c.publications[descriptor.EventType]; exists {
			return fmt.Errorf("%w: duplicate publication %q", ErrInvalidConfig, descriptor.EventType)
		}
		c.publications[descriptor.EventType] = descriptor
		return nil
	}
}

// Subscribe 将普通事件绑定到应用逻辑订阅方法；同组复用一个 durable Consumer，
// subscriptionID（scope）仅表达逻辑职责，不包含实例 ID、部署版本或默认地区副本 ID。
func Subscribe(group, subscriptionID string, descriptor event.EventDescriptor, handler inbox.TransactionalHandler) Declaration {
	return func(c *Catalog) error {
		if handler == nil {
			return fmt.Errorf("%w: nil handler for subscription %q", ErrInvalidConfig, subscriptionID)
		}
		wrapped, err := WrapTransactionalHandler(subscriptionID, handler)
		if err != nil {
			return err
		}
		return c.addSubscription(group, subscriptionID, descriptor, wrapped, nil, event.SubscriptionCapabilities{
			MaxDeliver: -1,
		})
	}
}

// SubscribeResult 将事件绑定到返回结构化 HandlerResult（成功/任务已受理/确定拒绝）的应用回调。
func SubscribeResult(group, subscriptionID string, descriptor event.EventDescriptor, handler inbox.ResultHandler, caps ...event.SubscriptionCapabilities) Declaration {
	return func(c *Catalog) error {
		if handler == nil {
			return fmt.Errorf("%w: nil result handler for subscription %q", ErrInvalidConfig, subscriptionID)
		}
		capability := event.SubscriptionCapabilities{MaxDeliver: -1}
		if len(caps) > 0 {
			capability = caps[0]
			if capability.MaxDeliver == 0 {
				capability.MaxDeliver = -1
			}
		}
		wrapped, err := WrapResultHandler(subscriptionID, handler)
		if err != nil {
			return err
		}
		return c.addSubscription(group, subscriptionID, descriptor, nil, wrapped, capability)
	}
}

// ObserveResults 注册可选的发布方回执观察回调；通用回执归集由框架自动持久完成，业务无需重复实现存储。
func ObserveResults(observer receipt.Observer) Declaration {
	return func(c *Catalog) error {
		if c == nil || c.sealed {
			return fmt.Errorf("%w: event catalog is immutable after construction", ErrInvalidConfig)
		}
		if observer == nil {
			return fmt.Errorf("%w: nil receipt observer", ErrInvalidConfig)
		}
		if c.receiptObserver != nil {
			return fmt.Errorf("%w: duplicate receipt observer registration", ErrInvalidConfig)
		}
		c.receiptObserver = observer
		return nil
	}
}

func (c *Catalog) addSubscription(
	group, subscriptionID string,
	descriptor event.EventDescriptor,
	handler inbox.TransactionalHandler,
	resultHandler inbox.ResultHandler,
	caps event.SubscriptionCapabilities,
) error {
	if err := event.ValidateRouteSlot("subscription group", group); err != nil {
		return err
	}
	if err := c.register(descriptor); err != nil {
		return err
	}
	if err := c.ensureScopeUniqueAcrossGroups(group, subscriptionID); err != nil {
		return err
	}
	for _, sub := range c.groups[group] {
		if sub.descriptor.EventType == descriptor.EventType {
			return fmt.Errorf("%w: event %q already subscribed in %q", ErrInvalidConfig, descriptor.EventType, group)
		}
	}
	c.groups[group] = append(c.groups[group], subscription{
		descriptor:    descriptor,
		scope:         subscriptionID,
		handler:       handler,
		resultHandler: resultHandler,
		capabilities:  caps,
	})
	return nil
}

func (c *Catalog) register(descriptor event.EventDescriptor) error {
	if c == nil || c.sealed {
		return fmt.Errorf("%w: event catalog is immutable after construction", ErrInvalidConfig)
	}
	if old, err := c.registry.LookupByEventType(descriptor.EventType); err == nil {
		if old != descriptor {
			return fmt.Errorf("%w: event %q has conflicting declarations", event.ErrDescriptorConflict, descriptor.EventType)
		}
		return nil
	}
	return c.registry.Register(descriptor)
}

func (c *Catalog) ensureScopeUniqueAcrossGroups(group, scope string) error {
	for otherGroup, subscriptions := range c.groups {
		for _, sub := range subscriptions {
			if sub.scope == scope && otherGroup != group {
				return fmt.Errorf("%w: consumer scope %q is already registered", ErrInvalidConfig, scope)
			}
		}
	}
	return nil
}

func (c *Catalog) groupNames() []string {
	groups := make([]string, 0, len(c.groups))
	for group := range c.groups {
		groups = append(groups, group)
	}
	sort.Strings(groups)
	return groups
}

func (c *Catalog) bindings(group, env string) ([]consumer.RouteBinding, error) {
	subs := c.groups[group]
	bindings := make([]consumer.RouteBinding, 0, len(subs))
	for _, sub := range subs {
		bindings = append(bindings, consumer.RouteBinding{
			Subscription: event.SubscriptionDescriptor{
				ConsumerScope: sub.scope,
				EventType:     sub.descriptor.EventType,
				HandlerMode:   event.HandlerModeTransactional,
				Capabilities:  sub.capabilities,
			},
			AllowedEnv:    env,
			Handler:       sub.handler,
			ResultHandler: sub.resultHandler,
		})
	}
	return bindings, nil
}
