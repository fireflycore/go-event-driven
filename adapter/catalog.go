package adapter

import (
	"fmt"
	"slices"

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
	// routes 中的逻辑订阅共用本服务的一个持久消费者。
	routes []consumer.RouteBinding
	// receiptObserver 为发布方可选的全局回执观察回调。
	receiptObserver receipt.Observer
	// sealed 标记注册表是否已冻结，冻结后禁止继续变更。
	sealed bool
}

// Declaration 描述一个事件发布、逻辑订阅或回执观察声明。
type Declaration func(*Catalog) error

// RegisterEvents 是每个应用唯一的事件契约与回调注册入口（构造后不可变）。
func RegisterEvents(declarations ...Declaration) (*Catalog, error) {
	catalog := &Catalog{
		registry:     event.NewRegistry(),
		publications: make(map[string]event.EventDescriptor),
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

// Subscribe 注册仅返回错误的事务处理器。每个事件类型在同一服务内只绑定一个处理器。
func Subscribe(subscriptionId string, descriptor event.EventDescriptor, handler inbox.TransactionalHandler) Declaration {
	return SubscribeResult(subscriptionId, descriptor, handler.WithResult())
}

// SubscribeResult 注册返回结构化结果的事务处理器。subscriptionId 用于业务去重和回执归集，跨实例保持稳定。
func SubscribeResult(subscriptionId string, descriptor event.EventDescriptor, handler inbox.ResultHandler, caps ...event.SubscriptionCapabilities) Declaration {
	return func(c *Catalog) error {
		if handler == nil {
			return fmt.Errorf("%w: nil result handler for subscription %q", ErrInvalidConfig, subscriptionId)
		}
		capability := event.SubscriptionCapabilities{MaxDeliver: -1}
		if len(caps) > 0 {
			capability = caps[0]
			if capability.MaxDeliver == 0 {
				capability.MaxDeliver = -1
			}
		}
		if err := validateConsumerScope(subscriptionId); err != nil {
			return err
		}
		return c.addSubscription(subscriptionId, descriptor, handler, capability)
	}
}

// ObserveResults 注册可选的发布方回执观察回调；通用回执归集由框架自动持久完成，业务无需重复实现存储。
func ObserveResults(observer receipt.Observer) Declaration {
	return func(c *Catalog) error {
		if c.sealed {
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
	subscriptionId string,
	descriptor event.EventDescriptor,
	resultHandler inbox.ResultHandler,
	caps event.SubscriptionCapabilities,
) error {
	if err := c.register(descriptor); err != nil {
		return err
	}
	for _, binding := range c.routes {
		if binding.Subscription.EventType == descriptor.EventType {
			return fmt.Errorf("%w: event %q already subscribed", ErrInvalidConfig, descriptor.EventType)
		}
	}
	c.routes = append(c.routes, consumer.RouteBinding{
		Subscription: event.SubscriptionDescriptor{
			ConsumerScope: subscriptionId,
			EventType:     descriptor.EventType,
			HandlerMode:   event.HandlerModeTransactional,
			Capabilities:  caps,
		},
		ResultHandler: resultHandler,
	})
	return nil
}

func (c *Catalog) register(descriptor event.EventDescriptor) error {
	if c.sealed {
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

// 每个实例只在自己的副本上设置环境，避免污染共享注册表。
func (c *Catalog) bindings(env string) []consumer.RouteBinding {
	bindings := slices.Clone(c.routes)
	for i := range bindings {
		bindings[i].AllowedEnv = env
	}
	return bindings
}
