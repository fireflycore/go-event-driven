package adapter

import (
	"fmt"
	"slices"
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
	groups map[string]*registeredGroup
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
		groups:       make(map[string]*registeredGroup),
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

// SubscriptionGroup 声明共享一个 durable Consumer 的订阅组。同组事件来自同一提供方。
type SubscriptionGroup struct {
	// Name 是服务内稳定的组名，扩容或滚动发布时保持不变。
	Name string
	// Provider 是上游服务的 service.name，用于定位事件流。来源身份仍由 Subject 和业务校验。
	Provider string
	// FetchBatch 控制单次拉取数量。0 使用默认批量，1 收到单条即开始处理。
	FetchBatch int
}

type registeredGroup struct {
	SubscriptionGroup
	routes []consumer.RouteBinding
}

// Subscribe 将普通业务处理器注册到该组。
func (g SubscriptionGroup) Subscribe(subscriptionId string, descriptor event.EventDescriptor, handler inbox.TransactionalHandler) Declaration {
	return g.SubscribeResult(subscriptionId, descriptor, handler.WithResult())
}

// SubscribeResult 注册带业务结果的处理器。subscriptionId 表示独立于部署和实例的业务职责。
func (g SubscriptionGroup) SubscribeResult(subscriptionId string, descriptor event.EventDescriptor, handler inbox.ResultHandler, caps ...event.SubscriptionCapabilities) Declaration {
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
		return c.addSubscription(g, subscriptionId, descriptor, handler, capability)
	}
}

// Subscribe 用于由调用方显式指定 Stream 和 Consumer 的订阅。
func Subscribe(group, subscriptionId string, descriptor event.EventDescriptor, handler inbox.TransactionalHandler) Declaration {
	return SubscriptionGroup{Name: group}.Subscribe(subscriptionId, descriptor, handler)
}

// SubscribeResult 用于由调用方显式指定 Stream 和 Consumer 的带结果订阅。
func SubscribeResult(group, subscriptionId string, descriptor event.EventDescriptor, handler inbox.ResultHandler, caps ...event.SubscriptionCapabilities) Declaration {
	return SubscriptionGroup{Name: group}.SubscribeResult(subscriptionId, descriptor, handler, caps...)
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
	group SubscriptionGroup, subscriptionId string,
	descriptor event.EventDescriptor,
	resultHandler inbox.ResultHandler,
	caps event.SubscriptionCapabilities,
) error {
	if err := event.ValidateRouteSlot("subscription group", group.Name); err != nil {
		return err
	}
	if err := c.register(descriptor); err != nil {
		return err
	}
	if err := c.ensureScopeUniqueAcrossGroups(group.Name, subscriptionId); err != nil {
		return err
	}
	registered := c.groups[group.Name]
	if registered == nil {
		registered = &registeredGroup{SubscriptionGroup: group}
		c.groups[group.Name] = registered
	} else if registered.SubscriptionGroup != group {
		return fmt.Errorf("%w: conflicting provider or fetch batch for group %q", ErrInvalidConfig, group.Name)
	}
	for _, binding := range registered.routes {
		if binding.Subscription.EventType == descriptor.EventType {
			return fmt.Errorf("%w: event %q already subscribed in %q", ErrInvalidConfig, descriptor.EventType, group.Name)
		}
	}
	registered.routes = append(registered.routes, consumer.RouteBinding{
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

func (c *Catalog) ensureScopeUniqueAcrossGroups(group, scope string) error {
	for otherGroup, registered := range c.groups {
		for _, binding := range registered.routes {
			if binding.Subscription.ConsumerScope == scope && otherGroup != group {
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

// 每个实例只在自己的副本上设置环境，避免污染共享注册表。
func (c *Catalog) bindings(group, env string) []consumer.RouteBinding {
	bindings := slices.Clone(c.groups[group].routes)
	for i := range bindings {
		bindings[i].AllowedEnv = env
	}
	return bindings
}
