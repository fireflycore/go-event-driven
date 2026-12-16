package event

import (
	"fmt"
	"sync"
)

type routeKey struct {
	// domain 标识契约所属业务域。
	domain string
	// eventName 标识域内事件名。
	eventName string
	// majorVersion 区分不兼容的契约主版本。
	majorVersion uint32
}

// Registry 维护启动期注册的事件描述映射表，防御重复注册与路由/类型冲突。
type Registry struct {
	// mu 保护两份索引的一致更新与并发读取。
	mu sync.RWMutex
	// byEventType 供发布和订阅按逻辑事件名查找契约。
	byEventType map[string]EventDescriptor
	// byRoute 用于检测同一主题路径绑定不同契约的冲突。
	byRoute map[routeKey]EventDescriptor
}

// NewRegistry 创建空的事件描述注册表。
func NewRegistry() *Registry {
	return &Registry{
		byEventType: make(map[string]EventDescriptor),
		byRoute:     make(map[routeKey]EventDescriptor),
	}
}

// Register 注册事件描述，拒绝非法描述、重复注册及冲突映射。
func (r *Registry) Register(desc EventDescriptor) error {
	if err := desc.Validate(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if existing, exists := r.byEventType[desc.EventType]; exists {
		if existing == desc {
			return fmt.Errorf("%w: event_type %q already registered", ErrDuplicateDescriptor, desc.EventType)
		}
		return fmt.Errorf("%w: event_type %q has a different descriptor", ErrDescriptorConflict, desc.EventType)
	}
	rk := routeKey{
		domain:       desc.Domain,
		eventName:    desc.EventName,
		majorVersion: desc.MajorVersion,
	}
	if existing, exists := r.byRoute[rk]; exists {
		return fmt.Errorf("%w: route %s.%s.v%d already bound to %q",
			ErrDescriptorConflict, desc.Domain, desc.EventName, desc.MajorVersion, existing.EventType)
	}

	r.byEventType[desc.EventType] = desc
	r.byRoute[rk] = desc
	return nil
}

// LookupByEventType 按稳定 event_type 查找已注册的事件描述。
func (r *Registry) LookupByEventType(eventType string) (EventDescriptor, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	desc, ok := r.byEventType[eventType]
	if !ok {
		return EventDescriptor{}, fmt.Errorf("%w: event_type %q", ErrUnregisteredEvent, eventType)
	}
	return desc, nil
}

// LookupByRoute 按 Subject 路由三元组查找已注册的事件描述。
func (r *Registry) LookupByRoute(domain, eventName string, majorVersion uint32) (EventDescriptor, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	desc, ok := r.byRoute[routeKey{
		domain:       domain,
		eventName:    eventName,
		majorVersion: majorVersion,
	}]
	if !ok {
		return EventDescriptor{}, fmt.Errorf("%w: route %s.%s.v%d", ErrUnregisteredEvent, domain, eventName, majorVersion)
	}
	return desc, nil
}
