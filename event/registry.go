package event

import (
	"fmt"
	"sync"
)

// Registry 按完整事件类型索引契约，拒绝重复注册和冲突声明。
type Registry struct {
	// mu 保护事件索引的一致更新与并发读取。
	mu sync.RWMutex
	// byEventType 供发布和订阅按逻辑事件名查找契约。
	byEventType map[string]EventDescriptor
}

// NewRegistry 创建空的事件描述注册表。
func NewRegistry() *Registry {
	return &Registry{
		byEventType: make(map[string]EventDescriptor),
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
	r.byEventType[desc.EventType] = desc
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
