package adapter

import (
	"context"
	"fmt"
	"strings"

	"github.com/fireflycore/go-event-driven/consumer"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/natsjs"
)

func applicationPublisherPrecheck(publisher *natsjs.Publisher, identity event.ProducerIdentity, publications map[string]event.EventDescriptor) PrecheckFunc {
	return func(ctx context.Context) error {
		info, err := publisher.VerifyBinding(ctx)
		if err != nil {
			return err
		}
		for _, descriptor := range publications {
			if err := requireSubjectCoverage(info.Config.Subjects, identity.Env, identity.ServiceAppId, descriptor); err != nil {
				return err
			}
		}
		return nil
	}
}

func applicationConsumerPrecheck(pull *natsjs.PullConsumer, registry *event.Registry, bindings []consumer.RouteBinding) PrecheckFunc {
	return func(ctx context.Context) error {
		info, err := pull.VerifyBinding(ctx)
		if err != nil {
			return err
		}
		filters := append([]string(nil), info.Config.FilterSubjects...)
		if info.Config.FilterSubject != "" {
			filters = append(filters, info.Config.FilterSubject)
		}
		// 未设置过滤器表示 Consumer 接收所属 Stream 的所有消息。
		if len(filters) == 0 {
			filters = []string{">"}
		}
		for _, binding := range bindings {
			descriptor, err := registry.LookupByEventType(binding.Subscription.EventType)
			if err != nil {
				return err
			}
			if err := requireSubscriptionCoverage(filters, binding.AllowedEnv, descriptor); err != nil {
				return err
			}
		}
		return nil
	}
}

// requireSubscriptionCoverage 核验已绑定来源范围内的事件覆盖，不要求部署订阅所有发布方。
// 来源范围由预建 Broker 资源决定，业务注册入口没有事件级来源白名单。
func requireSubscriptionCoverage(patterns []string, env string, descriptor event.EventDescriptor) error {
	for _, pattern := range patterns {
		source := "*"
		slots := strings.Split(pattern, ".")
		if len(slots) > 2 && slots[2] != ">" {
			source = slots[2]
		}
		if err := requireSubjectCoverage([]string{pattern}, env, source, descriptor); err == nil {
			return nil
		}
	}
	return fmt.Errorf("%w: broker subscription does not cover registered event %q in env %q", ErrInvalidConfig, descriptor.EventType, env)
}

func requireSubjectCoverage(patterns []string, env, source string, descriptor event.EventDescriptor) error {
	scope := "*"
	if descriptor.ScopePolicy == event.ScopePolicyGlobalOnly {
		scope = event.GlobalScopeToken
	}
	required := fmt.Sprintf("evt.%s.%s.%s.%s.v%d.%s", env, source, descriptor.Domain, descriptor.EventName, descriptor.MajorVersion, scope)
	for _, pattern := range patterns {
		if subjectPatternCovers(pattern, required) {
			return nil
		}
	}
	return fmt.Errorf("%w: broker subject binding does not cover registered event %q from %q", ErrInvalidConfig, descriptor.EventType, source)
}

// subjectPatternCovers 校验实际 Broker 过滤器覆盖完整声明范围，避免新增方法后收不到消息。
func subjectPatternCovers(pattern, required string) bool {
	actual := strings.Split(pattern, ".")
	wanted := strings.Split(required, ".")
	for i, token := range actual {
		if i >= len(wanted) {
			return false
		}
		if token == ">" {
			return i == len(actual)-1
		}
		if token != "*" && token != wanted[i] {
			return false
		}
	}
	return len(actual) == len(wanted)
}
