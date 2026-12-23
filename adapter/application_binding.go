package adapter

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/nats-io/nats.go/jetstream"
)

func applicationPublisherPrecheck(publisher *natsjs.Publisher, identity event.ProducerIdentity, publications map[string]event.EventDescriptor) PrecheckFunc {
	return func(ctx context.Context) error {
		info, err := publisher.VerifyBinding(ctx)
		if err != nil {
			return err
		}
		for _, descriptor := range publications {
			if err := requireSubjectCoverage(info.Config.Subjects, identity.Env, descriptor); err != nil {
				return err
			}
		}
		return nil
	}
}

// bindConsumer 在装配时确定过滤条件，启动时按需迁移，再核验并缓存实际绑定。
func bindConsumer(
	js jetstream.JetStream,
	cfg natsjs.ConsumerConfig,
	kind string,
	filters []string,
	autoMigrate bool,
) (*natsjs.PullConsumer, PrecheckFunc, error) {
	pull, err := natsjs.NewPullConsumer(js, cfg)
	if err != nil {
		return nil, nil, err
	}
	precheck := func(ctx context.Context) error {
		if autoMigrate {
			if err := migrateConsumer(ctx, js, cfg.StreamName, cfg.ConsumerName, kind, filters); err != nil {
				return fmt.Errorf("migrate %s/%s: %w", cfg.StreamName, cfg.ConsumerName, err)
			}
		}
		info, err := pull.VerifyBinding(ctx)
		if err != nil {
			return err
		}
		if err := checkManagedConsumer(info.Config, cfg.ConsumerName, kind); err != nil {
			return err
		}
		if !slices.Equal(consumerFilters(info.Config), filters) {
			return fmt.Errorf("%w: consumer %q filters differ from the %s registered by this service, check WithAutoMigrate", ErrInvalidConfig, info.Name, kind)
		}
		return nil
	}
	return pull, precheck, nil
}

func eventFilter(env string, descriptor event.EventDescriptor) string {
	scope := "*"
	if descriptor.ScopePolicy == event.ScopePolicyGlobalOnly {
		scope = event.GlobalScopeToken
	}
	return event.SubjectPrefix + "." + env + "." + descriptor.EventType + "." + scope
}

func requireSubjectCoverage(patterns []string, env string, descriptor event.EventDescriptor) error {
	required := eventFilter(env, descriptor)
	for _, pattern := range patterns {
		if subjectPatternCovers(pattern, required) {
			return nil
		}
	}
	return fmt.Errorf("%w: broker subject binding does not cover registered event %q", ErrInvalidConfig, descriptor.EventType)
}

// subjectPatternCovers 校验实际 Broker 过滤器覆盖完整声明范围，避免新增事件后发布主题不在目标流内。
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
