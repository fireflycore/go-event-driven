package natsjs

import (
	"fmt"
	"strings"

	"github.com/fireflycore/go-event-driven/event"
)

// ConsumerConfig 描述运行期受控绑定的既有 Pull Consumer 配置。
type ConsumerConfig struct {
	// StreamName 是预建的消息流名称。
	StreamName string
	// ConsumerName 是该流下预建的持久拉取消费者名称。
	ConsumerName string
	// EnvSlot 标识运行环境，用于构造可追溯的原始投递位置。
	EnvSlot string
}

// DefaultConsumerConfig 指定预建的流、拉取消费者和运行环境。
func DefaultConsumerConfig(streamName, consumerName, envSlot string) ConsumerConfig {
	return ConsumerConfig{
		StreamName:   streamName,
		ConsumerName: consumerName,
		EnvSlot:      envSlot,
	}
}

// Validate 校验受控 Consumer 绑定配置。
func (c ConsumerConfig) Validate() error {
	if strings.TrimSpace(c.StreamName) == "" || strings.ContainsAny(c.StreamName, " \t\r\n.*>") {
		return fmt.Errorf("%w: invalid stream_name %q", ErrInvalidConfig, c.StreamName)
	}
	if strings.TrimSpace(c.ConsumerName) == "" || strings.ContainsAny(c.ConsumerName, " \t\r\n.*>") {
		return fmt.Errorf("%w: invalid consumer_name %q", ErrInvalidConfig, c.ConsumerName)
	}
	if err := event.ValidateRouteSlot("env_slot", c.EnvSlot); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	return nil
}
