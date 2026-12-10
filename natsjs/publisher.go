package natsjs

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/receipt"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	// NATS JetStream API error codes for stream limits / DiscardNew rejection.
	jsErrCodeMaxMsgsExceeded        jetstream.ErrorCode = 10077
	jsErrCodeMaxBytesExceeded       jetstream.ErrorCode = 10078
	jsErrCodeMaxMsgsPerSubjExceeded jetstream.ErrorCode = 10079
)

// streamClient 抽象 JetStream 发布与受控 INFO 绑定校验所需的最小能力。
// 严禁在运行期发布器中使用 CreateStream / UpdateStream / StreamNameBySubject 等宽权限 API。
type streamClient interface {
	Stream(ctx context.Context, stream string) (jetstream.Stream, error)
	Publish(ctx context.Context, subject string, payload []byte, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error)
}

// PublisherConfig 描述发布器绑定的既有 Stream 与客户端预校验约束。
type PublisherConfig struct {
	// StreamName 必填：由部署/控制面预先创建的 Stream 名称（例如 FF_IT_M1_EVENTS）。
	StreamName string
	// RequireLimitsDiscardNew 若为 true，VerifyBinding 将核验目标 Stream 为 LimitsPolicy + DiscardNew。
	RequireLimitsDiscardNew bool
	// AllowedSubjectPrefix 可选：若非空，发布前验证 msg.Subject 必须以该前缀开头（例如 "evt.it_m1.firefly_it."）。
	AllowedSubjectPrefix string
}

// DefaultPublisherConfig 返回推荐的 发布器配置（强制核验 LimitsPolicy + DiscardNew）。
func DefaultPublisherConfig(streamName string, allowedSubjectPrefix string) PublisherConfig {
	return PublisherConfig{
		StreamName:              streamName,
		RequireLimitsDiscardNew: true,
		AllowedSubjectPrefix:    allowedSubjectPrefix,
	}
}

// Validate 校验发布器配置。
func (c PublisherConfig) Validate() error {
	if strings.TrimSpace(c.StreamName) == "" || strings.ContainsAny(c.StreamName, " \t\r\n.*>") {
		return fmt.Errorf("%w: invalid stream_name %q", ErrInvalidConfig, c.StreamName)
	}
	if c.AllowedSubjectPrefix != "" && strings.ContainsAny(c.AllowedSubjectPrefix, " \t\r\n*>") {
		return fmt.Errorf("%w: invalid allowed_subject_prefix %q", ErrInvalidConfig, c.AllowedSubjectPrefix)
	}
	return nil
}

// Publisher 是实现 relay.Publisher 的受控 NATS JetStream 发布适配器。
// 发布强制携带 Nats-Msg-Id=EventID 与 Nats-Expected-Stream，并等待服务端 PubAck。
type Publisher struct {
	client          streamClient
	cfg             PublisherConfig
	validateSubject func(string) error
}

var _ relay.Publisher = (*Publisher)(nil)

// NewPublisher 创建绑定既有 Stream 的 JetStream 发布器。
// 构造时不自动创建或修改任何 NATS 对象。
func NewPublisher(js jetstream.JetStream, cfg PublisherConfig) (*Publisher, error) {
	if js == nil {
		return nil, fmt.Errorf("%w: nil jetstream client", ErrInvalidConfig)
	}
	return newPublisherWithClient(js, cfg)
}

// NewReceiptPublisher 绑定独立控制主题，不放宽普通业务事件的七槽位校验。
func NewReceiptPublisher(js jetstream.JetStream, cfg PublisherConfig) (*Publisher, error) {
	if js == nil {
		return nil, fmt.Errorf("%w: nil jetstream client", ErrInvalidConfig)
	}
	return newReceiptPublisherWithClient(js, cfg)
}

func newReceiptPublisherWithClient(client streamClient, cfg PublisherConfig) (*Publisher, error) {
	p, err := newPublisherWithClient(client, cfg)
	if err != nil {
		return nil, err
	}
	p.validateSubject = func(subject string) error {
		_, _, err := receipt.ParseSubject(subject)
		return err
	}
	return p, nil
}

func newPublisherWithClient(client streamClient, cfg PublisherConfig) (*Publisher, error) {
	if client == nil {
		return nil, fmt.Errorf("%w: nil stream client", ErrInvalidConfig)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Publisher{
		client: client,
		cfg:    cfg,
		validateSubject: func(subject string) error {
			_, err := event.ParseSubject(subject)
			return err
		},
	}, nil
}

// VerifyBinding 仅通过 $JS.API.STREAM.INFO.<stream> 核验目标 Stream 已存在且策略合规。
// 运行期凭证无需 Create/Update/List 权限。
func (p *Publisher) VerifyBinding(ctx context.Context) (*jetstream.StreamInfo, error) {
	if p == nil || p.client == nil {
		return nil, fmt.Errorf("%w: nil publisher", ErrInvalidConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	stream, err := p.client.Stream(ctx, p.cfg.StreamName)
	if err != nil {
		return nil, classifyPublishError(err)
	}
	info := stream.CachedInfo()
	if info == nil {
		info, err = stream.Info(ctx)
		if err != nil {
			return nil, classifyPublishError(err)
		}
	}
	if p.cfg.RequireLimitsDiscardNew {
		if info.Config.Retention != jetstream.LimitsPolicy || info.Config.Discard != jetstream.DiscardNew {
			return nil, fmt.Errorf("%w: stream %q has retention=%s discard=%s, want limits+new",
				ErrStreamPolicyMismatch, p.cfg.StreamName, info.Config.Retention, info.Config.Discard)
		}
	}
	return info, nil
}

// Publish 将不可变 Outbox 消息发布至 NATS JetStream，等待持久化 PubAck 后返回 nil。
func (p *Publisher) Publish(ctx context.Context, msg relay.Message) error {
	if p == nil || p.client == nil {
		return fmt.Errorf("%w: nil publisher", ErrInvalidConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := event.ValidateEventID(msg.EventID); err != nil {
		return err
	}
	if err := p.validateSubject(msg.Subject); err != nil {
		return err
	}
	if p.cfg.AllowedSubjectPrefix != "" && !strings.HasPrefix(msg.Subject, p.cfg.AllowedSubjectPrefix) {
		return fmt.Errorf("%w: subject %q does not match allowed prefix %q",
			ErrPermissionDenied, msg.Subject, p.cfg.AllowedSubjectPrefix)
	}
	if len(msg.EnvelopeBytes) == 0 {
		return fmt.Errorf("%w: empty envelope_bytes", event.ErrInvalidPayload)
	}

	ack, err := p.client.Publish(
		ctx,
		msg.Subject,
		msg.EnvelopeBytes,
		jetstream.WithMsgID(msg.EventID),
		jetstream.WithExpectStream(p.cfg.StreamName),
	)
	if err != nil {
		return classifyPublishError(err)
	}
	if ack == nil || ack.Stream != p.cfg.StreamName {
		gotStream := ""
		if ack != nil {
			gotStream = ack.Stream
		}
		return fmt.Errorf("%w: unexpected PubAck stream %q, want %q", ErrStreamPolicyMismatch, gotStream, p.cfg.StreamName)
	}
	return nil
}

func classifyPublishError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return fmt.Errorf("%w: %v", ErrStreamNotFound, err)
	}
	if errors.Is(err, nats.ErrAuthorization) {
		return fmt.Errorf("%w: %v", ErrPermissionDenied, err)
	}

	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode {
		case jsErrCodeMaxMsgsExceeded, jsErrCodeMaxBytesExceeded, jsErrCodeMaxMsgsPerSubjExceeded:
			return fmt.Errorf("%w: %v", ErrStreamFull, err)
		}
		lowerDesc := strings.ToLower(apiErr.Description)
		if strings.Contains(lowerDesc, "maximum") || strings.Contains(lowerDesc, "discard") {
			return fmt.Errorf("%w: %v", ErrStreamFull, err)
		}
		if strings.Contains(lowerDesc, "authorization") || strings.Contains(lowerDesc, "permission") {
			return fmt.Errorf("%w: %v", ErrPermissionDenied, err)
		}
	}

	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "authorization violation") || strings.Contains(lower, "permissions violation") {
		return fmt.Errorf("%w: %v", ErrPermissionDenied, err)
	}
	if strings.Contains(lower, "maximum messages") || strings.Contains(lower, "maximum bytes") || strings.Contains(lower, "discard policy") {
		return fmt.Errorf("%w: %v", ErrStreamFull, err)
	}
	return err
}
