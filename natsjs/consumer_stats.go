package natsjs

import (
	"context"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// ConsumerStats 描述单条受控 Pull Consumer 的实时消费滞后、最老未确认年龄与留存余量快照。
// 仅依赖已授权的 $JS.API.CONSUMER.INFO 与启动期绑定的 Stream MaxAge，不申请额外 Broker 权限。
type ConsumerStats struct {
	// StreamName 是采样的消息流名称。
	StreamName string
	// ConsumerName 是采样的持久消费者名称。
	ConsumerName string
	// NumPending 是尚未投递的消息数。
	NumPending uint64
	// NumAckPending 是已投递但尚未确认的消息数。
	NumAckPending int
	// NumRedelivered 是服务端报告的重投消息数。
	NumRedelivered int
	// Lag 是待投递与待确认消息数之和。
	Lag uint64
	// OldestUnackedAge 是根据本地消息时间和服务端进度估算的最老未确认消息年龄。
	OldestUnackedAge time.Duration
	// StreamMaxAge 是流配置的最长保留时间，零表示未设置时限。
	StreamMaxAge time.Duration
	// RetentionHeadroom 是最老未确认消息距过期的估算时长，仅在 StreamMaxAge 为正时有效。
	RetentionHeadroom time.Duration
}

// InspectStats 仅通过 $JS.API.CONSUMER.INFO 只读采集消费滞后、最老未确认年龄与 Stream 留存余量。
func (c *PullConsumer) InspectStats(ctx context.Context) (ConsumerStats, error) {
	binding, err := c.loadBinding(ctx)
	if err != nil {
		return ConsumerStats{}, err
	}
	info, err := binding.consumer.Info(ctx)
	if err != nil {
		return ConsumerStats{}, classifyConsumerError(err)
	}

	serverNow := info.TimeStamp.UTC()
	if serverNow.IsZero() {
		serverNow = time.Now().UTC()
	}

	ackPending := max(0, info.NumAckPending)
	lag := info.NumPending + uint64(ackPending)
	oldestAge := c.computeOldestUnackedAge(info, serverNow)

	return ConsumerStats{
		StreamName:        c.cfg.StreamName,
		ConsumerName:      c.cfg.ConsumerName,
		NumPending:        info.NumPending,
		NumAckPending:     ackPending,
		NumRedelivered:    max(0, info.NumRedelivered),
		Lag:               lag,
		OldestUnackedAge:  oldestAge,
		StreamMaxAge:      binding.maxAge,
		RetentionHeadroom: max(0, binding.maxAge-oldestAge),
	}, nil
}

func (c *PullConsumer) trackUnacked(seq uint64, ts time.Time) {
	if seq == 0 || ts.IsZero() {
		return
	}
	c.mu.Lock()
	c.unackedTimes[seq] = ts.UTC()
	c.mu.Unlock()
}

func (c *PullConsumer) untrackUnacked(seq uint64) {
	if seq == 0 {
		return
	}
	c.mu.Lock()
	delete(c.unackedTimes, seq)
	c.mu.Unlock()
}

func (c *PullConsumer) computeOldestUnackedAge(info *jetstream.ConsumerInfo, serverNow time.Time) time.Duration {
	c.mu.Lock()
	for seq := range c.unackedTimes {
		if seq <= info.AckFloor.Stream {
			delete(c.unackedTimes, seq)
		}
	}
	var oldestLocal time.Time
	for _, ts := range c.unackedTimes {
		if oldestLocal.IsZero() || ts.Before(oldestLocal) {
			oldestLocal = ts
		}
	}
	c.mu.Unlock()

	if info.NumAckPending <= 0 && info.NumPending == 0 {
		return 0
	}

	var age time.Duration
	if !oldestLocal.IsZero() && serverNow.After(oldestLocal) {
		age = serverNow.Sub(oldestLocal)
	}
	if age == 0 {
		if info.AckFloor.Last != nil && !info.AckFloor.Last.IsZero() && serverNow.After(info.AckFloor.Last.UTC()) {
			age = serverNow.Sub(info.AckFloor.Last.UTC())
		} else if info.Delivered.Last != nil && !info.Delivered.Last.IsZero() && serverNow.After(info.Delivered.Last.UTC()) {
			age = serverNow.Sub(info.Delivered.Last.UTC())
		}
	}
	return age
}
