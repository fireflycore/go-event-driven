package natsjs

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// ConsumerStats 描述单条受控 Pull Consumer 的实时消费滞后、最老未确认年龄与留存余量快照。
// 仅依赖已授权的 $JS.API.CONSUMER.INFO 与启动期绑定的 Stream MaxAge，不申请额外 Broker 权限。
type ConsumerStats struct {
	StreamName        string
	ConsumerName      string
	NumPending        uint64
	NumAckPending     int
	NumRedelivered    int
	Lag               uint64
	OldestUnackedAge  time.Duration
	StreamMaxAge      time.Duration
	RetentionHeadroom time.Duration
}

// InspectStats 仅通过 $JS.API.CONSUMER.INFO 只读采集消费滞后、最老未确认年龄与 Stream 留存余量。
func (c *PullConsumer) InspectStats(ctx context.Context) (ConsumerStats, error) {
	if c == nil || c.client == nil {
		return ConsumerStats{}, fmt.Errorf("%w: nil pull consumer", ErrInvalidConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.RLock()
	cons := c.boundConsumer
	maxAge := c.streamMaxAge
	c.mu.RUnlock()

	if cons == nil {
		if _, err := c.VerifyBinding(ctx); err != nil {
			return ConsumerStats{}, err
		}
		c.mu.RLock()
		cons = c.boundConsumer
		maxAge = c.streamMaxAge
		c.mu.RUnlock()
	}

	info, err := cons.Info(ctx)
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

	var headroom time.Duration
	if maxAge > 0 {
		headroom = maxAge - oldestAge
		if headroom < 0 {
			headroom = 0
		}
	}

	return ConsumerStats{
		StreamName:        c.cfg.StreamName,
		ConsumerName:      c.cfg.ConsumerName,
		NumPending:        info.NumPending,
		NumAckPending:     ackPending,
		NumRedelivered:    max(0, info.NumRedelivered),
		Lag:               lag,
		OldestUnackedAge:  oldestAge,
		StreamMaxAge:      maxAge,
		RetentionHeadroom: headroom,
	}, nil
}

func (c *PullConsumer) trackUnacked(seq uint64, ts time.Time) {
	if seq == 0 || ts.IsZero() {
		return
	}
	c.mu.Lock()
	if c.unackedTimes == nil {
		c.unackedTimes = make(map[uint64]time.Time)
	}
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
	if info == nil {
		return 0
	}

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
	if age < 0 {
		return 0
	}
	return age
}
