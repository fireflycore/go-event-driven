package consumer

import (
	"context"
	"fmt"
	"time"
)

func (r *Runner) deliveryTiming(ctx context.Context) (time.Duration, time.Duration, error) {
	interval := r.cfg.HeartbeatInterval
	maxWait := r.cfg.FetchMaxWait
	if provider, ok := r.source.(DeliveryPolicyProvider); ok {
		policy, err := provider.DeliveryPolicy(ctx)
		if err != nil {
			return 0, 0, err
		}
		if policy.AckWait <= 0 {
			return 0, 0, fmt.Errorf("%w: broker ack_wait must be positive", ErrInvalidConfig)
		}
		if policy.MaxAckPending > 0 && r.cfg.BatchSize > policy.MaxAckPending {
			return 0, 0, fmt.Errorf("%w: batch_size exceeds broker max_ack_pending", ErrInvalidConfig)
		}
		if policy.MaxRequestBatch > 0 && r.cfg.BatchSize > policy.MaxRequestBatch {
			return 0, 0, fmt.Errorf("%w: batch_size exceeds broker max_request_batch", ErrInvalidConfig)
		}
		budget := policy.AckWait / 3
		if budget <= 0 {
			return 0, 0, fmt.Errorf("%w: broker ack_wait too short", ErrInvalidConfig)
		}
		interval = min(interval, budget)
		maxWait = min(maxWait, budget)
	}
	return interval, maxWait, nil
}

// heartbeatDelivery 在等待和处理消息期间续延确认期限，确认前停止心跳。
type heartbeatDelivery struct {
	// Delivery 是当前跟踪的原始投递。
	Delivery
	// ctx 在父请求取消或心跳失败时结束，供业务处理感知。
	ctx context.Context
	// cancel 在消息确认前停止心跳。
	cancel context.CancelFunc
	// done 在心跳协程退出时关闭，避免确认后继续发送进度。
	done chan struct{}
}

func (r *Runner) trackDelivery(ctx context.Context, d Delivery, interval time.Duration) *heartbeatDelivery {
	hbCtx, cancel := context.WithCancel(ctx)
	h := &heartbeatDelivery{
		Delivery: d,
		ctx:      hbCtx,
		cancel:   cancel,
		done:     make(chan struct{}),
	}
	go func() {
		defer close(h.done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				if err := d.InProgress(hbCtx); err != nil {
					cancel()
					r.reportFailure(context.WithoutCancel(ctx), d, "in_progress", err)
					return
				}
			}
		}
	}()
	return h
}

func (d *heartbeatDelivery) stop() {
	d.cancel()
	<-d.done
}

// Ack 等待心跳退出后确认投递。
func (d *heartbeatDelivery) Ack(ctx context.Context) error {
	d.stop()
	return d.Delivery.Ack(ctx)
}

// NakWithDelay 停止心跳并请求延迟重投。
func (d *heartbeatDelivery) NakWithDelay(ctx context.Context, delay time.Duration) error {
	d.stop()
	return d.Delivery.NakWithDelay(ctx, delay)
}

// Term 停止心跳并终止后续投递。
func (d *heartbeatDelivery) Term(ctx context.Context) error {
	d.stop()
	return d.Delivery.Term(ctx)
}
