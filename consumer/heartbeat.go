package consumer

import (
	"context"
	"fmt"
	"sync"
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

type heartbeatDelivery struct {
	Delivery
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	stopOnce sync.Once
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
	d.stopOnce.Do(d.cancel)
	<-d.done
}

func (d *heartbeatDelivery) Ack(ctx context.Context) error {
	d.stop()
	return d.Delivery.Ack(ctx)
}

func (d *heartbeatDelivery) NakWithDelay(ctx context.Context, delay time.Duration) error {
	d.stop()
	return d.Delivery.NakWithDelay(ctx, delay)
}

func (d *heartbeatDelivery) Term(ctx context.Context) error {
	d.stop()
	return d.Delivery.Term(ctx)
}
