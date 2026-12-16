package reconcile

import (
	"context"
	"errors"
	"time"
)

// Worker 按固定间隔执行对账，可直接运行，也可交给 adapter.WithWorker 托管。
type Worker struct {
	// Interval 从上一轮结束后开始计算，同一 Worker 的各轮不会重叠。
	Interval time.Duration
	// RunOnce 执行一轮业务对账，控制读取范围、失败重试和进度更新。
	RunOnce func(context.Context) error
	// OnError 接收本轮错误，返回后等待下一轮。
	OnError func(error)
}

// Run 启动时立即执行一轮。取消时由 RunOnce 结束在途操作，不再启动下一轮。
func (w Worker) Run(ctx context.Context) error {
	if ctx == nil || w.Interval <= 0 || w.RunOnce == nil || w.OnError == nil {
		return errors.New("reconcile: context, positive interval, run function and error handler are required")
	}
	for ctx.Err() == nil {
		if err := w.RunOnce(ctx); err != nil && ctx.Err() == nil {
			w.OnError(err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(w.Interval):
		}
	}
	return nil
}
