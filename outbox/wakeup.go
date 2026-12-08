package outbox

// Notifier 定义最外层事务提交后向 Relay 发出的非阻塞唤醒提示。
// 实现必须快速且非阻塞，不得在回调中执行网络 I/O 或连接 Broker；可靠性依赖 Outbox 持久化与轮询。
type Notifier interface {
	// Notify 发送一次可合并的唤醒提示。
	Notify()
}

// NotifierFunc 将普通函数适配为 Notifier。
type NotifierFunc func()

// Notify 调用底层函数。
func (f NotifierFunc) Notify() {
	if f != nil {
		f()
	}
}

// WakeupSignal 是容量为 1 的非阻塞、可合并唤醒信号。
// 多次连续 Notify 会合并为一次待处理信号，通道已满时立即返回，绝不阻塞业务提交。
type WakeupSignal struct {
	ch chan struct{}
}

// NewWakeupSignal 创建用于唤醒后续 Polling Relay 的可合并信号。
func NewWakeupSignal() *WakeupSignal {
	return &WakeupSignal{
		ch: make(chan struct{}, 1),
	}
}

// Notify 尝试写入唤醒信号；信号已存在时立即返回，不阻塞调用方。
func (s *WakeupSignal) Notify() {
	if s == nil {
		return
	}
	select {
	case s.ch <- struct{}{}:
	default:
	}
}

// C 返回只读唤醒通道，供后续 Relay 与定时轮询 Ticker 在 select 中协同等待。
func (s *WakeupSignal) C() <-chan struct{} {
	if s == nil {
		return nil
	}
	return s.ch
}
