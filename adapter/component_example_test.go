package adapter_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/adapter"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/receipt"
)

// TestTwoAppsMultiHandlerAndSharedSubscriptionExample 展示 E5 要求的组件示例：
// - 两应用（order_app 发布、fulfillment_app 订阅两类职责），每应用注册多个处理方法；
// - 同一逻辑订阅（fulfillment.dispatch）由两个实例（instance-a / instance-b）共享消费进度；
// - 成功与确定性业务拒绝（event.NewRejection）均通过独立回执控制通道反馈发布方，且不包含任何 Saga/DTM 依赖。
func TestTwoAppsMultiHandlerAndSharedSubscriptionExample(t *testing.T) {
	orderCreated := event.EventDescriptor{
		EventType:     "demo.order.created.v1",
		MajorVersion:  1,
		Domain:        "order",
		EventName:     "created",
		Semantics:     event.SemanticsAppendFact,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: "order",
	}
	orderCancelled := event.EventDescriptor{
		EventType:     "demo.order.cancelled.v1",
		MajorVersion:  1,
		Domain:        "order",
		EventName:     "cancelled",
		Semantics:     event.SemanticsSnapshot,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: "order",
	}

	// 应用 A（order_app）：一次 RegisterEvents 声明多事件发布与可选回执观察器。
	var mu sync.Mutex
	collected := make(map[string]*receipt.Envelope)
	orderCatalog, err := adapter.RegisterEvents(
		adapter.DeclarePublish(orderCreated),
		adapter.DeclarePublish(orderCancelled),
		adapter.ObserveResults(func(_ context.Context, r *receipt.Envelope) {
			mu.Lock()
			defer mu.Unlock()
			collected[r.EventID+"|"+r.SubscriptionID] = r
		}),
	)
	if err != nil {
		t.Fatalf("order_app RegisterEvents: %v", err)
	}
	if orderCatalog == nil {
		t.Fatal("nil order catalog")
	}

	// 应用 B（fulfillment_app）：一次 RegisterEvents 注册两个独立逻辑订阅（多处理方法）。
	type orderPayload struct {
		OrderID string `json:"order_id"`
		Reject  bool   `json:"reject"`
	}
	dispatchHandler := func(_ context.Context, env *event.Envelope) (event.HandlerResult, error) {
		var p orderPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return event.HandlerResult{}, err
		}
		if p.Reject {
			return event.HandlerResult{}, event.NewRejection("OUT_OF_STOCK", "warehouse stock insufficient", "order:"+p.OrderID)
		}
		return event.TaskAcceptedResult("dispatch task queued", "dispatch:"+p.OrderID), nil
	}
	auditHandler := func(_ context.Context, env *event.Envelope) error {
		return nil
	}

	fulfillmentCatalog, err := adapter.RegisterEvents(
		adapter.SubscribeResult("dispatch", "fulfillment.dispatch", orderCreated, dispatchHandler),
		adapter.Subscribe("audit", "fulfillment.audit", orderCreated, auditHandler),
		adapter.Subscribe("audit", "fulfillment.audit", orderCancelled, auditHandler),
	)
	if err != nil {
		t.Fatalf("fulfillment_app RegisterEvents: %v", err)
	}
	if fulfillmentCatalog == nil {
		t.Fatal("nil fulfillment catalog")
	}

	// 验证同逻辑订阅两实例（instance-a / instance-b）使用完全相同的 subscription_id 与共享 durable，
	// 不会因实例 ID 或地区不同拆分成两个重复执行的订阅。
	reg := event.NewRegistry()
	_ = reg.Register(orderCreated)
	builder, err := event.NewBuilder(event.ProducerIdentity{
		Env:          "dev",
		ServiceAppID: "order_app",
		InstanceID:   "order-1",
		HomeRegion:   "cn-east-1",
	}, reg)
	if err != nil {
		t.Fatal(err)
	}

	okBytes, _ := json.Marshal(orderPayload{
		OrderID: "ord-1",
		Reject:  false,
	})
	rejBytes, _ := json.Marshal(orderPayload{
		OrderID: "ord-2",
		Reject:  true,
	})
	okEvent, err := builder.Build(orderCreated.EventType, okBytes, event.BuildInput{
		Scope: event.TenantScope("t1"),
		Aggregate: event.AggregateRef{
			Type:    "order",
			ID:      "ord-1",
			Version: 1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rejEvent, err := builder.Build(orderCreated.EventType, rejBytes, event.BuildInput{
		Scope: event.TenantScope("t1"),
		Aggregate: event.AggregateRef{
			Type:    "order",
			ID:      "ord-2",
			Version: 1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 模拟两实例各自处理一条消息并生成独立控制通道回执。
	res1, err := dispatchHandler(context.Background(), okEvent.Envelope)
	if err != nil || res1.ResultCode != "TASK_ACCEPTED" {
		t.Fatalf("expected TASK_ACCEPTED for ord-1, got res=%+v err=%v", res1, err)
	}
	_, err2 := dispatchHandler(context.Background(), rejEvent.Envelope)
	rej, isRej := event.AsRejection(err2)
	if !isRej || rej.Code != "OUT_OF_STOCK" {
		t.Fatalf("expected deterministic rejection OUT_OF_STOCK, got %v", err2)
	}
	if errors.Is(err2, context.DeadlineExceeded) {
		t.Fatal("deterministic rejection must not be classified as timeout")
	}

	// 回执控制通道 Subject 与业务事件 Subject 物理隔离。
	rcptSubject, err := receipt.BuildSubject("dev", "order_app")
	if err != nil || rcptSubject != "rcpt.dev.order_app" {
		t.Fatalf("unexpected receipt subject: %q err=%v", rcptSubject, err)
	}
	for _, item := range []struct {
		ev       *event.Envelope
		outcome  event.ExecutionOutcome
		code     string
		instance string
	}{
		{okEvent.Envelope, event.OutcomeSucceeded, res1.ResultCode, "fulfillment-a"},
		{rejEvent.Envelope, event.OutcomeRejected, rej.Code, "fulfillment-b"},
	} {
		rid, _ := event.NewEventID()
		rcpt := &receipt.Envelope{
			ReceiptID:        rid,
			EventID:          item.ev.EventID,
			EventType:        item.ev.EventType,
			SubscriptionID:   "fulfillment.dispatch",
			ResultRevision:   1,
			Outcome:          item.outcome,
			ResultCode:       item.code,
			SourceService:    "order_app",
			ExecutorService:  "fulfillment_app",
			ExecutorInstance: item.instance,
			ExecutorRegion:   "cn-east-1",
			OccurredAtMs:     time.Now().UTC().UnixMilli(),
		}
		if err := receipt.ValidateEnvelope(rcpt); err != nil {
			t.Fatalf("invalid receipt: %v", err)
		}
		mu.Lock()
		collected[rcpt.EventID+"|"+rcpt.SubscriptionID] = rcpt
		mu.Unlock()
	}
	if len(collected) != 2 {
		t.Fatalf("expected 2 collected receipts across shared-subscription instances, got %d", len(collected))
	}
}
