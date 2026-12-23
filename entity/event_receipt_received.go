package entity

import (
	"github.com/fireflycore/go-event-driven/event"
	"time"
)

// ReceiptReceived 声明 sys_event_receipt_received 的表结构、索引和约束。
type ReceiptReceived struct {
	// ReceiptId 为最新已接收回执的唯一标识。
	ReceiptId string `gorm:"column:receipt_id;type:uuid;not null"`
	// EventId 为对应原发布事件标识（复合主键之一）。
	EventId string `gorm:"column:event_id;type:uuid;primaryKey;not null;index:idx_sys_event_receipt_received_event,priority:1"`
	// EventType 为对应原发布事件类型名。
	EventType string `gorm:"column:event_type;type:text;not null;check:sys_event_receipt_received_event_type_check,btrim(event_type) <> ''"`
	// SubscriptionId 为回执来源逻辑订阅标识（复合主键之一）。
	SubscriptionId string `gorm:"column:consumer_scope;type:text;primaryKey;not null;check:sys_event_receipt_received_consumer_scope_check,btrim(consumer_scope) <> ''"`
	// ResultRevision 为最新已接受的结果单调修订号。
	ResultRevision int64 `gorm:"column:result_revision;type:bigint;not null;check:sys_event_receipt_received_result_revision_check,result_revision > 0"`
	// Outcome 为已接收的结果分类。
	Outcome event.ExecutionOutcome `gorm:"column:outcome;type:text;not null;check:sys_event_receipt_received_outcome_check,outcome IN ('SUCCEEDED', 'REJECTED', 'QUARANTINED')"`
	// ResultCode 为业务结果码或拒绝码。
	ResultCode string `gorm:"column:result_code;type:text;not null;default:''"`
	// ResultSummary 为结果摘要。
	ResultSummary string `gorm:"column:result_summary;type:text;not null;default:''"`
	// ResultRef 为业务单号或任务引用。
	ResultRef string `gorm:"column:result_ref;type:text;not null;default:''"`
	// ExecutorService 标识执行业务的消费方，应用装配时取其应用 ID。
	ExecutorService string `gorm:"column:executor_service;type:text;not null;default:''"`
	// ExecutorInstance 为消费执行实例标识。
	ExecutorInstance string `gorm:"column:executor_instance;type:text;not null;default:''"`
	// ExecutorRegion 为消费执行地区标识。
	ExecutorRegion string `gorm:"column:executor_region;type:text;not null;default:''"`
	// OccurredAt 为消费侧结果产生时间。
	OccurredAt time.Time `gorm:"column:occurred_at;type:timestamptz;not null"`
	// ReceivedAt 为发布侧首次收到回执时间。
	ReceivedAt time.Time `gorm:"column:received_at;type:timestamptz;not null;default:now();index:idx_sys_event_receipt_received_event,priority:2,sort:asc"`
	// UpdatedAt 为发布侧最近更新修订时间。
	UpdatedAt time.Time `gorm:"column:updated_at;type:timestamptz;not null;default:now()"`
}

// TableName 返回已收回执的表名。
func (ReceiptReceived) TableName() string { return "sys_event_receipt_received" }
