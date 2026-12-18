// Package entity 声明 PostgreSQL 持久化实体，供应用统一注册到 gormx。
// 本包不建立连接，不自动建表，也不维护 SQL 迁移版本。
package entity

import "fmt"

// ValidateDialect 检查当前表约束与领取语句所需的数据库方言。
func ValidateDialect(dialect string) error {
	if dialect != "postgres" {
		return fmt.Errorf("event storage requires PostgreSQL, got %q", dialect)
	}
	return nil
}

// Models 返回本库拥有的实体集合；调用方可与业务实体合并后交给 WithTables。
func Models() []any {
	return []any{&Outbox{}, &Inbox{}, &ExecutionAttempt{}, &ReceiptOutbox{}, &ReceiptReceived{}, &Quarantine{}, &QuarantineCommand{}}
}

// LoggerIgnoreFiles 返回事件轮询和定时统计的 SQL 来源，供应用按需合并后交给 WithLoggerIgnoreFiles。
// 使用包目录和文件名匹配本地源码、模块缓存和裁剪后的路径。
func LoggerIgnoreFiles() []string {
	return []string{
		"outbox/event_poll.go",
		"inbox/event_poll.go",
		"receipt/event_poll.go",
		"quarantine/event_poll.go",
	}
}
