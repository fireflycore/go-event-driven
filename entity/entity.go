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
