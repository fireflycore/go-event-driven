package adapter

import (
	"context"
	"database/sql"

	"github.com/fireflycore/go-event-driven/inbox"
)

type pgInboxStatusCounter struct {
	db *sql.DB
}

// NewPGInboxStatusCounter 构造基于 *sql.DB 的只读 sys_inbox 状态统计器。
func NewPGInboxStatusCounter(db *sql.DB) (InboxStatusCounter, error) {
	if db == nil {
		return nil, inbox.ErrNilSQLDB
	}
	return &pgInboxStatusCounter{
		db: db,
	}, nil
}

func (c *pgInboxStatusCounter) CountByStatus(ctx context.Context) (map[inbox.Status]int64, error) {
	return inbox.CountByStatus(ctx, c.db)
}
