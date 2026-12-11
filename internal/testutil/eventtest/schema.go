//go:build integration

package eventtest

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"

	"github.com/fireflycore/go-event-driven/entity"
)

// InitializeSchema 仅用于测试调用方已创建的独立 schema。
func InitializeSchema(t *testing.T, db *sql.DB) *gorm.DB {
	t.Helper()
	orm, err := gorm.Open(postgres.New(postgres.Config{Conn: db}), &gorm.Config{Logger: gormlogger.Discard})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := orm.WithContext(ctx).AutoMigrate(entity.Models()...); err != nil {
		t.Fatalf("initialize event entities: %v", err)
	}
	return orm
}
