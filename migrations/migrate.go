package migrations

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"
	"time"
)

//go:embed sql/*.sql
var embeddedSQL embed.FS

const (
	// SchemaMigrationsTable 记录已应用的事件基础设施 PostgreSQL 迁移版本与校验和。
	SchemaMigrationsTable = "sys_event_schema_migrations"

	migrationLockPrefix = "sys_event_schema_migrations:"
)

var (
	// ErrNilDB 表示调用迁移或核验接口时传入了空的 *sql.DB。
	ErrNilDB = errors.New("migrations: nil sql.DB")

	// ErrChecksumMismatch 表示数据库中已记录的迁移版本校验和与当前内置 SQL 不一致。
	ErrChecksumMismatch = errors.New("migrations: applied migration checksum mismatch")

	// ErrPendingMigration 表示存在尚未应用的必需迁移版本。
	ErrPendingMigration = errors.New("migrations: required migration has not been applied")

	// ErrSchemaMigrationsTableMissing 表示迁移版本表尚未创建（迁移未执行）。
	ErrSchemaMigrationsTableMissing = errors.New("migrations: schema migrations table does not exist")
)

// Migration 描述单条不可变的嵌入式版本化 PostgreSQL 迁移。
type Migration struct {
	Version  int
	Name     string
	SQL      string
	Checksum string
}

// AppliedMigration 表示数据库中已成功应用的迁移记录。
type AppliedMigration struct {
	Version   int
	Name      string
	Checksum  string
	AppliedAt time.Time
}

var (
	cachedMigrations    []Migration
	cachedMigrationsErr error
)

func init() {
	cachedMigrations, cachedMigrationsErr = loadEmbeddedMigrations()
}

// Migrations 返回按版本号升序排列的内置迁移清单拷贝。
func Migrations() ([]Migration, error) {
	if cachedMigrationsErr != nil {
		return nil, cachedMigrationsErr
	}
	out := make([]Migration, len(cachedMigrations))
	copy(out, cachedMigrations)
	return out, nil
}

// Apply 显式执行所有尚未应用的版本化 PostgreSQL 迁移。
// 本函数仅应在受控迁移流程或测试初始化阶段显式调用，严禁在业务组件构造函数或普通服务启动期隐式 AutoMigrate。
func Apply(ctx context.Context, db *sql.DB) ([]AppliedMigration, error) {
	if db == nil {
		return nil, ErrNilDB
	}
	if ctx == nil {
		ctx = context.Background()
	}
	all, err := Migrations()
	if err != nil {
		return nil, err
	}

	if err := ensureMigrationsTable(ctx, db); err != nil {
		return nil, err
	}

	var newlyApplied []AppliedMigration
	for _, m := range all {
		applied, rec, err := applyOne(ctx, db, m)
		if err != nil {
			return newlyApplied, err
		}
		if applied {
			newlyApplied = append(newlyApplied, rec)
		}
	}
	return newlyApplied, nil
}

// Applied 只读查询当前 search_path schema 下已应用的迁移记录。
func Applied(ctx context.Context, db *sql.DB) ([]AppliedMigration, error) {
	if db == nil {
		return nil, ErrNilDB
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var exists bool
	if err := db.QueryRowContext(ctx, `SELECT to_regclass($1) IS NOT NULL`, SchemaMigrationsTable).Scan(&exists); err != nil {
		return nil, fmt.Errorf("migrations: check %s existence: %w", SchemaMigrationsTable, err)
	}
	if !exists {
		return nil, ErrSchemaMigrationsTableMissing
	}

	rows, err := db.QueryContext(ctx,
		`SELECT version, name, checksum, applied_at FROM sys_event_schema_migrations ORDER BY version ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("migrations: query applied migrations: %w", err)
	}
	defer rows.Close()

	var out []AppliedMigration
	for rows.Next() {
		var rec AppliedMigration
		if err := rows.Scan(&rec.Version, &rec.Name, &rec.Checksum, &rec.AppliedAt); err != nil {
			return nil, fmt.Errorf("migrations: scan applied migration: %w", err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("migrations: iterate applied migrations: %w", err)
	}
	return out, nil
}

// VerifyApplied 只读核验全部必需迁移均已应用且校验和一致。
// 适用于运行期非 DDL 角色在 Relay/Consumer 启动前做前置门禁校验。
func VerifyApplied(ctx context.Context, db *sql.DB) error {
	all, err := Migrations()
	if err != nil {
		return err
	}
	appliedList, err := Applied(ctx, db)
	if err != nil {
		return err
	}
	byVersion := make(map[int]AppliedMigration, len(appliedList))
	for _, item := range appliedList {
		byVersion[item.Version] = item
	}
	for _, expected := range all {
		got, ok := byVersion[expected.Version]
		if !ok {
			return fmt.Errorf("%w: version %d (%s)", ErrPendingMigration, expected.Version, expected.Name)
		}
		if got.Checksum != expected.Checksum {
			return fmt.Errorf("%w: version %d (%s) db=%s expected=%s",
				ErrChecksumMismatch, expected.Version, expected.Name, got.Checksum, expected.Checksum)
		}
	}
	return nil
}

func ensureMigrationsTable(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("migrations: begin table bootstrap tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1 || current_schema()))`, migrationLockPrefix); err != nil {
		return fmt.Errorf("migrations: acquire advisory lock: %w", err)
	}

	const ddl = `CREATE TABLE IF NOT EXISTS sys_event_schema_migrations (
		version    INTEGER     PRIMARY KEY,
		name       TEXT        NOT NULL,
		checksum   TEXT        NOT NULL,
		applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
	)`
	if _, err := tx.ExecContext(ctx, ddl); err != nil {
		return fmt.Errorf("migrations: create %s: %w", SchemaMigrationsTable, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("migrations: commit table bootstrap tx: %w", err)
	}
	return nil
}

func applyOne(ctx context.Context, db *sql.DB, m Migration) (bool, AppliedMigration, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, AppliedMigration{}, fmt.Errorf("migrations: begin version %d tx: %w", m.Version, err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1 || current_schema()))`, migrationLockPrefix); err != nil {
		return false, AppliedMigration{}, fmt.Errorf("migrations: acquire advisory lock for version %d: %w", m.Version, err)
	}

	var existingChecksum string
	err = tx.QueryRowContext(ctx,
		`SELECT checksum FROM sys_event_schema_migrations WHERE version = $1`, m.Version,
	).Scan(&existingChecksum)
	if err == nil {
		if existingChecksum != m.Checksum {
			return false, AppliedMigration{}, fmt.Errorf("%w: version %d (%s) db=%s expected=%s",
				ErrChecksumMismatch, m.Version, m.Name, existingChecksum, m.Checksum)
		}
		if err := tx.Commit(); err != nil {
			return false, AppliedMigration{}, fmt.Errorf("migrations: commit skip version %d: %w", m.Version, err)
		}
		return false, AppliedMigration{}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, AppliedMigration{}, fmt.Errorf("migrations: query version %d: %w", m.Version, err)
	}

	if _, err := tx.ExecContext(ctx, m.SQL); err != nil {
		return false, AppliedMigration{}, fmt.Errorf("migrations: execute version %d (%s): %w", m.Version, m.Name, err)
	}

	var appliedAt time.Time
	if err := tx.QueryRowContext(ctx,
		`INSERT INTO sys_event_schema_migrations (version, name, checksum) VALUES ($1, $2, $3) RETURNING applied_at`,
		m.Version, m.Name, m.Checksum,
	).Scan(&appliedAt); err != nil {
		return false, AppliedMigration{}, fmt.Errorf("migrations: record version %d (%s): %w", m.Version, m.Name, err)
	}

	if err := tx.Commit(); err != nil {
		return false, AppliedMigration{}, fmt.Errorf("migrations: commit version %d (%s): %w", m.Version, m.Name, err)
	}
	return true, AppliedMigration{
		Version:   m.Version,
		Name:      m.Name,
		Checksum:  m.Checksum,
		AppliedAt: appliedAt,
	}, nil
}

func loadEmbeddedMigrations() ([]Migration, error) {
	entries, err := fs.ReadDir(embeddedSQL, "sql")
	if err != nil {
		return nil, fmt.Errorf("migrations: read embedded sql dir: %w", err)
	}

	var list []Migration
	seen := make(map[int]string)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		version, name, err := parseMigrationFilename(entry.Name())
		if err != nil {
			return nil, err
		}
		if prev, dup := seen[version]; dup {
			return nil, fmt.Errorf("migrations: duplicate version %d in %q and %q", version, prev, entry.Name())
		}
		seen[version] = entry.Name()

		raw, err := embeddedSQL.ReadFile("sql/" + entry.Name())
		if err != nil {
			return nil, fmt.Errorf("migrations: read %s: %w", entry.Name(), err)
		}
		sqlText := strings.TrimSpace(string(raw))
		if sqlText == "" {
			return nil, fmt.Errorf("migrations: empty migration file %s", entry.Name())
		}
		sum := sha256.Sum256(raw)
		list = append(list, Migration{
			Version:  version,
			Name:     name,
			SQL:      sqlText,
			Checksum: hex.EncodeToString(sum[:]),
		})
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].Version < list[j].Version
	})
	if len(list) == 0 {
		return nil, errors.New("migrations: no embedded sql migrations found")
	}
	return list, nil
}

func parseMigrationFilename(filename string) (int, string, error) {
	trimmed := strings.TrimSuffix(filename, ".sql")
	idx := strings.IndexByte(trimmed, '_')
	if idx <= 0 || idx == len(trimmed)-1 {
		return 0, "", fmt.Errorf("migrations: invalid filename %q (expected <version>_<name>.sql)", filename)
	}
	v, err := strconv.Atoi(trimmed[:idx])
	if err != nil || v <= 0 {
		return 0, "", fmt.Errorf("migrations: invalid version prefix in %q", filename)
	}
	return v, trimmed[idx+1:], nil
}
