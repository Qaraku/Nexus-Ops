package mysql

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"strings"

	mysqlDriver "github.com/go-sql-driver/mysql"
)

//go:embed migrations/0001_workflow_persistence.sql
var migration0001 string

//go:embed migrations/0002_attempts_and_definitions.sql
var migration0002 string

//go:embed migrations/0003_task_retry.sql
var migration0003 string

//go:embed migrations/0004_task_executor.sql
var migration0004 string

//go:embed migrations/0005_task_execution_context.sql
var migration0005 string

type schemaMigration struct {
	version string
	sql     string
}

var schemaMigrations = []schemaMigration{
	{version: "0001_workflow_persistence", sql: migration0001},
	{version: "0002_attempts_and_definitions", sql: migration0002},
	{version: "0003_task_retry", sql: migration0003},
	{version: "0004_task_executor", sql: migration0004},
	{version: "0005_task_execution_context", sql: migration0005},
}

const createSchemaMigrationsTable = `
CREATE TABLE IF NOT EXISTS schema_migrations (
	version VARCHAR(128) NOT NULL,
	applied_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
	PRIMARY KEY (version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='Nexus-Ops schema migration history'`

// applyMigrations 让 MySQL Store 在启动前具备当前代码所需的表结构。
// MySQL DDL 会隐式提交，因此每条 migration 均使用幂等 DDL；若进程在记录
// migration 前中断，下一次启动可安全重放已完成的 CREATE/ALTER 子句。
func applyMigrations(ctx context.Context, db sqlDB) error {
	if _, err := db.ExecContext(ctx, createSchemaMigrationsTable); err != nil {
		return fmt.Errorf("mysql store: create schema_migrations: %w", err)
	}

	for _, migration := range schemaMigrations {
		var version string
		err := db.QueryRowContext(ctx, "SELECT version FROM schema_migrations WHERE version = ?", migration.version).Scan(&version)
		if err == nil {
			continue
		}
		if !isNoRows(err) {
			return fmt.Errorf("mysql store: read migration %s: %w", migration.version, err)
		}

		for _, statement := range splitMigrationStatements(migration.sql) {
			if _, err := db.ExecContext(ctx, statement); err != nil && !isIdempotentDDLError(err) {
				return fmt.Errorf("mysql store: apply migration %s: %w", migration.version, err)
			}
		}
		if _, err := db.ExecContext(ctx, "INSERT INTO schema_migrations (version) VALUES (?)", migration.version); err != nil {
			return fmt.Errorf("mysql store: record migration %s: %w", migration.version, err)
		}
	}
	return nil
}

type sqlDB interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func isNoRows(err error) bool {
	return errors.Is(err, sql.ErrNoRows)
}

// splitMigrationStatements 仅支持仓库内的普通 SQL DDL；迁移文件不包含存储过程
// 或字符串内分号。按行剔除 -- 注释后分割，可避免把注释中的分号误作语句边界。
func splitMigrationStatements(source string) []string {
	lines := strings.Split(source, "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "--") {
			continue
		}
		kept = append(kept, line)
	}
	parts := strings.Split(strings.Join(kept, "\n"), ";")
	statements := make([]string, 0, len(parts))
	for _, part := range parts {
		if statement := strings.TrimSpace(part); statement != "" {
			statements = append(statements, statement)
		}
	}
	return statements
}

func isIdempotentDDLError(err error) bool {
	var mysqlErr *mysqlDriver.MySQLError
	if !errors.As(err, &mysqlErr) {
		return false
	}
	// 1060 duplicate column, 1061 duplicate key, 1826 duplicate foreign key.
	return mysqlErr.Number == 1060 || mysqlErr.Number == 1061 || mysqlErr.Number == 1826
}
