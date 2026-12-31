package clients

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/microyahoo/dataflux/internal/model"
	_ "modernc.org/sqlite"
)

// DatabaseClient 封装数据库操作
type DatabaseClient struct {
	db *sql.DB
}

// NewDatabaseClient 创建数据库客户端
func NewDatabaseClient(databaseURL string) (*DatabaseClient, error) {
	var db *sql.DB
	var err error

	// 根据 URL 判断数据库类型。pgx 同时接受 postgres:// 和 postgresql://
	// 两种 scheme（本地默认用前者，CI 的 DATAFLUX_PG_DSN 用后者）。
	switch {
	case strings.HasPrefix(databaseURL, "sqlite:"):
		db, err = sql.Open("sqlite", databaseURL[len("sqlite:"):])
	case strings.HasPrefix(databaseURL, "postgres://"), strings.HasPrefix(databaseURL, "postgresql://"):
		db, err = sql.Open("pgx", databaseURL)
	default:
		return nil, fmt.Errorf("unsupported database URL format: %s", databaseURL)
	}

	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("ping database: %w", err)
	}

	return &DatabaseClient{db: db}, nil
}

// Close 关闭数据库连接
func (c *DatabaseClient) Close() error {
	return c.db.Close()
}

// resetTables 是每轮测试前要清空的业务表。schema_migrations 和各类
// lease/cursor 表不动。TRUNCATE ... CASCADE 一次清空，无需关心外键顺序。
var resetTables = []string{
	"agent_commands", "agent_snapshots", "shard_attempts", "shard_events",
	"shards", "tasks", "remotes", "custom_regions", "region_configs", "workers",
	"result_chunks", "result_sessions", "insight_snapshots",
	"diff_manifest_tasks", "worker_event_cursors", "audit_logs",
}

// Reset 清空所有业务表，让每轮 E2E 从干净状态开始（workers/regions/remotes
// 都持久化在 PG，不清会累积上一轮的残留记录）。
func (c *DatabaseClient) Reset() error {
	_, err := c.db.Exec("TRUNCATE " + joinIdents(resetTables) + " RESTART IDENTITY CASCADE")
	return err
}

func joinIdents(tables []string) string {
	out := ""
	for i, t := range tables {
		if i > 0 {
			out += ", "
		}
		out += `"` + t + `"`
	}
	return out
}

// Exec runs one statement directly. Tests use it only to fabricate a state the
// public API cannot produce, such as a completed task whose shards all failed;
// assertions still go through the API or the typed list methods above.
func (c *DatabaseClient) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	result, err := c.db.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// ListTasks 列出所有任务
func (c *DatabaseClient) ListTasks(ctx context.Context) ([]*model.Task, error) {
	rows, err := c.db.QueryContext(ctx, "SELECT id, name, status FROM tasks")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tasks []*model.Task
	for rows.Next() {
		var task model.Task
		if err := rows.Scan(&task.ID, &task.Name, &task.Status); err != nil {
			return nil, err
		}
		tasks = append(tasks, &task)
	}

	return tasks, rows.Err()
}

// ListShards 列出指定任务的所有分片（含 bytes_done/files_done/total_files/total_bytes 计数）
func (c *DatabaseClient) ListShards(ctx context.Context, taskID string) ([]*model.Shard, error) {
	rows, err := c.db.QueryContext(ctx,
		`SELECT id, task_id, status, worker_id, path_prefix, bytes_done, files_done, total_files, total_bytes,
		        COALESCE(manifest_path, ''), COALESCE(dirs::text, ''), COALESCE(paths::text, ''), known_files, retries
		 FROM shards WHERE task_id = $1 ORDER BY id`,
		taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var shards []*model.Shard
	for rows.Next() {
		var shard model.Shard
		var dirsJSON, pathsJSON string
		if err := rows.Scan(&shard.ID, &shard.TaskID, &shard.Status, &shard.WorkerID, &shard.PathPrefix,
			&shard.BytesDone, &shard.FilesDone, &shard.TotalFiles, &shard.TotalBytes,
			&shard.ManifestPath, &dirsJSON, &pathsJSON, &shard.KnownFiles, &shard.Retries); err != nil {
			return nil, err
		}
		if dirsJSON != "" && dirsJSON != "null" {
			if err := json.Unmarshal([]byte(dirsJSON), &shard.Dirs); err != nil {
				return nil, fmt.Errorf("decode dirs of shard %s: %w", shard.ID, err)
			}
		}
		if pathsJSON != "" && pathsJSON != "null" {
			if err := json.Unmarshal([]byte(pathsJSON), &shard.Paths); err != nil {
				return nil, fmt.Errorf("decode paths of shard %s: %w", shard.ID, err)
			}
		}
		shards = append(shards, &shard)
	}

	return shards, rows.Err()
}

// ShardAttempt 是一次分片执行的 worker 与起止时间，用于核对同一 worker 上的并发。
type ShardAttempt struct {
	ShardID    string
	WorkerID   string
	StartedAt  sql.NullTime
	FinishedAt sql.NullTime
}

// ListShardAttempts 列出任务中已开始且已结束的分片执行记录（含重试），按开始时间排序。
// 没有 started_at 或 finished_at 的记录无法判断时间段，不返回。
func (c *DatabaseClient) ListShardAttempts(ctx context.Context, taskID string) ([]ShardAttempt, error) {
	rows, err := c.db.QueryContext(ctx,
		`SELECT a.shard_id, a.worker_id, a.started_at, a.finished_at
		 FROM shard_attempts a JOIN shards s ON s.id = a.shard_id
		 WHERE s.task_id = $1 AND a.started_at IS NOT NULL AND a.finished_at IS NOT NULL
		 ORDER BY a.started_at, a.attempt_id`,
		taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var attempts []ShardAttempt
	for rows.Next() {
		var a ShardAttempt
		if err := rows.Scan(&a.ShardID, &a.WorkerID, &a.StartedAt, &a.FinishedAt); err != nil {
			return nil, err
		}
		attempts = append(attempts, a)
	}
	return attempts, rows.Err()
}

// ListTaskAttemptIDs 返回任务全部分片执行记录的 attempt_id（含重试）。Agent
// 日志里的 spill 等行只带 attempt_id，用它把日志行限定到某个任务，避免共享
// Agent 日志里其他任务的输出造成误判。
func (c *DatabaseClient) ListTaskAttemptIDs(ctx context.Context, taskID string) ([]string, error) {
	rows, err := c.db.QueryContext(ctx,
		`SELECT a.attempt_id
		 FROM shard_attempts a JOIN shards s ON s.id = a.shard_id
		 WHERE s.task_id = $1
		 ORDER BY a.started_at, a.attempt_id`,
		taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// GetTaskStats 获取任务统计信息
func (c *DatabaseClient) GetTaskStats(ctx context.Context, taskID string) (map[string]int, error) {
	rows, err := c.db.QueryContext(ctx,
		"SELECT status, COUNT(*) FROM shards WHERE task_id = $1 GROUP BY status",
		taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	stats := make(map[string]int)
	for rows.Next() {
		var status string
		var count int
		if err := rows.Scan(&status, &count); err != nil {
			return nil, err
		}
		stats[status] = count
	}

	return stats, rows.Err()
}

// ListTransferPayloads returns the JSON payloads of every start_copy/start_move
// command issued for a task, so tests can assert what actually reached the
// Agent (for example that uploaded manifest entries are not inlined).
func (c *DatabaseClient) ListTransferPayloads(ctx context.Context, taskID string) ([]string, error) {
	rows, err := c.db.QueryContext(ctx,
		`SELECT c.payload::text
		 FROM agent_commands c
		 JOIN shard_attempts a ON a.attempt_id = c.attempt_id
		 JOIN shards s ON s.id = a.shard_id
		 WHERE s.task_id = $1 AND c.command_type IN ('start_copy', 'start_move')`,
		taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var payloads []string
	for rows.Next() {
		var payload string
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		payloads = append(payloads, payload)
	}
	return payloads, rows.Err()
}
