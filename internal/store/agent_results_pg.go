package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/jackc/pgx/v5"
)

var _ AgentResultStore = (*PG)(nil)

const (
	maxAcceptedResultBytes = 512 << 20
	resultRetention        = 30 * time.Minute

	cleanupExpiredResultsSQL = "DELETE FROM result_sessions WHERE expires_at <= $1"
)

// ErrResultCommandGone marks a result chunk whose Agent command no longer
// exists. Task cleanup deletes agent_commands (and their result sessions) once
// the attempts reach a terminal state, while the Agent may still hold unacked
// chunks in its local outbox. The chunk can never be persisted, so the Server
// must report it as lost instead of failing the whole stream.
var ErrResultCommandGone = errors.New("result command no longer exists")

// ErrResultSessionGone marks a chunk for a result session that already reached
// a terminal state, so the chunk can never be accepted. Like a deleted command,
// this is permanent: replaying the chunk would wedge every reconnect.
var ErrResultSessionGone = errors.New("result session is no longer receiving")

// CleanupExpiredResults removes expired result metadata and chunks. Result
// payloads are stored in PostgreSQL BYTEA, so no filesystem cleanup is needed.
func (p *PG) CleanupExpiredResults(ctx context.Context, now time.Time) (int64, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	tag, err := p.pool.Exec(ctx, cleanupExpiredResultsSQL, now)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func (p *PG) AcceptResultChunk(ctx context.Context, params AcceptResultChunkParams) (AcceptResultChunkResult, error) {
	var result AcceptResultChunkResult
	if params.ResultID == "" || params.WorkerID == "" || params.CommandID == "" ||
		params.ResultType == "" || params.ContentType == "" || params.TotalBytes > maxAcceptedResultBytes ||
		len(params.Data) > maxAcceptedResultBytes || params.ResultID == "." || params.ResultID == ".." || filepath.Base(params.ResultID) != params.ResultID ||
		(params.TotalChunks > 0 && params.ChunkIndex >= params.TotalChunks) {
		return result, fmt.Errorf("accept result chunk: complete result identity and bounds are required")
	}
	if params.TotalChunks > 0 && params.EndOfFile != (params.ChunkIndex == params.TotalChunks-1) {
		return result, fmt.Errorf("accept result chunk: end-of-file marker does not match total chunks")
	}
	hash := sha256.Sum256(params.Data)
	if !bytes.Equal(hash[:], params.Checksum) {
		return result, fmt.Errorf("accept result chunk: checksum mismatch")
	}
	chunkIndex, err := uint64ToInt64("result chunk index", params.ChunkIndex)
	if err != nil {
		return result, err
	}
	totalChunks, err := uint64ToInt64("result total chunks", params.TotalChunks)
	if err != nil {
		return result, err
	}
	totalBytes, err := uint64ToInt64("result total bytes", params.TotalBytes)
	if err != nil {
		return result, err
	}
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return result, err
	}
	defer tx.Rollback(ctx)
	var commandWorker string
	if err := tx.QueryRow(ctx, "SELECT worker_id FROM agent_commands WHERE command_id = $1", params.CommandID).Scan(&commandWorker); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return result, fmt.Errorf("%w: command %s", ErrResultCommandGone, params.CommandID)
		}
		return result, fmt.Errorf("resolve result command: %w", err)
	}
	if commandWorker != params.WorkerID {
		return result, fmt.Errorf("result command belongs to a different worker")
	}

	var workerID, commandID, resultType, contentType, sessionStatus string
	var cursor, persistedChunks, persistedBytes int64
	err = tx.QueryRow(ctx, `
		SELECT worker_id, command_id, result_type, content_type, status,
		       last_contiguous_chunk, COALESCE(total_chunks, 0), COALESCE(total_bytes, 0)
		FROM result_sessions WHERE result_id = $1 FOR UPDATE`, params.ResultID).Scan(
		&workerID, &commandID, &resultType, &contentType, &sessionStatus, &cursor, &persistedChunks, &persistedBytes)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		cursor = -1
		if _, err := tx.Exec(ctx, `
			INSERT INTO result_sessions(
				result_id, worker_id, command_id, result_type, content_type,
				last_contiguous_chunk, total_chunks, total_bytes, storage_uri,
				status, expires_at, created_at, updated_at
			) VALUES ($1, $2, $3, $4, $5, -1, $6, $7, $8, 'receiving', $9, $10, $10)`,
			params.ResultID, params.WorkerID, params.CommandID, params.ResultType, params.ContentType,
			totalChunks, totalBytes, "",
			nonZeroTime(params.ReceivedAt).Add(resultRetention), nonZeroTime(params.ReceivedAt)); err != nil {
			return result, fmt.Errorf("create result session: %w", err)
		}
	case err != nil:
		return result, fmt.Errorf("lock result session: %w", err)
	default:
		if workerID != params.WorkerID || commandID != params.CommandID || resultType != params.ResultType ||
			contentType != params.ContentType || (persistedChunks != 0 && persistedChunks != totalChunks && totalChunks != 0) ||
			persistedBytes != totalBytes {
			return result, fmt.Errorf("result metadata conflicts with persisted session")
		}
		if persistedChunks == 0 && totalChunks != 0 {
			persistedChunks = totalChunks
		}
		if sessionStatus != "receiving" {
			// A retry of an already completed chunk remains idempotent, but a
			// new chunk must never resurrect a terminal, expired, or lost result.
			var existingData, existingChecksum []byte
			chunkErr := tx.QueryRow(ctx, `SELECT data, checksum FROM result_chunks WHERE result_id = $1 AND chunk_index = $2`,
				params.ResultID, chunkIndex).Scan(&existingData, &existingChecksum)
			if errors.Is(chunkErr, pgx.ErrNoRows) {
				return result, fmt.Errorf("%w: result session %s is %s", ErrResultSessionGone, params.ResultID, sessionStatus)
			}
			if chunkErr != nil {
				return result, chunkErr
			}
			if !bytes.Equal(existingData, params.Data) || !bytes.Equal(existingChecksum, params.Checksum) {
				return result, fmt.Errorf("result chunk conflicts with persisted data")
			}
			result.Duplicate = true
			result.Complete = sessionStatus == "complete"
			if cursor >= 0 {
				result.HasContiguousChunk = true
				result.LastContiguousChunk = uint64(cursor)
			}
			if err := tx.Commit(ctx); err != nil {
				return result, err
			}
			return result, nil
		}
	}
	if totalChunks == 0 && persistedChunks > 0 {
		totalChunks = persistedChunks
	}
	if totalChunks == 0 && params.EndOfFile {
		if params.ChunkIndex >= uint64(^uint64(0)>>1) {
			return result, fmt.Errorf("result chunk index exceeds database limit")
		}
		totalChunks = int64(params.ChunkIndex + 1)
		if persistedChunks == 0 {
			if _, err := tx.Exec(ctx, "UPDATE result_sessions SET total_chunks = $2 WHERE result_id = $1", params.ResultID, int64(totalChunks)); err != nil {
				return result, err
			}
			persistedChunks = int64(totalChunks)
		}
	}
	if totalChunks > 0 && params.EndOfFile != (params.ChunkIndex == uint64(totalChunks-1)) {
		return result, fmt.Errorf("accept result chunk: end-of-file marker does not match total chunks")
	}

	var existingData, existingChecksum []byte
	err = tx.QueryRow(ctx, `SELECT data, checksum FROM result_chunks WHERE result_id = $1 AND chunk_index = $2`,
		params.ResultID, chunkIndex).Scan(&existingData, &existingChecksum)
	switch {
	case err == nil:
		if !bytes.Equal(existingData, params.Data) || !bytes.Equal(existingChecksum, params.Checksum) {
			return result, fmt.Errorf("result chunk conflicts with persisted data")
		}
		result.Duplicate = true
	case errors.Is(err, pgx.ErrNoRows):
		if _, err := tx.Exec(ctx, `
			INSERT INTO result_chunks(result_id, chunk_index, data, checksum, storage_uri, chunk_bytes, created_at)
			VALUES ($1, $2, $3, $4, '', $5, $6)`, params.ResultID, chunkIndex, params.Data,
			params.Checksum, len(params.Data), nonZeroTime(params.ReceivedAt)); err != nil {
			return result, fmt.Errorf("persist result chunk: %w", err)
		}
	default:
		return result, err
	}

	for totalChunks == 0 || cursor+1 < totalChunks {
		var exists bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS(SELECT 1 FROM result_chunks WHERE result_id = $1 AND chunk_index = $2)`,
			params.ResultID, cursor+1).Scan(&exists); err != nil {
			return result, err
		}
		if !exists {
			break
		}
		cursor++
		if totalChunks == 0 && cursor == int64(^uint64(0)>>1) {
			break
		}
	}
	status := "receiving"
	if totalChunks > 0 && cursor == totalChunks-1 {
		var actualBytes int64
		if err := tx.QueryRow(ctx, "SELECT COALESCE(SUM(chunk_bytes), 0) FROM result_chunks WHERE result_id = $1", params.ResultID).Scan(&actualBytes); err != nil {
			return result, err
		}
		if actualBytes != totalBytes {
			return result, fmt.Errorf("complete result byte count %d does not match %d", actualBytes, totalBytes)
		}
		rows, err := tx.Query(ctx, `SELECT data FROM result_chunks WHERE result_id = $1 ORDER BY chunk_index`, params.ResultID)
		if err != nil {
			return result, err
		}
		overall := sha256.New()
		for rows.Next() {
			var chunk []byte
			if err := rows.Scan(&chunk); err != nil {
				rows.Close()
				return result, err
			}
			_, _ = overall.Write(chunk)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return result, err
		}
		rows.Close()
		if _, err := tx.Exec(ctx, `UPDATE result_sessions SET overall_checksum = $2, checksum = $2 WHERE result_id = $1`, params.ResultID, overall.Sum(nil)); err != nil {
			return result, err
		}
		status = "complete"
		result.Complete = true
	}
	if _, err := tx.Exec(ctx, `
		UPDATE result_sessions SET last_contiguous_chunk = $2, status = $3, updated_at = $4
		WHERE result_id = $1`, params.ResultID, cursor, status, nonZeroTime(params.ReceivedAt)); err != nil {
		return result, err
	}
	if err := tx.Commit(ctx); err != nil {
		return result, err
	}
	if cursor >= 0 {
		result.HasContiguousChunk = true
		result.LastContiguousChunk = uint64(cursor)
	}
	return result, nil
}

func (p *PG) ListResultResumes(ctx context.Context, workerID string) ([]ResultResumeCursor, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT result_id, last_contiguous_chunk FROM result_sessions
		WHERE worker_id = $1 AND status = 'receiving' AND last_contiguous_chunk >= 0
		ORDER BY created_at`, workerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cursors []ResultResumeCursor
	for rows.Next() {
		var cursor ResultResumeCursor
		var index int64
		if err := rows.Scan(&cursor.ResultID, &index); err != nil {
			return nil, err
		}
		cursor.LastContiguousChunk = uint64(index)
		cursors = append(cursors, cursor)
	}
	return cursors, rows.Err()
}
