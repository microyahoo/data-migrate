package agentstate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

const (
	defaultResultChunkSize = 256 * 1024

	// MaxResultReplayBatch is the largest number of result chunks one replay
	// round may forward. It is exported so the caller cannot drift from the
	// clamp below: a caller asking for more is truncated to this, and if the
	// two disagreed the truncation would silently shrink the batch back to the
	// default (the bug this cap replaced).
	//
	// 256 is a memory bound, not a throughput one. ListPendingResultChunks
	// materializes the whole batch before the caller sends anything, and each
	// chunk can hold defaultResultChunkSize, so the worst case chunk payload is
	// 256 x 256 KiB = 64 MiB (excluding the row's raw blob being scanned).
	//
	// The Agent never reaches this ceiling: it sizes each round to the free
	// capacity of its result channel, whose depth is 128, so its own worst case
	// is 32 MiB. The cap exists for a caller that reads without a channel to
	// fill — it bounds the query, it is not the batch a healthy session reads.
	MaxResultReplayBatch = 256

	// defaultResultReplayBatch is the fallback for a non-positive limit. No
	// caller passes one today (the Agent asks for the free capacity of its
	// result channel, which is positive by the time it reads);
	// this guards against an accidental zero limit returning nothing useful.
	defaultResultReplayBatch = 32
	defaultResultTTL         = 30 * time.Minute
)

var ErrResultOutboxFull = errors.New("Agent result outbox capacity exceeded")

type ResultChunk struct {
	ResultID    string
	CommandID   string
	ResultType  string
	ContentType string
	ChunkIndex  uint64
	Data        []byte
	Checksum    []byte
	EndOfFile   bool
	TotalChunks uint64
	TotalBytes  uint64
}

// ResultIDForCommand returns the stable result identifier persisted for a
// command. It is used when a duplicate command arrives after execution has
// started but before the command receipt reached its terminal state.
func (s *Store) ResultIDForCommand(ctx context.Context, commandID string) (string, error) {
	var resultID string
	err := s.db.QueryRowContext(ctx, "SELECT result_id FROM result_outbox WHERE command_id = ?", commandID).Scan(&resultID)
	return resultID, err
}

// PersistResult records a command result before it can be advertised to the
// Server. The result ID is generated independently from command ID, then
// looked up by command ID on replay so a command cannot create a second
// result stream.
func (s *Store) PersistResult(ctx context.Context, commandID, resultType, contentType string, data []byte, expiresAt time.Time) (string, error) {
	if commandID == "" || resultType == "" || contentType == "" {
		return "", fmt.Errorf("result command ID, type and content type are required")
	}
	if expiresAt.IsZero() {
		expiresAt = time.Now().UTC().Add(defaultResultTTL)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	id, err := persistResult(ctx, tx, uuid.NewString(), commandID, resultType, contentType, data, expiresAt)
	if err != nil {
		return "", err
	}
	return id, tx.Commit()
}

func persistResult(ctx context.Context, tx *sql.Tx, resultID, commandID, resultType, contentType string, data []byte, expiresAt time.Time) (string, error) {
	checksum := sha256.Sum256(data)
	var existingResultID, existingType string
	var existingChecksum []byte
	err := tx.QueryRowContext(ctx, "SELECT result_id, result_type, checksum FROM result_outbox WHERE command_id = ?", commandID).
		Scan(&existingResultID, &existingType, &existingChecksum)
	switch {
	case err == nil:
		if existingType != resultType || !bytes.Equal(existingChecksum, checksum[:]) {
			return "", fmt.Errorf("result for command %s conflicts with persisted content", commandID)
		}
		return existingResultID, nil
	case !errors.Is(err, sql.ErrNoRows):
		return "", err
	}
	if err := requireResultCapacity(ctx, tx, len(data)); err != nil {
		return "", err
	}
	now := time.Now().UTC()
	_, err = tx.ExecContext(ctx, `
		INSERT INTO result_outbox(result_id, command_id, result_type, content_type, data, checksum,
			chunk_size, acked_chunk, created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, -1, ?, ?)`,
		resultID, commandID, resultType, contentType, data, checksum[:], defaultResultChunkSize,
		formatTime(now), formatTime(expiresAt.UTC()))
	if err != nil {
		return "", fmt.Errorf("persist result: %w", err)
	}
	return resultID, nil
}

// CleanupExpiredResults releases result blobs whose TTL elapsed. A result
// that is still awaiting Server ACK is retained until its explicit expiry.
func (s *Store) CleanupExpiredResults(ctx context.Context, now time.Time) (int64, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	result, err := s.db.ExecContext(ctx, "DELETE FROM result_outbox WHERE expires_at <= ?", formatTime(now.UTC()))
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// ResultUsage returns the number of pending result rows and their total blob
// size for health reporting. Like StateSummary, it reads through the dedicated
// read connection so heartbeat Degraded checks never wait on the writer.
func (s *Store) ResultUsage(ctx context.Context) (count, bytes uint64, err error) {
	return resultUsage(ctx, s.readDB)
}

func resultUsage(ctx context.Context, q txQueryer) (count, bytes uint64, err error) {
	err = q.QueryRowContext(ctx, `
		SELECT COUNT(*), COALESCE(SUM(n),0)
		FROM (SELECT length(data) AS n FROM result_outbox UNION ALL SELECT length(report) FROM attempt_outcomes)
	`).Scan(&count, &bytes)
	return
}

func requireResultCapacity(ctx context.Context, tx *sql.Tx, size int) error {
	_, used, err := resultUsage(ctx, tx)
	if err != nil {
		return err
	}
	if used+uint64(size) > MaxResultOutboxBytes {
		return ErrResultOutboxFull
	}
	return nil
}

func (s *Store) ListPendingResultChunks(ctx context.Context, limit int) ([]ResultChunk, error) {
	// A caller asking for more than the cap must not silently fall back to the
	// small default: the replay round treats the result as "everything I could
	// forward this tick", so a silent reset parks the remainder for a full
	// ReplayInterval. Clamp to the maximum instead.
	if limit <= 0 {
		limit = defaultResultReplayBatch
	}
	if limit > MaxResultReplayBatch {
		limit = MaxResultReplayBatch
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT result_id, command_id, result_type, content_type, data, chunk_size, acked_chunk
		FROM result_outbox ORDER BY created_at, result_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	chunks := make([]ResultChunk, 0, limit)
	for rows.Next() && len(chunks) < limit {
		var resultID, commandID, resultType, contentType string
		var data []byte
		var chunkSize int
		var acked int64
		if err := rows.Scan(&resultID, &commandID, &resultType, &contentType, &data, &chunkSize, &acked); err != nil {
			return nil, err
		}
		total := (len(data) + chunkSize - 1) / chunkSize
		if total == 0 {
			total = 1
		}
		for index := acked + 1; index < int64(total) && len(chunks) < limit; index++ {
			start := int(index) * chunkSize
			end := min(start+chunkSize, len(data))
			part := append([]byte(nil), data[start:end]...)
			hash := sha256.Sum256(part)
			chunks = append(chunks, ResultChunk{
				ResultID: resultID, CommandID: commandID, ResultType: resultType,
				ContentType: contentType, ChunkIndex: uint64(index), Data: part,
				Checksum: hash[:], EndOfFile: index == int64(total-1),
				TotalChunks: uint64(total), TotalBytes: uint64(len(data)),
			})
		}
	}
	return chunks, rows.Err()
}

func (s *Store) AckResult(ctx context.Context, resultID string, lastContiguousChunk uint64) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE result_outbox SET acked_chunk = MAX(acked_chunk,
			MIN(?, MAX(0, ((length(data) + chunk_size - 1) / chunk_size) - 1)))
		WHERE result_id = ?`, lastContiguousChunk, resultID)
	if err != nil {
		return err
	}
	if rows, _ := result.RowsAffected(); rows == 0 {
		return nil
	}
	_, err = s.db.ExecContext(ctx, `
		DELETE FROM result_outbox
		WHERE result_id = ? AND acked_chunk >=
			MAX(0, ((length(data) + chunk_size - 1) / chunk_size) - 1)`, resultID)
	return err
}

// DropResult discards a result the Server reported as lost. It is idempotent:
// the row may already be gone after a TTL sweep or a concurrent ACK, so zero
// rows deleted is not an error.
func (s *Store) DropResult(ctx context.Context, resultID string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM result_outbox WHERE result_id = ?", resultID)
	return err
}

type RemoteConfigState struct {
	DesiredVersion   string
	DesiredHash      []byte
	DesiredPayload   []byte
	EffectiveVersion string
	EffectiveHash    []byte
	EffectivePayload []byte
}

func (s *Store) RemoteConfigState(ctx context.Context) (RemoteConfigState, error) {
	return remoteConfigStateRow(ctx, s.readDB)
}

func remoteConfigStateRow(ctx context.Context, q rowQuerier) (RemoteConfigState, error) {
	var state RemoteConfigState
	err := q.QueryRowContext(ctx, `
		SELECT desired_version, desired_hash, desired_payload,
		       effective_version, effective_hash, effective_payload
		FROM remote_config_state WHERE singleton = 1`).Scan(
		&state.DesiredVersion, &state.DesiredHash, &state.DesiredPayload,
		&state.EffectiveVersion, &state.EffectiveHash, &state.EffectivePayload)
	return state, err
}

// StageRemoteConfig persists the desired snapshot before any rclone side
// effects. A version may be replayed only with exactly the same hash.
func (s *Store) StageRemoteConfig(ctx context.Context, version string, hash, payload []byte) (bool, error) {
	if version == "" || len(hash) == 0 || len(payload) == 0 {
		return false, fmt.Errorf("remote config version, hash and payload are required")
	}
	state, err := s.RemoteConfigState(ctx)
	if err != nil {
		return false, err
	}
	if state.EffectiveVersion == version {
		if !bytes.Equal(state.EffectiveHash, hash) {
			return false, ErrRemoteConfigConflict
		}
		if state.DesiredVersion != "" {
			if _, err := s.db.ExecContext(ctx, `
				UPDATE remote_config_state SET desired_version = '', desired_hash = NULL,
					desired_payload = NULL, updated_at = ? WHERE singleton = 1`, formatTime(time.Now().UTC())); err != nil {
				return false, err
			}
		}
		return true, nil
	}
	if state.DesiredVersion == version && len(state.DesiredHash) > 0 && !bytes.Equal(state.DesiredHash, hash) {
		return false, ErrRemoteConfigConflict
	}
	_, err = s.db.ExecContext(ctx, `
		UPDATE remote_config_state SET desired_version = ?, desired_hash = ?,
			desired_payload = ?, updated_at = ? WHERE singleton = 1`,
		version, hash, payload, formatTime(time.Now().UTC()))
	return false, err
}

func (s *Store) CompleteRemoteConfig(ctx context.Context, version string, hash, payload []byte) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE remote_config_state SET effective_version = ?, effective_hash = ?,
			effective_payload = ?, desired_version = '', desired_hash = NULL,
			desired_payload = NULL, updated_at = ?
		WHERE singleton = 1 AND desired_version = ? AND desired_hash = ?`,
		version, hash, payload, formatTime(time.Now().UTC()), version, hash)
	if err != nil {
		return err
	}
	if rows, _ := result.RowsAffected(); rows != 1 {
		return fmt.Errorf("remote config desired state changed while applying")
	}
	return nil
}
