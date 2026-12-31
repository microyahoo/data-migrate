package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// The classification has to hold against a real PostgreSQL error, not only
// against the store unit test's synthetic one: a JSON document whose string
// holds a NUL byte is valid JSON, but JSONB cannot represent U+0000 and
// rejects the cast with SQLSTATE 22P05. That is exactly what a manifest line
// carrying a NUL byte produces.
func TestPostgresCommandPayloadRejectedByDatabase(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	const workerID, leaseKey = "worker-payload-rejected", "payload-rejected-lease"
	if _, err := pg.pool.Exec(ctx, `
		INSERT INTO workers (id, rc_addr, last_seen, connection_state)
		VALUES ($1, '', NOW(), 'connected')`, workerID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM agent_commands WHERE worker_id=$1`, workerID)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM scheduler_leases WHERE lease_key=$1`, leaseKey)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM workers WHERE id=$1`, workerID)
	})
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{
		LeaseKey: leaseKey, Owner: "server-payload-rejected", TTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	// json.Marshal escapes the NUL as an escape sequence in the payload bytes,
	// so json.Valid passes and PostgreSQL's JSONB parser is the one that
	// rejects it.
	payload, err := json.Marshal(map[string][]string{"paths": {"a\x00b"}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = pg.CreateAgentCommand(ctx, CreateAgentCommandParams{
		LeaseKey: lease.LeaseKey, LeaseOwner: lease.Owner, SchedulerEpoch: lease.Epoch,
		WorkerID: workerID, CommandID: "command-payload-rejected", CommandScope: "worker",
		CommandType: "start_copy", Payload: payload, PayloadHash: []byte("payload-rejected-hash"),
		CreatedAt: time.Now().UTC(),
	})
	if !errors.Is(err, ErrCommandPayloadRejected) {
		t.Fatalf("a JSONB data exception must classify as rejected: %v", err)
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "22P05" {
		t.Fatalf("the pg error must stay in the chain: %v", err)
	}
}
