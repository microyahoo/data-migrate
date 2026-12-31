package store

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// A data exception (SQLSTATE class 22) means the payload itself is invalid, so
// the same command fails identically on every retry. The store must surface it
// as ErrCommandPayloadRejected so the dispatcher can fail the work instead of
// requeueing it; transient failures keep their own error.
func TestCommandPersistErrorClassifiesDataExceptions(t *testing.T) {
	rejected := commandPersistError(fmt.Errorf("persist command c1: %w", &pgconn.PgError{Code: "22P05"}))
	if !errors.Is(rejected, ErrCommandPayloadRejected) {
		t.Fatalf("22P05 must classify as rejected: %v", rejected)
	}
	// The database's message is the text: the sentinel description must not be
	// repeated in the user-facing shard error.
	if strings.Contains(rejected.Error(), ErrCommandPayloadRejected.Error()) {
		t.Fatalf("sentinel text must not prefix the cause: %v", rejected)
	}
	if !strings.Contains(rejected.Error(), "22P05") || !strings.Contains(rejected.Error(), "persist command c1") {
		t.Fatalf("the original cause must stay visible: %v", rejected)
	}
	// The chain keeps the PostgreSQL error reachable for future callers.
	var pgErr *pgconn.PgError
	if !errors.As(rejected, &pgErr) || pgErr.Code != "22P05" {
		t.Fatalf("the pg error must stay in the chain: %v", rejected)
	}

	connectionFailure := commandPersistError(fmt.Errorf("persist command c1: %w", &pgconn.PgError{Code: "08006"}))
	if errors.Is(connectionFailure, ErrCommandPayloadRejected) {
		t.Fatal("a connection failure is transient and must stay retryable")
	}
	plain := commandPersistError(errors.New("dial tcp: connection refused"))
	if errors.Is(plain, ErrCommandPayloadRejected) {
		t.Fatal("a plain error must stay retryable")
	}
}
