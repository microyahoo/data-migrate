package main

import (
	"bufio"
	"context"
	"database/sql"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCheckIdleAgentReadsLiveWAL(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "agent.db")
	if err := checkIdleAgent(ctx, path); err == nil {
		t.Fatal("missing state was accepted")
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tc := range []struct {
		query  string
		active bool
	}{
		{`PRAGMA journal_mode=WAL;
		 CREATE TABLE task_attempts (state TEXT, command_id TEXT);
		 CREATE TABLE copy_steps (finished INTEGER); CREATE TABLE event_outbox (id INTEGER); CREATE TABLE result_outbox (id INTEGER); CREATE TABLE attempt_outcomes (id INTEGER);
        CREATE TABLE command_receipts (status TEXT, command_id TEXT);`, false},
		{`INSERT INTO task_attempts VALUES ('starting', 'start-copy')`, true},
		{`UPDATE task_attempts SET state = 'succeeded'`, false},
		{`INSERT INTO command_receipts VALUES ('executing', 'build-manifest')`, true},
		{`UPDATE command_receipts SET status = 'completed'`, false},
	} {
		if _, err := db.Exec(tc.query); err != nil {
			t.Fatal(err)
		}
		err := checkIdleAgent(ctx, path)
		if tc.active && (err == nil || !strings.Contains(err.Error(), "an active attempt or command")) || !tc.active && err != nil {
			t.Fatalf("expected active=%t, got %v after %s", tc.active, err, tc.query)
		}
	}
}

func TestWaitForIdleAgent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "agent.db")
	db, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	defer db.Close()
	_, err = db.Exec(`PRAGMA journal_mode=WAL;
		CREATE TABLE task_attempts (state TEXT, command_id TEXT);
		CREATE TABLE copy_steps (finished INTEGER); CREATE TABLE event_outbox (id INTEGER); CREATE TABLE result_outbox (id INTEGER); CREATE TABLE attempt_outcomes (id INTEGER);
        CREATE TABLE command_receipts (status TEXT, command_id TEXT);
		INSERT INTO task_attempts VALUES ('running', 'start-copy');`)
	require.NoError(t, err)
	require.ErrorIs(t, waitForIdleAgent(t.Context(), io.Discard, path, 50*time.Millisecond), context.DeadlineExceeded)

	status, writer := io.Pipe()
	defer status.Close()
	defer writer.Close()
	finished := make(chan error, 1)
	go func() {
		defer writer.Close()
		finished <- waitForIdleAgent(t.Context(), writer, path, 10*time.Second)
	}()
	message, err := bufio.NewReader(status).ReadString('\n')
	require.NoError(t, err)
	require.Contains(t, message, "Waiting")
	_, err = db.Exec(`UPDATE task_attempts SET state='succeeded'`)
	require.NoError(t, err)
	require.NoError(t, <-finished)

	_, err = db.Exec(`INSERT INTO attempt_outcomes VALUES (1);`)
	require.NoError(t, err)
	require.ErrorIs(t, waitForIdleAgent(t.Context(), io.Discard, path, 50*time.Millisecond), context.DeadlineExceeded)
}

func TestIdleAgentCommandRejectsInvalidDrainTimeout(t *testing.T) {
	for _, duration := range []string{"30", "abc", "-1s", "999999999999h"} {
		t.Run(duration, func(t *testing.T) {
			cmd := idleAgentCommand()
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)
			cmd.SetArgs([]string{"missing.db", "--wait=" + duration})
			require.ErrorContains(t, cmd.Execute(), "invalid DATAFLUX_AGENT_DRAIN_TIMEOUT")
		})
	}
}
