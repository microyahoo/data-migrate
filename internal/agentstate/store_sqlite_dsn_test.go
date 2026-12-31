package agentstate

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

func TestOpenRejectsInMemoryDatabase(t *testing.T) {
	st, err := Open(":memory:")
	if err == nil {
		_ = st.Close()
		t.Fatal("Open accepted :memory:, whose read connection is a second empty database")
	}
}

func TestReadConnectionPragmasApplyToNewConnections(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "agent.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	st.readDB.SetMaxOpenConns(2)
	// Do not let Close return the physical connection to the idle pool:
	// the point is to prove a freshly opened connection also carries the DSN
	// pragmas, not that the first connection is reused.
	st.readDB.SetMaxIdleConns(0)
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		conn, err := st.readDB.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var busyTimeout, queryOnly int
		if err := conn.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busyTimeout); err != nil {
			_ = conn.Close()
			t.Fatal(err)
		}
		if err := conn.QueryRowContext(ctx, "PRAGMA query_only").Scan(&queryOnly); err != nil {
			_ = conn.Close()
			t.Fatal(err)
		}
		_ = conn.Close()
		if busyTimeout != 5000 || queryOnly != 1 {
			t.Fatalf("connection %d pragmas = busy_timeout %d, query_only %d; want 5000/1", i, busyTimeout, queryOnly)
		}
	}
}

func TestOpenRejectsRelativePath(t *testing.T) {
	_, err := Open("run/agent.db")
	if err == nil || !strings.Contains(err.Error(), "absolute") {
		t.Fatalf("Open(relative path) error = %v, want an absolute-path error", err)
	}
}
