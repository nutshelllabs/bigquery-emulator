package connection

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	_ "github.com/goccy/go-zetasqlite"
)

func newTestManager(t *testing.T) *Manager {
	t.Helper()
	db, err := sql.Open("zetasqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	manager, err := NewManager(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { manager.Close() })
	return manager
}

// poolIsUsable walks every slot in the pool and checks each one can still work.
func poolIsUsable(t *testing.T, m *Manager) {
	t.Helper()
	for i := 0; i < m.poolSize*2; i++ {
		err := m.WithManagedConnection(context.Background(), func(ctx context.Context, conn *ManagedConnection) error {
			tx, err := conn.Begin(ctx)
			if err != nil {
				return err
			}
			if _, err := tx.Tx().ExecContext(ctx, "SELECT 1"); err != nil {
				tx.RollbackIfNotCommitted()
				return err
			}
			return tx.Commit()
		})
		if err != nil {
			t.Fatalf("pool slot unusable on iteration %d: %v", i, err)
		}
	}
}

// A request cancelled while holding an open transaction gets its connection
// closed by database/sql. The pool must not hand that connection out again.
func TestCancelledTransactionDoesNotPoisonPool(t *testing.T) {
	m := newTestManager(t)
	poolIsUsable(t, m)

	var broken *ManagedConnection
	ctx, cancel := context.WithCancel(context.Background())
	err := m.WithManagedConnection(context.Background(), func(_ context.Context, conn *ManagedConnection) error {
		broken = conn
		if _, err := conn.Begin(ctx); err != nil {
			return err
		}
		// Cancel with the transaction still open, as a timed out client does,
		// and let database/sql tear it down rather than rolling back ourselves.
		cancel()
		if !waitUntilClosed(conn) {
			t.Fatal("database/sql did not close the connection after cancellation")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected error from cancelled request: %v", err)
	}

	// Every slot must still work, and the pool must still be full.
	poolIsUsable(t, m)
	if got := len(m.connChan); got != m.poolSize {
		t.Errorf("pool holds %d connections, want %d", got, m.poolSize)
	}
	for i, conn := range m.connPool {
		if conn == broken {
			t.Errorf("broken connection is still in pool slot %d", i)
		}
	}
}

func waitUntilClosed(conn *ManagedConnection) bool {
	for i := 0; i < 200; i++ {
		if err := conn.zetasqliteConnection.PingContext(context.Background()); err != nil {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// A replacement is only useful if it carries the prepared statements the
// connection it replaced had.
func TestReplacementConnectionKeepsPreparedStatements(t *testing.T) {
	m := newTestManager(t)
	const query = "SELECT 1"
	if err := m.PrepareQueries([]string{query}); err != nil {
		t.Fatal(err)
	}

	original := m.connPool[0]
	if _, err := original.GetStmt(query); err != nil {
		t.Fatalf("expected the original connection to hold the statement: %v", err)
	}

	replacement, err := m.replaceConnection(original)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := replacement.GetStmt(query); err != nil {
		t.Errorf("replacement is missing the prepared statement: %v", err)
	}
	if m.connPool[0] != replacement {
		t.Error("replacement did not take over the pool slot")
	}
	if replacement.index != original.index {
		t.Errorf("replacement index %d, want %d", replacement.index, original.index)
	}
}

// database/sql rolls a transaction back when its context is cancelled, so
// finding it already finished is success for rollback and a clear error for
// commit.
func TestTxFinalizationAfterCancellation(t *testing.T) {
	m := newTestManager(t)

	for _, test := range []struct {
		name     string
		finalize func(*Tx) error
		wantErr  bool
	}{
		{name: "rollback tolerates an already finished transaction", finalize: (*Tx).RollbackIfNotCommitted},
		{name: "commit reports an already finished transaction", finalize: (*Tx).Commit, wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			err := m.WithManagedConnection(context.Background(), func(_ context.Context, conn *ManagedConnection) error {
				tx, err := conn.Begin(ctx)
				if err != nil {
					return err
				}
				cancel()
				<-ctx.Done()
				// Let database/sql finish its rollback before finalizing.
				for i := 0; i < 100; i++ {
					if err := tx.tx.Rollback(); errors.Is(err, sql.ErrTxDone) {
						break
					}
				}
				return test.finalize(tx)
			})
			if test.wantErr {
				if err == nil {
					t.Fatal("expected an error but got nil")
				}
				if !errors.Is(err, sql.ErrTxDone) {
					t.Fatalf("expected sql.ErrTxDone, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
