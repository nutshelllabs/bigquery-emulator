package connection

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/goccy/go-zetasqlite"
)

const (
	// DefaultPoolSize is the default number of pre-initialized connections in the pool.
	// This balances between connection reuse and resource usage.
	DefaultPoolSize = 5

	// connectionHealthCheckTimeout bounds the liveness check on pool return.
	connectionHealthCheckTimeout = 5 * time.Second
)

type Manager struct {
	db        *sql.DB
	queries   []string
	connPool  []*ManagedConnection
	connChan  chan *ManagedConnection
	poolSize  int
	mu        sync.Mutex
	closeOnce sync.Once
	closed    bool

	// Map transactions to their connection cache for prepared statement retrieval
	txConnMap map[*sql.Tx]*ManagedConnection
	txMu      sync.RWMutex
}

func NewManager(ctx context.Context, db *sql.DB) (*Manager, error) {
	poolSize := DefaultPoolSize
	db.SetConnMaxLifetime(-1) // Keep connections alive
	db.SetConnMaxIdleTime(-1)

	connChan := make(chan *ManagedConnection, poolSize)
	connPool := make([]*ManagedConnection, poolSize)

	manager := &Manager{
		db:        db,
		connPool:  connPool,
		connChan:  connChan,
		poolSize:  poolSize,
		txConnMap: make(map[*sql.Tx]*ManagedConnection),
	}

	// Warm pool with managed connections
	for i := 0; i < poolSize; i++ {
		conn, err := db.Conn(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to create connection %d: %w", i, err)
		}

		managedConnection := &ManagedConnection{
			zetasqliteConnection: conn,
			stmts:                make(map[string]*sql.Stmt),
			queries:              []string{},
			manager:              manager,
			index:                i,
		}

		connPool[i] = managedConnection
		connChan <- managedConnection
	}

	return manager, nil
}

// Close gracefully shuts down the repository
func (m *Manager) Close() (err error) {
	m.closeOnce.Do(func() {
		m.mu.Lock()
		defer m.mu.Unlock()

		m.closed = true
		close(m.connChan)

		for _, conn := range m.connPool {
			if closeErr := conn.Close(); closeErr != nil && err == nil {
				err = closeErr
			}
		}
	})
	return
}

type Tx struct {
	tx        *sql.Tx
	conn      *ManagedConnection
	manager   *Manager
	committed bool
	finalized bool
}

func (t *Tx) Tx() *sql.Tx {
	return t.tx
}

// unregister removes this transaction from the manager's tracking map.
// It is idempotent and safe to call multiple times.
func (t *Tx) unregister() {
	if t.finalized || t.manager == nil {
		return
	}
	t.manager.txMu.Lock()
	delete(t.manager.txConnMap, t.tx)
	t.manager.txMu.Unlock()
	t.finalized = true
}

func (t *Tx) Conn() *ManagedConnection { return t.conn }

func (t *Tx) RollbackIfNotCommitted() error {
	defer t.unregister()
	if t.committed {
		return nil
	}
	// A cancelled request has database/sql roll back for us, so already
	// finished means rolled back.
	if err := t.tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		return err
	}
	return nil
}

func (t *Tx) Commit() error {
	defer t.unregister()
	if err := t.tx.Commit(); err != nil {
		if errors.Is(err, sql.ErrTxDone) {
			return fmt.Errorf("transaction was already finished before commit, its writes were discarded: %w", err)
		}
		return err
	}
	t.committed = true
	return nil
}

func (t *Tx) SetProjectAndDataset(projectID, datasetID string) {
	t.conn.ProjectID = projectID
	t.conn.DatasetID = datasetID
}

func (t *Tx) MetadataRepoMode() error {
	if err := t.conn.zetasqliteConnection.Raw(func(c interface{}) error {
		zetasqliteConn, ok := c.(*zetasqlite.ZetaSQLiteConn)
		if !ok {
			return fmt.Errorf("failed to get ZetaSQLiteConn from %T", c)
		}
		_ = zetasqliteConn.SetNamePath([]string{})
		return nil
	}); err != nil {
		return fmt.Errorf("failed to setup connection: %w", err)
	}
	return nil
}

func (t *Tx) ContentRepoMode() error {
	if err := t.conn.zetasqliteConnection.Raw(func(c interface{}) error {
		zetasqliteConn, ok := c.(*zetasqlite.ZetaSQLiteConn)
		if !ok {
			return fmt.Errorf("failed to get ZetaSQLiteConn from %T", c)
		}
		if t.conn.DatasetID == "" {
			_ = zetasqliteConn.SetNamePath([]string{t.conn.ProjectID})
		} else {
			_ = zetasqliteConn.SetNamePath([]string{t.conn.ProjectID, t.conn.DatasetID})
		}
		const maxNamePath = 3 // projectID and datasetID and tableID
		zetasqliteConn.SetMaxNamePath(maxNamePath)
		return nil
	}); err != nil {
		return fmt.Errorf("failed to setup connection: %w", err)
	}
	return nil
}

type ManagedConnection struct {
	zetasqliteConnection *sql.Conn
	stmts                map[string]*sql.Stmt
	queries              []string
	mu                   sync.RWMutex
	manager              *Manager // immutable after construction, safe for concurrent reads
	// index is this connection's slot in the manager's pool.
	index     int
	ProjectID string
	DatasetID string
}

func (c *ManagedConnection) GetStmt(name string) (*sql.Stmt, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	stmt, ok := c.stmts[name]
	if !ok {
		return nil, fmt.Errorf("statement not found: %s", name)
	}
	return stmt, nil
}

func (c *ManagedConnection) Close() (err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, stmt := range c.stmts {
		if closeErr := stmt.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}
	if closeErr := c.zetasqliteConnection.Close(); closeErr != nil && err == nil {
		err = closeErr
	}
	return
}

func (c *ManagedConnection) ConfigureScope(projectID, datasetID string) *ManagedConnection {
	c.ProjectID = projectID
	c.DatasetID = datasetID
	return c
}

// Raw executes the given function with the underlying ZetaSQLite connection.
func (c *ManagedConnection) Raw(fn func(interface{}) error) error {
	return c.zetasqliteConnection.Raw(fn)
}

func (c *ManagedConnection) Begin(ctx context.Context) (*Tx, error) {
	tx, err := c.zetasqliteConnection.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}

	wrappedTx := &Tx{tx: tx, conn: c, manager: c.manager}

	// Register transaction with manager if available
	if c.manager != nil {
		c.manager.txMu.Lock()
		c.manager.txConnMap[tx] = c
		c.manager.txMu.Unlock()
	}

	return wrappedTx, nil
}

// GetStatement retrieves a prepared statement for use within a transaction
func (m *Manager) GetStatement(ctx context.Context, tx *sql.Tx, name string) (*sql.Stmt, error) {
	if tx == nil {
		return nil, fmt.Errorf("transaction is nil")
	}

	m.txMu.RLock()
	conn, ok := m.txConnMap[tx]
	m.txMu.RUnlock()

	if ok {
		// Transaction is tracked in txConnMap, use pre-prepared statement
		return conn.GetStmt(name)
	}

	// Transaction was created externally, prepare statement on the fly (this ideally never happens)
	ctx = zetasqlite.WithQueryFormattingDisabled(ctx)
	return tx.PrepareContext(ctx, name)
}

func (m *Manager) PrepareQueries(queries []string) error {
	m.mu.Lock()
	m.queries = append([]string{}, queries...)
	m.mu.Unlock()

	for _, conn := range m.connPool {
		// Prepare specified SQLite queries for this connection
		ctx := zetasqlite.WithQueryFormattingDisabled(context.Background())
		for _, query := range queries {
			stmt, err := conn.zetasqliteConnection.PrepareContext(ctx, query)
			if err != nil {
				return fmt.Errorf("failed to prepare statement %s: %w", query, err)
			}
			conn.stmts[query] = stmt
		}
	}
	return nil
}

// release returns conn to the pool, replacing it first if it is broken. A
// cancelled transaction leaves its connection closed, and handing that handle
// back out poisons the slot for the life of the process.
func (m *Manager) release(conn *ManagedConnection) {
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return
	}
	m.connChan <- m.usableConnection(conn)
}

// usableConnection returns conn, or a replacement for its slot if it is dead.
func (m *Manager) usableConnection(conn *ManagedConnection) *ManagedConnection {
	ctx, cancel := context.WithTimeout(context.Background(), connectionHealthCheckTimeout)
	defer cancel()
	if err := conn.zetasqliteConnection.PingContext(ctx); err == nil {
		return conn
	}

	replacement, err := m.replaceConnection(conn)
	if err != nil {
		// Hand the broken one back: dropping it would shrink the pool.
		log.Printf("failed to replace broken database connection: %v", err)
		return conn
	}
	return replacement
}

func (m *Manager) replaceConnection(broken *ManagedConnection) (*ManagedConnection, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, fmt.Errorf("connection manager is closed")
	}

	// Mostly just releases the statements cached on it.
	_ = broken.Close()

	ctx := context.Background()
	conn, err := m.db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to open replacement connection: %w", err)
	}
	replacement := &ManagedConnection{
		zetasqliteConnection: conn,
		stmts:                make(map[string]*sql.Stmt),
		queries:              []string{},
		manager:              m,
		index:                broken.index,
	}

	// A replacement needs the same prepared statements to be usable.
	prepareCtx := zetasqlite.WithQueryFormattingDisabled(ctx)
	for _, query := range m.queries {
		stmt, err := conn.PrepareContext(prepareCtx, query)
		if err != nil {
			_ = replacement.Close()
			return nil, fmt.Errorf("failed to prepare statement %s on replacement connection: %w", query, err)
		}
		replacement.stmts[query] = stmt
	}

	if broken.index >= 0 && broken.index < len(m.connPool) {
		m.connPool[broken.index] = replacement
	}
	return replacement, nil
}

func (m *Manager) WithManagedConnection(ctx context.Context, fn func(ctx context.Context, conn *ManagedConnection) error) error {
	select {
	case conn := <-m.connChan:
		defer m.release(conn)

		return fn(ctx, conn)

	case <-ctx.Done():
		return fmt.Errorf("context cancelled: %w", ctx.Err())
	}
}

func (m *Manager) ExecuteWithTransaction(ctx context.Context, fn func(ctx context.Context, tx *Tx) error) error {
	return m.WithManagedConnection(ctx, func(ctx context.Context, conn *ManagedConnection) error {
		tx, err := conn.Begin(ctx)
		if err != nil {
			return fmt.Errorf("failed to begin transaction: %w", err)
		}
		// Transaction is automatically registered in Begin() and will be unregistered in Commit()/RollbackIfNotCommitted()

		// Execute the user's function with the transaction
		err = fn(ctx, tx)
		if err != nil {
			if rbErr := tx.RollbackIfNotCommitted(); rbErr != nil {
				return fmt.Errorf("transaction failed: %w (rollback also failed: %v)", err, rbErr)
			}
			return err
		}

		if err = tx.Commit(); err != nil {
			return fmt.Errorf("failed to commit transaction: %w", err)
		}

		return nil
	})
}

func WithManagedConnection[T any](m *Manager, ctx context.Context,
	fn func(context.Context, *ManagedConnection) (T, error)) (T, error) {

	var zero T

	if m.closed {
		return zero, fmt.Errorf("repository is closed")
	}

	select {
	case conn := <-m.connChan:
		defer m.release(conn)

		return fn(ctx, conn)

	case <-ctx.Done():
		return zero, fmt.Errorf("context cancelled: %w", ctx.Err())
	}
}

// ExecuteWithTransaction is a convenience wrapper for executing a function with a transaction
// This is useful for migrating code that used getConnection + BeginTx pattern
func ExecuteWithTransaction[T any](m *Manager, ctx context.Context, fn func(context.Context, *sql.Tx) (T, error)) (T, error) {
	return WithManagedConnection[T](m, ctx, func(ctx context.Context, conn *ManagedConnection) (T, error) {
		var zero T
		tx, err := conn.Begin(ctx)
		if err != nil {
			return zero, fmt.Errorf("failed to begin transaction: %w", err)
		}

		// Execute the user's function with the transaction
		result, err := fn(ctx, tx.Tx())
		if err != nil {
			if rbErr := tx.RollbackIfNotCommitted(); rbErr != nil {
				return zero, fmt.Errorf("transaction failed: %w (rollback also failed: %v)", err, rbErr)
			}
			return zero, err
		}

		if err = tx.Commit(); err != nil {
			return zero, fmt.Errorf("failed to commit transaction: %w", err)
		}

		return result, nil
	})
}
