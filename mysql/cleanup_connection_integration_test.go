//go:build integration

package mysql_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"net"
	"sync"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/velmie/outbox"
	"github.com/velmie/outbox/mysql"
)

func TestCleanupMaintainerStopsWhileDatabaseIsSilentIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test disabled in short mode")
	}
	ctx := context.Background()
	container, db := startMySQLContainer(t, ctx)
	t.Cleanup(func() { _ = db.Close(); _ = container.Terminate(ctx) })
	setupSchema(t, ctx, db)
	password := rand.Text()
	_, err := db.ExecContext(ctx, "CREATE USER 'cleanup'@'%' IDENTIFIED BY '"+password+"'")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "GRANT SELECT, DELETE ON outbox.* TO 'cleanup'@'%'")
	require.NoError(t, err)
	host, err := container.Host(ctx)
	require.NoError(t, err)
	port, err := container.MappedPort(ctx, "3306/tcp")
	require.NoError(t, err)

	for statement, event := range map[string]string{
		"SET TRANSACTION": "cleanup.canceled",
		"DELETE FROM":     "cleanup.canceled",
		"RELEASE_LOCK":    "cleanup.failed",
	} {
		t.Run(statement, func(t *testing.T) {
			silent := make(chan struct{})
			cfg := mysqldriver.NewConfig()
			cfg.User, cfg.Passwd, cfg.DBName = "cleanup", password, "outbox"
			cfg.Net, cfg.Addr = "tcp", net.JoinHostPort(host, port.Port())
			cfg.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
				conn, err := (&net.Dialer{}).DialContext(ctx, network, address)

				return &silencedConn{Conn: conn, statement: []byte(statement), silent: silent}, err
			}
			connector, err := mysqldriver.NewConnector(cfg)
			require.NoError(t, err)
			silencedDB := sql.OpenDB(connector)
			defer silencedDB.Close()

			logger := &maintenanceLogger{}
			maintainer, err := mysql.NewCleanupMaintainer(silencedDB, mysql.CleanupMaintainerConfig{Retention: time.Hour, Logger: logger})
			require.NoError(t, err)
			ensureCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			ensureDone := make(chan error, 1)
			go func() {
				_, ensureErr := maintainer.Ensure(ensureCtx)
				ensureDone <- ensureErr
			}()
			select {
			case <-silent:
			case <-time.After(10 * time.Second):
				t.Fatal("statement was not sent")
			}
			cancel()
			require.Error(t, waitForEnsure(t, ensureDone))
			require.Equal(t, []string{event}, maintenanceEvents(logger))
			require.Zero(t, silencedDB.Stats().OpenConnections)
		})
	}
}

// silencedConn stops sending data at the first packet that contains statement, so the client gets no answer.
type silencedConn struct {
	net.Conn
	statement []byte
	silent    chan struct{}
	once      sync.Once
	stopped   bool
}

func (c *silencedConn) Write(data []byte) (int, error) {
	if c.stopped || bytes.Contains(data, c.statement) {
		c.stopped = true
		c.once.Do(func() { close(c.silent) })

		return len(data), nil
	}

	return c.Conn.Write(data)
}

func TestStoreCleanupKeepsPooledConnectionStateIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test disabled in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	container, db := startMySQLContainer(t, ctx)
	t.Cleanup(func() { _ = db.Close(); _ = container.Terminate(context.Background()) })
	setupSchema(t, ctx, db)
	store, err := mysql.NewStore(db)
	require.NoError(t, err)
	insertEntries(t, ctx, db, store, []outbox.Entry{validIntegrationEntry("processed"), validIntegrationEntry("dead")})
	ids, err := fetchAllRecords(ctx, db)
	require.NoError(t, err)
	old := time.Now().UTC().Add(-2 * time.Hour)
	setStatus(t, ctx, db, ids[0], outbox.StatusProcessed, &old, &old)
	setStatus(t, ctx, db, ids[1], outbox.StatusDead, nil, &old)

	db.SetMaxOpenConns(1)
	for _, tc := range []struct {
		table string
		want  mysql.CleanupResult
		fails bool
	}{
		{table: "outbox", want: mysql.CleanupResult{Processed: 1, Dead: 1}},
		{table: "outbox"},
		{table: "missing", fails: true},
	} {
		store, err := mysql.NewStore(db, mysql.WithTable(tc.table))
		require.NoError(t, err)
		result, err := store.Cleanup(ctx, mysql.CleanupOptions{Before: time.Now().UTC().Add(-time.Hour), Limit: 10, IncludeDead: true})
		require.Equal(t, tc.fails, err != nil, "%v", err)
		require.Equal(t, tc.want, result)

		var isolation string
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		require.Zero(t, countPendingInTx(t, ctx, tx))
		require.NoError(t, tx.QueryRowContext(ctx, `SELECT current.ISOLATION_LEVEL
FROM performance_schema.events_transactions_current AS current
JOIN performance_schema.threads USING (THREAD_ID)
WHERE PROCESSLIST_ID = CONNECTION_ID()`).Scan(&isolation))
		require.NoError(t, tx.Rollback())
		require.Equal(t, "REPEATABLE READ", isolation)
	}
}

func countPendingInTx(t *testing.T, ctx context.Context, tx *sql.Tx) int {
	t.Helper()
	var count int
	require.NoError(t, tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox WHERE status = ?", outbox.StatusPending).Scan(&count))

	return count
}

func TestCleanupCountsOnlyCommittedRowsIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test disabled in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	container, db := startMySQLContainer(t, ctx)
	t.Cleanup(func() { _ = db.Close(); _ = container.Terminate(context.Background()) })
	setupSchema(t, ctx, db)
	store, err := mysql.NewStore(db)
	require.NoError(t, err)
	old := time.Now().UTC().Add(-2 * time.Hour)
	addExpired := func(t *testing.T) outbox.ID {
		_, err := db.ExecContext(ctx, "DELETE FROM outbox")
		require.NoError(t, err)
		insertEntries(t, ctx, db, store, []outbox.Entry{
			validIntegrationEntry("expired"), validIntegrationEntry("expired"), validIntegrationEntry("expired"),
		})
		ids, err := fetchAllRecords(ctx, db)
		require.NoError(t, err)
		for _, id := range ids {
			setStatus(t, ctx, db, id, outbox.StatusProcessed, &old, &old)
		}

		return ids[2]
	}

	t.Run("autocommit is off", func(t *testing.T) {
		addExpired(t)
		db.SetMaxOpenConns(1)
		defer db.SetMaxOpenConns(0)
		_, err := db.ExecContext(ctx, "SET SESSION autocommit = 0")
		require.NoError(t, err)
		maintainer, err := mysql.NewCleanupMaintainer(db, mysql.CleanupMaintainerConfig{
			Retention: time.Hour, Limit: 2, DrainTimeout: time.Minute,
		})
		require.NoError(t, err)
		result, err := maintainer.Ensure(ctx)
		require.NoError(t, err)
		require.Equal(t, mysql.CleanupResult{Processed: 3}, result)
		_, err = db.ExecContext(ctx, "ROLLBACK")
		require.NoError(t, err)
		_, err = db.ExecContext(ctx, "SET SESSION autocommit = 1")
		require.NoError(t, err)
		require.Zero(t, countByStatus(t, ctx, db, outbox.StatusProcessed))
	})

	t.Run("canceled during DELETE", func(t *testing.T) {
		locked := addExpired(t)
		blocker, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer func() { _ = blocker.Rollback() }()
		var id outbox.ID
		require.NoError(t, blocker.QueryRowContext(ctx, "SELECT id FROM outbox WHERE id = ? FOR UPDATE", locked).Scan(&id))

		logger := &maintenanceLogger{}
		maintainer, err := mysql.NewCleanupMaintainer(db, mysql.CleanupMaintainerConfig{Retention: time.Hour, Logger: logger})
		require.NoError(t, err)
		ensureCtx, stop := context.WithCancel(ctx)
		defer stop()
		var result mysql.CleanupResult
		done := make(chan error, 1)
		go func() {
			var ensureErr error
			result, ensureErr = maintainer.Ensure(ensureCtx)
			done <- ensureErr
		}()
		count := func(query string) (n int) {
			require.NoError(t, db.QueryRowContext(ctx, query).Scan(&n))

			return n
		}
		require.Eventually(t, func() bool {
			return count("SELECT COUNT(*) FROM performance_schema.data_lock_waits") > 0
		}, 10*time.Second, 10*time.Millisecond)
		stop()
		require.ErrorIs(t, waitForEnsure(t, done), context.Canceled)
		require.Equal(t, mysql.CleanupResult{}, result)
		require.Equal(t, []string{"cleanup.canceled"}, maintenanceEvents(logger))

		// The server finishes the statement after its client has left, then rolls it back.
		require.NoError(t, blocker.Rollback())
		require.Eventually(t, func() bool {
			return count("SELECT COUNT(*) FROM information_schema.innodb_trx") == 0
		}, 10*time.Second, 200*time.Millisecond)
		require.Equal(t, 3, countByStatus(t, ctx, db, outbox.StatusProcessed))
	})
}
