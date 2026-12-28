//go:build integration

package mysql_test

import (
	"context"
	"database/sql"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/velmie/outbox"
	"github.com/velmie/outbox/mysql"
)

func TestCleanupMaintainerSingleConnectionIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test disabled in short mode")
	}

	ctx := context.Background()
	container, db := startMySQLContainer(t, ctx)
	t.Cleanup(func() {
		_ = db.Close()
		_ = container.Terminate(ctx)
	})

	setupSchema(t, ctx, db)
	maintainer, err := mysql.NewCleanupMaintainer(db, mysql.CleanupMaintainerConfig{
		Table:     "outbox",
		Retention: time.Hour,
		Clock:     fixedClock{now: time.Now().UTC()},
		Logger:    outbox.NopLogger{},
	})
	require.NoError(t, err)

	db.SetMaxIdleConns(0)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	ensureCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	result, err := maintainer.Ensure(ensureCtx)
	require.NoError(t, err)
	require.Equal(t, mysql.CleanupResult{}, result)
}

func TestMaintainersReleaseNamedLockAfterCancellationIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test disabled in short mode")
	}

	ctx := context.Background()
	container, db := startMySQLContainer(t, ctx)
	t.Cleanup(func() {
		_ = db.Close()
		_ = container.Terminate(ctx)
	})

	t.Run("cleanup", func(t *testing.T) {
		const lockName = "outbox:test:cleanup-cancel"

		setupSchema(t, ctx, db)
		clock := newNamedLockBarrierClock(time.Now().UTC())
		maintainer, err := mysql.NewCleanupMaintainer(db, mysql.CleanupMaintainerConfig{
			Table:     "outbox",
			Retention: time.Hour,
			LockName:  lockName,
			Clock:     clock,
			Logger:    outbox.NopLogger{},
		})
		require.NoError(t, err)

		observer := prepareNamedLockObserver(t, ctx, db)
		defer observer.Close()
		ensureCtx, cancel := context.WithCancel(ctx)
		defer func() {
			cancel()
			clock.resume()
		}()
		ensureDone := make(chan error, 1)
		go func() {
			_, ensureErr := maintainer.Ensure(ensureCtx)
			ensureDone <- ensureErr
		}()

		clock.waitUntilReached(t)
		requireNamedLockOwnedByAnotherSession(t, ctx, observer, lockName)
		cancel()
		clock.resume()
		require.ErrorIs(t, waitForEnsure(t, ensureDone), context.Canceled)
		requireCanAcquireNamedLock(t, ctx, observer, lockName)
	})

	t.Run("partitions", func(t *testing.T) {
		const lockName = "outbox:test:partitions-cancel"

		base := time.Now().UTC().Truncate(24 * time.Hour)
		dropOutboxTable(t, ctx, db)
		setupPartitionedSchema(t, ctx, db, base)
		clock := newNamedLockBarrierClock(base.Add(12 * time.Hour))
		maintainer, err := mysql.NewPartitionMaintainer(db, mysql.PartitionMaintainerConfig{
			Table:     "outbox",
			Period:    mysql.PartitionDay,
			Lookahead: time.Hour,
			LockName:  lockName,
			Clock:     clock,
			Logger:    outbox.NopLogger{},
		})
		require.NoError(t, err)

		observer := prepareNamedLockObserver(t, ctx, db)
		defer observer.Close()
		ensureCtx, cancel := context.WithCancel(ctx)
		defer func() {
			cancel()
			clock.resume()
		}()
		ensureDone := make(chan error, 1)
		go func() {
			ensureDone <- maintainer.Ensure(ensureCtx)
		}()

		clock.waitUntilReached(t)
		requireNamedLockOwnedByAnotherSession(t, ctx, observer, lockName)
		cancel()
		clock.resume()
		require.NoError(t, waitForEnsure(t, ensureDone))
		requireCanAcquireNamedLock(t, ctx, observer, lockName)
	})
}

func TestCleanupMaintainerDefaultLockIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test disabled in short mode")
	}

	ctx := context.Background()
	container, db := startMySQLContainer(t, ctx)
	t.Cleanup(func() {
		_ = db.Close()
		_ = container.Terminate(ctx)
	})
	setupSchema(t, ctx, db)
	_, err := db.ExecContext(ctx, "CREATE DATABASE other")
	require.NoError(t, err)
	otherSchema, err := mysql.Schema("other.outbox")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, otherSchema)
	require.NoError(t, err)

	clock := newNamedLockBarrierClock(time.Now().UTC())
	running, err := mysql.NewCleanupMaintainer(db, mysql.CleanupMaintainerConfig{Retention: time.Hour, Clock: clock})
	require.NoError(t, err)
	ensureDone := make(chan error, 1)
	go func() {
		_, ensureErr := running.Ensure(ctx)
		ensureDone <- ensureErr
	}()
	defer clock.resume()
	clock.waitUntilReached(t)

	for table, event := range map[string]string{
		"outbox":        "cleanup.skipped",
		"outbox.outbox": "cleanup.skipped",
		"other.outbox":  "cleanup.completed",
	} {
		logger := &maintenanceLogger{}
		maintainer, err := mysql.NewCleanupMaintainer(db, mysql.CleanupMaintainerConfig{Table: table, Retention: time.Hour, Logger: logger})
		require.NoError(t, err)
		_, err = maintainer.Ensure(ctx)
		require.NoError(t, err)
		require.Equal(t, []string{event}, maintenanceEvents(logger), table)
	}

	clock.resume()
	require.NoError(t, waitForEnsure(t, ensureDone))
}

func TestMaintainerDefaultLockNamesIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test disabled in short mode")
	}

	ctx := context.Background()
	container, db := startMySQLContainer(t, ctx)
	t.Cleanup(func() {
		_ = db.Close()
		_ = container.Terminate(ctx)
	})
	base := time.Now().UTC().Truncate(24 * time.Hour)
	setupPartitionedSchema(t, ctx, db, base)
	observer, err := db.Conn(ctx)
	require.NoError(t, err)
	defer observer.Close()

	for lockName, newEnsure := range map[string]func(outbox.Clock) (func() error, error){
		"outbox:cleanup:outbox.outbox": func(clock outbox.Clock) (func() error, error) {
			maintainer, err := mysql.NewCleanupMaintainer(db, mysql.CleanupMaintainerConfig{Retention: time.Hour, Clock: clock})

			return func() error { _, err := maintainer.Ensure(ctx); return err }, err
		},
		"outbox:partitions:outbox.outbox": func(clock outbox.Clock) (func() error, error) {
			maintainer, err := mysql.NewPartitionMaintainer(db, mysql.PartitionMaintainerConfig{
				Table: "outbox", Period: mysql.PartitionDay, Lookahead: time.Hour, Clock: clock,
			})

			return func() error { return maintainer.Ensure(ctx) }, err
		},
	} {
		t.Run(lockName, func(t *testing.T) {
			clock := newNamedLockBarrierClock(base.Add(12 * time.Hour))
			ensure, err := newEnsure(clock)
			require.NoError(t, err)
			ensureDone := make(chan error, 1)
			go func() { ensureDone <- ensure() }()
			defer clock.resume()
			clock.waitUntilReached(t)
			requireNamedLockOwnedByAnotherSession(t, ctx, observer, lockName)
			clock.resume()
			require.NoError(t, waitForEnsure(t, ensureDone))
			requireCanAcquireNamedLock(t, ctx, observer, lockName)
		})
	}
}

func TestCleanupMaintainersWithDifferentLocksIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test disabled in short mode")
	}

	ctx := context.Background()
	container, db := startMySQLContainer(t, ctx)
	t.Cleanup(func() {
		_ = db.Close()
		_ = container.Terminate(ctx)
	})
	setupSchema(t, ctx, db)
	store, err := mysql.NewStore(db)
	require.NoError(t, err)
	const perStatus = 500
	entries := make([]outbox.Entry, 4*perStatus)
	for i := range entries {
		entries[i] = validIntegrationEntry("cleanup")
	}
	insertEntries(t, ctx, db, store, entries)
	ids, err := fetchAllRecords(ctx, db)
	require.NoError(t, err)
	now := time.Now().UTC()
	old := now.Add(-2 * time.Hour)
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	for i, id := range ids {
		at := old
		if i%2 == 1 {
			at = now
		}
		status := outbox.StatusProcessed
		if i%4 >= 2 {
			status = outbox.StatusDead
		}
		_, err := tx.ExecContext(ctx, "UPDATE outbox SET status = ?, processed_at = ?, updated_at = ? WHERE id = ?", status, at, at, id)
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit())

	type outcome struct {
		result mysql.CleanupResult
		err    error
	}
	outcomes := make(chan outcome, 2)
	start := make(chan struct{})
	for _, lockName := range []string{"outbox:cleanup:outbox", ""} {
		maintainer, err := mysql.NewCleanupMaintainer(db, mysql.CleanupMaintainerConfig{
			Retention: time.Hour, Limit: 10, DrainTimeout: time.Minute, IncludeDead: true, LockName: lockName,
		})
		require.NoError(t, err)
		go func() {
			<-start
			result, err := maintainer.Ensure(ctx)
			outcomes <- outcome{result, err}
		}()
	}
	close(start)
	first, second := <-outcomes, <-outcomes
	require.NoError(t, first.err)
	require.NoError(t, second.err)
	require.EqualValues(t, perStatus, first.result.Processed+second.result.Processed)
	require.EqualValues(t, perStatus, first.result.Dead+second.result.Dead)

	remaining, err := fetchAllRecords(ctx, db)
	require.NoError(t, err)
	require.Len(t, remaining, 2*perStatus)
	for i, id := range remaining {
		require.Equal(t, ids[2*i+1], id)
	}
}

func TestCleanupMaintainerCanceledDuringDeleteIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test disabled in short mode")
	}

	ctx := context.Background()
	container, db := startMySQLContainer(t, ctx)
	t.Cleanup(func() {
		_ = db.Close()
		_ = container.Terminate(ctx)
	})

	setupSchema(t, ctx, db)
	store, err := mysql.NewStore(db)
	require.NoError(t, err)
	insertEntries(t, ctx, db, store, []outbox.Entry{validIntegrationEntry("cleanup")})
	ids, err := fetchAllRecords(ctx, db)
	require.NoError(t, err)
	old := time.Now().UTC().Add(-2 * time.Hour)
	setStatus(t, ctx, db, ids[0], outbox.StatusProcessed, &old, &old)

	blocker, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = blocker.Rollback() }()
	var id outbox.ID
	require.NoError(t, blocker.QueryRowContext(ctx, "SELECT id FROM outbox WHERE id = ? FOR UPDATE", ids[0]).Scan(&id))

	logger := &maintenanceLogger{}
	maintainer, err := mysql.NewCleanupMaintainer(db, mysql.CleanupMaintainerConfig{Retention: time.Hour, Logger: logger})
	require.NoError(t, err)
	ensureCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	ensureDone := make(chan error, 1)
	go func() {
		_, ensureErr := maintainer.Ensure(ensureCtx)
		ensureDone <- ensureErr
	}()
	require.Eventually(t, func() bool {
		var waits int
		err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM performance_schema.data_lock_waits").Scan(&waits)

		return err == nil && waits > 0
	}, 10*time.Second, 10*time.Millisecond)
	cancel()

	require.ErrorIs(t, waitForEnsure(t, ensureDone), context.Canceled)
	require.Equal(t, []string{"cleanup.canceled"}, maintenanceEvents(logger))
}

type namedLockBarrierClock struct {
	now        time.Time
	reached    chan struct{}
	proceed    chan struct{}
	resumeOnce sync.Once
}

func newNamedLockBarrierClock(now time.Time) *namedLockBarrierClock {
	return &namedLockBarrierClock{
		now:     now,
		reached: make(chan struct{}),
		proceed: make(chan struct{}),
	}
}

func (c *namedLockBarrierClock) Now() time.Time {
	close(c.reached)
	<-c.proceed

	return c.now
}

func (c *namedLockBarrierClock) waitUntilReached(t *testing.T) {
	t.Helper()
	select {
	case <-c.reached:
	case <-time.After(10 * time.Second):
		t.Fatal("maintainer did not reach the clock after acquiring its named lock")
	}
}

func (c *namedLockBarrierClock) resume() {
	c.resumeOnce.Do(func() {
		close(c.proceed)
	})
}

func prepareNamedLockObserver(t *testing.T, ctx context.Context, db *sql.DB) *sql.Conn {
	t.Helper()
	db.SetMaxIdleConns(0)
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)

	observer, err := db.Conn(ctx)
	require.NoError(t, err)

	return observer
}

func requireNamedLockOwnedByAnotherSession(t *testing.T, ctx context.Context, observer *sql.Conn, name string) {
	t.Helper()
	var (
		observerID int64
		ownerID    sql.NullInt64
	)
	require.NoError(t, observer.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&observerID))
	require.NoError(t, observer.QueryRowContext(ctx, "SELECT IS_USED_LOCK(?)", name).Scan(&ownerID))
	require.True(t, ownerID.Valid, "named lock was not acquired")
	require.NotEqual(t, observerID, ownerID.Int64, "observer must use a different MySQL session")
}

func requireCanAcquireNamedLock(t *testing.T, ctx context.Context, observer *sql.Conn, name string) {
	t.Helper()
	var acquired sql.NullInt64
	require.NoError(t, observer.QueryRowContext(ctx, "SELECT GET_LOCK(?, 0)", name).Scan(&acquired))
	require.True(t, acquired.Valid)
	require.EqualValues(t, 1, acquired.Int64, "named lock remained held after Ensure returned")

	var released sql.NullInt64
	require.NoError(t, observer.QueryRowContext(ctx, "SELECT RELEASE_LOCK(?)", name).Scan(&released))
	require.True(t, released.Valid)
	require.EqualValues(t, 1, released.Int64)
}

func waitForEnsure(t *testing.T, ensureDone <-chan error) error {
	t.Helper()
	select {
	case err := <-ensureDone:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("maintainer did not return after cancellation")

		return nil
	}
}
