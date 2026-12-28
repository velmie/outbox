package mysql_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/velmie/outbox"
	"github.com/velmie/outbox/mysql"
)

func TestStoreCleanupConfirmedResults(t *testing.T) {
	cause := errors.New("delete result unavailable")
	type step struct {
		affected         int64
		execErr, rowsErr error
	}
	for _, tc := range []struct {
		name    string
		steps   []step
		want    mysql.CleanupResult
		wantErr error
		limits  []int64
	}{
		{name: "processed execution failed", steps: []step{{execErr: cause}}, wantErr: cause, limits: []int64{5}},
		{name: "processed affected count unknown", steps: []step{{affected: 99, rowsErr: cause}}, wantErr: cause, limits: []int64{5}},
		{name: "dead execution failed", steps: []step{{affected: 2}, {execErr: cause}}, want: mysql.CleanupResult{Processed: 2}, wantErr: cause, limits: []int64{5, 3}},
		{name: "dead affected count unknown", steps: []step{{affected: 2}, {affected: 99, rowsErr: cause}}, want: mysql.CleanupResult{Processed: 2}, wantErr: cause, limits: []int64{5, 3}},
		{name: "shared limit", steps: []step{{affected: 2}, {affected: 3}}, want: mysql.CleanupResult{Processed: 2, Dead: 3}, limits: []int64{5, 3}},
		{name: "processed exhausts limit", steps: []step{{affected: 5}}, want: mysql.CleanupResult{Processed: 5}, limits: []int64{5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			statuses := []outbox.Status{outbox.StatusProcessed, outbox.StatusDead}
			columns := []string{"processed_at", "updated_at"}
			calls := 0
			var statements, wantStatements []string
			for _, current := range tc.steps {
				wantStatements = append(wantStatements, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED", "DELETE")
				if current.execErr != nil {
					wantStatements = append(wantStatements, "ROLLBACK")
				}
			}
			db := sql.OpenDB(maintenanceConnector{
				control: func(statement string) { statements = append(statements, statement) },
				exec: func(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
					statements = append(statements, "DELETE")
					if !assert.Less(t, calls, len(tc.steps)) {
						return nil, errors.New("unexpected DELETE")
					}
					assert.EqualValues(t, statuses[calls], args[0].Value)
					assert.Contains(t, query, columns[calls])
					assert.Equal(t, tc.limits[calls], args[2].Value)
					current := tc.steps[calls]
					calls++
					if current.execErr != nil {
						return nil, current.execErr
					}
					return cleanupExecResult{affected: current.affected, err: current.rowsErr}, nil
				},
			})
			defer db.Close()
			db.SetMaxOpenConns(1)
			store, err := mysql.NewStore(db)
			require.NoError(t, err)
			result, err := store.Cleanup(t.Context(), mysql.CleanupOptions{Before: time.Now(), Limit: 5, IncludeDead: true})
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, result)
			require.Len(t, tc.steps, calls)
			require.Equal(t, wantStatements, statements)
			require.Zero(t, db.Stats().InUse)
		})
	}
}

func TestStoreCleanupValidatesOptionsBeforeConnecting(t *testing.T) {
	db := sql.OpenDB(maintenanceConnector{})
	store, err := mysql.NewStore(db)
	require.NoError(t, err)
	require.NoError(t, db.Close())
	_, err = store.Cleanup(t.Context(), mysql.CleanupOptions{})
	require.ErrorIs(t, err, mysql.ErrCleanupBeforeRequired)
	_, err = store.Cleanup(t.Context(), mysql.CleanupOptions{Before: time.Now(), Limit: -1})
	require.ErrorIs(t, err, mysql.ErrCleanupLimitInvalid)
}

func TestStoreCleanupCanceledBeforeDeleteDiscardsConnection(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	closed := false
	db := sql.OpenDB(maintenanceConnector{
		control: func(string) { cancel() },
		onClose: func() { closed = true },
		exec: func(context.Context, string, []driver.NamedValue) (driver.Result, error) {
			return nil, errors.New("unexpected DELETE")
		},
	})
	defer db.Close()
	store, err := mysql.NewStore(db)
	require.NoError(t, err)
	result, err := store.Cleanup(ctx, mysql.CleanupOptions{Before: time.Now(), Limit: 5})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, mysql.CleanupResult{}, result)
	require.True(t, closed)
}

func TestCleanupMaintainerCountsBatchFinishedBeforeCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	db := sql.OpenDB(maintenanceConnector{
		exec: func(context.Context, string, []driver.NamedValue) (driver.Result, error) {
			calls++
			cancel()
			return driver.RowsAffected(2), nil
		},
	})
	defer db.Close()
	logger := &maintenanceLogger{}
	maintainer, err := mysql.NewCleanupMaintainer(db, mysql.CleanupMaintainerConfig{
		Retention: time.Hour, Limit: 2, DrainTimeout: time.Minute, Logger: logger,
	})
	require.NoError(t, err)
	result, err := maintainer.Ensure(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, calls)
	require.Equal(t, mysql.CleanupResult{Processed: 2}, result)
	require.Equal(t, []string{"cleanup.canceled"}, maintenanceEvents(logger))
}

func TestCleanupMaintainerStopsWhileDatabaseIsSilent(t *testing.T) {
	const wait = time.Minute
	for _, tc := range []struct {
		statement string
		deleteErr error
		elapsed   time.Duration
		canceled  string
	}{
		{statement: "GET_LOCK", elapsed: wait, canceled: "cleanup.canceled"},
		{statement: "SET TRANSACTION", elapsed: wait, canceled: "cleanup.canceled"},
		{statement: "DELETE", elapsed: wait, canceled: "cleanup.canceled"},
		{statement: "ROLLBACK", deleteErr: errors.New("delete cause"), elapsed: wait, canceled: "cleanup.failed"},
		{statement: "RELEASE_LOCK", elapsed: 5 * time.Second, canceled: "cleanup.failed"},
	} {
		for _, deadline := range []bool{false, true} {
			t.Run(tc.statement+map[bool]string{false: " canceled", true: " deadline"}[deadline], func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					want := tc.canceled
					if deadline {
						ctx, cancel = context.WithTimeout(ctx, wait)
						defer cancel()
						want = "cleanup.failed"
					} else {
						time.AfterFunc(wait, cancel)
					}
					closed := false
					db := sql.OpenDB(maintenanceConnector{
						silent:  tc.statement,
						onClose: func() { closed = true },
						exec: func(context.Context, string, []driver.NamedValue) (driver.Result, error) {
							return driver.RowsAffected(0), tc.deleteErr
						},
					})
					defer db.Close()
					logger := &maintenanceLogger{}
					maintainer, err := mysql.NewCleanupMaintainer(db, mysql.CleanupMaintainerConfig{Retention: time.Hour, Logger: logger})
					require.NoError(t, err)
					started := time.Now()
					_, err = maintainer.Ensure(ctx)
					require.Error(t, err)
					require.Equal(t, tc.elapsed, time.Since(started))
					require.Equal(t, []string{want}, maintenanceEvents(logger))
					require.True(t, closed || tc.statement == "GET_LOCK")
				})
			})
		}
	}
}

type cleanupExecResult struct {
	affected int64
	err      error
}

func (r cleanupExecResult) LastInsertId() (int64, error) { return 0, nil }
func (r cleanupExecResult) RowsAffected() (int64, error) { return r.affected, r.err }

func TestCleanupMaintainerDrain(t *testing.T) {
	failure := errors.New("cleanup storage failure")
	releaseFailure := errors.New("release failure")
	tests := []struct {
		name           string
		timeout        time.Duration
		counts         []int64
		failure        error
		releaseFailure error
		total          int64
	}{
		{
			name:   "default single batch",
			counts: []int64{2},
			total:  2,
		},
		{
			name:    "drain through short batch",
			timeout: time.Minute,
			counts:  []int64{2, 2, 1},
			total:   5,
		},
		{
			name:    "exact multiple needs empty batch",
			timeout: time.Minute,
			counts:  []int64{2, 2, 0},
			total:   4,
		},
		{
			name:           "later failure retains earlier totals and release cause",
			timeout:        time.Minute,
			counts:         []int64{2, 2},
			failure:        failure,
			releaseFailure: releaseFailure,
			total:          4,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			acquired, released := 0, 0
			var cutoff driver.Value
			connector := maintenanceConnector{
				releaseErr: test.releaseFailure,
				onQuery: func(ctx context.Context, query string) {
					assert.NoError(t, ctx.Err())
					if strings.Contains(query, "GET_LOCK") {
						acquired++
					}
					if strings.Contains(query, "RELEASE_LOCK") {
						released++
					}
				},
				exec: func(_ context.Context, _ string, args []driver.NamedValue) (driver.Result, error) {
					assert.EqualValues(t, 2, args[2].Value)
					if calls == 0 {
						cutoff = args[1].Value
					} else {
						assert.Equal(t, cutoff, args[1].Value)
					}
					if calls >= len(test.counts) {
						calls++
						if test.failure == nil {
							return nil, errors.New("unexpected extra batch")
						}
						return nil, test.failure
					}
					count := test.counts[calls]
					calls++
					return driver.RowsAffected(count), nil
				},
			}
			db := sql.OpenDB(connector)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			logger := &maintenanceLogger{}
			maintainer, err := mysql.NewCleanupMaintainer(
				db,
				mysql.CleanupMaintainerConfig{
					Retention:    time.Hour,
					Limit:        2,
					DrainTimeout: test.timeout,
					Logger:       logger,
				},
			)
			require.NoError(t, err)
			result, err := maintainer.Ensure(context.Background())
			require.EqualValues(t, test.total, result.Processed)
			require.Zero(t, result.Dead)
			if test.failure != nil {
				require.ErrorIs(t, err, test.failure)
				require.ErrorIs(t, err, test.releaseFailure)
				require.Len(t, logger.events, 1)
				require.Same(t, err, logger.events[0]["err"])
				require.Equal(t, "operation_and_release", logger.events[0]["stage"])
				require.Equal(t, "cleanup.failed", logger.events[0]["event"])
				require.Equal(t, len(test.counts)+1, calls)
			} else {
				require.NoError(t, err)
				require.Equal(t, []string{"cleanup.completed"}, maintenanceEvents(logger))
				require.Equal(t, len(test.counts), calls)
			}
			require.Equal(t, 1, acquired)
			require.Equal(t, 1, released)
		})
	}
}

func TestCleanupMaintainerDrainBudgetAndCallerCancellation(t *testing.T) {
	for _, parentStops := range []bool{false, true} {
		t.Run(map[bool]string{false: "budget completion", true: "parent cancellation"}[parentStops], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				parent, cancel := context.WithCancel(context.Background())
				defer cancel()
				calls := 0
				released, closed := false, false
				connector := maintenanceConnector{
					onQuery: func(ctx context.Context, query string) {
						if strings.Contains(query, "RELEASE_LOCK") {
							assert.NoError(t, ctx.Err())
							released = true
						}
					},
					onClose: func() { closed = true },
					exec: func(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
						calls++
						if calls == 1 {
							return driver.RowsAffected(2), nil
						}
						if parentStops {
							cancel()
							return nil, ctx.Err()
						}
						time.Sleep(2 * time.Second)
						if err := ctx.Err(); err != nil {
							return nil, err
						}
						return driver.RowsAffected(2), nil
					},
				}
				db := sql.OpenDB(connector)
				defer db.Close()
				logger := &maintenanceLogger{}
				maintainer, err := mysql.NewCleanupMaintainer(
					db,
					mysql.CleanupMaintainerConfig{
						Retention:    time.Hour,
						Limit:        2,
						DrainTimeout: time.Second,
						Logger:       logger,
					},
				)
				require.NoError(t, err)
				result, err := maintainer.Ensure(parent)
				require.Equal(t, 2, calls)
				require.Equal(t, parentStops, closed)
				require.Equal(t, !parentStops, released)
				require.Len(t, logger.events, 1)
				if parentStops {
					require.ErrorIs(t, err, context.Canceled)
					require.EqualValues(t, 2, result.Processed)
					require.Equal(t, "cleanup.canceled", logger.events[0]["event"])
					require.Same(t, err, logger.events[0]["err"])
				} else {
					require.NoError(t, err)
					require.EqualValues(t, 4, result.Processed)
					require.Equal(t, "cleanup.completed", logger.events[0]["event"])
					require.Equal(t, "succeeded", logger.events[0]["outcome"])
					require.Equal(t, "budget_exhausted", logger.events[0]["reason"])
					require.NotContains(t, logger.events[0], "err")
				}
			})
		})
	}
}

func TestCleanupMaintainerDrainTimeoutValidation(t *testing.T) {
	_, err := mysql.NewCleanupMaintainer(
		&sql.DB{},
		mysql.CleanupMaintainerConfig{
			Retention:    time.Hour,
			DrainTimeout: -time.Second,
		},
	)
	require.ErrorIs(t, err, mysql.ErrCleanupDrainTimeoutInvalid)
}

func TestCleanupMaintainerDrainRunsFirstBatchAfterConnectionWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		db := sql.OpenDB(maintenanceConnector{
			exec: func(ctx context.Context, _ string, args []driver.NamedValue) (driver.Result, error) {
				assert.NoError(t, ctx.Err())
				assert.EqualValues(t, 2, args[2].Value)
				calls++
				return driver.RowsAffected(2), nil
			},
		})
		defer db.Close()
		db.SetMaxOpenConns(1)
		held, err := db.Conn(context.Background())
		require.NoError(t, err)
		closed := make(chan error, 1)
		go func() {
			time.Sleep(2 * time.Second)
			closed <- held.Close()
		}()
		logger := &maintenanceLogger{}
		maintainer, err := mysql.NewCleanupMaintainer(db, mysql.CleanupMaintainerConfig{
			Retention:    time.Hour,
			Limit:        2,
			DrainTimeout: time.Second,
			Logger:       logger,
		})
		require.NoError(t, err)
		result, err := maintainer.Ensure(context.Background())
		require.NoError(t, <-closed)
		require.NoError(t, err)
		require.Equal(t, 1, calls)
		require.Equal(t, mysql.CleanupResult{
			Processed: 2,
		}, result)
		require.Equal(t, []string{"cleanup.completed"}, maintenanceEvents(logger))
		require.Equal(t, "succeeded", logger.events[0]["outcome"])
		require.Equal(t, "budget_exhausted", logger.events[0]["reason"])
		require.NotContains(t, logger.events[0], "err")
	})
}
