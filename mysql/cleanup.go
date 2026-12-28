package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	"github.com/velmie/outbox"
)

const (
	defaultCleanupLimit      = 10000
	defaultCleanupEvery      = time.Hour
	defaultCleanupLockPrefix = "outbox:cleanup:"
)

// CleanupOptions defines how to delete processed/dead records in non-partitioned tables.
type CleanupOptions struct {
	// Before removes rows older than this timestamp (required).
	Before time.Time
	// Limit caps the number of rows deleted per call (0 uses the default).
	Limit int
	// IncludeDead removes rows with status=dead using updated_at for cutoff.
	IncludeDead bool
}

// CleanupResult reports confirmed row deletions from Cleanup or an entire Ensure pass.
// The result may be partial when either method returns an error.
// A count is included only after both DELETE and RowsAffected succeed.
// A zero count with an error does not prove that no rows were deleted.
type CleanupResult struct {
	Processed int64
	Dead      int64
}

// CleanupMaintainerConfig controls periodic cleanup of non-partitioned tables.
type CleanupMaintainerConfig struct {
	// Table is the outbox table name. Use schema.table for non-default schema.
	Table string
	// Retention removes rows older than now-retention (required).
	Retention time.Duration
	// CheckEvery is the interval between cleanup runs.
	CheckEvery time.Duration
	// Limit caps the number of rows deleted per batch (0 uses the default).
	Limit int
	// DrainTimeout enables repeated batches until one deletes fewer than Limit rows.
	// Positive values set a budget starting at entry to Ensure. The first batch
	// always runs after taking the lock. After each full batch, the pass continues
	// only while the budget has not elapsed. The budget never cancels a running batch.
	// Exhaustion returns confirmed totals with nil error. Cleanup work can exceed
	// the budget by one Limit-bounded batch, plus connection and lock release time.
	// Zero keeps one batch per pass; negative values are invalid.
	DrainTimeout time.Duration
	// IncludeDead removes dead rows in addition to processed rows.
	IncludeDead bool
	// LockName is the 1-to-64-character advisory lock name. Defaults to outbox:cleanup:<schema>.<table>,
	// with a hash instead of <schema>.<table> when the name would be too long.
	LockName string
	// Clock overrides time source (useful for tests).
	Clock outbox.Clock
	// Logger receives structured cleanup diagnostics.
	Logger outbox.Logger
}

// CleanupMaintainer runs periodic cleanup for non-partitioned tables.
type CleanupMaintainer struct {
	store *Store
	cfg   CleanupMaintainerConfig
}

// Cleanup removes processed rows (and optionally dead rows) older than opts.Before.
// It executes processed and dead DELETEs as separate autocommitted operations,
// in that order, sharing opts.Limit. Both run in READ COMMITTED and do not block new events,
// except that an insert that reuses the DedupKey of a row being deleted can wait for the DELETE.
// On error, the result retains counts confirmed by earlier successful DELETEs.
func (s *Store) Cleanup(ctx context.Context, opts CleanupOptions) (CleanupResult, error) {
	if opts.Before.IsZero() {
		return CleanupResult{}, ErrCleanupBeforeRequired
	}
	if opts.Limit < 0 {
		return CleanupResult{}, ErrCleanupLimitInvalid
	}
	if opts.Limit == 0 {
		opts.Limit = defaultCleanupLimit
	}

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return CleanupResult{}, fmt.Errorf("outbox mysql: cleanup conn failed: %w", err)
	}
	defer conn.Close()

	return s.cleanup(ctx, conn, opts)
}

// NewCleanupMaintainer creates a new cleanup maintainer with defaults applied.
func NewCleanupMaintainer(db *sql.DB, cfg CleanupMaintainerConfig) (*CleanupMaintainer, error) {
	if db == nil {
		return nil, ErrDBRequired
	}
	if cfg.DrainTimeout < 0 {
		return nil, ErrCleanupDrainTimeoutInvalid
	}
	if cfg.Retention <= 0 {
		return nil, ErrCleanupRetentionInvalid
	}
	if cfg.Clock == nil {
		cfg.Clock = outbox.SystemClock{}
	}
	if cfg.Logger == nil {
		cfg.Logger = outbox.NopLogger{}
	}
	if cfg.CheckEvery <= 0 {
		cfg.CheckEvery = defaultCleanupEvery
	}
	if cfg.Limit == 0 {
		cfg.Limit = defaultCleanupLimit
	}
	if cfg.Limit < 0 {
		return nil, ErrCleanupLimitInvalid
	}

	store, err := NewStore(db, WithTable(cfg.Table), WithValidateJSON(false))
	if err != nil {
		return nil, err
	}
	cfg.Table = store.table
	if cfg.LockName != "" {
		if err := validateNamedLockName(cfg.LockName); err != nil {
			return nil, err
		}
	}

	return &CleanupMaintainer{store: store, cfg: cfg}, nil
}

// Run periodically deletes old processed/dead rows until the context is canceled.
func (m *CleanupMaintainer) Run(ctx context.Context) error {
	ticker := time.NewTicker(m.cfg.CheckEvery)
	defer ticker.Stop()

	_, _ = m.Ensure(ctx)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			_, _ = m.Ensure(ctx)
		}
	}
}

// Ensure executes one cleanup pass and returns its confirmed deletion totals.
// With DrainTimeout enabled, the same connection and advisory lock cover all
// batches. The retention cutoff is fixed for the pass. Errors retain counts
// from earlier batches and any confirmed part of the failing batch.
func (m *CleanupMaintainer) Ensure(ctx context.Context) (result CleanupResult, err error) {
	started := time.Now()
	budgetExhausted := false
	stage := maintenanceStageConnect
	skipped := false
	completed := false
	defer func() {
		switch {
		case errors.Is(ctx.Err(), context.Canceled) && endedByCancel(err):
			m.cfg.Logger.Debug("outbox cleanup canceled",
				"event", "cleanup.canceled", "operation", "cleanup.ensure", "outcome", "canceled", "stage", stage, "err", err,
			)
		case err != nil:
			m.cfg.Logger.Warn("outbox cleanup failed",
				"event", "cleanup.failed", "operation", "cleanup.ensure", "outcome", "failed", "stage", stage, "err", err,
			)
		case skipped:
			m.cfg.Logger.Debug("outbox cleanup lock held by another session",
				"event", "cleanup.skipped", "operation", "cleanup.ensure", "outcome", "skipped", "reason", "lock_busy",
			)
		case budgetExhausted:
			m.cfg.Logger.Debug("outbox cleanup budget exhausted",
				"event", "cleanup.completed", "operation", "cleanup.ensure", "outcome", "succeeded", "reason", "budget_exhausted",
			)
		case completed:
			m.cfg.Logger.Debug("outbox cleanup completed", "event", "cleanup.completed", "operation", "cleanup.ensure", "outcome", "succeeded")
		}
	}()

	conn, err := m.store.db.Conn(ctx)
	if err != nil {
		return CleanupResult{}, fmt.Errorf("outbox mysql: cleanup conn failed: %w", err)
	}
	defer conn.Close()

	stage = maintenanceStageAcquireLock
	lockName, err := m.lockName(ctx, conn)
	if err != nil {
		return CleanupResult{}, err
	}
	locked, err := tryNamedLock(ctx, conn, lockName)
	if err != nil {
		return CleanupResult{}, err
	}
	if !locked {
		skipped = true

		return CleanupResult{}, nil
	}
	defer func() {
		releaseErr := releaseNamedLock(ctx, conn, lockName)
		if releaseErr != nil {
			if err != nil {
				stage = maintenanceStageOperationAndRelease
			} else {
				stage = maintenanceStageReleaseLock
			}
		}
		err = errors.Join(err, releaseErr)
	}()

	stage = "cleanup"
	before := m.cfg.Clock.Now().Add(-m.cfg.Retention)

	for {
		batch, cleanupErr := m.store.cleanup(ctx, conn, CleanupOptions{
			Before:      before,
			Limit:       m.cfg.Limit,
			IncludeDead: m.cfg.IncludeDead,
		})
		result.Processed += batch.Processed
		result.Dead += batch.Dead
		if cleanupErr != nil {
			return result, cleanupErr
		}
		if m.cfg.DrainTimeout == 0 || batch.Processed+batch.Dead < int64(m.cfg.Limit) {
			completed = true

			return result, nil
		}
		if time.Since(started) >= m.cfg.DrainTimeout {
			budgetExhausted = true

			return result, nil
		}
	}
}

func (m *CleanupMaintainer) lockName(ctx context.Context, conn *sql.Conn) (string, error) {
	if m.cfg.LockName != "" {
		return m.cfg.LockName, nil
	}
	schema, table, err := resolveSchemaTable(ctx, conn, m.cfg.Table)
	if err != nil {
		return "", err
	}

	return defaultNamedLockName(defaultCleanupLockPrefix, schema, table), nil
}

// endedByCancel reports whether err is a cancellation with no other failure joined to it.
// The first joined error is the operation, the rest come from the ROLLBACK and lock release after it.
// Canceling a running statement closes its connection, so these can fail too. The server then frees the lock itself.
func endedByCancel(err error) bool {
	var joined interface{ Unwrap() []error }
	if !errors.As(err, &joined) {
		return errors.Is(err, context.Canceled)
	}
	causes := joined.Unwrap()
	for _, cause := range causes[1:] {
		if !errors.Is(cause, context.Canceled) && !errors.Is(cause, driver.ErrBadConn) && !errors.Is(cause, sql.ErrConnDone) {
			return false
		}
	}

	return endedByCancel(causes[0])
}

// cleanup runs one batch on conn. The caller validates opts and sets Limit.
func (s *Store) cleanup(ctx context.Context, conn *sql.Conn, opts CleanupOptions) (CleanupResult, error) {
	remaining := opts.Limit
	processed, err := s.cleanupByStatus(ctx, conn, outbox.StatusProcessed, "processed_at", opts.Before, remaining)
	if err != nil {
		return CleanupResult{}, err
	}
	remaining -= int(processed)

	var dead int64
	if opts.IncludeDead && remaining > 0 {
		dead, err = s.cleanupByStatus(ctx, conn, outbox.StatusDead, "updated_at", opts.Before, remaining)
		if err != nil {
			return CleanupResult{Processed: processed}, err
		}
	}

	return CleanupResult{Processed: processed, Dead: dead}, nil
}

func (s *Store) cleanupByStatus(
	ctx context.Context,
	conn *sql.Conn,
	status outbox.Status,
	tsColumn string,
	before time.Time,
	limit int,
) (int64, error) {
	if limit <= 0 {
		return 0, nil
	}

	scope := ""
	if s.cfg.AggregateType != "" {
		scope = aggregateScopePredicate
	}
	// #nosec G201 -- table and column names are internal and sanitized.
	query := fmt.Sprintf(
		"DELETE FROM %s WHERE status = ? AND %s IS NOT NULL AND %s <= ?%s ORDER BY id LIMIT ?",
		s.table,
		tsColumn,
		tsColumn,
		scope,
	)
	args := s.scopeArgs([]any{status, before})
	args = append(args, limit)
	res, err := execReadCommitted(ctx, conn, query, args...)
	if err != nil {
		return 0, fmt.Errorf("outbox mysql: cleanup delete failed: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("outbox mysql: cleanup rows failed: %w", err)
	}

	return affected, nil
}

// execReadCommitted runs one autocommitted statement in READ COMMITTED, so that it does not keep locks
// on the rows it reads and leaves in place, or on the index gap that receives new rows.
func execReadCommitted(ctx context.Context, conn *sql.Conn, query string, args ...any) (sql.Result, error) {
	// The level applies to the next transaction only, which is the statement below.
	if _, err := conn.ExecContext(ctx, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"); err != nil {
		return nil, fmt.Errorf("set isolation level: %w", err)
	}
	res, err := conn.ExecContext(ctx, query, args...)
	if err == nil {
		return res, nil
	}
	// A statement that did not start has not used the level. ROLLBACK resets it for the next user of conn.
	if _, rollbackErr := conn.ExecContext(ctx, "ROLLBACK"); rollbackErr != nil {
		discardConnection(conn)
		err = errors.Join(err, fmt.Errorf("rollback: %w", rollbackErr))
	}

	return nil, err
}
