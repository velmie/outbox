package mysql

import (
	"database/sql"
	"strings"
	"testing"
	"time"
)

func TestMaintainerLockNameValidation(t *testing.T) {
	db := &sql.DB{}
	validUnicodeName := strings.Repeat("é", 64)
	tooLongName := strings.Repeat("a", 65)
	longTableName := strings.Repeat("a", 64)

	tests := []struct {
		name    string
		lock    string
		table   string
		wantErr bool
	}{
		{name: "64 Unicode characters", lock: validUnicodeName},
		{name: "65 characters", lock: tooLongName, wantErr: true},
		{name: "default for a long table name", table: longTableName},
	}

	for _, tt := range tests {
		t.Run("cleanup "+tt.name, func(t *testing.T) {
			table := tt.table
			if table == "" {
				table = "outbox"
			}
			_, err := NewCleanupMaintainer(db, CleanupMaintainerConfig{
				Table:     table,
				Retention: time.Hour,
				LockName:  tt.lock,
			})
			if (err != nil) != tt.wantErr {
				t.Fatalf("NewCleanupMaintainer() error = %v, wantErr %v", err, tt.wantErr)
			}
		})

		t.Run("partitions "+tt.name, func(t *testing.T) {
			table := tt.table
			if table == "" {
				table = "outbox"
			}
			_, err := NewPartitionMaintainer(db, PartitionMaintainerConfig{
				Table:    table,
				Period:   PartitionDay,
				LockName: tt.lock,
			})
			if (err != nil) != tt.wantErr {
				t.Fatalf("NewPartitionMaintainer() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestDefaultNamedLockName(t *testing.T) {
	const prefix = "outbox:cleanup:"
	if got, want := defaultNamedLockName(prefix, "orders", "outbox"), "outbox:cleanup:orders.outbox"; got != want {
		t.Fatalf("defaultNamedLockName() = %q, want %q", got, want)
	}

	longestTable := strings.Repeat("t", maxNamedLockCharacters-len(prefix)-len("orders."))
	if got, want := defaultNamedLockName(prefix, "orders", longestTable), prefix+"orders."+longestTable; got != want {
		t.Fatalf("defaultNamedLockName() = %q, want %q", got, want)
	}

	longestUnicodeTable := strings.Repeat("\u00e9", maxNamedLockCharacters-len(prefix)-len("orders."))
	if got, want := defaultNamedLockName(prefix, "orders", longestUnicodeTable), prefix+"orders."+longestUnicodeTable; got != want {
		t.Fatalf("defaultNamedLockName() = %q, want %q", got, want)
	}
	if got, want := defaultNamedLockName(prefix, "Orders", longestTable+"T"), defaultNamedLockName(prefix, "orders", longestTable+"t"); got != want {
		t.Fatalf("defaultNamedLockName() = %q for another case, want %q", got, want)
	}

	seen := map[string]bool{}
	for _, schema := range []string{"orders", "billing", strings.Repeat("s", 64), strings.Repeat("\u00e9", 64)} {
		for _, table := range []string{longestTable + "t", strings.Repeat("u", 64)} {
			name := defaultNamedLockName(prefix, schema, table)
			if err := validateNamedLockName(name); err != nil {
				t.Fatalf("defaultNamedLockName(%q, %q) = %q: %v", schema, table, name, err)
			}
			if !strings.HasPrefix(name, prefix) || seen[name] {
				t.Fatalf("defaultNamedLockName(%q, %q) = %q, want a unique name with prefix %q", schema, table, name, prefix)
			}
			seen[name] = true
		}
	}
}

func TestValidateNamedLockRelease(t *testing.T) {
	tests := []struct {
		name    string
		result  sql.NullInt64
		wantErr bool
	}{
		{name: "released", result: sql.NullInt64{Int64: 1, Valid: true}},
		{name: "not owned", result: sql.NullInt64{Valid: true}, wantErr: true},
		{name: "not found", result: sql.NullInt64{}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateNamedLockRelease(tt.result)
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateNamedLockRelease() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
