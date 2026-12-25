package litestream_test

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/internal/testingutil"
)

// TestDB_RestartAfterWALResetWhileStopped: Litestream syncs the WAL to offset O
// and is closed. While it is not running, the application commits more rows
// into the same WAL generation, a PASSIVE checkpoint backfills them, and the
// next write restarts the WAL with a new salt. The new generation is shorter
// than O and the file is not truncated, so the frame just before O is still
// the old generation's frame Litestream synced itself.
//
// A new Litestream instance must not treat that as its own restart and resume
// at offset 32 of the new generation: the commits after O were never read
// from the WAL and would be missing from the replica.
func TestDB_RestartAfterWALResetWhileStopped(t *testing.T) {
	ctx := t.Context()
	exec := func(sqldb *sql.DB, query string, args ...any) {
		t.Helper()
		if _, err := sqldb.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	insert := func(sqldb *sql.DB, from, n, size int) {
		t.Helper()
		tx, err := sqldb.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		for i := from; i < from+n; i++ {
			if _, err := tx.ExecContext(ctx, `INSERT INTO t (id, v) VALUES (?, ?)`, i, fmt.Sprintf("%d-%s", i, strings.Repeat("x", size))); err != nil {
				t.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}

	dir, replicaDir := t.TempDir(), t.TempDir()
	path := filepath.Join(dir, "db")
	sqldb := testingutil.MustOpenSQLDB(t, path)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	exec(sqldb, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`)
	insert(sqldb, 0, 5, 3000)

	db := openDBWithReplicaDir(t, path, replicaDir)
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	insert(sqldb, 100, 200, 3000) // grows the WAL to offset O, below the checkpoint threshold
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(ctx); err != nil { // the replicator stops
		t.Fatal(err)
	}
	syncedWAL := fileSize(t, db.WALPath())
	saltBefore := walSalt(t, db.WALPath())

	// While Litestream is down.
	insert(sqldb, 1000, 300, 3000)
	var busy, logFrames, ckpt int
	if err := sqldb.QueryRowContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`).Scan(&busy, &logFrames, &ckpt); err != nil {
		t.Fatal(err)
	} else if busy != 0 || logFrames != ckpt {
		t.Fatalf("checkpoint did not backfill the whole WAL: %d %d %d", busy, logFrames, ckpt)
	}
	insert(sqldb, 5000, 3, 100) // restarts the WAL; the new generation stays short
	if got := walSalt(t, db.WALPath()); string(got) == string(saltBefore) {
		t.Fatal("expected the WAL to restart with a new salt")
	}
	if fileSize(t, db.WALPath()) < syncedWAL {
		t.Fatal("expected the WAL file to keep the old generation's tail")
	}

	// Litestream starts again.
	db = openDBWithReplicaDir(t, path, replicaDir)
	defer func() {
		if err := db.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}()
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	insert(sqldb, 6000, 3, 100)
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Replica.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	restorePath := filepath.Join(t.TempDir(), "restored.db")
	if err := db.Replica.Restore(ctx, litestream.RestoreOptions{OutputPath: restorePath}); err != nil {
		t.Fatal(err)
	}
	restored := testingutil.MustOpenSQLDB(t, restorePath)
	defer testingutil.MustCloseSQLDB(t, restored)
	var integrity string
	if err := restored.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&integrity); err != nil {
		t.Fatal(err)
	} else if integrity != "ok" {
		t.Fatalf("integrity_check: %s", integrity)
	}
	query := `SELECT id, v FROM t ORDER BY id`
	want, got := queryRows(t, sqldb, query), queryRows(t, restored, query)
	if len(got) != len(want) {
		t.Fatalf("restored %d rows, want %d", len(got), len(want))
	}
}
