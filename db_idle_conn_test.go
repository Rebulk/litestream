package litestream_test

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/internal/testingutil"
)

// TestDB_IdleConnections: connections that loaded the schema close when they
// are not used, and the one read lock left keeps the WAL as it is: nobody else
// can restart or remove it, not even when the application closes its last
// connection, which would otherwise checkpoint.
func TestDB_IdleConnections(t *testing.T) {
	ctx := t.Context()
	dir, replicaDir := t.TempDir(), t.TempDir()
	path := filepath.Join(dir, "db")

	app := testingutil.MustOpenSQLDB(t, path)
	mustExecIdle(t, app, `CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)`)
	mustExecIdle(t, app, `PRAGMA busy_timeout = 100`)

	db := testingutil.NewDB(t, path)
	db.MonitorInterval = 0
	db.ConnMaxIdleTime = time.Second
	db.Replica = litestream.NewReplicaWithClient(db, file.NewReplicaClient(replicaDir))
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close(context.Background()) }()
	if err := db.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	for round := range 3 {
		for i := range 50 {
			mustExecIdle(t, app, `INSERT INTO t (id, v) VALUES (?, ?)`, round*1000+i, strings.Repeat("x", 3000))
		}
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		waitNoOpenConnections(t, db)
		salt := walSalt(t, db.WALPath())

		// The read lock must stop a checkpoint from restarting the WAL. The
		// first checkpoint may report success for the frames it could copy.
		var busy, logFrames, ckpt int
		if err := app.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logFrames, &ckpt); err != nil {
			t.Fatal(err)
		} else if busy == 0 {
			t.Fatalf("round %d: the application restarted the WAL: %d %d %d", round, busy, logFrames, ckpt)
		}

		// Nor may the application's last close checkpoint and remove it.
		testingutil.MustCloseSQLDB(t, app)
		if got := walSalt(t, db.WALPath()); !bytes.Equal(got, salt) {
			t.Fatalf("round %d: WAL salt changed from %x to %x", round, salt, got)
		}
		app = testingutil.MustOpenSQLDB(t, path)
		mustExecIdle(t, app, `PRAGMA busy_timeout = 100`)

		mustExecIdle(t, app, `INSERT INTO t (id, v) VALUES (?, 'after')`, round*1000+500)
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		// Litestream's own checkpoint still works on new connections, and the
		// read lock is back afterwards.
		if err := db.Checkpoint(ctx, []string{litestream.CheckpointModePassive, litestream.CheckpointModeTruncate, litestream.CheckpointModePassive}[round]); err != nil {
			t.Fatal(err)
		}
		mustExecIdle(t, app, `INSERT INTO t (id, v) VALUES (?, 'checkpointed')`, round*1000+501)
		if err := db.SyncAndWait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	testingutil.MustCloseSQLDB(t, app)
	waitNoOpenConnections(t, db)

	out := filepath.Join(dir, "restored")
	opt := litestream.NewRestoreOptions()
	opt.OutputPath = out
	opt.IntegrityCheck = litestream.IntegrityCheckFull
	if err := db.Replica.Restore(ctx, opt); err != nil {
		t.Fatal(err)
	}
	want, got := idleRows(t, path), idleRows(t, out)
	if want != got || !strings.HasPrefix(got, "156 ") {
		t.Fatalf("restored %q, want %q", got, want)
	}
}

func mustExecIdle(t *testing.T, sqldb *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := sqldb.ExecContext(t.Context(), query, args...); err != nil {
		t.Fatal(err)
	}
}

func waitNoOpenConnections(t *testing.T, db *litestream.DB) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for db.SQLDB().Stats().OpenConnections > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d connections still open", db.SQLDB().Stats().OpenConnections)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func idleRows(t *testing.T, path string) string {
	t.Helper()
	sqldb := testingutil.MustOpenSQLDB(t, path)
	defer testingutil.MustCloseSQLDB(t, sqldb)
	var n, sum, size int
	if err := sqldb.QueryRowContext(t.Context(), `SELECT COUNT(*), SUM(id), SUM(LENGTH(v)) FROM t`).Scan(&n, &sum, &size); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%d %d %d", n, sum, size)
}
