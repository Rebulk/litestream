package litestream

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// newReadLockTest returns an open DB that was synced once and is driven by
// hand, and an application connection to the same database.
func newReadLockTest(t *testing.T) (*DB, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db")
	app := openReadLockApp(t, path)
	readLockExec(t, app, `CREATE TABLE t (id INTEGER PRIMARY KEY)`)

	db := NewDB(path)
	db.MonitorInterval = 0
	db.CheckpointInterval = 0
	db.BusyTimeout = 100 * time.Millisecond
	db.ShutdownSyncTimeout = 0
	db.Replica = NewReplica(db)
	db.Replica.Client = &testReplicaClient{dir: t.TempDir()}
	db.Replica.MonitorEnabled = false
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	return db, app
}

func openReadLockApp(t *testing.T, path string) *sql.DB {
	t.Helper()
	app, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(100)&_pragma=journal_mode(wal)&_pragma=wal_autocheckpoint(0)")
	if err != nil {
		t.Fatal(err)
	}
	app.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = app.Close() })
	return app
}

func readLockExec(t *testing.T, app *sql.DB, query string) {
	t.Helper()
	if _, err := app.ExecContext(context.Background(), query); err != nil {
		t.Fatal(err)
	}
}

// requireReadLock fails unless the lock stops the application from restarting the WAL.
func requireReadLock(t *testing.T, app *sql.DB) {
	t.Helper()
	readLockExec(t, app, `INSERT INTO t DEFAULT VALUES`)
	var busy, logFrames, ckpt int
	if err := app.QueryRowContext(context.Background(), `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logFrames, &ckpt); err != nil {
		t.Fatal(err)
	} else if busy == 0 {
		t.Fatal("the application restarted the WAL: the read lock is gone")
	}
}

// loseReadLock leaves the DB as a checkpoint that failed to take the read lock again.
func loseReadLock(t *testing.T, db *DB) {
	t.Helper()
	if err := db.releaseReadLock(); err != nil {
		t.Fatal(err)
	}
}

// requireSameRows syncs, restores and compares the ids with the application's.
func requireSameRows(t *testing.T, db *DB) {
	t.Helper()
	if err := db.SyncAndWait(context.Background()); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "restored")
	opt := NewRestoreOptions()
	opt.OutputPath, opt.IntegrityCheck = out, IntegrityCheckFull
	if err := db.Replica.Restore(context.Background(), opt); err != nil {
		t.Fatal(err)
	}
	const query = `SELECT COUNT(*) || ':' || COALESCE(GROUP_CONCAT(id), '') FROM (SELECT id FROM t ORDER BY id)`
	var want, got string
	if err := openReadLockApp(t, db.Path()).QueryRow(query).Scan(&want); err != nil {
		t.Fatal(err)
	}
	if err := openReadLockApp(t, out).QueryRow(query).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("restored rows %s, want %s", got, want)
	}
}

// The read lock stays when the context of the call that took it ends.
func TestDB_ReadLock_OutlivesCaller(t *testing.T) {
	for _, mode := range []string{CheckpointModePassive, CheckpointModeTruncate} {
		t.Run(mode, func(t *testing.T) {
			db, app := newReadLockTest(t)
			readLockExec(t, app, `INSERT INTO t DEFAULT VALUES`)
			ctx, cancel := context.WithCancel(context.Background())
			if err := db.Checkpoint(ctx, mode); err != nil {
				t.Fatal(err)
			}
			cancel()
			time.Sleep(150 * time.Millisecond) // database/sql rolls back in the background
			requireReadLock(t, app)
			requireSameRows(t, db)
		})
	}
	t.Run("FirstSync", func(t *testing.T) {
		db, app := newReadLockTest(t)
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		} else if err := db.Open(); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		if err := db.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		cancel()
		time.Sleep(150 * time.Millisecond)
		requireReadLock(t, app)
	})
	// Close cancels db.ctx before its final sync, which still needs the lock.
	t.Run("Closing", func(t *testing.T) {
		db, app := newReadLockTest(t)
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		} else if err := db.Open(); err != nil {
			t.Fatal(err)
		} else if err := db.Sync(db.ctx); err != nil { // as monitor does
			t.Fatal(err)
		}
		db.cancel()
		time.Sleep(150 * time.Millisecond)
		requireReadLock(t, app)
	})
}

// A checkpoint that is cancelled while it waits takes the read lock again.
func TestDB_ReadLock_CancelledCheckpoint(t *testing.T) {
	db, app := newReadLockTest(t)
	db.BusyTimeout = 0 // unused after init
	if _, err := db.db.ExecContext(context.Background(), `PRAGMA busy_timeout = 5000`); err != nil {
		t.Fatal(err)
	}
	db.db.SetMaxOpenConns(1)

	conn, err := app.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(context.Background(), `BEGIN IMMEDIATE`); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := db.Checkpoint(ctx, CheckpointModeTruncate); err == nil {
		t.Fatal("expected the checkpoint to be cancelled")
	}
	if _, err := conn.ExecContext(context.Background(), `ROLLBACK`); err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()

	if db.rtx == nil {
		t.Fatal("read lock was not taken again")
	}
	requireReadLock(t, app)
	requireSameRows(t, db)
}

// A lost read lock is taken again by the next sync. If a commit was
// checkpointed and its WAL removed or restarted in the meantime, the sync
// copies the whole database, because nothing else can tell that it is missing.
func TestDB_ReadLock_TakenAgain(t *testing.T) {
	t.Run("WALUntouched", func(t *testing.T) {
		db, app := newReadLockTest(t)
		loseReadLock(t, db)
		readLockExec(t, app, `INSERT INTO t DEFAULT VALUES`)
		exec, err := db.newSyncExecutor(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if info, err := db.verifyWithExecutor(t.Context(), exec); err != nil {
			t.Fatal(err)
		} else if info.snapshotting {
			t.Fatalf("full copy of an unchanged WAL: %s", info.reason)
		}
		requireReadLock(t, app)
		requireSameRows(t, db)
	})

	// The idle connections of db.db close last and remove the WAL.
	t.Run("WALRemovedByIdleClose", func(t *testing.T) {
		db, app := newReadLockTest(t)
		loseReadLock(t, db)
		if err := db.lockDB.Close(); err != nil { // the connection is discarded too
			t.Fatal(err)
		}
		lockDB, err := sql.Open("sqlite", "file:"+db.Path()+"?_pragma=busy_timeout(100)&_pragma=wal_autocheckpoint(0)")
		if err != nil {
			t.Fatal(err)
		}
		lockDB.SetMaxOpenConns(1)
		db.lockDB = lockDB

		readLockExec(t, app, `INSERT INTO t VALUES (99999)`)
		_ = app.Close()
		db.db.SetMaxIdleConns(-1) // close them now
		if _, err := readWALHeader(db.WALPath()); err == nil {
			t.Fatal("test setup: the WAL is still there")
		}
		requireSameRows(t, db)
		requireReadLock(t, openReadLockApp(t, db.Path()))
	})

	t.Run("WALRestarted", func(t *testing.T) {
		db, app := newReadLockTest(t)
		for range 20 {
			readLockExec(t, app, `INSERT INTO t DEFAULT VALUES`)
		}
		if err := db.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		loseReadLock(t, db)
		readLockExec(t, app, `INSERT INTO t VALUES (99999)`)
		readLockExec(t, app, `PRAGMA wal_checkpoint(TRUNCATE)`)
		readLockExec(t, app, `CREATE TABLE other (id INTEGER)`)
		requireSameRows(t, db)
	})
}

// A read lock that cannot be taken again is an error, not a busy database.
func TestDB_ReadLock_ErrorIsNotSwallowed(t *testing.T) {
	db, app := newReadLockTest(t)
	readLockExec(t, app, `INSERT INTO t DEFAULT VALUES`)
	if err := db.releaseReadLock(); err != nil {
		t.Fatal(err)
	}
	if err := db.lockDB.Close(); err != nil {
		t.Fatal(err)
	}
	_, err := db.execCheckpoint(t.Context(), CheckpointModePassive)
	if err == nil {
		t.Fatal("expected an error")
	}
	if isSQLiteBusyError(errors.Join(err, errors.New("database is locked"))) {
		t.Fatalf("treated as busy: %v", err)
	}
	if err := db.Sync(t.Context()); err == nil {
		t.Fatal("expected the next sync to fail too")
	}
}

// A sync that waited while Close ran must not open the database again.
func TestDB_ReadLock_SyncAfterClose(t *testing.T) {
	db, app := newReadLockTest(t)
	if err := db.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(context.Background()); err == nil {
		t.Fatal("expected an error")
	}
	if db.db != nil || db.lockDB != nil || db.rtx != nil {
		t.Fatal("closed database was opened again")
	}
	var busy, logFrames, ckpt int
	if err := app.QueryRowContext(context.Background(), `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logFrames, &ckpt); err != nil {
		t.Fatal(err)
	} else if busy != 0 {
		t.Fatal("something still holds a read lock")
	}
}
