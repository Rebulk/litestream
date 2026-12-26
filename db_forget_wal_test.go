package litestream

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/superfly/ltx"
)

// logHook calls fn with every message the DB logs, on the goroutine that logs
// it. It lets a test act at an exact point inside a sync or a checkpoint.
type logHook struct {
	fn       func(msg string)
	fullCopy bool // a message said that a sync copies the whole database
}

func (h *logHook) Enabled(context.Context, slog.Level) bool { return true }
func (h *logHook) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *logHook) WithGroup(string) slog.Handler            { return h }
func (h *logHook) Handle(_ context.Context, r slog.Record) error {
	r.Attrs(func(a slog.Attr) bool {
		h.fullCopy = h.fullCopy || a.Key == "snap" && a.Value.String() == "true"
		return true
	})
	if h.fn != nil {
		h.fn(r.Message)
	}
	return nil
}

// once runs fn at the first message msg that the DB logs from now on.
func once(db *DB, msg string, fn func()) *logHook {
	h := &logHook{}
	h.fn = func(m string) {
		if m == msg {
			h.fn = nil
			fn()
		}
	}
	db.Logger = slog.New(h)
	return h
}

// newForgetWALTest returns a synced DB with rows in t, and an application
// connection. Rows added to other never touch a page of t.
func newForgetWALTest(t *testing.T) (*DB, func(query string)) {
	t.Helper()
	db, app := newReadLockTest(t)
	exec := func(query string) { t.Helper(); readLockExec(t, app, query) }
	exec(`CREATE TABLE other (v BLOB)`)
	for range 20 {
		exec(`INSERT INTO t DEFAULT VALUES`)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	return db, exec
}

func reopen(t *testing.T, db *DB, whileClosed func()) {
	t.Helper()
	if err := db.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	whileClosed()
	if err := db.Open(); err != nil {
		t.Fatal(err)
	}
}

const otherRow = `INSERT INTO other VALUES (zeroblob(100))`

// A commit lands after the last sync before a checkpoint, the checkpoint
// drops it from the WAL, and the step after the checkpoint fails.
func TestDB_ForgetWAL_FailedAfterCheckpoint(t *testing.T) {
	for _, mode := range []string{CheckpointModeTruncate, CheckpointModeRestart, CheckpointModeFull} {
		t.Run(mode, func(t *testing.T) {
			db, exec := newForgetWALTest(t)
			exec(`INSERT INTO t DEFAULT VALUES`)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			once(db, "db sync", func() {
				exec(`INSERT INTO t VALUES (99999)`)
				once(db, "checkpoint", cancel)
			})
			if err := db.Checkpoint(ctx, mode); err == nil {
				t.Fatal("test setup: expected the checkpoint to fail")
			}
			exec(otherRow)
			requireSameRows(t, db)
		})
	}

	// A passive checkpoint runs under the write lock, so no commit can land
	// unseen. It often fails afterwards when the database is busy, and must
	// not cost a full copy each time.
	t.Run("PassiveNeedsNoFullCopy", func(t *testing.T) {
		db, exec := newForgetWALTest(t)
		exec(`INSERT INTO t DEFAULT VALUES`)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		once(db, "checkpoint", cancel)
		if err := db.Checkpoint(ctx, CheckpointModePassive); err == nil {
			t.Fatal("test setup: expected the checkpoint to fail")
		}
		exec(`INSERT INTO t VALUES (99999)`)
		info, err := db.verify(t.Context(), &db.syncState)
		if err != nil {
			t.Fatal(err)
		} else if info.snapshotting {
			t.Fatalf("full copy: %s", info.reason)
		}
		requireSameRows(t, db)
	})
}

// A commit was copied into the database while no read lock was held. The next
// write then restarts the WAL over it, between the check of the WAL and the read.
func TestDB_ForgetWAL_OverwrittenAfterVerify(t *testing.T) {
	unseen := func(exec func(string)) {
		exec(`INSERT INTO t VALUES (99999)`)
		exec(`PRAGMA wal_checkpoint(PASSIVE)`)
	}
	run := func(t *testing.T, db *DB, exec func(string), fullCopy bool) {
		t.Helper()
		h := once(db, "sync", func() {
			for range 60 {
				exec(otherRow)
			}
		})
		requireSameRows(t, db)
		if h.fn != nil {
			t.Fatal("test setup: nothing was written during the sync")
		} else if h.fullCopy != fullCopy {
			t.Fatalf("full copy = %v, want %v", h.fullCopy, fullCopy)
		}
	}
	t.Run("LockLost", func(t *testing.T) {
		db, exec := newForgetWALTest(t)
		loseReadLock(t, db)
		unseen(exec)
		run(t, db, exec, true)
	})
	t.Run("Reopened", func(t *testing.T) {
		db, exec := newForgetWALTest(t)
		reopen(t, db, func() { unseen(exec) })
		run(t, db, exec, true)
	})
	// After a passive checkpoint the log is fully copied too, but every
	// commit in it was read. This happens often and must stay cheap.
	t.Run("AllReadNeedsNoFullCopy", func(t *testing.T) {
		db, exec := newForgetWALTest(t)
		if _, err := db.execCheckpoint(t.Context(), CheckpointModePassive); err != nil {
			t.Fatal(err)
		}
		run(t, db, exec, false)
	})
}

// A commit is made and its WAL truncated while the database is closed.
func TestDB_ForgetWAL_Reopened(t *testing.T) {
	db, exec := newForgetWALTest(t)
	reopen(t, db, func() {
		exec(`INSERT INTO t VALUES (99999)`)
		exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
	})
	requireSameRows(t, db)
}

// A snapshot is labeled with the last synced position, so it must wait until
// a sync knows what the WAL holds again.
func TestDB_ForgetWAL_Snapshot(t *testing.T) {
	db, exec := newForgetWALTest(t)
	if err := db.SyncAndWait(t.Context()); err != nil {
		t.Fatal(err)
	}
	pos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	loseReadLock(t, db)
	db.syncState.forgetWAL() // as a checkpoint that cannot take the lock again
	exec(`INSERT INTO t VALUES (99999)`)
	exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
	exec(otherRow) // an empty WAL would fail the snapshot by itself

	if _, err := db.Snapshot(t.Context()); err == nil {
		out := filepath.Join(t.TempDir(), "restored")
		opt := NewRestoreOptions()
		opt.OutputPath, opt.TXID = out, pos.TXID
		if err := db.Replica.Restore(t.Context(), opt); err != nil {
			t.Fatal(err)
		}
		var n int
		if err := openReadLockApp(t, out).QueryRow(`SELECT COUNT(*) FROM t WHERE id = 99999`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		t.Fatalf("snapshot without a read lock; %d later rows in the restore of txid %s", n, pos.TXID)
	} else if !errors.Is(err, ErrDBNotReady) {
		t.Fatal(err)
	}
	requireSameRows(t, db)
	if _, err := db.Snapshot(t.Context()); err != nil {
		t.Fatalf("snapshot after the next sync: %v", err)
	}
}

// The first sync since open reads only a part of the WAL, and the next write
// restarts the WAL over the rest.
func TestDB_ForgetWAL_LimitedFirstSync(t *testing.T) {
	db, exec := newForgetWALTest(t)
	reopen(t, db, func() {
		for range 40 {
			exec(`INSERT INTO t DEFAULT VALUES`)
		}
		exec(`PRAGMA wal_checkpoint(PASSIVE)`)
	})
	result, err := db.syncOnce(t.Context(), 10*int64(WALFrameHeaderSize+4096))
	if err != nil {
		t.Fatal(err)
	} else if !result.limited || result.syncedToWALEnd {
		t.Fatalf("test setup: the sync was not cut short: %+v", result)
	}
	exec(otherRow)
	requireSameRows(t, db)
}

// A passive checkpoint is cancelled while the read lock is released. Its write
// lock must stay until the read lock is back, or a commit lands unseen.
func TestDB_ForgetWAL_CancelledPassiveCheckpoint(t *testing.T) {
	// gap commits and truncates the WAL, if anything lets it, once cancel is done.
	gap := func(t *testing.T, db *DB, exec func(string), cancel func()) (landed *bool) {
		app, landed := openReadLockApp(t, db.Path()), new(bool)
		once(db, "checkpoint", func() {
			cancel()
			time.Sleep(100 * time.Millisecond) // database/sql rolls back in the background
			if _, err := app.ExecContext(context.Background(), `INSERT INTO t VALUES (99999)`); err == nil {
				*landed = true
				exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
			}
		})
		return landed
	}
	t.Run("Caller", func(t *testing.T) {
		db, exec := newForgetWALTest(t)
		ctx, cancel := context.WithCancel(context.Background())
		landed := gap(t, db, exec, cancel)
		if err := db.Checkpoint(ctx, CheckpointModePassive); !errors.Is(err, context.Canceled) {
			t.Fatalf("test setup: expected the checkpoint to be cancelled, got %v", err)
		}
		exec(otherRow)
		requireSameRows(t, db)
		if *landed {
			t.Fatal("a commit landed while no lock was held")
		}
	})
	// Close cancels the context of the monitor's sync on every normal stop.
	t.Run("Close", func(t *testing.T) {
		db, exec := newForgetWALTest(t)
		db.MinCheckpointPageN = 1
		exec(otherRow)
		closed := make(chan error, 1)
		landed := gap(t, db, exec, func() { go func() { closed <- db.Close(context.Background()) }() })
		db.wg.Add(1)
		go func() { // as monitor does
			defer db.wg.Done()
			_ = db.Sync(db.ctx)
		}()
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Close hangs")
		}
		if err := db.Open(); err != nil {
			t.Fatal(err)
		}
		exec(otherRow)
		requireSameRows(t, db)
		if *landed {
			t.Fatal("a commit landed while no lock was held")
		}
	})
}

// The last sync ended at the WAL header, where there is no frame to check. A
// commit made while the database was closed is then overwritten between the
// check of the WAL and the read.
func TestDB_ForgetWAL_OverwrittenAfterVerifyAtHeader(t *testing.T) {
	db, exec := newForgetWALTest(t)
	if err := db.Close(context.Background()); err != nil {
		t.Fatal(err)
	} else if err := db.ResetLocalState(context.Background()); err != nil {
		t.Fatal(err)
	}
	// A transaction that spills and is rolled back leaves a WAL without commits.
	exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
	exec(`PRAGMA cache_size = 2`)
	exec(`BEGIN`)
	for range 10 {
		exec(`INSERT INTO other VALUES (zeroblob(3500))`)
	}
	exec(`ROLLBACK`)
	if err := db.Open(); err != nil {
		t.Fatal(err)
	} else if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	reopen(t, db, func() {
		exec(`INSERT INTO t VALUES (99999)`)
		exec(`PRAGMA wal_checkpoint(PASSIVE)`)
	})
	if exec, err := db.newSyncExecutor(t.Context()); err != nil {
		t.Fatal(err)
	} else if info, err := db.verifyWithExecutor(t.Context(), exec); err != nil {
		t.Fatal(err)
	} else if info.offset != WALHeaderSize || info.snapshotting {
		t.Fatalf("test setup: offset %d, full copy %v", info.offset, info.snapshotting)
	}
	once(db, "sync", func() { exec(otherRow) })
	requireSameRows(t, db)
}

// The WAL restarts after the last sync. A snapshot holds only what that sync
// saw, or a restore to its transaction, or to one soon after, has later rows.
func TestDB_ForgetWAL_SnapshotAfterRestart(t *testing.T) {
	db, exec := newForgetWALTest(t)
	exec(`CREATE TABLE later (id INTEGER PRIMARY KEY)`)
	for range 30 {
		exec(otherRow)
	}
	if err := db.SyncAndWait(t.Context()); err != nil {
		t.Fatal(err)
	}
	pos, err := db.Pos()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.execCheckpoint(t.Context(), CheckpointModePassive); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO t VALUES (99999)`)
	exec(`INSERT INTO later VALUES (1)`)
	if _, err := db.Snapshot(t.Context()); err != nil {
		t.Fatal(err)
	}
	db.MaxSyncWALBytes = 1 // one transaction in each file
	requireSameRows(t, db)

	for i, want := range []string{"0 0", "1 0", "1 1"} {
		out := filepath.Join(t.TempDir(), "restored")
		opt := NewRestoreOptions()
		opt.OutputPath, opt.TXID, opt.IntegrityCheck = out, pos.TXID+ltx.TXID(i), IntegrityCheckFull
		if err := db.Replica.Restore(t.Context(), opt); err != nil {
			t.Fatal(err)
		}
		var got string
		if err := openReadLockApp(t, out).QueryRow(`SELECT (SELECT COUNT(*) FROM t WHERE id = 99999) || ' ' || (SELECT COUNT(*) FROM later)`).Scan(&got); err != nil {
			t.Fatal(err)
		} else if got != want {
			t.Errorf("restore of txid %s has later rows: %q, want %q", opt.TXID, got, want)
		}
	}
}

// A first sync that ends exactly at MaxSyncWALBytes has read the whole WAL.
func TestDB_ForgetWAL_FirstSyncEndsAtLimit(t *testing.T) {
	db, exec := newForgetWALTest(t)
	reopen(t, db, func() { exec(`INSERT INTO other VALUES (zeroblob(30000))`) })
	db.MaxSyncWALBytes = 5 * int64(WALFrameHeaderSize+4096)
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	} else if _, err := db.Snapshot(t.Context()); err != nil {
		t.Fatal(err)
	}
	requireSameRows(t, db)
}

// A forgotten offset must not count for the size of the WAL either.
func TestDB_ForgetWAL_StaleSize(t *testing.T) {
	db, exec := newForgetWALTest(t)
	reopen(t, db, func() {
		db.TruncatePageN = 10 // the WAL was longer than this, and is not any more
		exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
		exec(otherRow)
	})
	once(db, "checkpoint", func() { t.Error("checkpoint of a small WAL") })
	requireSameRows(t, db)
}

// Without local files there is no position that a snapshot could be labeled with.
func TestDB_ForgetWAL_SnapshotAfterReset(t *testing.T) {
	db, _ := newForgetWALTest(t)
	if err := db.ResetLocalState(t.Context()); err != nil {
		t.Fatal(err)
	} else if _, err := db.Snapshot(t.Context()); !errors.Is(err, ErrDBNotReady) {
		t.Fatalf("expected ErrDBNotReady, got %v", err)
	}
	requireSameRows(t, db)
}
