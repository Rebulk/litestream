package litestream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/superfly/ltx"
)

// newWALRestartedTest returns a synced DB with 300 rows in many pages, and an
// application connection. Row values are the number of the last update.
func newWALRestartedTest(t *testing.T) (*DB, func(query string)) {
	t.Helper()
	db, exec := newForgetWALTest(t)
	exec(`CREATE TABLE big (id INTEGER PRIMARY KEY, v INTEGER, pad BLOB)`)
	exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 300) INSERT INTO big SELECT i, 0, randomblob(3000) FROM n`)
	if err := db.SyncAndWait(t.Context()); err != nil {
		t.Fatal(err)
	}
	return db, exec
}

// copyWAL copies the whole WAL into the database file, as SQLite does by
// itself after a commit with more than 1,000 pages.
const copyWAL = `PRAGMA wal_checkpoint(PASSIVE)`

func update(n, from, to int) string {
	return fmt.Sprintf(`UPDATE big SET v = %d WHERE id BETWEEN %d AND %d`, n, from, to)
}

// requireSameValues restores txid and compares every row with want.
func requireSameValues(t *testing.T, db *DB, txid ltx.TXID, want string) {
	t.Helper()
	out := filepath.Join(t.TempDir(), "restored")
	opt := NewRestoreOptions()
	opt.OutputPath, opt.TXID, opt.IntegrityCheck = out, txid, IntegrityCheckFull
	if err := db.Replica.Restore(context.Background(), opt); err != nil {
		t.Fatalf("restore of txid %s: %v", txid, err)
	}
	if got := values(t, out); got != want {
		t.Fatalf("restore of txid %s differs", txid)
	}
}

func values(t *testing.T, path string) (s string) {
	t.Helper()
	if err := openReadLockApp(t, path).QueryRow(`SELECT GROUP_CONCAT(id || '=' || v) FROM (SELECT * FROM big ORDER BY id)`).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

// The ways to restart a WAL that was copied completely before the read lock
// was taken. The lock stops none of them.
var walRestarts = map[string][]string{
	"KeepsSize":  {update(3, 100, 180)}, // as a tool without journal_size_limit
	"Truncates":  {`PRAGMA journal_size_limit = 0`, update(3, 100, 180)},
	"Checkpoint": {`PRAGMA wal_checkpoint(TRUNCATE)`}, // leaves no header at all
}

// The WAL is restarted while a sync reads it. The sync must fail and leave
// nothing behind, and the next one must be right.
func TestDB_WALRestarted_Sync(t *testing.T) {
	for name, restart := range walRestarts {
		for _, full := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/full=%v", name, full), func(t *testing.T) {
				db, exec := newWALRestartedTest(t)
				reopen(t, db, func() {
					if full {
						exec(copyWAL) // the next write restarts the WAL
					}
					exec(update(1, 1, 200))
					exec(update(2, 150, 290))
					exec(copyWAL)
				})
				before, err := db.Pos()
				if err != nil {
					t.Fatal(err)
				}
				open := db.openLTXFile
				db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
					db.openLTXFile = open
					for _, query := range restart { // the pages to read are known now
						exec(query)
					}
					return open(name, flag, perm)
				}
				if err := db.Sync(t.Context()); err == nil {
					t.Fatal("the sync kept a file with overwritten pages")
				}
				if pos, err := db.Pos(); err != nil {
					t.Fatal(err)
				} else if pos != before {
					t.Fatalf("position moved from %s to %s", before, pos)
				}

				// The WAL cannot be restarted again, so one more try is enough.
				if err := db.SyncAndWait(t.Context()); err != nil {
					t.Fatal(err)
				}
				pos, err := db.Pos()
				if err != nil {
					t.Fatal(err)
				}
				requireSameValues(t, db, pos.TXID, values(t, db.Path()))
			})
		}
	}
}

// hookReader calls fn once after n bytes.
type hookReader struct {
	io.Reader
	n  int
	fn func()
}

func (r *hookReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if r.n -= n; r.n <= 0 && r.fn != nil {
		r.fn()
		r.fn = nil
	}
	return n, err
}

// snapshotHookClient calls fn while a snapshot is being uploaded.
type snapshotHookClient struct {
	ReplicaClient
	fn func()
}

func (c *snapshotHookClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	if level == SnapshotLevel && c.fn != nil {
		r = &hookReader{Reader: r, n: 100_000, fn: func() { c.fn(); c.fn = nil }}
	}
	return c.ReplicaClient.WriteLTXFile(ctx, level, minTXID, maxTXID, r)
}

// The WAL is restarted while a snapshot is uploaded, or after its position was
// taken and before the first read. The upload must fail, so that the store
// tries again, and no file may appear.
func TestDB_WALRestarted_Snapshot(t *testing.T) {
	for name, restart := range walRestarts {
		for _, when := range []string{"Uploading", "BeforeFirstRead"} {
			t.Run(name+"/"+when, func(t *testing.T) {
				db, exec := newWALRestartedTest(t)
				client := &snapshotHookClient{ReplicaClient: db.Replica.Client}
				db.Replica.Client = client
				reopen(t, db, func() {
					exec(update(1, 1, 200))
					exec(update(2, 150, 290))
					exec(copyWAL)
				})
				if err := db.SyncAndWait(t.Context()); err != nil {
					t.Fatal(err)
				}
				pos, err := db.Pos()
				if err != nil {
					t.Fatal(err)
				}
				want := values(t, db.Path())

				fn := func() {
					for _, query := range restart {
						exec(query)
					}
				}
				if when == "Uploading" {
					client.fn = fn
				} else {
					once(db, "snapshot", fn)
				}
				if _, err := db.Snapshot(t.Context()); !errors.Is(err, ErrDBNotReady) {
					t.Errorf("expected ErrDBNotReady, got %v", err)
				}
				if client.fn != nil {
					t.Fatal("test setup: nothing happened during the upload")
				}
				itr, err := db.Replica.Client.LTXFiles(t.Context(), SnapshotLevel, 0, false)
				if err != nil {
					t.Fatal(err)
				}
				defer itr.Close()
				if itr.Next() {
					t.Errorf("a refused snapshot is in the replica: %v", itr.Item())
				}
				if err := db.SyncAndWait(t.Context()); err != nil {
					t.Fatal(err)
				}
				if name != "Checkpoint" { // that one commits nothing
					if last, err := db.Pos(); err != nil {
						t.Fatal(err)
					} else if last == pos {
						t.Fatal("test setup: nothing was committed during the snapshot")
					}
				}
				if _, err := db.Snapshot(t.Context()); err != nil {
					t.Fatalf("the next try: %v", err)
				}
				requireSameValues(t, db, pos.TXID, want)
				requireSameValues(t, db, 0, values(t, db.Path()))
			})
		}
	}
}

// Writes that do not restart the WAL must not cost a second copy.
func TestDB_WALRestarted_OnlyThen(t *testing.T) {
	db, exec := newWALRestartedTest(t)
	reopen(t, db, func() {
		exec(copyWAL)
		exec(update(1, 1, 200)) // restarts the WAL, which is not copied after that
	})
	open := db.openLTXFile
	db.openLTXFile = func(name string, flag int, perm os.FileMode) (ltxStagingFile, error) {
		exec(update(2, 100, 180))
		return open(name, flag, perm)
	}
	if err := db.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	db.openLTXFile = open
	db.Replica.Client = &snapshotHookClient{ReplicaClient: db.Replica.Client, fn: func() { exec(update(3, 50, 60)) }}
	if _, err := db.Snapshot(t.Context()); err != nil {
		t.Fatal(err)
	} else if err := db.SyncAndWait(t.Context()); err != nil {
		t.Fatal(err)
	}
	requireSameValues(t, db, 0, values(t, db.Path()))
}
