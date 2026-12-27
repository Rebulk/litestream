package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	filereplica "github.com/benbjohnson/litestream/file"
)

// storage serves folders of Litestream's file replicas as a bucket.
type storage struct {
	mu      sync.Mutex
	dirs    map[string]string // database to folder
	methods map[string]int
	denied  string // no access to this database
	onGet   func()
}

func (s *storage) keys() (keys []string) {
	for db, dir := range s.dirs {
		files, _ := filepath.Glob(filepath.Join(dir, "ltx", "*", "*.ltx"))
		for _, f := range files {
			level, _ := strconv.Atoi(filepath.Base(filepath.Dir(f)))
			keys = append(keys, fmt.Sprintf("%s/%04x/%s", db, level, filepath.Base(f)))
		}
	}
	sort.Strings(keys)
	return keys
}

func (s *storage) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.methods[r.Method]++
	s.mu.Unlock() // the program reads many files at the same time
	key := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/bucket"), "/")
	q := r.URL.Query()
	if s.denied != "" && strings.Contains(key, s.denied) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `<Error><Code>AccessDenied</Code></Error>`)
		return
	}
	if key == "" {
		type content struct {
			Key  string
			Size int64
			// S3 sends more; nothing else is used
			LastModified string
		}
		var out struct {
			XMLName        xml.Name `xml:"ListBucketResult"`
			Contents       []content
			CommonPrefixes []struct{ Prefix string }
		}
		seen := map[string]bool{}
		for _, k := range s.keys() {
			prefix := q.Get("prefix")
			if !strings.HasPrefix(k, prefix) || k <= q.Get("start-after") {
				continue
			}
			if q.Get("delimiter") != "" {
				if dir, _, ok := strings.Cut(k[len(prefix):], "/"); ok {
					if !seen[dir] {
						seen[dir] = true
						out.CommonPrefixes = append(out.CommonPrefixes, struct{ Prefix string }{prefix + dir + "/"})
					}
					continue
				}
			}
			fi, _ := os.Stat(s.path(k))
			out.Contents = append(out.Contents, content{k, fi.Size(), fi.ModTime().UTC().Format("2006-01-02T15:04:05Z")})
		}
		w.Header().Set("Content-Type", "application/xml")
		_ = xml.NewEncoder(w).Encode(out)
		return
	}
	if s.onGet != nil && r.Header.Get("Range") == "" {
		s.onGet()
	}
	if _, err := os.Stat(s.path(key)); err != nil {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code></Error>`)
		return
	}
	http.ServeFile(w, r, s.path(key))
}

func (s *storage) path(key string) string {
	parts := strings.Split(key, "/")
	n := len(parts)
	level, _ := strconv.ParseInt(parts[n-2], 16, 32)
	return filepath.Join(s.dirs[strings.Join(parts[:n-2], "/")], "ltx", strconv.Itoa(int(level)), parts[n-1])
}

// backup is a database with a replica in a folder.
type backup struct {
	t   *testing.T
	db  *litestream.DB
	app *sql.DB
	dir string
}

func newBackup(t *testing.T) *backup {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db")
	app, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(wal)")
	if err != nil {
		t.Fatal(err)
	}
	app.SetMaxOpenConns(1)
	b := &backup{t: t, app: app, dir: t.TempDir()}
	b.exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, pad BLOB)`)
	b.exec(`CREATE INDEX tv ON t (v)`)
	b.exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 300) INSERT INTO t SELECT i, 0, randomblob(2000) FROM n`)
	b.db = litestream.NewDB(path)
	b.db.MonitorInterval = 0
	b.db.Replica = litestream.NewReplicaWithClient(b.db, filereplica.NewReplicaClient(b.dir))
	b.db.Replica.MonitorEnabled = false
	if err := b.db.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.db.Close(context.Background()); _ = app.Close() })
	b.sync()
	return b
}

func (b *backup) exec(query string) {
	b.t.Helper()
	if _, err := b.app.Exec(query); err != nil {
		b.t.Fatal(err)
	}
}

func (b *backup) sync() {
	b.t.Helper()
	if err := b.db.SyncAndWait(context.Background()); err != nil {
		b.t.Fatal(err)
	}
}

// save changes some rows and backs them up.
func (b *backup) save(n int) {
	b.exec(fmt.Sprintf(`UPDATE t SET v = %d, pad = randomblob(1900 + %d) WHERE id %% 7 = %d`, n, n, n%7))
	b.sync()
}

// copy makes a scheduled copy and returns its file name.
func (b *backup) copy() string {
	b.t.Helper()
	info, err := b.db.Snapshot(context.Background())
	if err != nil {
		b.t.Fatal(err)
	}
	return filepath.Join(b.dir, "ltx", strconv.Itoa(litestream.SnapshotLevel), ltx.FormatFilename(info.MinTXID, info.MaxTXID))
}

// merge puts all small files into one and deletes them, as retention does.
func (b *backup) merge() {
	b.t.Helper()
	if _, err := b.db.Compact(context.Background(), 1); err != nil {
		b.t.Fatal(err)
	}
	b.remove(0, "*")
}

func (b *backup) remove(level int, pattern string) {
	b.t.Helper()
	files, _ := filepath.Glob(filepath.Join(b.dir, "ltx", strconv.Itoa(level), pattern))
	if len(files) == 0 {
		b.t.Fatalf("test setup: no file %s at level %d", pattern, level)
	}
	for _, f := range files {
		_ = os.Remove(f)
	}
}

// rewrite changes pages of a file and gives it valid checksums again, as a
// copy that was read from a restarted log has them.
func rewrite(t *testing.T, name string, change func(pgno uint32, data []byte)) {
	t.Helper()
	old, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	dec := ltx.NewDecoder(bytes.NewReader(old))
	if err := dec.DecodeHeader(); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	enc, _ := ltx.NewEncoder(&out)
	if err := enc.EncodeHeader(dec.Header()); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, dec.Header().PageSize)
	for {
		var hdr ltx.PageHeader
		if err := dec.DecodePage(&hdr, data); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		change(hdr.Pgno, data)
		if err := enc.EncodePage(ltx.PageHeader{Pgno: hdr.Pgno}, data); err != nil {
			t.Fatal(err)
		}
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	} else if err := os.WriteFile(name, out.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
}

func pages(t *testing.T, name string) map[uint32][]byte {
	m := map[uint32][]byte{}
	b, _ := os.ReadFile(name)
	dec := ltx.NewDecoder(bytes.NewReader(b))
	if err := dec.DecodeHeader(); err != nil {
		t.Fatal(err)
	}
	for {
		var hdr ltx.PageHeader
		data := make([]byte, dec.Header().PageSize)
		if err := dec.DecodePage(&hdr, data); err != nil {
			return m
		}
		m[hdr.Pgno] = data
	}
}

// checkAll runs the program against the backups.
func checkAll(t *testing.T, s *storage, args ...string) (int, string) {
	t.Helper()
	srv := httptest.NewServer(s)
	defer srv.Close()
	if s.methods == nil {
		s.methods = map[string]int{}
	}
	t.Setenv("AWS_ACCESS_KEY_ID", "id-in-the-log")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "key-in-the-log")
	var out bytes.Buffer
	code := run(append([]string{"-bucket", "bucket", "-endpoint", srv.URL, "-no-memory-limit"}, args...), &out)
	t.Logf("exit %d\n%s", code, out.String())
	for m := range s.methods {
		if m != http.MethodGet && m != http.MethodHead {
			t.Errorf("the program sent %s", m)
		}
	}
	if strings.Contains(out.String(), "in-the-log") {
		t.Error("the program printed the login")
	}
	return code, out.String()
}

func requireResult(t *testing.T, b *backup, code int, want ...string) string {
	t.Helper()
	got, out := checkAll(t, &storage{dirs: map[string]string{"v2/tenants/a": b.dir}})
	if got != code {
		t.Errorf("exit code %d, want %d", got, code)
	}
	for _, s := range want {
		if !strings.Contains(out, s) {
			t.Errorf("missing %q", s)
		}
	}
	return out
}

func TestCheck_Good(t *testing.T) {
	t.Run("Exact", func(t *testing.T) {
		b := newBackup(t)
		b.copy()
		for i := range 9 {
			b.save(i)
		}
		b.copy()
		requireResult(t, b, exitGood, "SAME ", "different=0", "integrity=ok")
	})
	// Unused pages, a smaller file and pages that never went through the log.
	t.Run("FreePagesAndVacuum", func(t *testing.T) {
		b := newBackup(t)
		b.copy()
		b.exec(`DELETE FROM t WHERE id > 40`)
		b.sync()
		b.save(1)
		b.copy()
		requireResult(t, b, exitGood, "SAME ")
		b.exec(`VACUUM`)
		b.sync()
		b.save(2)
		b.copy()
		requireResult(t, b, exitGood, "SAME ")
		b.exec(`BEGIN; CREATE TABLE u AS SELECT randomblob(3000) FROM t a, t b LIMIT 900; DROP TABLE u; CREATE TABLE v (x); COMMIT`)
		b.sync()
		b.save(3)
		b.copy()
		requireResult(t, b, exitGood, "SAME ")
	})
	// Nobody wrote to the database for a long time.
	t.Run("OldCopy", func(t *testing.T) {
		b := newBackup(t)
		b.copy()
		b.save(1)
		name := b.copy()
		at := time.Now().Add(-10 * 24 * time.Hour)
		if err := os.Chtimes(name, at, at); err != nil {
			t.Fatal(err)
		}
		requireResult(t, b, exitGood, "SAME ", "made="+at.UTC().Format("2006-01-02T"))
	})
	// Without an older copy the change files may still go back to the start.
	t.Run("OnlyCopy", func(t *testing.T) {
		b := newBackup(t)
		b.save(1)
		b.save(2)
		b.copy()
		requireResult(t, b, exitGood, "SAME ")
	})
}

// The copy was made at X, and the files around X were merged into one.
func TestCheck_InsideMergedFile(t *testing.T) {
	newMerged := func(t *testing.T) (*backup, string) {
		b := newBackup(t)
		b.copy()
		b.merge()
		b.save(1)
		name := b.copy()
		b.save(2)
		b.merge()
		return b, name
	}
	t.Run("Good", func(t *testing.T) {
		b, _ := newMerged(t)
		requireResult(t, b, exitTell, "SAME-AT-Y ", " y=", "changed-between=", "different=0")
	})
	t.Run("Damaged", func(t *testing.T) {
		b, name := newMerged(t)
		merged := map[uint32]bool{}
		files, _ := filepath.Glob(filepath.Join(b.dir, "ltx", "1", "*"))
		sort.Strings(files)
		for pgno := range pages(t, files[len(files)-1]) {
			merged[pgno] = true
		}
		n := 0
		rewrite(t, name, func(pgno uint32, data []byte) {
			if !merged[pgno] && data[0] == 0x0d && n < 3 { // a page with rows
				data[len(data)-1]++
				n++
			}
		})
		if n != 3 {
			t.Fatal("test setup: every page is in the merged file")
		}
		requireResult(t, b, exitBad, "DIFFERS ", "different=3")
	})
}

func TestCheck_Damaged(t *testing.T) {
	newPair := func(t *testing.T) (b *backup, older, newer string) {
		b = newBackup(t)
		older = b.copy()
		b.save(1)
		b.save(2)
		return b, older, b.copy()
	}
	// Pages of an older commit: every structure is right, the rows are not.
	t.Run("Silent", func(t *testing.T) {
		b := newBackup(t)
		b.exec(`UPDATE t SET pad = zeroblob(2000)`)
		b.sync()
		older := b.copy()
		b.exec(`UPDATE t SET pad = CAST(replace(hex(zeroblob(1000)), '0', 'x') AS BLOB)`)
		b.sync()
		newer := b.copy()
		old, n := pages(t, older), 0
		rewrite(t, newer, func(pgno uint32, data []byte) {
			if data[0] == 0x0d && pgno > 50 && n < 4 {
				copy(data, old[pgno])
				n++
			}
		})
		requireResult(t, b, exitBad, "DIFFERS ", "different=4", "integrity=ok")
	})
	t.Run("Loud", func(t *testing.T) {
		b, _, newer := newPair(t)
		rewrite(t, newer, func(pgno uint32, data []byte) {
			if pgno > 20 && pgno < 30 {
				clear(data)
			}
		})
		requireResult(t, b, exitBad, "BAD ", "integrity=")
	})
	t.Run("NotDecodable", func(t *testing.T) {
		b, _, newer := newPair(t)
		data, _ := os.ReadFile(newer)
		data[len(data)/2]++
		_ = os.WriteFile(newer, data, 0o600)
		requireResult(t, b, exitBad, "BAD ", "cannot be decoded")
	})
	t.Run("OlderCopy", func(t *testing.T) {
		b, older, _ := newPair(t)
		rewrite(t, older, func(pgno uint32, data []byte) {
			if pgno > 20 && pgno < 40 {
				clear(data)
			}
		})
		requireResult(t, b, exitBad, "OLDER-BAD ", "integrity=ok")
	})
	t.Run("StopsUnlessKeepGoing", func(t *testing.T) {
		b, _, newer := newPair(t)
		rewrite(t, newer, func(pgno uint32, data []byte) { data[len(data)-1]++ })
		good := newBackup(t)
		good.copy()
		dirs := map[string]string{"v2/primary": b.dir, "v2/tenants/a": good.dir}
		if _, out := checkAll(t, &storage{dirs: dirs}); !strings.Contains(out, "checked 1 of 2") {
			t.Error("did not stop")
		}
		if code, out := checkAll(t, &storage{dirs: dirs}, "-keep-going"); code != exitBad || !strings.Contains(out, "checked 2 of 2") {
			t.Error("did not go on")
		}
	})
}

func TestCheck_CannotTell(t *testing.T) {
	t.Run("NoOlderCopy", func(t *testing.T) {
		b := newBackup(t)
		b.save(1)
		b.save(2)
		b.copy()
		b.remove(0, "0000000000000001-*")
		requireResult(t, b, exitTell, "CANNOT-TELL ", "no older copy")
	})
	t.Run("Hole", func(t *testing.T) {
		b := newBackup(t)
		b.copy()
		for i := range 5 {
			b.save(i)
		}
		b.copy()
		b.remove(0, "0000000000000004-*")
		requireResult(t, b, exitTell, "CANNOT-TELL ", "a hole in the change files after transaction 3")
	})
	t.Run("NoCopy", func(t *testing.T) {
		requireResult(t, newBackup(t), exitTell, "CANNOT-TELL ", "no scheduled copy")
	})
	t.Run("NoIntegrity", func(t *testing.T) {
		b := newBackup(t)
		b.copy()
		b.save(1)
		b.copy()
		code, out := checkAll(t, &storage{dirs: map[string]string{"v2/a": b.dir}}, "-no-integrity")
		if code != exitGood || !strings.Contains(out, "SAME ") || !strings.Contains(out, "integrity=skipped") {
			t.Error("unexpected result")
		}
	})
}

// Without room for the database the pages are still compared.
func TestCheck_TooLittleMemory(t *testing.T) {
	b := newBackup(t)
	b.exec(`WITH RECURSIVE n(i) AS (SELECT 1000 UNION ALL SELECT i+1 FROM n WHERE i < 9000) INSERT INTO t SELECT i, 0, randomblob(2000) FROM n`)
	b.sync()
	b.copy()
	b.save(1)
	b.copy()
	srv := httptest.NewServer(&storage{dirs: map[string]string{"v2/a": b.dir}, methods: map[string]int{}})
	defer srv.Close()
	t.Setenv("AWS_ACCESS_KEY_ID", "x")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "x")
	bucket, err := newBucket("bucket", "us-east-1", srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		spare     int64
		integrity string
	}{{70 << 20, "skipped"}, {300 << 20, "ok"}} { // the database has 16 MB
		opt := options{integrity: true, room: roomWithin(rss() + tt.spare)}
		if res, err := check(t.Context(), bucket, "v2/a", opt); err != nil {
			t.Fatal(err)
		} else if res.verdict != same || res.integrity != tt.integrity || (res.reason != "") != (tt.integrity == "skipped") {
			t.Errorf("%d MB to spare: %+v", tt.spare>>20, res)
		}
	}
}

func TestLogin(t *testing.T) {
	b, c := newBackup(t), newBackup(t)
	b.copy()
	dirs := map[string]string{"v2/primary": b.dir, "v2/tenants/c": c.dir}
	if code, out := checkAll(t, &storage{dirs: dirs}, "-login", "-expect", "2"); code != exitGood || !strings.Contains(out, "2 databases can be listed and read") || !strings.Contains(out, "v2/tenants/c") {
		t.Error("login check failed")
	}
	if code, out := checkAll(t, &storage{dirs: dirs}, "-expect", "3"); code != exitSetup || !strings.Contains(out, "expected 3 databases") || strings.Contains(out, "checked") {
		t.Error("wrong number was accepted")
	}
	if code, out := checkAll(t, &storage{dirs: dirs, denied: "tenants/c/"}); code != exitSetup || !strings.Contains(out, "v2/tenants/c cannot be read: storage says AccessDenied") {
		t.Error("unreadable database was accepted")
	}
	if code, out := checkAll(t, &storage{dirs: dirs}, "-only", "v2/primary"); !strings.Contains(out, "checked 1 of 1") {
		t.Errorf("-only: exit code %d", code)
	}

	t.Setenv("AWS_ACCESS_KEY_ID", "")
	var out bytes.Buffer
	if code := run([]string{"-bucket", "bucket", "-no-memory-limit"}, &out); code != exitSetup || !strings.Contains(out.String(), "AWS_ACCESS_KEY_ID") {
		t.Error("ran without a login")
	}
}

func TestStopFile(t *testing.T) {
	b := newBackup(t)
	b.copy()
	b.save(1)
	b.copy()
	stop := filepath.Join(t.TempDir(), "stop")
	s := &storage{dirs: map[string]string{"v2/a": b.dir}}
	s.onGet = func() { // during the comparison, until the file is noticed
		_ = os.WriteFile(stop, nil, 0o600)
		time.Sleep(time.Second)
	}
	if code, out := checkAll(t, s, "-stop-file", stop); code != exitSetup || !strings.Contains(out, "STOPPED: while checking v2/a") {
		t.Error("did not stop")
	}
}

// The client itself refuses to write, whatever the login may do.
func TestReadOnlyTransport(t *testing.T) {
	for _, method := range []string{"PUT", "POST", "DELETE", "PATCH"} {
		u, _ := url.Parse("http://127.0.0.1:1/")
		_, err := readOnlyTransport{http.DefaultTransport}.RoundTrip(&http.Request{Method: method, URL: u})
		if err == nil || !strings.Contains(err.Error(), "only reads") {
			t.Errorf("%s: %v", method, err)
		}
	}
}
