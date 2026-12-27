// Command check-copies checks the scheduled full copies that Litestream stored,
// by building the same transaction a second way: from the copy before it and
// the change files. It compares every page and runs integrity_check.
//
// It reads the bucket and nothing else. It writes no file, needs nothing from
// the server that made the backups, and repairs nothing. See README.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/aws/smithy-go"
	"github.com/superfly/ltx"
	"golang.org/x/sys/unix"
	_ "modernc.org/sqlite"

	"github.com/benbjohnson/litestream"
)

// Exit codes.
const (
	exitGood  = 0
	exitBad   = 1 // at least one copy is wrong
	exitTell  = 2 // none is wrong, but not all could be checked completely
	exitSetup = 3 // nothing, or not everything, was checked
)

func main() {
	// A crash must not write the memory or a stack trace anywhere. The memory
	// has databases in it.
	_ = syscall.Setrlimit(syscall.RLIMIT_CORE, &syscall.Rlimit{})
	_ = unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0)
	debug.SetTraceback("none")
	os.Exit(run(os.Args[1:], os.Stdout))
}

// worse returns the exit code after another result. A wrong copy stays the most
// important one.
func worse(code, next int) int {
	order := map[int]int{exitGood: 0, exitTell: 1, exitSetup: 2, exitBad: 3}
	if order[next] > order[code] {
		return next
	}
	return code
}

func run(args []string, w io.Writer) int {
	fs := flag.NewFlagSet("check-copies", flag.ContinueOnError)
	name := fs.String("bucket", "", "name of the bucket")
	region := fs.String("region", "us-east-1", "region of the bucket")
	endpoint := fs.String("endpoint", "", "only for storage other than AWS")
	prefix := fs.String("prefix", "v2", "folder in the bucket with the databases")
	expect := fs.Int("expect", 0, "stop unless exactly this many databases can be listed and read")
	only := fs.String("only", "", "check only this database, as printed by -login")
	login := fs.Bool("login", false, "only check that every database can be listed and read")
	keepGoing := fs.Bool("keep-going", false, "go on after a wrong copy")
	noIntegrity := fs.Bool("no-integrity", false, "only compare pages: needs little memory for any size")
	stopFile := fs.String("stop-file", "", "stop when this file appears")
	noLimit := fs.Bool("no-memory-limit", false, "run without a memory limit (tests only)")
	if err := fs.Parse(args); err != nil {
		return exitSetup
	}
	fail := func(format string, a ...any) int {
		fmt.Fprintf(w, "STOPPED: "+format+"\n", a...)
		return exitSetup
	}
	if *name == "" || fs.NArg() != 0 {
		return fail("-bucket is needed; see -help")
	}

	limit, err := memoryLimit()
	if err != nil && !*noLimit {
		return fail("%s. Start it with systemd-run, see README.md", err)
	}
	runtime.GOMAXPROCS(min(2, runtime.NumCPU()))
	debug.SetMemoryLimit(100 << 20) // a goal for Go's part; the images are not part of it
	debug.SetGCPercent(50)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer cancel()
	if *stopFile != "" {
		go func() {
			for ctx.Err() == nil {
				if _, err := os.Stat(*stopFile); err == nil {
					cancel()
				}
				time.Sleep(200 * time.Millisecond)
			}
		}()
	}
	b, err := newBucket(*name, *region, *endpoint)
	if err != nil {
		return fail("%s", err)
	}

	// First: can this login see everything?
	dbs, err := b.databases(ctx, *prefix)
	if err != nil {
		return fail("cannot list the databases: %s", b.explain(err))
	} else if len(dbs) == 0 {
		return fail("no databases found")
	}
	for _, db := range dbs {
		if empty, err := canRead(ctx, b, db); err != nil {
			return fail("%s cannot be read: %s", db, b.explain(err))
		} else if empty {
			fmt.Fprintf(w, "%s has only empty files\n", db)
		}
	}
	fmt.Fprintf(w, "login: %d databases can be listed and read\n", len(dbs))
	if *expect != 0 && len(dbs) != *expect {
		return fail("expected %d databases", *expect)
	}
	if *login {
		for _, db := range dbs {
			fmt.Fprintln(w, db)
		}
		return exitGood
	}
	if *only != "" {
		var found bool
		for _, db := range dbs {
			found = found || db == *only
		}
		if !found {
			return fail("no database %q", *only)
		}
		dbs = []string{*only}
	}

	opt := options{integrity: !*noIntegrity, room: roomWithin(limit)}
	started, code, checked, count := time.Now(), exitGood, 0, map[string]int{}
	fmt.Fprintf(w, "started %s\n", started.UTC().Format(time.RFC3339))
	for _, db := range dbs {
		if ctx.Err() != nil {
			code = worse(code, fail("before checking %s", db))
			break
		}
		t, read := time.Now(), b.read.Load()
		var res result
		for try := range 2 {
			if try > 0 {
				select {
				case <-ctx.Done():
				case <-time.After(2 * time.Second):
				}
			}
			res, err = checkSafely(ctx, b, db, opt)
			// Look again if a file is missing: it may have been merged just now,
			// or not be uploaded yet.
			var api smithy.APIError
			if !res.hole && (!errors.As(err, &api) || api.ErrorCode() != "NoSuchKey") {
				break
			}
		}
		if ctx.Err() != nil {
			code = worse(code, fail("while checking %s", db))
			break
		}
		if err != nil {
			res.verdict, res.reason = cannotTell, b.explain(err)
		}
		checked++
		count[res.verdict]++
		report(w, db, res, time.Since(t), b.read.Load()-read)
		debug.FreeOSMemory()

		switch res.verdict {
		case same:
			if opt.integrity && res.integrity != "ok" {
				code = worse(code, exitTell)
			}
		case sameLater, cannotTell:
			code = worse(code, exitTell)
		default:
			if code = exitBad; !*keepGoing {
				fmt.Fprintf(w, "stopped after a wrong copy; -keep-going goes on\n")
				goto done
			}
		}
	}
done:
	fmt.Fprintf(w, "ended %s\n", time.Now().UTC().Format(time.RFC3339))
	for _, verdict := range []string{same, sameLater, cannotTell, differs, olderBad, bad} {
		if count[verdict] > 0 {
			fmt.Fprintf(w, "%s %d, ", verdict, count[verdict])
		}
	}
	fmt.Fprintf(w, "checked %d of %d databases in %.0f s, read %d MB in %d reads and %d lists, highest memory %d MB\n",
		checked, len(dbs), time.Since(started).Seconds(), b.read.Load()>>20, b.gets.Load(), b.lists.Load(), peak()>>20)
	return code
}

// checkSafely turns a panic into an error, so that one database cannot end the
// run. The panic is not printed: it could have contents in it.
func checkSafely(ctx context.Context, b *bucket, db string, opt options) (res result, err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("this program failed on it, please report that")
		}
	}()
	return check(ctx, b, db, opt)
}

// roomWithin tells whether a database fits into the limit. The library's lists
// of pages grow with the database: with 1.4 GB all else needed 121 MB.
func roomWithin(limit int64) func(need int64) error {
	return func(need int64) error {
		if all := rss() + need + need/16 + 64<<20; limit != 0 && all > limit {
			return fmt.Errorf("integrity_check needs a memory limit of %d MB", all>>20+1)
		}
		return nil
	}
}

// report prints names of databases and numbers, never contents.
func report(w io.Writer, db string, r result, d time.Duration, read int64) {
	fmt.Fprintf(w, "%-11s %s", r.verdict, db)
	if r.x != 0 {
		fmt.Fprintf(w, " x=%d", r.x)
		if r.y != r.x {
			fmt.Fprintf(w, " y=%d changed-between=%d", r.y, r.between)
		}
		fmt.Fprintf(w, " made=%s", r.copied.Format("2006-01-02T15:04Z"))
	}
	fmt.Fprintf(w, " pages=%d different=%d", r.pages, r.different)
	if r.free > 0 {
		fmt.Fprintf(w, " different-unused=%d", r.free)
	}
	if r.counters {
		fmt.Fprintf(w, " different-counters=yes")
	}
	fmt.Fprintf(w, " integrity=%s files=%d size=%dMB read=%dMB seconds=%.1f", strings.ReplaceAll(r.integrity, " ", "-"), r.files, r.imageMB, read>>20, d.Seconds())
	if r.reason != "" {
		fmt.Fprintf(w, " (%s)", r.reason)
	}
	fmt.Fprintln(w)
}

// canRead lists the files of a database and reads the start of a copy and of a
// change file. What is in them does not matter here: a damaged one is for check
// to report. It returns true if there are files, but nothing is in any of them.
func canRead(ctx context.Context, b *bucket, db string) (empty bool, err error) {
	var read int
	for _, level := range []int{litestream.SnapshotLevel, 3, 2, 1, 0} {
		files, err := b.files(ctx, db, level, 0, ltx.TXID(1<<63))
		if err != nil {
			return false, err
		}
		for i := len(files) - 1; i >= 0; i-- {
			f := files[i]
			if f.size == 0 {
				empty = true // there is nothing to read in it
				continue
			}
			rd, err := opener{b, db}.OpenLTXFile(ctx, f.level, f.min, f.max, 0, min(f.size, ltx.HeaderSize))
			if err != nil {
				return false, err
			}
			_, err = io.Copy(io.Discard, rd)
			_ = rd.Close()
			if err != nil {
				return false, err
			}
			read++
			break
		}
		if read > 0 && level != litestream.SnapshotLevel {
			return false, nil
		}
	}
	if read == 0 && !empty {
		return false, errors.New("it has no files")
	}
	return read == 0, nil
}

// memoryLimit returns the limit of the control group this program runs in. It
// fails without a limit, or if the memory could be swapped to disk.
func memoryLimit() (limit int64, err error) {
	self, _ := os.ReadFile("/proc/self/cgroup")
	var group string
	for _, line := range strings.Split(string(self), "\n") {
		if s, ok := strings.CutPrefix(line, "0::"); ok {
			group = strings.TrimSpace(s)
		}
	}
	if group == "" {
		return 0, errors.New("no memory limit found")
	}
	noSwap := false
	for dir := path.Clean("/" + group); ; dir = path.Dir(dir) {
		read := func(name string) string {
			b, _ := os.ReadFile(path.Join("/sys/fs/cgroup", dir, name))
			return strings.TrimSpace(string(b))
		}
		if n, err := strconv.ParseInt(read("memory.max"), 10, 64); err == nil && (limit == 0 || n < limit) {
			limit = n
		}
		noSwap = noSwap || read("memory.swap.max") == "0"
		if dir == "/" {
			break
		}
	}
	if limit == 0 {
		return 0, errors.New("there is no memory limit")
	} else if !noSwap {
		return limit, errors.New("the memory could be swapped to disk")
	}
	return limit, nil
}

func status(key string) int64 {
	b, _ := os.ReadFile("/proc/self/status")
	_, s, _ := strings.Cut(string(b), key+":")
	var kb int64
	_, _ = fmt.Sscan(s, &kb)
	return kb << 10
}

func rss() int64  { return status("VmRSS") }
func peak() int64 { return status("VmHWM") }
