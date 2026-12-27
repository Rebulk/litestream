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

func main() { os.Exit(run(os.Args[1:], os.Stdout)) }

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
		if err := canRead(ctx, b, db); err != nil {
			return fail("%s cannot be read: %s", db, b.explain(err))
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

	opt := options{
		integrity: !*noIntegrity,
		stopped: func() error {
			if *stopFile != "" {
				if _, err := os.Stat(*stopFile); err == nil {
					return errors.New("stop file found")
				}
			}
			return nil
		},
		room: roomWithin(limit),
	}

	started, code, checked, count := time.Now(), exitGood, 0, map[string]int{}
	fmt.Fprintf(w, "started %s\n", started.UTC().Format(time.RFC3339))
	for _, db := range dbs {
		if err := errors.Join(ctx.Err(), opt.stopped()); err != nil {
			code = max(code, fail("%s", err))
			break
		}
		t, read := time.Now(), b.read.Load()
		var res result
		for range 2 {
			res, err = check(ctx, b, db, opt)
			// Look again if a file is missing: it may have been merged just now.
			var api smithy.APIError
			if !res.hole && (!errors.As(err, &api) || api.ErrorCode() != "NoSuchKey") {
				break
			}
		}
		if ctx.Err() != nil || opt.stopped() != nil {
			code = max(code, fail("while checking %s", db))
			break
		}
		var broken *badFile
		if errors.As(err, &broken) {
			res.verdict, res.reason = olderBad, "the older copy or a change file cannot be decoded"
			if broken.f.level == litestream.SnapshotLevel && broken.f.max == res.x {
				res.verdict, res.reason = bad, "the copy cannot be decoded"
			}
		} else if err != nil {
			res.verdict, res.reason = cannotTell, b.explain(err)
		}
		checked++
		count[res.verdict]++
		report(w, db, res, time.Since(t), b.read.Load()-read)
		debug.FreeOSMemory()

		switch res.verdict {
		case same:
			if opt.integrity && res.integrity != "ok" {
				code = max(code, exitTell)
			}
		case sameLater, cannotTell:
			code = max(code, exitTell)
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

// roomWithin tells whether a database fits into the limit, with 64 MB to spare.
func roomWithin(limit int64) func(need int64) error {
	return func(need int64) error {
		if used := rss() + 64<<20; limit != 0 && need > limit-used {
			return fmt.Errorf("integrity_check needs a memory limit of %d MB", (used+need)>>20+1)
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

// canRead lists the copies of a database and reads the start of the newest one,
// or of a change file if there is no copy.
func canRead(ctx context.Context, b *bucket, db string) error {
	for _, level := range []int{litestream.SnapshotLevel, 0, 1, 2, 3} {
		files, err := b.files(ctx, db, level, 0, ltx.TXID(1<<63))
		if err != nil {
			return err
		} else if len(files) == 0 {
			continue
		}
		f := files[len(files)-1]
		rd, err := opener{b, db}.OpenLTXFile(ctx, f.level, f.min, f.max, 0, ltx.HeaderSize)
		if err != nil {
			return err
		}
		defer rd.Close()
		return ltx.NewDecoder(rd).DecodeHeader()
	}
	return errors.New("it has no files")
}

// memoryLimit returns the limit of the control group this program runs in. It
// fails without a limit, or if the memory could be swapped to disk.
func memoryLimit() (limit int64, err error) {
	self, _ := os.ReadFile("/proc/self/cgroup")
	_, group, ok := strings.Cut(strings.TrimSpace(string(self)), "0::")
	if !ok {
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
