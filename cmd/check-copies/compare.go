package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"syscall"
	"time"

	"github.com/superfly/ltx"
	"modernc.org/sqlite/vfs"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/internal"
)

// The verdicts, from best to worst. Only same and sameLater are good news.
const (
	same       = "SAME"        // equal at X, the transaction on the copy's label
	sameLater  = "SAME-AT-Y"   // equal at Y; X itself cannot be built a second way
	cannotTell = "CANNOT-TELL" // see the reason
	differs    = "DIFFERS"     // both pass integrity_check, but one of them is wrong
	olderBad   = "OLDER-BAD"   // the older copy or a change file is damaged, the copy is not
	bad        = "BAD"         // the copy cannot be restored, or fails integrity_check
)

type result struct {
	verdict, reason string
	hole            bool
	x, y            ltx.TXID
	copied          time.Time // when the copy under test was made
	pages           int       // pages of the database at Y
	both            int       // the size of the smaller one, if the two ways differ in size
	compared        int
	different       int  // pages that matter
	free            int  // different, but unused in both databases
	counters        bool // only the change counters of page 1 are different
	between         int  // pages written between X and Y, not provable at X
	files           int
	imageMB         int
	integrity       string // of the copy under test, brought forward to Y
	unused          [2]int // how many pages each way calls unused, from page 1
}

type options struct {
	integrity bool
	room      func(need int64) error // is there memory for the image?
}

// check builds the newest scheduled copy of db a second way, from the copy
// before it and the change files, and compares every page.
func check(ctx context.Context, b *bucket, db string, opt options) (res result, err error) {
	copies, err := b.files(ctx, db, litestream.SnapshotLevel, 0, ltx.TXID(1<<63))
	if err != nil {
		return res, err
	}
	if len(copies) == 0 {
		return result{verdict: cannotTell, reason: "no scheduled copy"}, nil
	}
	var test, older *file
	for i := range copies {
		if test == nil || copies[i].max > test.max {
			test = &copies[i]
		}
	}
	for i := range copies {
		if copies[i].max < test.max && (older == nil || copies[i].max > older.max) {
			older = &copies[i]
		}
	}
	res = result{x: test.max, y: test.max, copied: test.created, integrity: "not-run"}
	if test.size == 0 { // also if there is no second way
		res.verdict, res.reason = bad, "the copy is empty"
		return res, nil
	}

	route, reason, err := secondWay(ctx, b, db, older, test.max)
	if err != nil {
		return res, err
	} else if reason != "" {
		res.verdict, res.reason, res.hole = cannotTell, reason, true
		return res, nil
	}
	res.files = len(route) + 1
	res.y = route[len(route)-1].max

	img, diff, err := compare(ctx, b, db, test, route, &res, opt)
	defer img.free()
	var broken *badFile
	if errors.As(err, &broken) && broken.file == *test {
		res.verdict, res.reason = bad, "the copy "+broken.why
		return res, nil
	} else if errors.As(err, &broken) {
		return checkAlone(ctx, b, db, *test, res, broken, opt)
	} else if err != nil {
		return res, err
	}

	res.integrity = "skipped"
	var unused, unusedToo map[uint32]bool
	if img != nil {
		unused = img.unusedPages()
		if res.integrity, err = img.check(ctx); err != nil {
			return res, err
		}
		img.free()
	}
	ok := res.integrity == "ok" || res.integrity == "skipped"

	olderOK := "ok"
	if len(diff) > 0 && img != nil {
		second, _, err := compare(ctx, b, db, nil, route, &result{}, opt)
		defer second.free()
		if err != nil {
			return res, err
		}
		if second != nil {
			unusedToo = second.unusedPages()
			if olderOK, err = second.check(ctx); err != nil {
				return res, err
			}
		}
	}

	// A page matters unless it is unused on both ways. Without the images only
	// the number of unused pages is known. Page 1 is always in use, and a page
	// that only one of them has means that the sizes differ.
	for _, pgno := range diff {
		maybe := pgno > 1 && int(pgno) <= res.both
		if maybe && (unused == nil || unused[pgno]) && (unusedToo == nil || unusedToo[pgno]) {
			res.free++
		} else {
			res.different++
		}
	}
	unsure := unused == nil || unusedToo == nil
	if unsure && (res.different > 0 || res.free > min(res.unused[0], res.unused[1])) {
		res.different, res.free, unsure = len(diff), 0, false
	}

	switch {
	case !ok:
		res.verdict, res.reason = bad, "integrity_check: "+res.integrity
	case res.different > 0 && olderOK != "ok":
		res.verdict, res.reason = olderBad, "integrity_check of the second way: "+olderOK
	case res.different > 0:
		res.verdict, res.reason = differs, "one of the two ways is wrong"
	case unsure && res.free > 0:
		res.different, res.free = res.free, 0
		res.verdict, res.reason = cannotTell, "it is not known whether the different pages are in use; integrity_check would tell"
	case res.y != res.x:
		res.verdict = sameLater
	default:
		res.verdict = same
	}
	return res, nil
}

// checkAlone looks at the copy when the second way is broken, which says
// nothing about the copy itself.
func checkAlone(ctx context.Context, b *bucket, db string, test file, res result, broken *badFile, opt options) (result, error) {
	res.y, res.between, res.compared, res.counters = res.x, 0, 0, false
	img, _, err := compare(ctx, b, db, nil, []file{test}, &res, opt)
	defer img.free()
	var also *badFile
	if errors.As(err, &also) {
		res.verdict, res.reason = bad, "the copy "+also.why
		return res, nil
	} else if err != nil {
		return res, err
	}
	res.integrity = "skipped"
	if img != nil {
		if res.integrity, err = img.check(ctx); err != nil {
			return res, err
		} else if res.integrity != "ok" {
			res.verdict, res.reason = bad, "integrity_check: "+res.integrity
			return res, nil
		}
	}
	res.verdict = olderBad
	res.reason = fmt.Sprintf("the file for transactions %d to %d %s; the copy was only checked by itself", broken.min, broken.max, broken.why)
	return res, nil
}

// secondWay returns the files that lead to transaction x without the copy
// under test: the older copy, if there is one, and then change files. If x lies
// inside a merged file, the last file goes past it.
func secondWay(ctx context.Context, b *bucket, db string, older *file, x ltx.TXID) (route []file, reason string, err error) {
	var at ltx.TXID
	if older != nil {
		route, at = append(route, *older), older.max
	}

	// Merged files consist of whole smaller files, so the smaller file that
	// follows at does not begin before the merged one that contains it.
	var all []file
	var from ltx.TXID
	for level := litestream.SnapshotLevel - 1; level >= 0; level-- {
		a, err := b.files(ctx, db, level, from, x)
		if err != nil {
			return nil, "", err
		}
		for _, f := range a {
			if f.min <= at+1 && f.min > from {
				from = f.min
			}
			if f.max > at {
				all = append(all, f)
			}
		}
	}

	for at < x {
		var next *file
		for i := range all {
			f := &all[i]
			switch {
			case f.min > at+1 || f.max <= at:
			case next == nil,
				next.max > x && f.max < next.max, // the shortest way past x, or none
				next.max <= x && f.max <= x && f.max > next.max:
				next = f
			}
		}
		if next == nil && older == nil && len(route) == 0 {
			return nil, "no older copy, and the change files do not go back to the start", nil
		} else if next == nil {
			return nil, fmt.Sprintf("a hole in the change files after transaction %d", at), nil
		}
		route, at = append(route, *next), next.max
	}
	return route, "", nil
}

// source is one file that is read page by page. It accepts only what a restore
// accepts, because the library reads some broken files without an error.
type source struct {
	file
	rd   *reader
	dec  *ltx.Decoder
	pgno uint32 // 0 before the first and after the last page
	n    int64  // pages read
	data []byte
}

// badFile means that a file was read, but cannot be used for a restore.
type badFile struct {
	file
	why string
}

func (e *badFile) Error() string { return "a file " + e.why }

func (s *source) bad(format string, a ...any) error {
	return &badFile{s.file, fmt.Sprintf(format, a...)}
}

// decode calls the library, which panics on some broken files.
func (s *source) decode(fn func() error) (err error) {
	defer func() {
		if recover() != nil {
			err = s.bad("cannot be decoded")
		}
	}()
	if err := fn(); err == nil || err == io.EOF {
		return err
	} else if s.rd.err != nil {
		return s.rd.err // not read completely: says nothing about the file
	}
	return s.bad("cannot be decoded")
}

func (s *source) next() error {
	hdr := s.dec.Header()
	lock := ltx.LockPgno(hdr.PageSize)
	want := s.pgno + 1 // the next page of a complete database
	if want == lock {
		want++
	}

	// The library makes room for a page before it reads it, so a broken size
	// could take 4 GB.
	if size, err := s.rd.pageSize(); err != nil {
		return err
	} else if size > 2*int64(hdr.PageSize) {
		return s.bad("cannot be decoded")
	}
	var page ltx.PageHeader
	err := s.decode(func() error { return s.dec.DecodePage(&page, s.data) })
	if err == io.EOF {
		s.pgno = 0
		if hdr.IsSnapshot() && want <= hdr.Commit {
			return s.bad("ends before page %d of %d", want, hdr.Commit)
		}
		// Only a list of the pages follows. The library loads all that is left
		// into memory, which can be most of a file that is damaged here.
		if left := s.size - s.rd.n; left > 32*s.n+1<<20 {
			return s.bad("has %d bytes after its last page", left)
		}
		if err = s.decode(s.dec.Close); err == io.EOF { // it verifies the checksum
			err = s.bad("cannot be decoded")
		}
		return err
	} else if err != nil {
		return err
	}

	switch {
	case page.Pgno == lock:
		return s.bad("has page %d, which SQLite never uses", lock)
	case page.Pgno > hdr.Commit:
		return s.bad("has page %d, but its header says %d pages", page.Pgno, hdr.Commit)
	case page.Pgno < want:
		return s.bad("has page %d in the wrong place", page.Pgno)
	case hdr.IsSnapshot() && page.Pgno != want:
		return s.bad("has no page %d", want)
	}
	s.pgno = page.Pgno
	s.n++
	return nil
}

// reader counts, and remembers why reading failed, to tell a broken file from
// a broken line.
type reader struct {
	io.Closer
	buf *bufio.Reader
	n   int64
	err error
}

func newReader(rd io.ReadCloser) *reader {
	return &reader{Closer: rd, buf: bufio.NewReaderSize(rd, 16<<10)}
}

func (r *reader) Read(p []byte) (int, error) {
	n, err := r.buf.Read(p)
	r.n += int64(n)
	if err != nil && err != io.EOF {
		r.err = err
	}
	return n, err
}

// pageSize returns the size of the compressed page that follows, or 0 if there
// is none or it has no size.
func (r *reader) pageSize() (int64, error) {
	b, err := r.buf.Peek(ltx.PageHeaderSize + 4)
	if err == io.EOF {
		return 0, nil
	} else if err != nil {
		r.err = err
		return 0, err
	}
	if binary.BigEndian.Uint16(b[4:])&ltx.PageHeaderFlagSize == 0 {
		return 0, nil
	}
	return int64(binary.BigEndian.Uint32(b[ltx.PageHeaderSize:])), nil
}

// compare reads all files at once, in order of page numbers. It returns the
// database of the copy under test at transaction Y, and the pages in which the
// second way differs. Without a copy under test it only builds the second way.
func compare(ctx context.Context, b *bucket, db string, test *file, route []file, res *result, opt options) (img *image, diff []uint32, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var sources []*source
	var done bool
	defer func() {
		for _, s := range sources {
			_ = s.rd.Close()
		}
		if !done { // also after a panic
			img.free()
			img = nil
		}
	}()
	open := func(f file) (*source, error) {
		rd := newReader(internal.NewResumableReader(ctx, opener{b, db}, f.level, f.min, f.max, f.size, nil, slog.New(slog.DiscardHandler)))
		s := &source{file: f, rd: rd, dec: ltx.NewDecoder(rd)}
		sources = append(sources, s)
		if err := s.decode(s.dec.DecodeHeader); err == io.EOF {
			return nil, s.bad("is empty")
		} else if err != nil {
			return nil, err
		}
		hdr := s.dec.Header()
		if hdr.MinTXID != f.min || hdr.MaxTXID != f.max || hdr.PageSize != sources[0].dec.Header().PageSize {
			return nil, s.bad("has a header that does not fit its name or the other files")
		} else if f.level == litestream.SnapshotLevel && !hdr.IsSnapshot() {
			return nil, s.bad("is not a full copy: it does not start at transaction 1")
		}
		s.data = make([]byte, hdr.PageSize)
		return s, s.next()
	}

	var copied *source // first: if two files are bad, this one is reported
	if test != nil {
		if copied, err = open(*test); err != nil {
			return nil, nil, err
		}
	}
	way := make([]*source, len(route))
	for i, f := range route {
		if way[i], err = open(f); err != nil {
			return nil, nil, err
		}
	}
	last := way[len(way)-1]
	hdr := last.dec.Header()
	commit, pageSize := hdr.Commit, int(hdr.PageSize)
	late := copied != nil && last.max > test.max // Y is after X

	if opt.integrity {
		need := int64(commit) * int64(pageSize)
		if e := opt.room(need); e != nil {
			res.reason = e.Error()
		} else if img, err = newImage(int(commit), pageSize); err != nil {
			return nil, nil, err
		}
	}
	res.pages, res.imageMB = int(commit), int(int64(commit)*int64(pageSize)>>20)
	res.both = res.pages
	if copied != nil {
		res.both = min(res.both, int(copied.dec.Header().Commit))
	}

	for n := 0; ; n++ {
		if n%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return img, nil, err
			}
		}
		var pgno uint32
		for _, s := range sources {
			if s.pgno != 0 && (pgno == 0 || s.pgno < pgno) {
				pgno = s.pgno
			}
		}
		if pgno == 0 {
			break
		}

		// The newest file wins, on both ways.
		var second, first []byte
		var crosses bool
		for _, s := range way {
			if s.pgno == pgno {
				second = s.data
				crosses = late && s == last
			}
		}
		if copied != nil && copied.pgno == pgno {
			first = copied.data
		}
		if crosses {
			first = second // the last file is applied to the copy as well
			res.between++
		}

		if pgno == 1 {
			for i, page := range [][]byte{first, second} {
				if page != nil {
					res.unused[i] = int(binary.BigEndian.Uint32(page[36:]))
				}
			}
		}
		if pgno <= commit {
			res.compared++
			switch {
			case copied == nil:
				first = second
			case first == nil || second == nil:
				diff = append(diff, pgno)
			case bytes.Equal(first, second):
			case pgno == 1 && equalWithoutCounters(first, second):
				res.counters = true
			default:
				diff = append(diff, pgno)
			}
			if img != nil && first != nil {
				copy(img.data[int(pgno-1)*pageSize:], first)
			}
		} else if first != nil && !late {
			diff = append(diff, pgno) // the copy is larger than it should be
		}
		for _, s := range sources {
			if s.pgno == pgno {
				if err := s.next(); err != nil {
					return img, nil, err
				}
			}
		}
	}

	// The files are complete, but together they must be complete as well.
	want := int(commit)
	if ltx.LockPgno(uint32(pageSize)) <= commit {
		want--
	}
	if res.compared != want {
		return img, nil, last.bad("leaves %d of %d pages without contents", want-res.compared, want)
	}
	done = true
	return img, diff, nil
}

// equalWithoutCounters ignores the file change counter and the two numbers
// that belong to it. They say nothing about the contents.
func equalWithoutCounters(a, b []byte) bool {
	return bytes.Equal(a[:24], b[:24]) && bytes.Equal(a[28:92], b[28:92]) && bytes.Equal(a[100:], b[100:])
}

// image is a whole database in memory. It is not on Go's heap, so that it is
// given back at once.
type image struct {
	data     []byte
	pageSize int
}

func newImage(pages, pageSize int) (*image, error) {
	data, err := syscall.Mmap(-1, 0, pages*pageSize, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	if err != nil {
		return nil, fmt.Errorf("no memory for the database: %w", err)
	}
	return &image{data, pageSize}, nil
}

func (img *image) free() {
	if img != nil && img.data != nil {
		_ = syscall.Munmap(img.data)
		img.data = nil
	}
}

// unusedPages returns the leaves of SQLite's list of free pages. SQLite never
// reads their contents, and does not always write them.
func (img *image) unusedPages() map[uint32]bool {
	unused := make(map[uint32]bool)
	u32 := func(b []byte) uint32 { return binary.BigEndian.Uint32(b) }
	pages := uint32(len(img.data) / img.pageSize)
	for trunk, n := u32(img.data[32:]), uint32(0); trunk != 0 && trunk <= pages && n <= pages; n++ {
		p := img.data[int(trunk-1)*img.pageSize:][:img.pageSize]
		leaves := u32(p[4:])
		if int(leaves) > img.pageSize/4-2 {
			break
		}
		for i := range int(leaves) {
			unused[u32(p[8+4*i:])] = true
		}
		trunk = u32(p)
	}
	return unused
}

// check runs integrity_check. It returns "ok" or the number of problems, not
// their text, which has names of tables.
func (img *image) check(ctx context.Context) (string, error) {
	img.data[18], img.data[19] = 1, 1 // not WAL mode: there is no log and no shared memory
	name, fsys, err := vfs.New(img)
	if err != nil {
		return "", err
	}
	defer fsys.Close()
	db, err := sql.Open("sqlite", "file:db?mode=ro&immutable=1&vfs="+name)
	if err != nil {
		return "", err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `PRAGMA integrity_check`)
	if err == nil {
		defer rows.Close()
		var n int
		for rows.Next() {
			var s string
			if err = rows.Scan(&s); err != nil {
				break
			} else if s == "ok" {
				return "ok", rows.Err()
			}
			n++
		}
		if err = errors.Join(err, rows.Err()); err == nil {
			return fmt.Sprintf("%d problems", n), nil
		}
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	return "not readable", nil
}

// Open, and the methods of imageFile, let SQLite read the image as a file.
func (img *image) Open(name string) (fs.File, error) {
	if name != "db" {
		return nil, fs.ErrNotExist
	}
	return &imageFile{bytes.NewReader(img.data)}, nil
}

type imageFile struct{ *bytes.Reader }

func (f *imageFile) Close() error               { return nil }
func (f *imageFile) Stat() (fs.FileInfo, error) { return f, nil }
func (f *imageFile) Name() string               { return "db" }
func (f *imageFile) Mode() fs.FileMode          { return 0o444 }
func (f *imageFile) ModTime() time.Time         { return time.Time{} }
func (f *imageFile) IsDir() bool                { return false }
func (f *imageFile) Sys() any                   { return nil }
