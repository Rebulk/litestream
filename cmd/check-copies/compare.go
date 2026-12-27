package main

import (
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
	olderBad   = "OLDER-BAD"   // the second way fails integrity_check, the copy passes
	bad        = "BAD"         // the copy fails integrity_check or cannot be decoded
)

type result struct {
	verdict, reason string
	hole            bool
	x, y            ltx.TXID
	copied          time.Time // when the copy under test was made
	pages           int       // pages of the database at Y
	compared        int
	different       int  // pages that matter
	free            int  // different, but unused in both databases
	counters        bool // only the change counters of page 1 are different
	between         int  // pages written between X and Y, not provable at X
	files           int
	imageMB         int
	integrity       string // of the copy under test, brought forward to Y
}

type options struct {
	integrity bool
	room      func(need int64) error // is there memory for the image?
	stopped   func() error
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

	route, reason, err := secondWay(ctx, b, db, older, test.max)
	if err != nil {
		return res, err
	} else if reason != "" {
		res.verdict, res.reason, res.hole = cannotTell, reason, true
		return res, nil
	}
	res.files = len(route) + 1
	res.y = route[len(route)-1].max

	img, diff, err := compare(ctx, b, db, *test, route, &res, opt)
	defer img.free()
	if err != nil {
		return res, err
	}

	res.integrity = "skipped"
	var unused map[uint32]bool
	if img != nil {
		unused = img.unusedPages()
		if res.integrity, err = img.check(ctx); err != nil {
			return res, err
		}
		img.free()
	}
	ok := res.integrity == "ok" || res.integrity == "skipped"

	if len(diff) > 0 && img != nil {
		second, _, err := compare(ctx, b, db, file{}, route, &result{}, opt)
		defer second.free()
		if err != nil {
			return res, err
		}
		if second == nil {
			res.different = len(diff)
			res.verdict, res.reason = differs, "no memory to look at the second way"
			return res, nil
		}
		both := second.unusedPages()
		for _, pgno := range diff {
			if unused[pgno] && both[pgno] {
				res.free++
			} else {
				res.different++
			}
		}
		secondOK, err := second.check(ctx)
		if err != nil {
			return res, err
		}
		if res.different > 0 && ok && secondOK != "ok" {
			res.verdict, res.reason = olderBad, "the older copy or a change file fails: "+secondOK
			return res, nil
		}
	} else {
		res.different = len(diff)
	}

	switch {
	case !ok:
		res.verdict, res.reason = bad, "integrity_check: "+res.integrity
	case res.different > 0:
		res.verdict, res.reason = differs, "one of the two ways is wrong"
	case res.y != res.x:
		res.verdict = sameLater
	default:
		res.verdict = same
	}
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

// source is one file that is read page by page.
type source struct {
	file
	rd   io.ReadCloser
	dec  *ltx.Decoder
	pgno uint32 // 0 after the last page
	data []byte
}

// badFile means that a file was read, but its contents are not valid.
type badFile struct {
	f   file
	err error
}

func (e *badFile) Error() string { return "invalid file: " + e.err.Error() }

func (s *source) next() error {
	var hdr ltx.PageHeader
	err := s.dec.DecodePage(&hdr, s.data)
	if err == io.EOF {
		s.pgno, err = 0, s.dec.Close() // verifies the checksum of the file
	} else {
		s.pgno = hdr.Pgno
	}
	return s.wrap(err)
}

func (s *source) wrap(err error) error {
	var r *reader
	if err == nil {
		return nil
	} else if r, _ = s.rd.(*reader); r != nil && r.err != nil {
		return r.err // not read completely: says nothing about the file
	}
	return &badFile{s.file, err}
}

// reader remembers why reading failed, to tell a broken file from a broken line.
type reader struct {
	io.ReadCloser
	err error
}

func (r *reader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		r.err = err
	}
	return n, err
}

// compare reads all files at once, in order of page numbers. It returns the
// database of the copy under test at transaction Y, and the pages in which the
// second way differs. Without a copy under test it only builds the second way.
func compare(ctx context.Context, b *bucket, db string, test file, route []file, res *result, opt options) (img *image, diff []uint32, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var sources []*source
	defer func() {
		for _, s := range sources {
			_ = s.rd.Close()
		}
		if err != nil {
			img.free()
			img = nil
		}
	}()
	open := func(f file) (*source, error) {
		rd := &reader{ReadCloser: internal.NewResumableReader(ctx, opener{b, db}, f.level, f.min, f.max, f.size, nil, slog.New(slog.DiscardHandler))}
		s := &source{file: f, rd: rd, dec: ltx.NewDecoder(rd)}
		sources = append(sources, s)
		if err := s.dec.DecodeHeader(); err != nil {
			return nil, s.wrap(err)
		}
		hdr := s.dec.Header()
		if hdr.MinTXID != f.min || hdr.MaxTXID != f.max || hdr.PageSize != sources[0].dec.Header().PageSize {
			return nil, &badFile{f, errors.New("the header does not fit the name or the other files")}
		}
		s.data = make([]byte, hdr.PageSize)
		return s, s.next()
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
	var copied *source
	if test.max != 0 {
		if copied, err = open(test); err != nil {
			return nil, nil, err
		}
	}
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

	for n := 0; ; n++ {
		if n%1024 == 0 {
			if err := errors.Join(ctx.Err(), opt.stopped()); err != nil {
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

	// Every page but SQLite's lock page must be there.
	want := int(commit)
	if ltx.LockPgno(uint32(pageSize)) <= commit {
		want--
	}
	if res.compared != want {
		return img, nil, fmt.Errorf("%d of %d pages are missing in both ways", want-res.compared, want)
	}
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
