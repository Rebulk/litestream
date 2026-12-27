package main

import (
	"bytes"
	"encoding/binary"
	"hash/crc64"
	"io"
	"maps"
	"math/rand/v2"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	filereplica "github.com/benbjohnson/litestream/file"
)

// These files are broken in ways that the library's own encoder refuses to
// write, and that a restore refuses to read.

// buildSyntheticLTX writes a file with a valid checksum, whatever is in it.
func buildSyntheticLTX(t *testing.T, name string, hdr ltx.Header, pages map[uint32][]byte) {
	t.Helper()
	var out bytes.Buffer
	hash := crc64.New(crc64.MakeTable(crc64.ISO))
	both := io.MultiWriter(&out, hash)
	b, err := hdr.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	_, _ = both.Write(b)
	var index []byte
	var zip lz4.Compressor
	buf := make([]byte, lz4.CompressBlockBound(int(hdr.PageSize)))
	for _, pgno := range slices.Sorted(maps.Keys(pages)) {
		offset := out.Len()
		b, _ := (&ltx.PageHeader{Pgno: pgno, Flags: ltx.PageHeaderFlagSize}).MarshalBinary()
		_, _ = both.Write(b)
		n, err := zip.CompressBlock(pages[pgno], buf)
		if err != nil || n == 0 {
			t.Fatalf("test setup: page %d cannot be compressed: %v", pgno, err)
		}
		_ = binary.Write(both, binary.BigEndian, uint32(n))
		_, _ = out.Write(buf[:n])
		_, _ = hash.Write(pages[pgno])
		for _, v := range []uint64{uint64(pgno), uint64(offset), uint64(out.Len() - offset)} {
			index = binary.AppendUvarint(index, v)
		}
	}
	_, _ = both.Write(make([]byte, ltx.PageHeaderSize))
	index = append(index, 0)
	_, _ = both.Write(binary.BigEndian.AppendUint64(index, uint64(len(index))))
	_, _ = both.Write(make([]byte, 8)) // post-apply checksum
	_ = binary.Write(&out, binary.BigEndian, uint64(ltx.ChecksumFlag)|hash.Sum64())
	if err := os.WriteFile(name, out.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
}

func header(t *testing.T, name string) ltx.Header {
	t.Helper()
	b, _ := os.ReadFile(name)
	dec := ltx.NewDecoder(bytes.NewReader(b))
	if err := dec.DecodeHeader(); err != nil {
		t.Fatal(err)
	}
	hdr := dec.Header()
	hdr.Flags = ltx.HeaderFlagNoChecksum
	return hdr
}

func newPair(t *testing.T) (b *backup, older, newer string) {
	b = newBackup(t)
	b.exec(`UPDATE t SET pad = zeroblob(2000)`) // the test's encoder needs pages that get smaller
	b.sync()
	older = b.copy()
	b.exec(`UPDATE t SET v = v + 1`)
	b.sync()
	return b, older, b.copy()
}

// restoreFails makes sure that a file is as broken as the test says.
func restoreFails(t *testing.T, name string) {
	t.Helper()
	b, _ := os.ReadFile(name)
	if err := ltx.NewDecoder(bytes.NewReader(b)).DecodeDatabaseTo(io.Discard); err == nil {
		t.Fatal("test setup: a restore accepts this file")
	}
}

// cutAfterPages cuts a file off right after the mark that ends its pages.
func cutAfterPages(t *testing.T, name string, more int) {
	t.Helper()
	raw, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	index := int(binary.BigEndian.Uint64(raw[len(raw)-24 : len(raw)-16]))
	if err := os.WriteFile(name, raw[:len(raw)-24-index+more], 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestAdversarial_TruncatedAfterEndMarker(t *testing.T) {
	for _, more := range []int{-3, 0, 5, 12} {
		b, _, newer := newPair(t)
		cutAfterPages(t, newer, more)
		requireResult(t, b, exitBad, "\nBAD ", "checked 1 of 1")
	}
	b, older, _ := newPair(t)
	cutAfterPages(t, older, 0)
	requireResult(t, b, exitBad, "\nOLDER-BAD ", "integrity=ok", "the copy was only checked by itself")
}

func TestAdversarial_HeaderAgainstPages(t *testing.T) {
	for _, commit := range []uint32{5, 154, 156, 4000} {
		b, _, newer := newPair(t)
		hdr := header(t, newer)
		if hdr.Commit != 155 {
			t.Fatalf("test setup: %d pages", hdr.Commit)
		}
		all := pages(t, newer)
		hdr.Commit = commit
		buildSyntheticLTX(t, newer, hdr, all)
		restoreFails(t, newer)
		out := requireResult(t, b, exitBad, "\nBAD ")
		if strings.Contains(out, "SAME ") {
			t.Error("a copy that cannot be restored is SAME")
		}
	}
}

func TestAdversarial_MissingPage(t *testing.T) {
	drop := func(t *testing.T, name string) {
		all := pages(t, name)
		delete(all, 50)
		buildSyntheticLTX(t, name, header(t, name), all)
		restoreFails(t, name)
	}
	t.Run("InBoth", func(t *testing.T) {
		b, older, _ := newPair(t)
		b.remove(0, "0000000000000003-*") // it would bring page 50 back
		b.save(1)
		newer := b.copy()
		drop(t, older)
		drop(t, newer)
		requireResult(t, b, exitBad, "\nBAD ", "has no page 50")
	})
	t.Run("InTheCopy", func(t *testing.T) {
		b, _, newer := newPair(t)
		drop(t, newer)
		requireResult(t, b, exitBad, "\nBAD ", "has no page 50")
	})
	t.Run("InTheOlderCopy", func(t *testing.T) {
		b, older, _ := newPair(t)
		drop(t, older)
		requireResult(t, b, exitBad, "\nOLDER-BAD ", "has no page 50", "integrity=ok")
	})
	// Both are damaged, in the older one much earlier: the copy must not pass.
	t.Run("OlderFirst", func(t *testing.T) {
		b, older, newer := newPair(t)
		all := pages(t, older)
		delete(all, 7)
		buildSyntheticLTX(t, older, header(t, older), all)
		drop(t, newer)
		requireResult(t, b, exitBad, "\nBAD ", "has no page 50")
	})
}

// SQLite never uses the page at 1 GB. A restore fails if a copy has it.
func TestAdversarial_LockPage(t *testing.T) {
	if testing.Short() {
		t.Skip("reads databases of 1 GB; too slow with -race")
	}
	lock := ltx.LockPgno(4096)
	hdr := ltx.Header{Version: ltx.Version, Flags: ltx.HeaderFlagNoChecksum, PageSize: 4096, Commit: lock + 1, MinTXID: 1, Timestamp: 1}
	empty := make([]byte, 4096)
	all := make(map[uint32][]byte, lock+1)
	for pgno := uint32(1); pgno <= lock+1; pgno++ {
		all[pgno] = empty
	}
	dir, variants := t.TempDir(), t.TempDir()
	for _, sub := range []string{filepath.Join(dir, "ltx", "0"), filepath.Join(dir, "ltx", "9"), filepath.Join(variants, "with"), filepath.Join(variants, "without")} {
		_ = os.MkdirAll(sub, 0o700)
	}
	names := []string{ltx.FormatFilename(1, 1), ltx.FormatFilename(1, 2)}
	for _, sub := range []string{"with", "without"} {
		for i, name := range names {
			hdr.MaxTXID = ltx.TXID(i + 1)
			buildSyntheticLTX(t, filepath.Join(variants, sub, name), hdr, all)
		}
		delete(all, lock)
	}
	restoreFails(t, filepath.Join(variants, "with", names[1]))
	hdr.MinTXID, hdr.MaxTXID = 2, 2
	buildSyntheticLTX(t, filepath.Join(dir, "ltx", "0", ltx.FormatFilename(2, 2)), hdr, map[uint32][]byte{3: empty})

	for _, tt := range []struct {
		older, newer string
		want         string
		code         int
	}{
		{"without", "without", "\nSAME ", exitGood},
		{"without", "with", "\nBAD ", exitBad},
		{"with", "without", "\nOLDER-BAD ", exitBad},
		{"with", "with", "\nBAD ", exitBad},
	} {
		for i, sub := range []string{tt.older, tt.newer} {
			to := filepath.Join(dir, "ltx", "9", names[i])
			_ = os.Remove(to)
			if err := os.Link(filepath.Join(variants, sub, names[i]), to); err != nil {
				t.Fatal(err)
			}
		}
		code, out := checkAll(t, &storage{dirs: map[string]string{"v2/a": dir}}, "-no-integrity")
		if code != tt.code || !strings.Contains(out, tt.want) {
			t.Errorf("lock page: older copy %s, copy %s: want %q", tt.older, tt.newer, tt.want)
		}
	}
}

// unusedPage returns a page of a copy that SQLite does not use.
func unusedPage(t *testing.T, name string) uint32 {
	t.Helper()
	all := pages(t, name)
	img := &image{data: make([]byte, len(all)*4096), pageSize: 4096}
	for pgno, data := range all {
		copy(img.data[(pgno-1)*4096:], data)
	}
	for pgno := range img.unusedPages() {
		return pgno
	}
	t.Fatal("test setup: no unused page")
	return 0
}

func TestAdversarial_UnusedPages(t *testing.T) {
	newUnused := func(t *testing.T) (*backup, string) {
		b := newBackup(t)
		b.exec(`DELETE FROM t WHERE id > 250`)
		b.sync()
		b.copy()
		b.save(1)
		return b, b.copy()
	}
	check := func(t *testing.T, b *backup, code int, want string, args ...string) {
		t.Helper()
		got, out := checkAll(t, &storage{dirs: map[string]string{"v2/a": b.dir}}, args...)
		if got != code || !strings.Contains(out, want) {
			t.Errorf("exit code %d, want %d and %q", got, code, want)
		}
	}
	b, name := newUnused(t)
	unused := unusedPage(t, name)
	rewrite(t, name, func(pgno uint32, data []byte) {
		if pgno == unused {
			data[100]++
		}
	})
	check(t, b, exitGood, "different=0 different-unused=1 integrity=ok")
	check(t, b, exitTell, "\nCANNOT-TELL ", "-no-integrity")

	// More pages than are unused: some of them must be in use.
	b, name = newUnused(t)
	rewrite(t, name, func(pgno uint32, data []byte) {
		if pgno > 1 {
			data[4000]++
		}
	})
	check(t, b, exitBad, "\nDIFFERS ", "-no-integrity")
}

func TestAdversarial_FourHexDigitNames(t *testing.T) {
	a, b, c := newBackup(t), newBackup(t), newBackup(t)
	dirs := map[string]string{"v2/tenants/cafe": a.dir, "v2/tenants/0001": b.dir, "v2/tenants/zeta": c.dir, "v2/primary": c.dir}
	code, out := checkAll(t, &storage{dirs: dirs}, "-login", "-expect", "4")
	if code != exitGood || !strings.Contains(out, "v2/tenants/0001\n") || !strings.Contains(out, "v2/tenants/cafe\n") {
		t.Error("databases are missing")
	}
}

// One unreadable copy is a result, not a reason to stop.
func TestAdversarial_UnreadableCopyIsReported(t *testing.T) {
	good, _, _ := newPair(t)
	for name, contents := range map[string][]byte{"empty": nil, "garbage": bytes.Repeat([]byte("x"), 5000), "short": []byte("LTX1")} {
		t.Run(name, func(t *testing.T) {
			b, _, newer := newPair(t)
			if err := os.WriteFile(newer, contents, 0o600); err != nil {
				t.Fatal(err)
			}
			s := &storage{dirs: map[string]string{"v2/a": b.dir, "v2/b": good.dir}}
			if code, _ := checkAll(t, s, "-login", "-expect", "2"); code != exitGood {
				t.Error("the login check stopped")
			}
			code, out := checkAll(t, s, "-expect", "2", "-keep-going")
			if code != exitBad || !strings.Contains(out, "\nBAD         v2/a ") || !strings.Contains(out, "\nSAME        v2/b ") {
				t.Error("not reported, or the run ended")
			}
		})
	}
}

// A wrong copy decides the exit code, whatever comes after it.
func TestAdversarial_ExitCodeStaysBad(t *testing.T) {
	b, _, newer := newPair(t)
	cutAfterPages(t, newer, 0)
	unknown := newBackup(t) // has no copy
	code, out := checkAll(t, &storage{dirs: map[string]string{"v2/a": b.dir, "v2/b": unknown.dir}}, "-keep-going")
	if code != exitBad || !strings.Contains(out, "CANNOT-TELL v2/b") {
		t.Errorf("exit code %d", code)
	}
}

// A broken size or a zeroed part must not make the program load gigabytes.
func TestAdversarial_BrokenSizes(t *testing.T) {
	t.Run("HugePage", func(t *testing.T) {
		b, _, newer := newPair(t)
		raw, _ := os.ReadFile(newer)
		copy(raw[ltx.HeaderSize+ltx.PageHeaderSize:], "\xff\xff\xff\xff")
		_ = os.WriteFile(newer, raw, 0o600)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		requireResult(t, b, exitBad, "\nBAD ")
		if runtime.ReadMemStats(&after); after.TotalAlloc-before.TotalAlloc > 100<<20 {
			t.Errorf("allocated %d MB", (after.TotalAlloc-before.TotalAlloc)>>20)
		}
	})
	// In a change file no page is known to be missing.
	t.Run("ZeroedChangeFile", func(t *testing.T) {
		b := newBackup(t)
		b.copy()
		b.exec(`WITH RECURSIVE n(i) AS (SELECT 1000 UNION ALL SELECT i+1 FROM n WHERE i < 3000) INSERT INTO t SELECT i, 0, randomblob(2000) FROM n`)
		b.sync()
		b.copy()
		files, _ := filepath.Glob(filepath.Join(b.dir, "ltx", "0", "*"))
		var name string
		var raw []byte
		for _, f := range files {
			if data, _ := os.ReadFile(f); len(data) > len(raw) {
				name, raw = f, data
			}
		}
		if len(raw) < 2<<20 {
			t.Fatalf("test setup: the largest file has only %d bytes", len(raw))
		}
		clear(raw[ltx.HeaderSize : ltx.HeaderSize+ltx.PageHeaderSize])
		_ = os.WriteFile(name, raw, 0o600)
		requireResult(t, b, exitBad, "\nOLDER-BAD ", "bytes after its last page", "integrity=ok")
	})
}

// Any damage to any file is noticed, unless a restore gives the same database
// all the same: the checksum covers the unpacked pages, and a changed byte of a
// packed page can unpack to the same page. No damage crashes the program or
// makes it load much.
func TestAdversarial_RandomDamage(t *testing.T) {
	b, older, newer := newPair(t)
	files, _ := filepath.Glob(filepath.Join(b.dir, "ltx", "0", ltx.FormatFilename(3, 3)))
	if len(files) != 1 {
		t.Fatal("test setup: no change file")
	}
	srv := httptest.NewServer(&storage{dirs: map[string]string{"v2/a": b.dir}, methods: map[string]int{}})
	defer srv.Close()
	t.Setenv("AWS_ACCESS_KEY_ID", "x")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "x")
	bucket, err := newBucket("bucket", "us-east-1", srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	opt := options{integrity: true, room: func(int64) error { return nil }}
	if res, err := checkSafely(t.Context(), bucket, "v2/a", opt); err != nil || res.verdict != same {
		t.Fatalf("test setup: %+v %v", res, err)
	}

	originals, harmless := map[string]map[uint32][]byte{}, 0
	for _, name := range []string{older, newer, files[0]} {
		originals[name] = pages(t, name)
	}
	rounds := 1000
	if testing.Short() {
		rounds = 150
	}
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range rounds {
		name, want := newer, bad
		switch i % 4 {
		case 1:
			name, want = older, olderBad
		case 2:
			name, want = files[0], olderBad
		}
		good, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		raw, how := bytes.Clone(good), ""
		at := rng.IntN(len(raw))
		if i%3 == 0 { // most of the structure is at the ends
			at = min(rng.IntN(300), len(raw)-1)
			if i%2 == 0 {
				at = len(raw) - 1 - at
			}
		}
		switch rng.IntN(4) {
		case 0:
			raw[at] ^= byte(1 + rng.IntN(255))
			how = "flipped"
		case 1:
			raw = raw[:at]
			how = "cut"
		case 2:
			clear(raw[at:min(at+1+rng.IntN(5000), len(raw))])
			how = "zeroed"
		case 3:
			for j := at; j < min(at+1+rng.IntN(64), len(raw)); j++ {
				raw[j] = 0xff
			}
			how = "filled"
		}
		if bytes.Equal(raw, good) {
			continue
		}
		if err := os.WriteFile(name, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		res, err := checkSafely(t.Context(), bucket, "v2/a", opt)
		runtime.ReadMemStats(&after)
		if err == nil && res.verdict == same && ltx.NewDecoder(bytes.NewReader(raw)).Verify() == nil && maps.EqualFunc(pages(t, name), originals[name], bytes.Equal) {
			harmless++
		} else if err != nil || res.verdict != want {
			t.Errorf("round %d, %s %s at %d of %d: %s %q %v, want %s", i, filepath.Base(name), how, at, len(good), res.verdict, res.reason, err, want)
		}
		if mb := (after.TotalAlloc - before.TotalAlloc) >> 20; mb > 100 {
			t.Errorf("round %d, %s %s at %d: allocated %d MB", i, filepath.Base(name), how, at, mb)
		}
		if err := os.WriteFile(name, good, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if t.Logf("%d of %d damages change nothing", harmless, rounds); harmless > rounds/50 {
		t.Error("too many")
	}
}

// Whatever fails inside, one database cannot end the run.
func TestAdversarial_PanicIsAResult(t *testing.T) {
	b, _, _ := newPair(t)
	srv := httptest.NewServer(&storage{dirs: map[string]string{"v2/a": b.dir}, methods: map[string]int{}})
	defer srv.Close()
	t.Setenv("AWS_ACCESS_KEY_ID", "x")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "x")
	bucket, err := newBucket("bucket", "us-east-1", srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, err = checkSafely(t.Context(), bucket, "v2/a", options{integrity: true, room: func(int64) error { panic("contents") }})
	if err == nil || strings.Contains(err.Error(), "contents") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestWorse(t *testing.T) {
	for _, tt := range [][3]int{{exitBad, exitTell, exitBad}, {exitBad, exitSetup, exitBad}, {exitTell, exitSetup, exitSetup}, {exitGood, exitTell, exitTell}, {exitTell, exitGood, exitTell}} {
		if got := worse(tt[0], tt[1]); got != tt[2] {
			t.Errorf("worse(%d, %d) = %d, want %d", tt[0], tt[1], got, tt[2])
		}
	}
}

// Page 1 is always in use, and a page that only one of the two has means that
// they differ in size: neither is "maybe unused", also without integrity_check.
func TestReview2_NeverUnused(t *testing.T) {
	setup := func(t *testing.T) (s *storage, newer string) {
		b := newBackup(t)
		b.exec(`UPDATE t SET pad = zeroblob(2000)`)
		b.exec(`DELETE FROM t WHERE id > 250`) // leaves unused pages, the last ones too
		b.sync()
		b.copy()
		b.save(1)
		return &storage{dirs: map[string]string{"v2/a": b.dir}}, b.copy()
	}
	resize := func(t *testing.T, name string, by int) {
		all, hdr := pages(t, name), header(t, name)
		for range max(by, -by) {
			if by > 0 {
				hdr.Commit++
				all[hdr.Commit] = make([]byte, hdr.PageSize)
			} else {
				delete(all, hdr.Commit)
				hdr.Commit--
			}
		}
		buildSyntheticLTX(t, name, hdr, all)
	}
	for name, damage := range map[string]func(t *testing.T, newer string){
		"Page1": func(t *testing.T, newer string) {
			rewrite(t, newer, func(pgno uint32, data []byte) {
				if pgno == 1 {
					data[60]++ // the user version, not a counter
				}
			})
		},
		"PagesPastTheEnd":      func(t *testing.T, newer string) { resize(t, newer, 2) },
		"PagesMissingAtTheEnd": func(t *testing.T, newer string) { resize(t, newer, -2) },
	} {
		t.Run(name, func(t *testing.T) {
			s, newer := setup(t)
			damage(t, newer)
			for _, args := range [][]string{{"-no-integrity"}, nil} {
				want := "\nDIFFERS "
				if name == "PagesMissingAtTheEnd" && args == nil {
					want = "\nBAD " // integrity_check misses them
				}
				if code, out := checkAll(t, s, args...); code != exitBad || !strings.Contains(out, want) {
					t.Errorf("%v: exit code %d, want %q", args, code, want)
				}
			}
		})
	}
}

// A restore refuses a full copy that does not start at transaction 1.
func TestReview2_SnapshotNonOneMinTXID(t *testing.T) {
	misplace := func(t *testing.T, name string) {
		all, hdr := pages(t, name), header(t, name)
		hdr.MinTXID = 2
		buildSyntheticLTX(t, filepath.Join(filepath.Dir(name), ltx.FormatFilename(hdr.MinTXID, hdr.MaxTXID)), hdr, all)
		if err := os.Remove(name); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("TheCopy", func(t *testing.T) {
		b, _, newer := newPair(t)
		x := header(t, newer).MaxTXID
		misplace(t, newer)
		err := litestream.NewReplicaWithClient(nil, filereplica.NewReplicaClient(b.dir)).Restore(t.Context(), litestream.RestoreOptions{
			OutputPath: filepath.Join(t.TempDir(), "restored.db"), TXID: x, IntegrityCheck: litestream.IntegrityCheckFull,
		})
		if err == nil {
			t.Fatal("test setup: a restore accepts this file")
		}
		requireResult(t, b, exitBad, "\nBAD ", "does not start at transaction 1")
	})
	t.Run("TheOlderCopy", func(t *testing.T) {
		b, older, _ := newPair(t)
		misplace(t, older)
		requireResult(t, b, exitBad, "\nOLDER-BAD ", "does not start at transaction 1", "integrity=ok")
	})
}

// A database with nothing but an empty copy is a result, not a reason to stop.
func TestReview2_OnlyAnEmptyCopy(t *testing.T) {
	good, _, _ := newPair(t)
	b, _, newer := newPair(t)
	b.remove(0, "*")
	b.remove(litestream.SnapshotLevel, "*")
	if err := os.WriteFile(newer, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	s := &storage{dirs: map[string]string{"v2/a": b.dir, "v2/b": good.dir}}
	if code, out := checkAll(t, s, "-login", "-expect", "2"); code != exitGood || !strings.Contains(out, "v2/a has only empty files\n") {
		t.Errorf("-login: exit code %d", code)
	}
	code, out := checkAll(t, s, "-expect", "2", "-keep-going")
	if code != exitBad || !strings.Contains(out, "\nBAD         v2/a ") || !strings.Contains(out, "\nSAME        v2/b ") {
		t.Errorf("exit code %d: not reported, or the run ended", code)
	}
}
