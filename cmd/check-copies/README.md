# check-copies

Checks the scheduled full copies that Litestream stored. For each database it
takes the newest copy (transaction X) and builds the same transaction a second
way: from the copy before it and the change files, never from the copy itself.
It compares every page and runs `integrity_check`. Every file it reads must also
be complete, page by page, exactly as a restore needs it.

- **It only reads.** It uses list and get, and its HTTP client refuses every
  other method. It repairs nothing.
- **It needs only the bucket**, nothing from the server that made the backups.
- **It writes no file.** The rebuilt database is in the program's own memory
  and gone when the program ends, however it ends. It switches off core dumps
  and stack traces for itself.
- **The login comes from the environment** and from nowhere else, and is never
  printed: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and
  `AWS_SESSION_TOKEN` if there is one. Use a login that can only read:
  `s3:ListBucket` on the bucket and `s3:GetObject` on its files.

## Run

Build once, on any Linux machine with Go:

    CGO_ENABLED=0 go build -trimpath -o check-copies ./cmd/check-copies

It refuses to start without a memory limit, or if the memory could be swapped
to disk. Start every command below with this:

    systemd-run --user --scope -p MemoryMax=2G -p MemorySwapMax=0 \
      nice -n 19 ./check-copies -bucket BUCKET -region REGION

| Add | What it does |
|---|---|
| `-login -expect 42` | first step: list and read every database, or stop. Prints their names |
| `-expect 42 -only v2/tenants/NAME` | one database |
| `-expect 42` | all, one after another; stops after the first wrong copy |
| `-expect 42 -keep-going` | all, also after a wrong copy |
| `-no-integrity` | only compare pages: 108 MB for a database of 1.4 GB |
| `-stop-file FILE` | stop when FILE appears. Ctrl-C works too |

The first run on real backups goes in this order. Go on only if a step ends
with exit code 0 or 2 and its output looks right:

1. `-login -expect 42`: the login can list and read every database.
2. `-expect 42 -only v2/tenants/NAME` with one small database.
3. `-expect 42`: all the others.

Memory: the size of the largest database, plus 1/16 of it, plus about 100 MB.
2 GB are enough for a database of about 1.7 GB. If a database
does not fit, its pages are compared all the same, `integrity=skipped` is shown
with the limit it would need, and the exit code is 2.

## Results

| Result | Meaning |
|---|---|
| `SAME` | every page is equal at X, and `integrity_check` passes |
| `SAME-AT-Y` | X lies inside a merged change file, so both ways were brought forward to its end, Y. A restore to now is right, as far as this file. `changed-between` is the number of pages in that file: they cannot be compared at X. If one of them was wrong at X, a restore to X itself would be wrong |
| `CANNOT-TELL` | no older copy, a hole in the change files, a read error, or different pages of which it is not known whether they are in use (only without `integrity_check`); the reason is printed |
| `DIFFERS` | both ways pass `integrity_check`, but they are not the same: one of them is silently wrong |
| `OLDER-BAD` | the older copy or a change file is damaged. The copy itself passes; if the reason says so, it was only checked by itself and not compared |
| `BAD` | the copy cannot be restored, or fails `integrity_check` |

A damaged copy, or one that cannot be read at all, is a result and does not end
the run, not even the `-login` step. Only a login that is not allowed to list or
read stops it.

Differences that do not count: pages that are unused in both databases
(`different-unused`), and the change counters in the header
(`different-counters`).

## Exit codes, and what to do

| Code | Meaning | Do this |
|---|---|---|
| 0 | all `SAME` | nothing, it is done |
| 1 | something is wrong, also if the run was stopped later | run it again with `-keep-going` to see every wrong one, and report the output to the orchestrator. Repair, delete or overwrite nothing |
| 2 | nothing is wrong, but not all could be checked completely | read the reason on the line. `integrity=skipped`: run that database again with `MemoryMax` raised to at least the size it prints. `SAME-AT-Y`: a restore to now is right; to prove X itself, run it again after the next copy. `CANNOT-TELL`: report the reason |
| 3 | it stopped before the end | read the line that starts with `STOPPED`: it says what is missing, such as the login, the memory limit, or a database. Correct that and run it again |

**It cannot see** a fault that both ways share: the live database was already
damaged, or a wrong change file that came after both copies.
