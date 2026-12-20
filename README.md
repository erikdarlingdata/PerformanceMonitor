# CI data

One JSON line per finished PR CI or Nightly Build run and attempt, in `runs/<YYYY-MM-DD>.jsonl` (by the day of the run's creation), written
by `.github/workflows/ci-record.yml` (#11106). Runs from before day files are in `runs/<YYYY-MM>.jsonl`, one file for the month (a month
file would pass GitHub's 100 MB file limit, #12232): those files are only read now. A month holds its month file, if it has one, and its
day files. Read it with `git fetch origin ci-data` and `git show origin/ci-data:runs/<file>`, or
`python .github/scripts/ci-record.py read --month <YYYY-MM>`, which prints every file of the month. Fields are described in
`.github/scripts/ci-record.py`. A line with `"truncated": true` had a name cut to its first characters, an over-long tag or an over-long
log line that ends in `[FAIL]` left unread, a failed job's log left unread or read only to its first bytes, or a list cut: its lists hold
the first entries of the full list (`failed` only when every failed job's log was read whole), and a list can be shorter than the cap of 2000 entries when the size limit
cut it. A line written when the day file or its share for fork runs was full holds only `kind`, `run_id`, `attempt`, `created_at`,
`truncated` and, for a fork run, `fork`. A record left out at a day file's hard size has no line until a later sweep writes it. A classes
line written when the sweep's time ran out inside its run's reads has `truncated` and counts the artifacts not read in
`skipped_artifacts`. A line with
`"logs": "partial"` has some failed job's log that expired, was not read, or was read only to its first bytes. This branch holds data
only and is written by CI alone.
