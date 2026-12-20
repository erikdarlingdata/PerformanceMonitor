# CI data

One JSON line per finished PR CI or Nightly Build run and attempt, in `runs/<YYYY-MM-DD>.jsonl` (by the day of the run's creation), written
by `.github/workflows/ci-record.yml` (#11106). Runs from before day files are in `runs/<YYYY-MM>.jsonl`, one file for the month (a month
file would pass GitHub's 100 MB file limit, #12232): those files are only read now. A month holds its month file, if it has one, and its
day files. Read it with `git fetch origin ci-data` and `git show origin/ci-data:runs/<file>`, or
`python .github/scripts/ci-record.py read --month <YYYY-MM>`, which prints every file of the month. Fields are described in
`.github/scripts/ci-record.py`. This branch holds data only and is written by CI alone.
