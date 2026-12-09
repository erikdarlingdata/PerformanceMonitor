# CI data

One JSON line per finished PR CI or Nightly Build run and attempt, in `runs/<YYYY-MM>.jsonl` (by the run's creation month), written by
`.github/workflows/ci-record.yml` (#11106). Read it with `git fetch origin ci-data` and `git show origin/ci-data:runs/<YYYY-MM>.jsonl`, or
`python .github/scripts/ci-record.py read --month <YYYY-MM>`. Fields are described in `.github/scripts/ci-record.py`. This branch holds
data only and is written by CI alone.
