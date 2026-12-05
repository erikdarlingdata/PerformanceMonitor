# Performance Monitor: agent notes

## Git workflow
- Never commit to `dev` or `main`. Work on a branch named `fix/{issue}-{slug}` made from `origin/dev`, and reach `dev` through a pull request. Only `dev` merges to `main`, at a release.
- Stage only the files you changed. Other changed or untracked files can belong to another session working in parallel.
- Don't edit `CHANGELOG.md` in a fix. Release notes are written at release.

## What is where
- `Lite/`: the desktop app with its own DuckDB store. See `Lite/CLAUDE.md`.
- `Darling/`: the collector service, the viewer and their PostgreSQL store. See `Darling/CLAUDE.md`.
- `install/`, `upgrades/`: the T-SQL the frozen installer deploys. It must stay idempotent.
- `deprecated/`: the Full Dashboard and CLI Installer, frozen in `deprecated/dashboard-installer-source.zip` (#6973). CI builds none of them, and nothing there is edited. `deprecated/README.md` says how to build them.
- `.claude/skills/`: `lane-orders`, `release-checklist`, `build`, `duckdb`, `maintenance`.

## Build and test
- Lite: `dotnet build Lite/PerformanceMonitorLite.csproj -c Debug`
- Darling service: `dotnet build Darling/PerformanceMonitor.Darling.Service/PerformanceMonitor.Darling.Service.csproj -c Debug`
- Darling viewer: `dotnet build Darling/PerformanceMonitor.Darling.Viewer/PerformanceMonitor.Darling.Viewer.csproj -c Debug`
- Tests are MTP executables: run `Darling.Tests.exe` or `Lite.Tests.exe` from `Darling/Darling.Tests/bin/Debug/<tfm>/` or `Lite.Tests/bin/Debug/<tfm>/` with `-class "*Name*"`. `dotnet test` does not work. A filter that matches no class runs zero tests and still exits 0, so check the totals line.
- Before every push, run `bash .github/scripts/pre-push.sh` and push only on `GATE GREEN`.
- Stop a running Lite or Viewer before you build it: it holds its `bin` DLLs and the build fails with MSB3021. A piped build reports the pipe's exit code, so look for the `Build succeeded` line.

## Tests, comments and T-SQL
- A test earns its place by failing on a real defect (#5833). Don't add a census, pin, ratchet or parity test that reads source text. Cover a change with a behaviour test that fails on the old code.
- Comments say why, cite the issue and describe current behaviour in the present tense.
- T-SQL follows the style guide in the DarlingData repository's CLAUDE.md: https://github.com/erikdarlingdata/DarlingData/blob/main/CLAUDE.md

## Public repository
- Code, commits and PR text never carry host names, IP addresses, credentials, or server, database, tenant or procedure names from anyone's system.
- Code and tests never carry timings or row counts measured on a customer's system. Test values come from test data.
