# Performance Monitor: agent notes

## Git workflow
- Never commit to `dev` or `main`. Work on a branch named `fix/{issue}-{slug}` made from `origin/dev`, and reach `dev` through a pull request. A release gets its own branch, `release/<version>`, cut from `dev`. `dev` stays open during the cut. Only `release/<version>` merges to `main` (before 3.16.0, `dev` did). A fix found during the release gates is made from `origin/release/<version>` and reaches it through a pull request with that base.
- Stage only the files you changed. Other changed or untracked files can belong to another session working in parallel.
- Don't edit `CHANGELOG.md` in a fix. Release notes are written at release.
- File every issue with an `owner:` label for the agent session that will work it. An issue with no owner looks free, and two sessions then build the same fix.

## What is where
- `Lite/`: the desktop app with its own DuckDB store. See `Lite/CLAUDE.md`.
- `Darling/`: the collector service, the viewer and their PostgreSQL store. See `Darling/CLAUDE.md`.
- `install/`, `upgrades/`: the T-SQL the frozen installer deploys. It must stay idempotent.

## Build and test
- Lite: `dotnet build Lite/PerformanceMonitorLite.csproj -c Debug`
- Darling service: `dotnet build Darling/PerformanceMonitor.Darling.Service/PerformanceMonitor.Darling.Service.csproj -c Debug`
- Darling viewer: `dotnet build Darling/PerformanceMonitor.Darling.Viewer/PerformanceMonitor.Darling.Viewer.csproj -c Debug`
- Tests are MTP executables: run `Darling.Tests.exe` or `Lite.Tests.exe` from `Darling/Darling.Tests/bin/Debug/<tfm>/` or `Lite.Tests/bin/Debug/<tfm>/` with `-class "*Name*"`. `dotnet test` does not work. A filter that matches no class runs zero tests and still exits 0, so check the totals line.
- Before every push, run `bash .github/scripts/pre-push.sh` and push only on `GATE GREEN`.
- Stop a running Lite or Viewer before you build it: it holds its `bin` DLLs and the build fails with MSB3021. A piped build reports the pipe's exit code, so look for the `Build succeeded` line.

## Tests, comments and T-SQL
- A test earns its place by failing on a real defect (#5833). Don't add a census, pin, ratchet or parity test that reads source text. Cover a change with a behaviour test that fails on the old code.
- A PR that adds more than 5 test methods net needs a `Tests added: <why>` line in its body, or the test-count check fails (#11107). Branch protection does not require it, but merge flows treat a red test-count as blocking.
- Write a comment only for what the code cannot show: a constraint, an engine or platform quirk, or the reason for code that looks wrong. Cite the issue or a URL.
- Keep a comment to 3 lines or fewer. A longer reason goes in the issue or a doc, linked from the comment.
- Never narrate history (was, used to, previously, now, no longer, before #N). Describe the current behaviour in the present tense.
- Never argue that a shortcut or a skipped case is acceptable. Fix it, or file an issue and cite it.
- Never restate what the code does, and never copy a count, column list or batch size that the code holds (it goes stale).
- When you change code, fix or delete the comments next to it that no longer hold.
- T-SQL follows the style guide in the DarlingData repository's CLAUDE.md: https://github.com/erikdarlingdata/DarlingData/blob/main/CLAUDE.md

## Public repository
- Code, commits and PR text never carry host names, IP addresses, credentials, or server, database, tenant or procedure names from anyone's system.
- Code and tests never carry timings or row counts measured on a customer's system. Test values come from test data.
