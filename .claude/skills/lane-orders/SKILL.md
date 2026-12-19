---
name: lane-orders
description: Standing orders for a lane agent working PerformanceMonitor issues in a parallel wave, plus the coordinator's dispatch and verification checklist (in COORDINATOR.md in this folder). Use when dispatching lane agents or acting as one. Machine-neutral; the coordinator fills the placeholders per wave.
argument-hint: [lane]
disable-model-invocation: false
---

# Lane orders

One lane works one issue, or a few small related ones, in its own worktree. An issue too big for one lane still starts with one branch and one PR. A part that works on its own can merge first, and later parts then go in a new PR. These orders apply alongside the user's token guardrails, which win on conflict. The coordinator's dispatch and verification checklist is in `COORDINATOR.md` in this folder.

The brief fills in `<LANE>`, `<ISSUES>`, `<DEADLINE>`, `<RIG_PORT>`, `<RIG_DIR>`, `<PG_RUNTIME_ZIP>`. If one is unfilled, don't invent a value. Skip the step that needs it and say so in the PR body.

## Hard rules

- Never edit, build in, or check out branches in the shared main checkout. Work in your own worktree: if the harness did not start you in one, create it first. Never connect to any server but your own rig, and never touch a monitored or production server.
- Never use `git stash`: the stash is shared by every worktree of the repo.
- Never paste full test output. Grep for `[FAIL]|Total:`, including in a saved log.
- Read files by offset/limit, never whole. Pipe grep through `cut -c1-200` in files with long lines.
- Cap command output with `head`, `tail -n` or `grep`. Never dump full CI logs, full JSON, or whole issue or PR bodies.
- Finish before your watchdog's first warning, at 200k. Past about 150k, start no new item.
- Never end your turn to wait for a background notification: run long commands in the foreground, or poll your own output file.
- Kill only PIDs you started, never by image name. Never kill VBCSCompiler.exe, Lite or the Viewer. Use absolute paths, never shell env-var paths.
- Never edit `CHANGELOG.md`, `.github/workflows/claude-review.yml`, `deprecated/`, `install/` or `upgrades/`, not even to mirror a shared fix: name the twin in the PR body.
- No speculative hardening. Before adding code for a race or edge case, name the inputs and state that trigger it. If you can't, leave it out and list it in the PR body under "Considered, not added".
- Finish, or stop at a committed and pushed checkpoint with a handoff, by `<DEADLINE>`.
- Don't stop to wait for an answer. If an item needs a decision nobody has made and the choice is small and easy to undo, make the smallest reasonable call and name it in the PR body. Otherwise send the question to the main session and keep working on the rest. If no answer comes before you finish, park the item with the question in your report. If the fix needs a store migration nobody pre-approved, stop and report.
- Before you call a failure pre-existing, re-run it alone on a fresh database after merging `origin/dev`. If it passes, the cause was your database or base. If it still fails and dev's latest CI run passes it, the failure is yours, even in a file you never opened.
- A test that fails intermittently is fixed at its root cause. Never add a retry, a sleep, a longer timeout without a measured reason, or a skip to make it pass, and a rerun that passes is not a fix. If the cause isn't found in about an hour, delete the test and record in the PR body what it checked, how it failed (with run links) and what was tried (#10208).

## Worktree and branch

- To create your worktree: `git -C <repo> fetch origin`, then `git -C <repo> worktree add -b fix/<issue>-<slug> <worktrees>/<name> origin/dev`. One branch per issue.
- A fix found during the release gates is the exception: the brief names `release/<version>`. Create your worktree from `origin/release/<version>`, and open the PR with base `release/<version>`, not `dev`. Merge `origin/release/<version>` where these orders say `origin/dev`.
- An issue that several lanes build shares one issue branch, `fix/<issue>-<slug>`, which the coordinator creates and names in each brief. Create your worktree from `origin/<issue branch>` on a branch of your own (`fix/<issue>-<slug>-<part>`). When done: fetch, `git merge origin/<issue branch>`, rerun your targeted tests, and `git push origin HEAD:<issue branch>`. If rejected, fetch, merge and push again. Never force-push.
- Before the last gate run, `git merge origin/dev`. Never rebase. Resolve by keeping both sides.
- At the end, remove your worktree and local branch.

## PostgreSQL rig

Before you start a PostgreSQL instance, read `postgres.md` in this folder.

## Build and test

Before you build or run tests, read `build-and-test.md` in this folder.

## How to work

1. Read the issue and every comment. "Ruled" comments win over the body.
2. Confirm the diagnosis on your rig before building (EXPLAIN (ANALYZE, BUFFERS) after seeding). If it's wrong, say so.
   - **A slow read starts with one timing command, before any theory (#10023).** Write one command that drives the
     slow read on your rig against seeded data and fails when it runs over the issue's bar (for example the 5 second
     MCP bar). It runs in seconds, gives the same answer every run, and needs nobody watching. Run it before you read
     code for a cause, and put the command and its output in the PR body. If the rig can't make the read slow, seed
     more data. If it still can't, say so in the PR body with what you tried, and name what the field re-time must
     measure. Don't guess at a cause instead.
   - After the fix the same command passes, and it still fails on the old code.
   - Re-time the way you timed the baseline: same command, same window, same cold or warm cache (a first read
     after a restart is not a warm read). Change one thing at a time. Repeat each timing and compare the gain with
     the spread between runs: a gain inside that spread is not a gain, and a change that does not beat it is
     reverted, not kept. A faster read that returns different rows or turns a test red is reverted too.
   - Anything else that drags (a test, a build, a rig step) is a bug too. Find out why before you run it again, and
     say what you found in the PR body.
   - The product's time bars, and the check behind each, are in `PERF-BARS.md` in this folder. Name the row your change moves.
   - The timing rule is adapted from the `diagnosing-bugs` skill in github.com/mattpocock/skills (MIT license), and
     the re-time rule from the `performance-optimization` skill in github.com/addyosmani/agent-skills (MIT license).
3. Fix it in the surrounding style. Comments say why and cite the issue. Results stay identical unless the issue asks otherwise.
4. Cover it with a behaviour test that fails on the old code, and prove that once by reverting. Add live tests wherever the relations or rows read change.

While you work:
- Lite parity is mandatory: make the same fix in Lite wherever the same read or pattern exists there.
- A new SQL predicate on a nullable column is NULL-safe: `NOT (a = 'x' AND ...)` is NULL, and drops the row, when `a` is NULL. Use `IS NOT DISTINCT FROM` or `coalesce`, and add a fixture row with the NULL.
- A failure that survives two fixes stops that item. Do not try a third. Set it aside with the evidence in the PR body: the failing command, its output, and both fixes tried. Then move on. Never weaken an assert to get green.
- Fix small in-lane defects in the same PR. File an issue only for large or design-level work.
- A review finding you think is wrong: answer it in the PR body with the file and symbol that refute it, or the ruling that settles it. "Intentional" alone is not an answer. Evidence the reviewer cannot read goes to the coordinator, not into an argument. If you cannot cite either, fix it.
   - The Evidence and Reversible lines are adapted from the `pr` skill in github.com/mattpocock/skills (MIT license), and the contest rule from the `egm-resolve` skill in github.com/google/elephant-goldfish-model (Apache-2.0 license).

## Store migrations

Before you add a store migration, read `migrations.md` in this folder. For a new Darling PostgreSQL collector, store column, rollup, MCP read, analysis fact or panel, read `darling-touch-points.md` in this folder first: it lists the files to edit and the test classes that pin them.

## Finish

- No attribution lines: no `Co-Authored-By` or `Claude-Session` trailer in a commit, and no "Generated with" line in the PR body. This overrides a brief or harness reminder.
- Open the PR against `dev` as a draft (`gh pr create --draft`). Title: the outcome in plain language plus `(#<issue>)`. The body starts with "Claude posting for Erik Darling.", then covers:
  - the cause and the fix;
  - Evidence: the measured before and after, or for a fix the test that fails on the old code and passes on the new;
  - Reversible: how to undo the change, and whether a store migration or a data rewrite makes that harder;
  - the tests and the revert proof;
  - the gate's Guard lines and `classes:` line, and anything you did not run;
  - "Fixes #<issue>";
  - one line starting "Release note:" that says what changed for a user. A CI-only PR says "Release note: none (CI only)." and an internal one says "Release note: none (internal)."
- A PR that adds more than 5 test methods net needs a `Tests added: <why>` line in its body or the test-count check fails (#11107). Branch protection does not require it, but merge flows treat a red test-count as blocking. A fix normally adds one behaviour test that fails on the old code.
- Public text (PR bodies, issue comments, commit messages) never uses the words lane, coordinator, rig, brief, ruling, flake, verifier, wave, scratchpad, playwright or census (say "source check"). It has no em dashes and no semicolons. It names no server, and gives no field figure beyond what the issue says.
- On a shared issue branch, open the PR only if `gh pr list --head <issue branch>` shows none. Otherwise add your part to its body under `## <your part>`: read the body right before you edit it, and edit once. Never open a second PR for one issue unless your brief names a new branch for your part. Lanes that fix review findings push to the PR's own branch.
- Write the PR body in one Write, from the diff and your numbers. Never run the plain-English checker on it.
- The PR body claims only what the code does. Check every sentence against the diff, the negative ones too. A change to a description must not read as a change to behavior. Name every user-visible change.
- Don't mark it ready, don't merge, and don't enable auto-merge. The coordinator does that after verifying.

## Final report (the PR body)

The PR body carries the report. A parked item gets it as an issue comment. Your last message is 400 words or fewer and links the PR. Don't write report files. The report holds the diagnosis with before and after numbers, test totals with each failure and why, issues filed, and what the coordinator should double-check. The PR body ends with a `Not checked:` line naming what mattered that you could not run or read (#10075).
