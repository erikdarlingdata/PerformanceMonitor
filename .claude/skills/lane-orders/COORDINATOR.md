# Coordinator checklist for lane agents

The coordinator reads this file before dispatching lanes and before merging their PRs. A lane agent does not need it: `SKILL.md` in this folder holds the lane's orders.

The coordinator fills these per wave, in every brief:
- `<LANE>`, `<ISSUES>`, `<DEADLINE>`;
- `<RIG_PORT>`, `<RIG_DIR>`, `<PG_RUNTIME_ZIP>`.

## Before dispatch

- Rank the queue and get the OK the guardrails require.
- Post every ruling on its issue and put it in the first prompt.
- Pre-approve any store migration by name. Every other lane stops and reports instead.
- Fast-forward the main checkout's local `dev`. A `lane` agent loads the skill from that checkout, and a stale checkout can lack it.

## At dispatch

- Dispatch each lane as a `lane` agent (Claude Code: `subagent_type: "lane"`) where the harness defines that type. It runs on the default tier, the model and effort that the user's guardrails name for normal work, in its own worktree, with the skill loaded and a context watchdog attached. Where that type does not exist, use a general agent on the default tier with worktree isolation (Claude Code: `isolation: "worktree"`). Put the orders in its brief.
- A lane that fixes review findings also runs on the default tier. The top tier reviews, and the default tier fixes what the review found.
- Give each lane its own rig port.
- Isolated worktrees live under `.claude/worktrees/` inside the repo, so a repo-scanning test must not exclude that path.
- Set one background timer per wave, at the wave's deadline. Do not wait on notifications.
- Measure a field number before a plan depends on it. A design built on a derived figure (a lag, a row count, a timing) gets that figure measured first, read-only, by whoever has access to the field.
- Stack or serialize PRs that touch the same files. Each parallel PR on the same files needs a conflict fix and another CI run.
- Give browser and click-through checks their own small lane, apart from the code change. Screenshots and page reads fill a lane's context fast.
- Size each lane to finish under 200k. A lane's context grows about 1.9k tokens per call from a 24-40k base, so 200k is about 80-90 calls. A lane that converts tools gets one twin pair (two tools on both products), or two tools on one product.
- After a restart or a settings change, check that the effort level took effect: grep the first new lane transcript for `"effort":`. An environment setting can override the `effort:` in the agent file.
- Paste into the brief the few lines a lane needs (an example, a ruling) instead of pointing it at a PR or file. A pointer costs every lane a read of 8-10k characters.
- Label each issue the lane takes `in-progress` (`gh issue edit <n> --add-label in-progress`). Remove the label when the issue closes or the work stops.
- Before dispatching several lanes for one issue, create its issue branch (`git -C <repo> push origin origin/dev:refs/heads/fix/<issue>-<slug>`) and name it in every brief, with the lane that writes the PR summary. Open a separate PR only for a part that must ship before the rest. When a part works on its own and CI is green, ready its PR. Later parts go in a new PR on a new branch, named in the brief. A measurement run never holds a draft. An issue that is really several issues is split into issues first. An issue gets at most two review rounds in all, across its PRs. The last one reads the whole PR.

## At each report

1. Stop the agent.
2. Check that the shared checkout is clean.
3. Read the PR's core product diff against the checklist below. Lane PRs arrive as drafts, which can't be merged from the UI, but a lane can open one ready instead, so read the diff before anything can merge. Check every sentence of the PR body against the diff, and that it has one "Release note:" line.
4. A security PR, or an irreversible data rewrite, gets a review round before it leaves draft.
5. Mark it ready (`gh pr ready <n>`). Marking it ready starts no CI run (#10387): every push already runs the merge-grade checks. Marking it ready does not re-merge against current dev, so a PR whose green run is old merges `origin/dev` first, and that push is the re-test. Before the merge, check that every finding of the last full pass, its inline comments included, and of every pass after it is fixed: a follow-up pass reviews only its own commits and does not repeat an earlier finding they left alone (#11096), so a follow-up LGTM can stand on a head that still has a full pass's finding open. Then start the background wait-and-merge script on it (the operator's script, kept outside this repo). It waits for the run on the head commit and merges with `gh pr merge <n> --merge --admin --match-head-commit <full sha>` only when the `CI result` status on that head is success and the review bot's verdict for that same head is LGTM, meaning the `review-ledger: verdict=LGTM` line of a review that passed the workflow's shape check. The verdict is the latest bot review that has a body and was not dismissed: a review that carries only inline comments, or was dismissed, does not count, and a changes-requested verdict stops it. The verdict's hidden `review-pass` marker (`head=<sha>`) must name the head being merged, or an earlier head when every commit since only merged the base branch and the PR's own diff is unchanged. A verdict without the marker does not clear the merge. GitHub stamps a review with the head at the moment it is submitted, so a review that was still running when a push landed carries the new head's commit without having read it. The workflow runs at most one follow-up pass after each full pass, so a later push can get no pass at all, and no verdict with its marker will ever post. In that case the coordinator reads the diff from the head named by the `review-pass` marker of the last verdict that passed the shape check (not the commit GitHub stamps on that review, and not a newer bot post that failed the check), and merges by hand with the same command only once the `CI result` status on the head being merged is success and every one of those findings is fixed in it. `--admin` also skips required checks, so the script checks them itself: it refuses any failed or pending check run, the test count check included, except a `Test leg` that the `CI result` verdict forgave. A hand merge skips that, so check the test count first. Check the `merge-train` label itself on either path: a PR that carries it waits for its train whatever `CI result` says, because adding the label starts no CI run, so a head that was green before the label keeps `CI result` success. Never add the `re-review` label, and never merge a head nobody read. `--admin` skips the branch's required review, so the script's own verdict check is the guard: never start a merge script that lacks it. Don't watch CI by hand. Never use `--auto`.
6. The release builds its changelog entries from `git log --merges`. Nobody splices `CHANGELOG.md` per PR.

## Verification checklist

The invariants agents most often miss:
- **Storage precision:** PostgreSQL and DuckDB keep microseconds. A .NET tick is not stored.
- **NULL and tie ordering:** a descending sort puts NULLs first in PostgreSQL. A SQL predicate on a nullable column is NULL-safe.
- **Plans that need an index some stores won't have yet:** fall back to the old shape when the index is missing.
- **Translated or locale-specific text:** `lc_messages` isn't always English.
- **Per-row versus per-snapshot semantics:** "newest row per key" is not "the newest snapshot".
- **Lite parity**, claimed as checked. Verify the claim, not just its presence.
- **Tests that pin spelling:** no assert on how SQL or source text is spelled.
- **Bar moved:** scan each diff for a raised timeout or threshold, a new skipped test, a looser assert, a new warning suppression, or a source check or pin weakened. Each needs a PR body sentence saying why its rule no longer holds, or the PR goes back. A perf change names its row in `PERF-BARS.md`.
- **Scale (#10075):** the change holds at 500 monitored servers on one store: no check-then-write race, no list that only grows, no query per item, no quadratic work on large input, no work every process repeats.
- **Status wording:** every head clause about a status keeps its condition's scope: "none collected in the window" is not "nothing collected yet". Leave no state out.
- **Public text:** no attribution lines, no words the PR body must avoid (see "Finish" in `SKILL.md`).

## At each wave boundary

Backtrack every issue number the wave filed or touched:
- close what is done;
- give every open issue a disposition comment and a work-order rank;
- fix the `in-progress` labels;
- run `pwsh -NoProfile -File .claude/skills/lane-orders/rig-sweep.ps1` and act on its summary. It stops the rigs whose lane is gone, and lists unregistered `postgres.exe` postmasters for you to check by PID (#5787).

A wave that files follow-ups faster than it closes them hides its own backlog.

After each wave, measure it with `lane-audit.py`, as the guardrails' "Measure every wave" section says. Record the WAVE line, and the defects you fixed in each PR, in the wave history file the guardrails name.

A defect that came back in this wave's PRs becomes a check (a test, a hook, a script), not another written rule. Name the check in the wave report.

## Census of failures

When a PR's required check fails on a test it doesn't touch, don't just re-run it. Take a census of the last two days' failed first attempts: `gh run list --workflow Build`, each run's attempts through the REST `actions/runs/<id>/attempts/<n>/jobs` endpoint, and a `[FAIL]` grep of each failed job's log. Fix every flake it finds, in one PR. A flake that stalls every lane outranks the rest of the queue.

Fix each flake under the intermittent-test rule in `SKILL.md`'s hard rules (#10208). If a deleted test's behaviour still needs coverage, file an issue for a deterministic test.
