---
name: release-checklist
description: Pre-release checklist for PerformanceMonitor — version bumps, changelog, cloud testing, and validation (Lite + Darling; Full Dashboard and CLI Installer are deprecated and out of this process)
argument-hint: [version]
disable-model-invocation: false
---

# Pre-Release Checklist

Run through the full release prep checklist for PerformanceMonitor. `$ARGUMENTS` is the target version (e.g., `3.3.0`).

> **Scope (since v3.3.0):** the Full Dashboard and the CLI Installer are DEPRECATED and OUT of this process — they ship no release artifacts and get no live install/upgrade testing here. The Darling service zip and the Linux tarball DO get live install and upgrade testing, in section 8a. Their source is frozen in `deprecated/dashboard-installer-source.zip`: nothing builds or tests it in CI, and it does not take the single `<Version>` (below). The release artifacts are: Lite (zip + Velopack Setup.exe), the Darling service zip, and the Darling Viewer Setup.exe.

## Checklist

Work through each step in order. Report status as you go. If a step fails, stop and report.

### 1. Version Bumps

Bump `<Version>` in **`Directory.Build.props`**. That is the whole step — one line, one file.

Every project in the tree inherits it, and `AssemblyVersion` / `FileVersion` / `InformationalVersion` derive
from it at build time. Do not add any of those four elements to a csproj: `ProductVersionDeclarationTests`
fails the build on a second `<Version>` property anywhere in the tree, on a re-added derived property, and
on a workflow or script that reads a version from any path but `Directory.Build.props`.

Verify no other files contain hardcoded version strings that need updating.

If `dev` does not carry the release's version yet, make that bump on `release/<version>` (step 10). As soon as the release commit is chosen, open a PR to `dev` that bumps `<Version>` to the next minor, and merge it before the next nightly. A nightly that still carries the release's version sorts below the release, but it can hold a newer store schema, so moving from it to the release is a rollback.

### 2. CHANGELOG

Ensure `CHANGELOG.md` has an entry for the new version with:
- **Important** section if there are store/schema changes or breaking changes (Darling store migrations, PG runtime upgrades with offline windows, operator actions required post-upgrade)
- **Added** section for new features
- **Changed** section for behavior changes
- **Fixed** section for bug fixes
- Reference links at the bottom for all issue numbers

If a week of parallel PRs left duplicate section headers in `[Unreleased]` (two `### Fixed` blocks from keep-both merges), consolidate them at cut time with a content-preserving script that verifies the entry-line multiset is unchanged. Never re-sort by hand: a hand re-sort can silently reorder hundreds of lines.

If the previous version's changelog entry is missing, add that too.

### 2a. Archive and compact the cut version

`CHANGELOG.md` is an **index**: from 3.0.0 on, each released entry is reduced to its bold title and the issues it references, and the prose lives in `docs/changelog/<major>.<minor>.md`. The single file had reached 2,160,009 bytes, which GitHub refuses to render. `[Unreleased]` keeps its full prose because that is where entries are written, so once the heading is renamed to the new version its prose has to move:

```
python tools/changelog/changelog_archive.py split     # rewrites the index and the archives
python tools/changelog/changelog_archive.py census    # the counts and hashes the CI pin reads
python tools/changelog/changelog_archive.py verify    # counts, reference resolution, size ceilings
python tools/changelog/changelog_archive.py roundtrip # byte identity against the pre-split revision
```

This project's machines run `python`, not `python3`, so run them as written.

`split` is idempotent — run it on an already-split tree and only the newly-released version moves. **Regenerating the census is the step to remember**: `ChangelogIndexAndArchiveTests` reads `tools/changelog/archive-census.txt`, so a new archive with no row there fails CI, and so does a row that no longer matches its archive.

Pre-3.0 versions are deliberately **not** archived: those entries carry no prose to move, and an empty file beside them would be one more thing to maintain that says nothing.

### 2b. Docs sync

`README.md` is an index of the pages in `docs/`, so it holds none of the tables below. Cross-reference the changelog against the page that holds each item, and make sure every user-facing change of the release is reflected there:
- **Lite collectors**: the "Lite Collectors" table in `docs/lite-guide.md`. New collectors added, count updated.
- **Tabs**: `docs/tabs.md`. New tabs and columns listed.
- **Edition comparison**: `docs/editions.md`. Collector counts and feature rows updated.
- **Managed platform behavior**: `docs/platform-notes.md`. New platform behaviors documented.
- **Permissions and grants**: `docs/permissions.md`. Updated if new grants are needed.
- **MCP tools**: `docs/mcp-server.md`. The tool list and every tool count match the code.
- **A new docs page**: a row in the "Documentation" table in `README.md` and a link in `docs/README.md`.
- **Deprecation callout**: still accurate about what ships and what doesn't, in `README.md` ("Editions") and `docs/editions.md`.

Do NOT add internal/implementation changes, only user-facing features and behavior.

### 2c. Refresh the code map

Run `python tools/codemap/codemap.py` and commit `docs/codemap.json`, `docs/CODEMAP.md` and `docs/codemap.html` if they changed. The script fails when `tools/codemap/areas.json` lists a file or folder that no longer exists. Fix that list, then run it again.

### 3. Upgrade Scripts — Schema Change Audit (conditional)

Applies ONLY when `install/` or `upgrades/` changed since the last release. The frozen Dashboard in the zip reads this schema, so its schema discipline still holds when it IS touched:

1. All schema changes MUST go through the `upgrades/{from}-to-{to}/` folder — never ad hoc, never baked into base install scripts. View-only changes flow through `CREATE OR ALTER` re-runs and need no upgrade script.
2. **List all .sql files in the upgrade folder and compare against `upgrade.txt`.** A script that is not listed does not run.
3. Verify each script uses `IF NOT EXISTS` checks for idempotency, and that any column additions in `01_install_database.sql` CREATE TABLE blocks have corresponding ALTER TABLE scripts in the upgrade folder.

### 4. Build Verification

Run a FULL rebuild and check the warnings line, not just errors:
```
dotnet build PerformanceMonitor.sln -c Debug -t:Rebuild
```
All projects must succeed with **0 Warning(s) / 0 Error(s)** — the repo's bar is zero-warning, test projects included (they sit outside the WarningsAsErrors gate, so a warm incremental build can hide a warning a Rebuild surfaces).

The statement-column census test fails while any entry or watched writer is pending, in every Darling test run, with or without the variable. Run `DARLING_RELEASE_CUT=1 Darling/Darling.Tests/bin/Debug/net10.0-windows/Darling.Tests.exe -method "*StatementCensus_PendingEntries_BlockARelease*"` to see the list early; the cut proceeds only when it passes. The release pull request's CI (pr.yml, the "Statement filter release gate" step, which runs only on a pull request whose base is `main`) runs the same test with the variable set before the tag, so a release cannot be tagged while an entry is pending even if this step is skipped; run it here first to see the list early. The release build, which runs after the release is published, runs no test.

(The frozen Installer and Dashboard test suites are not built or run anywhere. See `deprecated/README.md`.)

### 5. Cloud Platform Testing (shared collector layer — test via DARLING)

**This step is never skipped for a release** (defer within the release window is OK; skip is not). Lite and Darling share the collector layer (`PerformanceMonitor.Collectors`), so the cloud-specific collector paths — Azure SQL DB edition detection, the master/database-level fallbacks, RDS capability skips — are exercised once, **through Darling**, which is headless and fully scriptable (no GUI clicking). Lite is covered by the shared code plus its unit suites; run a Lite-side pass too only when a LITE-specific cloud behavior shipped this release (connection-alert flows, webhook delivery, UI surfacing of cloud rows — their authoritative validation is `Lite.Tests/AzureMasterFallbackTests` + `ConnectionEdgeDetectorTests` and the alert-policy suites).

Spin up temporary instances with the Azure CLI (`az`) and AWS CLI (`aws`):

**Azure SQL DB:** (export `SQL_TEST_PASSWORD` with a freshly generated throwaway password before running these; never hardcode one)
1. Create a resource group, logical server, and 2+ databases. **Use a region geographically close to the machine running the collector** -- cross-country latency causes collector timeouts. From US East that is eastus or eastus2:
   ```
   az group create --name rg-release-test --location eastus2
   az sql server create --name pm-release-test --resource-group rg-release-test --location eastus2 --admin-user sqladmin --admin-password "$SQL_TEST_PASSWORD"
   az sql server firewall-rule create --resource-group rg-release-test --server pm-release-test --name AllowAll --start-ip-address 0.0.0.0 --end-ip-address 255.255.255.255
   az sql db create --resource-group rg-release-test --server pm-release-test --name testdb1 --edition GeneralPurpose --compute-model Serverless --family Gen5 --capacity 1 --auto-pause-delay 60 --min-capacity 0.5 --max-size 1GB
   ```
2. Add the Azure logical server to a Darling instance (a local scratch service or an existing dogfooding instance) and let it collect 2+ cycles.
3. Verify against the store (psql or the web dashboard):
   - `database_size_stats` / size collectors cover ALL databases, not just master (the #1631 fallback class)
   - server row shows engine edition 5, and no collector that does not apply to Azure SQL DB errors. The SQL Agent collectors (`running_jobs`, `job_history`, `agent_status`) are marked not applicable when the server is added (`add_servers` answers "Agent surface: not applicable") and never run, so they leave no `collection_log` row and no health entry. That is the expected result, not a gap (verified v3.10.0)
   - `collection_log` clean for the cloud server across the cycles
   - the always-on XE sessions exist in the Azure database: `PerformanceMonitor_Deadlock` and `PerformanceMonitor_BlockedProcess` (`SELECT name FROM sys.database_event_sessions`), or this install's own `PerformanceMonitor_Darling_<id>_...` / `PerformanceMonitor_Lite_<id>_...` fallback of the same capture. The client-timeout session (#5640, per install since #9895) is always this install's own, `PerformanceMonitor_Darling_<id>_Attention` or `PerformanceMonitor_Lite_<id>_Attention`, and the shared `PerformanceMonitor_Attention` of older builds is never made. The client-timeout session has two actions that no Azure run has proved: `sqlserver.client_hostname` and `sqlserver.sql_text`. If the create is rejected with error 25744 (`The action ... is not available for Azure SQL Database`), put the named action on the closed list, as #3753 did for the long-query trace, in `AlwaysOnXeSessions.AttentionAzureRejectedActions` (a one-line edit: the Azure DDL is generated from it), and re-run
   - the serverless DB's 60-minute auto-pause (`--auto-pause-delay` is in minutes) + resume (error 40613 transients) does not wedge collection — rows resume after the pause without a service restart
4. Firewall churn: DELETE the allow rule, wait 3–5 minutes, re-add it. Collection must resume on its own without restarting the service. (CAVEAT, verified v3.2.0: a bare rule-deletion often does NOT sever an actively-collecting client — connection pooling keeps the open connection alive and Azure gates only NEW connections — so treat a no-outage result as inconclusive rather than a pass; the recovery logic's authoritative validation is the unit suites.) To force a real outage (verified v3.10.0): open admin sessions in each user database BEFORE deleting the rule, in case the machine you test from shares the Darling host's egress IP. Delete the rule, wait 6 minutes for it to take effect, then KILL Darling's sessions (`program_name` = `PerformanceMonitorDarling`) from those sessions. KILL is denied in master even for the server admin, so collectors pooled on master keep running. Collectors that open new connections then hit 40615: the `collection_log` message must name the firewall, and those collectors must store rows again after the rule is re-added, with the service's `started_at` unchanged.
5. Clean up: `az group delete --name rg-release-test --yes --no-wait`

**AWS RDS:** (same `SQL_TEST_PASSWORD` throwaway as above)
1. Create an RDS SQL Server instance. **Use a region geographically close to the machine running the collector** -- cross-country latency causes collector timeouts. From US East that is us-east-1:
   ```
   aws rds create-db-instance --db-instance-identifier pm-release-test --db-instance-class db.t3.xlarge --engine sqlserver-ee --master-username admin --master-user-password "$SQL_TEST_PASSWORD" --allocated-storage 20 --region us-east-1
   ```
2. **Network reachability is not automatic:** a fresh instance answers "server was not found" until it is opened up. Verify `PubliclyAccessible` is true, and open 1433 on the instance's security group — the account-default SG has no public inbound:
   ```
   aws rds describe-db-instances --db-instance-identifier pm-release-test --region us-east-1 --query 'DBInstances[0].[PubliclyAccessible,VpcSecurityGroups[0].VpcSecurityGroupId]' --output text
   aws ec2 authorize-security-group-ingress --group-id <sg-id> --protocol tcp --port 1433 --cidr 0.0.0.0/0 --region us-east-1
   ```
3. Add the RDS endpoint to the same Darling instance (`encrypt_mode` Mandatory + `trust_server_certificate` true — RDS serves its own CA), let it collect 2+ cycles.
4. Verify: the Agent-surface collectors (`running_jobs`, `job_history`, `agent_status`) short-circuit as capability skips (0 rows at ~0ms, no errors); everything else lands rows; `collection_log` clean.
5. Clean up — the instance AND the SG hole (it is usually the account-DEFAULT security group; leaving 1433/0.0.0.0/0 on it is a standing exposure for anything else in that VPC):
   ```
   aws rds delete-db-instance --db-instance-identifier pm-release-test --skip-final-snapshot --region us-east-1
   aws ec2 revoke-security-group-ingress --group-id <sg-id> --protocol tcp --port 1433 --cidr 0.0.0.0/0 --region us-east-1
   ```

Success criteria: no collector errors in the store's `collection_log` for either cloud server, all applicable collectors landing rows, no inapplicable collector recorded as a failure (RDS records them as capability skips; Azure SQL DB never runs them).

### 6. Lite Collector Validation

Check Lite's latest dev build thoroughly:
- Review the Lite error log at `%LOCALAPPDATA%\PerformanceMonitorLite\logs\` for any errors
- Launch Lite, connect to at least one server, and monitor collector health
- Check for collector failures in the Collection Health tab
- Verify data is populating correctly in all tabs

### 7. Smoke Test New Features

Quick click-through of any new features or significant changes listed in the changelog — Lite, the Darling web dashboard, and the Darling Viewer.

Also open these windows before the cut, because the automated UI smoke run does not open them. In each one, check that no text is cut off and that the borders and the main button are visible in a light theme:
- The Viewer's PostgreSQL plan tree and plan compare windows. Open a statement's detail window, then select **Open plan** or **Compare plans**. The comparison needs a statement whose plan changed between two runs, with both plans captured. A generic (estimated) plan does not count.
- The T-SQL box in Alert Details, in Lite and the Viewer. Open an alert whose advice has a T-SQL command.
- Lite's Entra device code window. It opens only during a device code sign-in, so a person with an Entra account must do this check.

### 8. Desktop App Upgrade — Velopack Setup.exe + single-instance handoff

Covers the **desktop apps' own** upgrade via Velopack (`*-Setup.exe`) for **Lite** and the **Darling Viewer**.

This step blocks publishing. It needs the signed files of the draft, so run it when step 11 says so. Run it on every release, even when the upgrade code did not change. A check after publishing finds a broken upgrade only after users can install it.

Test the signed files that users will get. Download both Setup.exe files from the draft with an account that can write to the repo:
```
gh release download v{version} --pattern "*-Setup.exe" --dir {folder}
```

Run each one on a clean Windows machine over the prior release's signed Setup.exe. The installed apps do not see a draft, so Help → About is tested after publishing.

Test the upgrade over a **running** prior version:

1. Install the prior release's Setup.exe, launch the app, and **minimize it to the tray** (leave it running).
2. Run the new release's Setup.exe. Confirm the **new** version actually runs afterward — not the stale in-memory one.
3. **Single-instance upgrade handoff (#1148):** with the old version running in the tray, launch the new build → expect the *"A previous version is still running — close it and continue?"* prompt → old closes → new takes over. A same-version relaunch should just surface the running window (no prompt). An older build launched over a newer one should surface the newer (no eviction).
4. **Elevated case:** run the old version **as administrator**, launch the new one non-elevated → expect the *"Restart as administrator"* prompt; elevating completes the takeover. A *same-version* elevated instance should just surface (no UAC).
5. Confirm Lite never closes the Darling Viewer and vice-versa (scoped by exe name).

Local proxy without a release: bump `<Version>`, rebuild, run over the old build → expect the close-and-takeover prompt. The decision logic is unit-tested (`Lite.Tests/SingleInstanceDecisionTests`); this step validates the live Win32/Velopack seam (`SingleInstanceCoordinator` / `ProcessInspector` in `PerformanceMonitor.Ui`). Design: `plans/single-instance-upgrade-handoff.md`.

### 8a. Darling service install and upgrade (every release)

Section 8 covers the desktop apps. This section covers the Darling service zip and the Linux tarball. They carry their own install and upgrade scripts, which a Velopack run never touches. A service install that works only on a clean machine is the shape that shipped broken in #5627. So none of this is optional, and the unit suites cannot stand in for it.

**Before the tag**, run these on the head of the release PR:

- All of (a).
- The run of (b) from the oldest supported release, with a Darling zip built from that head.
- All of (c), with the same zip.

An unchecked box here blocks the tag. The rest of (b) and all of (d) need the files of the draft, which exist only after the tag. Step 11 lists them.

Run the Windows items on a disposable machine or VM, and point them at a throwaway test instance. Keep the machine-neutral rule: no local instance names, hosts or credentials in anything you record. A cloud test instance gets its throwaway `SQL_TEST_PASSWORD`, as in section 5.

#### (a) The Windows upgrade-shape CI job

The workflow is `.github/workflows/darling-upgrade-shapes.yml`. It runs 17 legs: seven on `windows-2022` and ten on `windows-2025`. Each leg installs a real released build with that build's own scripts, then runs this commit's install or upgrade script over it. The legs cover four shapes:
- U1: an install on the default virtual account.
- U2: an install whose service logon was changed to a non-default local account.
- U3: an install whose service was deleted.
- U4: a pre-3.9 folder directly under `C:\` that must still refuse and print the move steps.

The workflow runs on pull requests that touch `Darling/tools/*.ps1`, as the `Darling upgrade shapes` job in the nightly, and by manual dispatch. The release commit often carries no such check, so look for the run at its sha. In the release commit's checks or the nightly, confirm all 17 legs ran at that sha and are green, by name. A skipped leg is not a pass. If there is no run at that sha, start one with `gh workflow run darling-upgrade-shapes.yml --ref <release branch>` and wait for it.

The legs take the last shipped release by themselves: each leg's log names it in its `##### LEG` line. Check that it is the right one. Also read the pin at the top of the workflow, `DARLING_OLD_RELEASE`. It must name a release from before 3.9 that is still downloadable. Record the run URL. If any leg is red or skipped, stop. A red leg blocks the release, and re-running it until it passes is not a fix.

#### (b) `upgrade-darling.ps1` over a real existing install

Do the whole procedure twice. The run from the oldest release still supported comes before the tag. The run from the last release uses the draft's zip and comes before publishing.

- **Which release is the oldest supported:** the oldest `Darling/Darling.Tests/Fixtures/migration-ladder-v<version>.sql` in the tree. `MigrationUpgradeLadderLiveTests` climbs the current ladder over every fixture in that folder. Its `TheMostRecentRelease_HasALadderFixture` check keeps the newest shipped release in the set. So the oldest fixture is the oldest store the tests vouch for. Read the folder at release time, and do not copy a version number into this file. Deleting a fixture drops that release from support, so make it a deliberate decision and not a tidy-up.
- **Set up the old install:** download that release's Darling zip and extract it to the folder that release documented. Early releases (3.3.0 among them) used `C:\PerformanceMonitorDarling`: under `C:\Program Files\` their managed PostgreSQL bootstrap fails with "Access to the path ... pg-runtime is denied". Early releases are also framework-dependent, so install the .NET 10 runtime first on a machine that has none. From an install under `C:\`, `upgrade-darling.ps1` refuses the in-place upgrade and prints the steps that move the install. Follow them, then run the upgrade. Write a `darling.json` that points at one throwaway test instance. Install it the way that release documented: its `install-darling.ps1`, or the manual steps in the README's "Upgrading from a build that predates the script" section when that release has no script. Let it collect for at least two cycles. Before upgrading, record `MAX(version)` from `darling_schema_version` and the account the service runs as. Also record the row counts of two or three `collect.*` tables.
- **Upgrade:** extract the new release zip to a staging folder under `C:\Program Files\` that only administrators can write to. From an elevated PowerShell, run that copy's `upgrade-darling.ps1 -Source <staging folder>`. On the run with the draft's zip, point `-Source` at the downloaded zip. Take `-Sha256` from the draft's `SHA256SUMS.txt`, so the hash path runs too. When the old release predates the script, the new zip's script still runs over it, because it finds the install through the registered service. If the README still tells those users to take the manual procedure, walk that once as well. Record which path worked.
- **Pass, at the script:** it exits 0 without a refusal. It prints that the SHA256 was verified (zip run), that `darling.json` is byte-identical, that the install manifest was written, and "Service is Running".
- **Pass, 10 to 15 minutes later:** after "Service is Running." the script prints four steps, and the tester does them. The Viewer shows every monitored server Online. The collector cards show Failing 0. The service log has a "Postgres store ready (schema v<N>" line from this start. Once the checks pass, run the script again with `-MarkVerified`, which marks the newest upgrade run verified in the install's `upgrade-run.json` and does no upgrade. Run it after the five store checks below pass as well.

  The script does not print the five store checks. They are this checklist's own. Run each from psql on the managed store, where the tables are in the `collect` schema, so qualify every name.
  1. `MAX(version)` equals the new build's top rung: `SELECT MAX(version) FROM collect.darling_schema_version;`
  2. `collect.collection_log` has rows for every configured server in the last 15 minutes: `SELECT server_name, COUNT(*) FROM collect.collection_log WHERE collection_time >= now() AT TIME ZONE 'UTC' - interval '15 minutes' GROUP BY server_name;`
  3. The collector count is about 50 (47 to 52 on 3.13.0), not single digits: `SELECT COUNT(DISTINCT collector_name) FROM collect.collection_log WHERE collection_time >= now() AT TIME ZONE 'UTC' - interval '15 minutes';`
  4. Every non-SUCCESS row since the restart gets read: `SELECT collector_name, status, COUNT(*) FROM collect.collection_log WHERE status <> 'SUCCESS' AND collection_time >= <the restart time, in UTC> GROUP BY collector_name, status;`. YIELDED (the lock-timeout guard) and ANALYZED (the `analysis_pass` row, which is on every fresh and upgraded store) are expected. Any other status is a finding.
  5. One table the release added or changed shows new rows: `SELECT COUNT(*) FROM collect.<table> WHERE collection_time >= now() AT TIME ZONE 'UTC' - interval '15 minutes';`. Pick a table or column that one of the release's own migration rungs adds, and one that collects on the test target, so an empty result means a failure and not a collector the target cannot run.

  The row counts you recorded before the upgrade must still be there, and the service account must be unchanged. A service that is Running but not collecting is a fail.
- **What the tests already cover:** the `*RungTests` classes in `Darling/Darling.Tests` pin each migration rung's SQL and probes on every build, with no database. `MigrationUpgradeLadderLiveTests` replays the current ladder over each released store on a scratch PostgreSQL, in the `Darling PostgreSQL tests` job. `DarlingStoreUpgradeTests` and `DarlingStoreUpgradeRevertTests` cover the bundled runtime swap and the in-place PostgreSQL upgrade. They use the old and new runtimes that `Darling/tools/new-upgraded-store-fixture.ps1` builds, and the nightly sets that up.
- **What the live run adds:** none of those tests runs the upgrade script or the Windows service manager. None of them sees the file ownership and permissions of an install an older build made, or a store holding real rows.
- **Record:** the from and to versions, the install path, and the schema version before and after. Add the five check results and the tail of the script's output.

#### (c) A fresh `install-darling.ps1` run

Use a machine with no prior install and no `C:\ProgramData\PerformanceMonitorDarling` folder. Extract the new Darling zip to `C:\Program Files\PerformanceMonitorDarling` and copy the zip's own `darling.sample.json` to `darling.json`. Point it at the test instance, and run `install-darling.ps1` from an elevated PowerShell.

Pass means three things. The pre-flight `--test-connection` shows PASS for each server. The service is created on its virtual account and reaches Running. The same five store checks from (b) hold after 10 to 15 minutes. The install script does not print them, so run them from psql as (b) describes.

Then run `uninstall-darling.ps1`, with `-PurgeData` on a machine you will reuse (it asks for a typed DELETE, so a run that cannot answer the prompt passes `-PurgeData -ConfirmPurge`), and confirm the service is gone. Record the pre-flight lines and the five check results.

#### (d) The Linux tarball and the container image

The release also attaches `PerformanceMonitorDarling-linux-x64-<version>.tar.gz`, `PerformanceMonitorDarling-compose-<version>.tar.gz` and `SHA256SUMS-linux.txt` (#6123). The `darling-linux` job in `build.yml` builds them. The tarball is a framework-dependent publish of the service, tarred with no wrapper folder. The compose archive is the `Darling/compose/` folder from git in one wrapper folder, with the `darling` image line changed from `:latest` to `:<version>`. The `darling-linux-publish` job uploads them to the draft. It also pushes `ghcr.io/erikdarlingdata/performancemonitor-darling` with the tag `<version>-draft` only. The `release-public` job sets `<version>` and `latest` after publishing. `darling-linux-publish` starts only after the Windows `build` job has passed, signature checks included (#5804). So the Linux files reach the draft some minutes after the Windows ones. A failed Windows build leaves no Linux files and no new image. The tarball waits as a workflow artifact for seven days, so a "Re-run failed jobs" within a week publishes it; after that use "Re-run all jobs".

The tarball has `darling.service`, `install-darling.sh`, `upgrade-darling.sh` and `darling.linux.sample.json` in its root (#9688). The supported shapes are in the README's "Run on Linux" section. One is the compose stack, from the compose archive. The other is the tarball installed by `install-darling.sh` under the tarball's unit, with your own PostgreSQL. 

The scripted Linux upgrade is `upgrade-darling.sh`. Check this by hand on the files of the draft, before publishing:

- **Artifacts:** the tarball, the compose archive and `SHA256SUMS-linux.txt` are on the draft, the checksums match, and the image tag `<version>-draft` exists.
- **Fresh install, compose:** download `PerformanceMonitorDarling-compose-<version>.tar.gz` from the draft, extract it, and bring the stack up from the folder it makes, on a fresh volume. Its compose file names the image tag `:<version>`, which exists only after publishing. So give the draft image that name on the test machine first: `docker pull ghcr.io/erikdarlingdata/performancemonitor-darling:<version>-draft`, then `docker tag ghcr.io/erikdarlingdata/performancemonitor-darling:<version>-draft ghcr.io/erikdarlingdata/performancemonitor-darling:<version>`. Do not run `docker compose pull`. The compose file needs no edit. Check that the `darling` service's `image:` line ends in `:<version>`, not `:latest`. Pass: `docker compose ps` shows the darling container healthy (not `unhealthy`). The log shows the config load and `Postgres store ready`. `collection_log` fills, as in the Windows checks.
- **Fresh install, systemd:** install `libgssapi-krb5-2`, extract the tarball to a staging folder and run its `install-darling.sh`. Fill `/etc/darling/darling.json` and its secret files for a throwaway PostgreSQL 16+ with TimescaleDB, and run the script again. Pass: the script exits `0`, the unit is active and the same store checks hold.
- **Upgrade:** repeat each shape over a store the previous release created. For compose, keep the volume and recreate the container from this release's compose archive and image. For systemd, extract the new tarball to a staging folder and run its `upgrade-darling.sh`. It exits `0`, and `/opt/darling.previous` holds the old build. Pass: the service starts, the store migrates to the new top rung, and collection continues with the earlier rows still present.
- **Oldest supported:** apply the same fixture rule as (b). If that release did not ship a Linux tarball, say so in the record and use the oldest release that did.
- **Record:** the same fields as (b), plus the image digest or tarball checksum you tested.

Put the outcome of (a) to (d) in the release's test record.

### 9. Nightly Build Verification

Before cutting the release, verify the nightly build has been clean:
- Check that the most recent nightly build completed successfully (GitHub Actions) — verify the gated legs BY NAME (`build`, `Darling PostgreSQL tests`); a green wrapper exit code is not evidence, and the nightly publishes assets even when the test leg fails
- The nightly's two Linux legs, `Darling suite on Linux (shard 0 to 3)` and `Darling under systemd (linux-x64 tarball)` (`darling-linux-tests.yml`, #9686), are report-only and never turn the nightly red, so open both BY NAME and read a red one as a finding before the cut
- Confirm no community bug reports against the nightly in the last 24-48 hours
- If any issues were reported and fixed, wait for a new clean nightly before proceeding
- Run the checks in "A long-running install" below on that nightly
- Note the `dev` commit that nightly built. Step 10 cuts `release/<version>` from that commit, so the nightly's result is the release branch's result

#### A long-running install

Run these checks on the project's own machines. A user's or a customer's install is never part of a release. The test install needs weeks of collected rows, at least one SQL Server target and at least one PostgreSQL target. Your local notes name it.

| Check | How |
|---|---|
| Upgrade with real history | Before the upgrade, record the `get_read_latency` figures of the last day. The tool returns 25 rows by default, so raise `limit`. If `truncated` is still true, call it once for each `surface`. Run `upgrade-darling.ps1` from the nightly on the install. Record how long the store migration takes. Then do the five store checks of step 8a (b). |
| Read speed | After one more day, compare `get_read_latency` and `get_slow_reads` with the recorded figures, with the same arguments. Find the cause of each read that got slower. |
| Hourly and daily rollups | Pick one finished day that still has all its raw rows. Compare the totals on a rollup page with the sum of the raw rows for the same server and hours. |
| Every page | Open each page of the web dashboard, each tab of the Viewer and each tab of Lite. Call the MCP tools that the release added or changed. |
| Patroni and PgBouncer pages | Use a throwaway Patroni cluster and a throwaway PgBouncer in containers. |
| PostgreSQL on a managed platform | If the release changed a PostgreSQL collector, create a temporary RDS or Aurora instance. Let Darling collect for two cycles and read `collection_log`. Then delete the instance and the security group rule that you opened for it. |

A test install is smaller than some users' stores. If the release changes a read that grows with the store, also time that read on made rows. Use the largest row count that the issue names.

### 10. Commit and PR

The release gets its own branch, `release/<version>` (for example `release/3.16.0`), so `dev` stays open. The flow was first used for 3.16.0. Before it, the release PR was `dev` into `main` and `dev` held still.

- Cut `release/<version>` from the `dev` commit of the clean nightly that step 9 checked: `git fetch origin`, then `git switch -c release/<version> <that sha>`. Push it.
- The version bump and the CHANGELOG commits (steps 1, 2 and 2a) go on `release/<version>`. NEVER commit directly to `dev` or `main`: branch protection stops it. Do not commit directly to `release/<version>` either. Reach it by pull request with base `release/<version>`.
- `dev` stays open. PRs keep merging to it during the cut. They are in the next release, not this one.
- A fix found during the release gates goes to `release/<version>` by PR. Make its branch from `origin/release/<version>` and open the PR with base `release/<version>`. A fix the release needs and `dev` also needs goes in once, to `release/<version>`, and reaches `dev` in the merge-back below.
- Open the release PR **from `release/<version>` to `main`**. `check-pr-branch.yml` allows a PR to `main` only from `dev` or from a head that matches `release/*`.
- Merge the release PR with **Create a merge commit**, never squash. A squash leaves the release branch's commits out of `main`'s history, so the next release PR conflicts on every file the release changed. 3.10.0 was squashed, and the 3.11.0 release PR could merge only after `main` was merged into `dev` with a merge commit (#6485). An admin merge does not get past a conflict.
- The release PR's CI is the full test gate, slow tests included. A pull request whose base is `main` plans every area, so both suites run every class (the `Cost=Slow` classes too), on the tree the release build compiles. The statement filter release gate (step 4) is one of its steps: it runs in that PR's CI, before the tag, and fails the PR's `CI result` while a statement column is pending. Every check that can block the release is green on that PR before you tag. Do not merge a red release PR and plan to look at it later.
- `release/<version>`'s head must equal the commit the gates ran on, or the delta must be explicitly accepted. `dev` moving is expected and is not a delta. A fix merged to `release/<version>` after a gate ran makes that gate run again.

### 11. Tag and Release

The release stays a draft until all its files are there and tested (#14302). Only people who can write to the repo see a draft. Do these steps in this order: tag, draft, build, approvals, tests, publish.

After the release PR is merged to main:
```
git checkout main && git pull
git tag v{version}
git push origin v{version}
```

Create the release as a draft:
```
gh release create v{version} --draft --verify-tag --title "v{version}" --notes "See CHANGELOG.md for details."
```

Start the build on the tag. A tag push or a new draft does not start it. A run on a branch, or on a tag that has no draft release, fails before anything is signed:
```
gh workflow run build.yml --ref v{version}
```

The run compiles all artifacts, signs them and attaches them to the draft. It also pushes and signs the container image with the tag `<version>-draft`. Anyone can pull that tag. The last steps attest every file and check the draft against that attestation. They fail with the name of each file that is missing, unexpected or different. The commit must be on `main` or on a `release/*` branch, for a rehearsal tag (`-rc.<n>`) too. The run does not repeat the Lite or Darling test suites (#8756), because the release PR's CI was that gate. Monitor at https://github.com/erikdarlingdata/PerformanceMonitor/actions

SignPath blocks on **seven** approval requests, in the order the workflow submits them: **Lite** (zip), **Darling** (service + viewer apphost exes), **Darling Export** (the export tool's win-x64 folder, `DarlingExport` artifact configuration: every exe and dll), **Darling MSI**, **Lite (Velopack)**, **Darling Viewer (Velopack)**, and **the executables Velopack generates** — the Dashboard/Installer signing steps left with their artifacts. The MSI is its own request since the repository variable `DARLING_MSI_SIGNING` was set to 'true' (2026-10-23): the `Sign Darling MSI` step uses the `DarlingMsi` artifact configuration (the MSI file at the root) and is skipped if the variable is unset. The seventh (#3288) comes after `vpk pack` and carries both products in one request: each `Setup.exe`, and the root launcher and `Update.exe` inside each `Portable.zip`. It uses the `SignTemplate` artifact configuration, whose `**/*.exe` and `**/*.dll` includes both need `min-matches="0"` because the batch contains no dll. Two executables per product stay unsigned by design and only inside the `.nupkg` — `lib/app/<App>_ExecutionStub.exe` and `lib/app/Squirrel.exe` — because `releases.<channel>.json` records that package's SHA256 and the delta patches against those bytes; the release guard allowlists exactly those, keyed on the container as well as the path. The `Darling` artifact-configuration slug on signpath.io signs the two apphost exes (`PerformanceMonitor.Darling.Service.exe` at the root and `viewer/PerformanceMonitor.Darling.Viewer.exe`) and leaves the `PerformanceMonitor.*` / third-party dlls and `pg-runtime.zip` alone; if it ever goes missing the single `Sign Darling` step fails the release. The Darling zip (`PerformanceMonitorDarling-{version}.zip` — service at root with `pg-runtime.zip` beside the exe, viewer in `viewer\`) joins the release assets; the pg-runtime build downloads ~340MB on every run. Verify the Darling zip is attached and listed in `SHA256SUMS.txt`, alongside the Lite zip/Setup.exe and the Viewer Setup.exe.

Before you publish, check that the `Darling` artifact configuration on signpath.io signs all four scripts at the root of the Darling zip: `install-darling.ps1`, `upgrade-darling.ps1`, `uninstall-darling.ps1` and `darling-install-common.ps1`. The release stops when one comes back unsigned.

Each request waits 3 hours for its approval. GitHub stops the whole job after 6 hours, so give all seven approvals on the day of the release. If the job fails, use **Re-run failed jobs**. The rerun asks only for the requests that were not signed yet, and always for the last one. SignPath accepts only the first 3 attempts of a run. If a signature check failed the job, fix the cause on signpath.io and delete the matching `signed-*` artifact of the run before the rerun. Without that, the rerun uses the same bad files again.

After 3 attempts, start the build again with the same `gh workflow run` command. The new run asks for all seven approvals again.

#### Test the draft, then publish

Do not publish before the build is green and these tests pass. An unchecked box here blocks publishing:

1. Run step 8 with the signed Setup.exe files of the draft.
2. Compare the downloaded files with `SHA256SUMS.txt` and `SHA256SUMS-linux.txt`.
3. Run 8a (b) from the last release, with the draft's Darling zip.
4. Run all of 8a (d), with the draft's tarball and Compose archive.
5. Last, right before you publish, check the files of the draft again. It needs `gh` with write access and no downloads of the packages:
```
pwsh .github/scripts/release-assets-complete.ps1 -Tag v{version} -Repository erikdarlingdata/PerformanceMonitor
```

If a test fails, do not publish. Fix the fault on `release/<version>` as step 10 describes. Then delete the draft and the tag, and start step 11 again:
```
gh release delete v{version} --cleanup-tag
git tag -d v{version}
```

Delete the rejected image too. The first command prints the id of the version that has the tag `<version>-draft`. The token needs the `delete:packages` scope:
```
gh api --paginate "user/packages/container/performancemonitor-darling/versions?per_page=100" --jq '.[] | select(.metadata.container.tags | index("{version}-draft")) | .id'
gh api --method DELETE user/packages/container/performancemonitor-darling/versions/<id>
```

If the build ran more than once, delete the untagged versions of the earlier runs on the package's page. The signed files stay downloadable as artifacts of the run until you delete it: `gh run delete <run id>`.

Publish the draft with your own account, not from a workflow. An event that a workflow's own token causes starts no other workflow:
```
gh release edit v{version} --draft=false
```

For a maintenance release of an older version line, add `--latest=false`. Without it, GitHub makes that release the latest one, and `:latest` moves back to it. The summary of the build run prints the command with this option when the version is older than the latest release.

Publishing starts `build.yml` a second time. That run checks the files and the signature of the image again. It sets the image tag `<version>` on the image you tested, and moves `:latest` only when GitHub's latest release is this version. When it is green, `darling-helm-release.yml` publishes the Helm chart.

After publishing, check these:

1. Both runs are green.
2. The image tags `<version>` and `<version>-draft` have the same digest, and so has `:latest`. For a maintenance release, `:latest` has not moved. Do not delete `<version>-draft`: the tags are one package version, so `<version>` goes with it.
3. The Helm chart of this version is published.
4. In the prior version of each desktop app, Help → About → download → restart ends in the new version.

#### If SignPath refuses the build

SignPath can refuse a build that was started by hand. Then release through a prerelease. The current `build.yml` does not build when a release is published, so the older file must come back first.

1. Delete the draft and the tag with the two commands above.
2. On a branch from `release/<version>`, list every later change of the workflow and its test:
```
git log --oneline 9148dee07e..HEAD -- .github/workflows/build.yml Darling/Darling.Tests/LinuxReleasePublishOrderTests.cs
```
   Then put the older files back:
```
git checkout 9148dee07e -- .github/workflows/build.yml Darling/Darling.Tests/LinuxReleasePublishOrderTests.cs
```
   The checkout removes every change in that list. Put each one in again by hand, except the changes for #14302. Compare the diff with the list, then merge by PR.
3. Merge `release/<version>` to `main` and tag again.
4. Publish a prerelease. This starts the build and notifies watchers, but the apps and the `releases/latest` page do not offer it:
```
gh release create v{version} --prerelease --verify-tag --title "v{version}" --notes "See CHANGELOG.md for details."
```
5. Approve the seven requests, wait until `Build` is green, and run tests 1 to 4 above. Check 5 does not apply, because the older file attests only two of the files. The image has the tag `<version>` at once. On this path the `:latest` image and the Helm chart move before the tests.
6. Make it the full release. This does not start the build again:
```
gh release edit v{version} --prerelease=false --latest
```
7. In the merge back to `dev`, keep the two files as they are on `dev`.

#### Merge back to `dev`

After the tag and the release, open a PR that merges `release/<version>` into `dev`, and merge it with **Create a merge commit**, never squash. It carries the version bump, the CHANGELOG entry and every fix made on the release branch. Its CI runs, but the `claude-review.yml` pass and the test-count check skip it, because its changes already came in through PRs. Add the fixture `migration-ladder-v<version>.sql` on this PR: `dev` already carries the next version, so `MigrationUpgradeLadderLiveTests.TheMostRecentRelease_HasALadderFixture` fails without it.

A CHANGELOG conflict is expected, because `dev` kept adding entries under `[Unreleased]` during the cut. Resolve it by keeping `dev`'s new entries under `[Unreleased]`, above the released version's entry. Delete `release/<version>` after the merge-back lands.

After each release, make the two `Fixtures/saved-filter-columns.txt` files again (#14308): on the tag `v<version>`, build both test projects, run `PM_SAVED_FILTER_COLUMNS_ROOT="$(pwd -W)" Darling.Tests.exe -class "*SavedColumnFiltersTests"` and the same with `Lite.Tests.exe -class "*SavedColumnFiltersLiteTests"`, commit the files to `dev` by PR, and empty the `s_removedOnPurpose` lists of both tests.

Make the web page's file the same way, with the harness of `dev` and the pages of the tag (Node, no build). In a new empty folder `<old>`: `git archive v<version> Darling/PerformanceMonitor.Darling.Service/wwwroot/js | tar -x -C <old>`, then `node Darling/Darling.Tests/web-saved-filters-harness.mjs <old>/Darling/PerformanceMonitor.Darling.Service/wwwroot/js collect > Darling/Darling.Tests/Fixtures/saved-web-filters.txt`. Commit it in the same PR and empty `s_removedOnPurpose` in `SavedWebFiltersTests`.

### 12. Publish the Darling docs to erikdarling.com (after publishing)

The site pages describe the latest release, never dev. Run this after you publish the release. `tools/docs-site/README.md` has the details.

1. From a checkout that has the tag, run `python tools/docs-site/publish_darling_docs.py --ref v{version} --credentials <the WordPress credentials file named in your local notes> --status publish`. It creates or updates the `darling-docs` page and its children from `docs/darling/` at the tag. Re-running is safe: it finds each page by slug and parent.
2. Open two of the new pages (the parent `darling-docs` and one child such as `install`). Check that the first line names `v{version}`, that the links go to sibling pages and not to `.md` files, and that a table and a code block look right.
3. Add the Darling documentation link to the Feature Docs strip on the landing page (page 13037, slug `free-sql-server-performance-monitoring`; never change that slug). Read the page with `context=edit` first and change only the strip.
4. Submit the new URLs to IndexNow: `POST /wp-json/rankmath/v1/in/submitUrls` with `{"urls": "<the page URLs, one per line>"}`.
5. Compare the platform table in `README.md` with the repository description, the repository topics and the product pages on erikdarling.com. Update each one that is behind.

Between two releases, a docs fix goes live as described in `tools/docs-site/README.md`, under "Publish a docs fix between two releases".

## Notes

- Always test BEFORE merging PRs
- Test across the supported SQL Server version range (2016 SP2 through 2025; 2017 needs CU3 or later). A machine with local instances for this lists them in the repo local CLAUDE.md, along with any that hold real data and must not be written to. Connect via pre-configured sqlcmd contexts so no credentials appear in this file or in any command it runs.
- **NEVER use Express edition** for cloud test instances — Express does not support SQL Agent, and several collectors need Agent surface area
- Azure CLI (`az`) and AWS CLI (`aws`) are both available for creating/destroying test instances
- Always clean up cloud test resources after testing to avoid charges
