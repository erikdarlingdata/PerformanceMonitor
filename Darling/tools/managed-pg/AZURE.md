# Azure Database for PostgreSQL test kit (#12286)

`azure-pg-kit.ps1` makes a throwaway Azure Database for PostgreSQL flexible server with the az CLI, applies a settings
profile, prints the variables `PgCollectorsOnManagedTargetLiveTests` reads, and deletes everything afterwards. It is the
Azure counterpart of `managed-pg-kit.ps1` (README.md in this folder), and it covers what only Azure has: the
`azure.extensions` allow list, an admin login that holds `azure_pg_admin` and not superuser, required TLS, no server log
files, and Azure's own `azure_sys` Query Store.

## Prerequisites

- PowerShell 7 and the az CLI, signed in (`az login`) to a subscription where you may create resource groups.
- The `Microsoft.DBforPostgreSQL` resource provider registered on the subscription. `Up` registers it when it is not
  (free, once per subscription, the only thing the kit does outside its own resource group).
- A machine that runs the tests and reaches the server on 5432. The firewall opens to the caller's egress address only
  (`https://checkip.amazonaws.com`). Pass `-AllowIp a.b.c.d,e.f.g.h` when the tests run somewhere else. `0.0.0.0` (the
  "allow Azure services" rule) and ranges are refused.
- psql, for the extension SQL (`-PsqlPath`, else psql on PATH). Without it the kit writes the SQL to the state folder and
  says to run it.
- `DARLING_TEST_PG` pointing at a throwaway store database, as for every other live class.

## Commands

```powershell
# A burstable flexible server (Standard_B1ms, 32 GiB), PostgreSQL 18, the full profile, in eastus2.
./Darling/tools/managed-pg/azure-pg-kit.ps1 -Mode Up -Profile full
# The first line names the run id. Every other mode takes it.

# Point the live class at it.
foreach ($line in @(./Darling/tools/managed-pg/azure-pg-kit.ps1 -Mode Env -RunId <id>)) { $name, $value = $line -split '=', 2; [Environment]::SetEnvironmentVariable($name, $value) }
dotnet run --project Darling/Darling.Tests/Darling.Tests.csproj -c Release --no-build -- -class "*PgCollectorsOnManagedTargetLiveTests*" -showliveoutput

# Switch profiles on the same run (restarts the server when shared_preload_libraries changes), then run the class again.
./Darling/tools/managed-pg/azure-pg-kit.ps1 -Mode Profile -RunId <id> -Profile bare

# What a run still has, and the teardown.
./Darling/tools/managed-pg/azure-pg-kit.ps1 -Mode Status -RunId <id>
./Darling/tools/managed-pg/azure-pg-kit.ps1 -Mode Down -RunId <id>
./Darling/tools/managed-pg/azure-pg-kit.ps1 -Mode Sweep
```

Other parameters: `-EngineVersion` (default 18, the newest major Azure lists as generally available in December 2026. 19
is in preview), `-Location` (default `eastus2`), `-SkuName` (`Standard_B1ms` or `Standard_B2s`), `-StorageSizeGb`
(default 32, the smallest), `-StateDir`, `-PassfilePath` (Env only, see below).

A subscription can get `SkuNotAvailable` for a burstable size in a region it otherwise lists (the first run got it in
eastus2). Pass another `-Location`, for example `centralus`, and run `Down` for the failed run id first: its resource
group exists even though the server does not.

`Env` prints `DARLING_TEST_PG_MANAGED_TARGET`, `DARLING_TEST_PG_MANAGED_KIND=azure` and
`DARLING_TEST_PG_MANAGED_PROFILE`. The connection string carries `SSL Mode=Require` and `Passfile=<state folder>\pgpass`,
never the password. To run the tests on another machine, copy the pgpass file there by a private route and pass its path
there as `-PassfilePath`. With kind `azure`, the class also fails when the connect probe takes the target for Aurora or
RDS, and it prints `azure.extensions` as a `FACT` line.

## Profiles

| Setting | `full` | `bare` |
|---|---|---|
| `azure.extensions` | the probed extensions Azure offers: `pg_stat_statements,pg_buffercache,hypopg` on 18 | Azure default (empty) |
| extensions created in `postgres` | the same three | dropped (before `azure.extensions` is reset) |
| `shared_preload_libraries` | `pg_stat_statements,auto_explain` | Azure default (`pg_cron,pg_stat_statements`) |
| `track_io_timing` | on | Azure default (off) |
| `pg_stat_statements.track` | `all` | default |
| `auto_explain.log_min_duration`, `auto_explain.log_format` | 1000 ms, `json` | default |
| `log_min_duration_statement`, `log_lock_waits`, `log_checkpoints`, `log_temp_files = 0`, `log_autovacuum_min_duration = 10000` | set | default |
| `pg_qs.query_capture_mode`, `pgms_wait_sampling.query_capture_mode` (Azure Query Store) | `top`, `all` | default (off) |
| `require_secure_transport` | on | on |

Azure always preloads its own libraries as well (`azure`, `pg_qs`, `pgaadauth`, `pgms_stats`, `pgms_wait_sampling`,
`pg_availability`). A profile asks for `pg_qualstats`, `pg_wait_sampling`, `pg_stat_kcache` and `system_stats` too, and
the kit warns that Azure does not offer them (it intersects with the parameters' allowed values).

## What Azure offers to the collectors (PostgreSQL 18, December 2026)

| Extension or library a collector probes | Azure |
|---|---|
| `pg_stat_statements` | offered (allow list and preload) |
| `auto_explain` | offered (preload only, not an extension) |
| `pg_buffercache` | offered |
| `hypopg` | offered |
| `pg_cron` | offered, not created by default |
| `pg_qualstats` | not offered (`CREATE EXTENSION` answers "is not available") |
| `pg_wait_sampling` | not offered (the collector's `pg_stat_activity` sampler runs instead) |
| `pg_stat_kcache` | not offered |
| `system_stats` | not offered |

## What Azure exposes inside the database, and what it does not

- No host CPU or memory figure through SQL. `pg_host_stats` needs `system_stats`, which Azure does not offer.
  `pg_cpu_utilization` reads CPU and memory from Azure Monitor when the server has an Azure resource id. Host CPU, memory, IOPS and storage are
  Azure Monitor metrics (`cpu_percent`, `memory_percent`, `storage_percent`, `read_iops`, `write_iops` and others),
  read through the Azure Resource Manager API, not through SQL.
- `pg_catalog.pg_postmaster_memory()` returns the postmaster's private and shared writable KB. That is one process, not
  the host.
- The `azure_sys` database holds Azure's Query Store when `pg_qs.query_capture_mode` is on: `query_store.qs_view` has a
  per-query `cpu_time` beside the timing and block columns, in 15 minute intervals, and
  `query_store.pgms_wait_sampling_view` has waits by query when `pgms_wait_sampling.query_capture_mode` is on.
- No server log files through SQL: `logging_collector` is off, `log_directory` does not exist, `pg_read_file` belongs to Azure's own
  superuser and the admin can grant neither `EXECUTE` on it nor `pg_read_server_files`. Darling reads the log
  files through Azure instead. That needs the server's Azure resource id and the server parameter
  `logfiles.download_enable` set to `on` (it is off by default). Azure HorizonDB has no such files.

## Azure Monitor identity (-WithApiIdentity, #12343)

`-WithApiIdentity` (on `Up`, or on `Profile` for a run that has none) makes the identity the Azure Monitor CPU read runs
under (`AzureMonitorCpuIngestor`, #12337), so a live test can prove the read against a real server. It is the counterpart
of `managed-pg-kit.ps1 -WithApiIdentity` on AWS.

```powershell
./Darling/tools/managed-pg/azure-pg-kit.ps1 -Mode Up -Profile full -WithApiIdentity
```

- What it makes: an app registration and service principal `pm-pgtest-<run id>` with one secret (valid two days), and the
  built-in `Monitoring Reader` role assigned to it on the run's resource group `rg-pm-pgtest-<run id>` only, never on the
  subscription. A second one, `pm-pgtest-<run id>-norole`, holds no role: the live test uses it to see the Monitoring
  Reader refusal (`AzureMonitorPreconditionException`) without touching any other resource.
- What it can read: Azure Monitor metrics and the resource properties of what sits in the run's resource group, which is
  the one server. `Monitoring Reader` grants read actions only (no write, no data plane, no secrets). It cannot read any
  other resource group.
- Where the secrets are: files in the run's state folder (`azure-sp-secret`, `azure-sp-norole-secret`), never printed and
  never passed on a command line. `Env` adds `DARLING_TEST_AZURE_TENANT_ID`, `DARLING_TEST_AZURE_CLIENT_ID`,
  `DARLING_TEST_AZURE_SECRET_FILE` (a path), `DARLING_TEST_AZURE_RESOURCE_ID` (the server's resource id) and the
  `DARLING_TEST_AZURE_NOROLE_*` pair for the no-role identity. `-SecretDirPath` names another folder in those paths when
  the tests run on another machine: copy the two files there by a private route.
- Wait a few minutes after `Up` before the read: the role assignment takes a while to reach Azure Monitor, and the first
  one-minute metric points appear a few minutes after the server is ready.
- Teardown: `Down` deletes the role assignment, the service principals and the app registrations before the resource
  group, then prints `verify (run <id>, by app id)` and `verify (run <id>, by name prefix pm-pgtest-<id>)` lines, and fails
  when anything is left. It warns about `pm-pgtest-*` registrations that belong to other runs. `Sweep` removes every
  `pm-pgtest-<run id>` and `pm-pgtest-<run id>-norole` registration whose run's resource group is gone, and no other
  name. Azure keeps a deleted app registration in the directory's recycle bin for 30 days, where it holds no role and
  cannot sign in.
- The signed-in `az` account needs the right to create app registrations in the directory and to assign roles on the
  run's resource group (Owner or User Access Administrator there).

## Cost

Roughly: a `Standard_B1ms` server costs a couple of cents an hour, and 32 GiB of storage is a few dollars a month,
billed by the hour, so a run of an hour or two costs well under a dollar. Creating a server takes roughly 5 minutes, a
restart after a preload change a few, and deleting the resource group a few more. The meter runs until the server is
deleted, so tear down as soon as the tests finish.

## Teardown and sweep

Everything a run makes sits in one resource group, `rg-pm-pgtest-<run id>`, tagged `pm-test=managed-pg-kit` and
`pm-test-run=<run id>`, and so does the server. `-Mode Down` deletes that group only when it carries the name prefix, the
kit tag and the run's tag, then lists by tag again and prints `verify (run <id>, by tag): ResourceGroups=0`. It fails
when anything is left. `-Mode Sweep` does the same for every group that carries the prefix and both tags, for a run
whose state folder is gone or whose Up died part way. Neither mode reads or deletes any other resource group.

The password is generated per run (letters and digits), written only to the state folder (outside the repository), and
reaches the az CLI as `--admin-password @<file>`, which the CLI reads from the file. `Down` deletes the password and
pgpass files.

## What an Azure target cannot test

- Superuser-only paths: the admin holds `azure_pg_admin`, not superuser.
- The log readers (`pg_deadlocks`, `pg_log_events`, `pg_plan_capture`): there are no log files to read (see above).
- Extensions outside the allow list (see above).
- Host metrics and failover: the host is not reachable, the burstable tier has no high availability, and a failover is
  not part of a run.
