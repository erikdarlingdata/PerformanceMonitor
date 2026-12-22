# Managed PostgreSQL test kit (#12271)

`managed-pg-kit.ps1` makes a throwaway Aurora PostgreSQL cluster or RDS PostgreSQL instance with the AWS CLI, applies a
settings profile, prints the variables the live collector class reads, and deletes everything afterwards. The local
containers of `.github/scripts/start-test-pg.ps1` cover community PostgreSQL 10 to 19. This kit covers what only a managed
engine has: the `aurora_stat_*` functions, `aurora_replica_status`, a reader instance, the RDS extension allow list
(`rds.extensions`), a master user that is not a superuser, required TLS with the RDS CA, and Performance Insights.

## Prerequisites

- PowerShell 7 and AWS CLI v2, signed in to an account where you may create RDS, EC2 security groups and parameter groups,
  and for `-WithApiIdentity` (#12288) IAM users with an inline policy and an access key.
- A default VPC in the region (the kit uses its default subnets, which are public).
- A machine that runs the tests and reaches the endpoint on 5432. The security group opens 5432 to the caller's egress
  address only (`https://checkip.amazonaws.com`, as a /32). Pass `-AllowCidr a.b.c.d/32,e.f.g.h/32` when the tests run
  somewhere else. `0.0.0.0/0` is refused.
- `DARLING_TEST_PG` pointing at a throwaway store database, as for every other live class.

## Commands

```powershell
# Aurora PostgreSQL: Serverless v2 writer (0.5 to 2 ACU) plus a reader, the full profile, the newest default engine version.
./Darling/tools/managed-pg/managed-pg-kit.ps1 -Mode Up -Engine aurora -Reader -Profile full -WithApiIdentity
# The first line names the run id. Every other mode takes it.
# -WithApiIdentity (#12288) also makes the run's read-only AWS identity, so the AWS-routed collectors run too.
# For a run that is already up without one:
./Darling/tools/managed-pg/managed-pg-kit.ps1 -Mode Identity -RunId <id>

# Point the live class at it, the way the nightly points the old-target class at local containers.
foreach ($line in @(./Darling/tools/managed-pg/managed-pg-kit.ps1 -Mode Env -RunId <id>)) { $name, $value = $line -split '=', 2; [Environment]::SetEnvironmentVariable($name, $value) }
dotnet run --project Darling/Darling.Tests/Darling.Tests.csproj -c Release --no-build -- -class "*PgCollectorsOnManagedTargetLiveTests*" -showliveoutput

# Switch profiles on the same run (reboots every instance when shared_preload_libraries changes), then run the class again.
./Darling/tools/managed-pg/managed-pg-kit.ps1 -Mode Profile -RunId <id> -Profile bare

# Plain RDS PostgreSQL instead (one instance, db.t4g.medium by default).
./Darling/tools/managed-pg/managed-pg-kit.ps1 -Mode Up -Engine rds -Profile full

# What a run still has, and the teardown.
./Darling/tools/managed-pg/managed-pg-kit.ps1 -Mode Status -RunId <id>
./Darling/tools/managed-pg/managed-pg-kit.ps1 -Mode Down -RunId <id>
./Darling/tools/managed-pg/managed-pg-kit.ps1 -Mode Sweep
```

Other parameters: `-EngineVersion` (for example `16.9`, empty takes the engine's default version), `-Region` (empty takes
the CLI's configured region, else `us-east-1`), `-MinAcu` and `-MaxAcu`, `-InstanceClass` (RDS), `-StateDir`.

`Env` prints `DARLING_TEST_PG_MANAGED_TARGET` (the writer), `DARLING_TEST_PG_MANAGED_READER` (the reader instance's own
endpoint, when there is one), `DARLING_TEST_PG_MANAGED_KIND` (`aurora` or `rds`) and `DARLING_TEST_PG_MANAGED_PROFILE`.
The connection strings carry `SSL Mode=Require` and `Passfile=<state folder>\pgpass`, never the password itself. To run
the tests on another machine, copy the pgpass line there by a private route and point `Passfile=` at it.

When the run has an AWS identity, `Env` also prints `DARLING_TEST_PG_MANAGED_AWS_KEYFILE=<state folder>\aws-key`, the
path of a two-line file (`AWS_ACCESS_KEY_ID=...`, `AWS_SECRET_ACCESS_KEY=...`), never the key. The identity is one IAM user
per run (`pmk-<run id>-api` under the path `/pm-test/`, tagged like the rest), with one inline policy that allows only
the read actions the AWS-routed collectors call: `rds:DescribeDBInstances`, `rds:DescribeDBClusters`,
`rds:DescribeDBLogFiles`, `rds:DownloadDBLogFilePortion`, `pi:GetResourceMetrics`, `pi:DescribeDimensionKeys`,
`rds:DescribeEvents`, `rds:DescribePendingMaintenanceActions` and `cloudwatch:GetMetricData`. Copy the key file the same
private way as the pgpass file and point the variable at it.

## The test class

`Darling/Darling.Tests/PgCollectorsOnManagedTargetLiveTests.cs` connects the way the service does (`EncryptMode`
Mandatory with `TrustServerCertificate`, which is SSL Mode Require, because the RDS CA is not in a stock trust store) and
runs every PostgreSQL collector in `CollectorCatalog.All` that applies to the target twice into the store. It prints one
`OUTCOME` line per collector:

- `rows landed (N in <table>)`, or `ran, 0 rows` for a collector with nothing to report on an idle target,
- `not available, <STATUS>: <explanation>`, the status the worker itself records (`DarlingWorker.PostgresFaultOutcome`
  other than `ERROR`, or the plan capture precondition),
- `gated off by the catalog for this target`,
- `WRONG: <exception>`, which fails the test: the product has no classification for that failure, so an operator would
  see a raw error.

With `DARLING_TEST_PG_MANAGED_AWS_KEYFILE` set (#12288), the class also runs the collectors the worker sends to the AWS
APIs on Aurora and RDS, through the runner entries the worker's dispatch table calls: `pg_deadlocks`, `pg_log_events` and
`pg_plan_capture` (the RDS log API), `pg_cpu_utilization` and `pg_wait_insights` (Performance Insights),
`pg_instance_events` and `pg_instance_cluster` (the RDS control plane) and `pg_instance_metrics` (CloudWatch). The key
goes into the test process's environment for the run, so the SDK's default credential chain finds it, the route the
service takes for a server with no AWS role. Their outcomes use the worker's own catch arms: Performance Insights off is
`EXTENSION_MISSING`, a log setting the reader cannot use is `PERMISSIONS`. An AWS refusal under the kit's identity is
`WRONG`, because the policy holds every action the product names. Without the variable those collectors print
`not run here`, as before.

It also prints `FACT` lines: `rds.extensions`, `shared_preload_libraries`, `track_io_timing`, which of the optional
extensions the collectors probe for are available, and the `aurora*` functions the engine has. It skips when the target
variable is not set, so no CI leg runs it.

`PgCollectorsOnOldTargetsLiveTests` does not take a managed target as is: it keys on a PostgreSQL major, connects with
TLS optional and no certificate setting, and writes to a `target_workload` table that `start-test-pg.ps1` creates as the
superuser.

## Profiles

| Setting | `full` | `bare` |
|---|---|---|
| `shared_preload_libraries` | `pg_stat_statements,auto_explain` | empty (if AWS refuses an empty value, the engine default, and the kit warns) |
| `track_io_timing` | on | engine default |
| `pg_stat_statements.track` | `all` | engine default |
| `auto_explain.log_min_duration`, `auto_explain.log_format` | 1000 ms, `json` | engine default |
| `log_min_duration_statement` | 1000 ms | engine default |
| `log_lock_waits`, `log_checkpoints`, `log_temp_files = 0`, `log_autovacuum_min_duration = 10000` | set | engine default |
| `log_destination` | `csvlog` | engine default |
| `rds.force_ssl` | 1 | 1 |
| Performance Insights | on (7 day retention, the free tier) | off |

Aurora keeps the settings in the cluster parameter group, RDS in the instance's DB parameter group. A profile switch
resets a parameter the new profile leaves at the default, sets the rest, turns Performance Insights on or off per
instance, and reboots every instance only when a static parameter changed. A setting an engine version does not offer is
skipped with a warning, except `shared_preload_libraries`, which stops the run.

## Cost

Roughly: a Serverless v2 instance at 0.5 ACU costs well under a dollar an hour, so a writer plus a reader for an hour of
testing is around a dollar. Aurora storage and I/O for a test this size are cents. A `db.t4g.medium` RDS instance is a few
cents an hour. Performance Insights with 7 day retention is in the free tier. Creating a cluster takes roughly 10 to 15
minutes and deleting one roughly 5 to 10, and the meter runs the whole time, so tear down as soon as the tests finish.

## Teardown and sweep

Every resource carries `pm-test=managed-pg-kit` and `pm-test-run=<run id>`: the security group, the DB subnet group, the
parameter group(s), the cluster, every instance and the IAM user. `-Mode Down` first deletes the IAM user's access keys,
its inline policy and the user, then the run's instances (no final snapshot), then the
cluster, then the parameter groups, the subnet group and the security group (each retried while AWS still reports it in
use), then lists by tag again and prints `verify (run <id>, by tag): Instances=0 Clusters=0 ...`. It fails when anything
is left. `-Mode Sweep` does the same for every run, for a run whose state folder is gone or whose Up died part way.
Neither mode deletes anything without the `pm-test=managed-pg-kit` tag, and the account's default security group is never
used.

The password is generated per run, written only to the state folder (outside the repository), and reaches the AWS CLI
through a `--cli-input-json` file deleted after the call. The access key is written only to `aws-key` in the same folder
and never printed. `Down` deletes the password, pgpass and aws-key files.

## What the first run recorded (Aurora PostgreSQL 17.9, RDS PostgreSQL 18.3)

- `log_checkpoints` is not modifiable in an Aurora cluster parameter group, so the kit warns and goes on.
- `pg_wait_sampling`, `pg_stat_kcache`, `pg_qualstats` and `system_stats` are not on the RDS allow list
  (`rds.extensions`) of either engine, so `pg_kernel_stats`, `pg_predicate_stats` and `pg_host_stats` can only report
  `EXTENSION_MISSING` there, which they do. `pg_buffercache` and `pg_cron` are allowed but not created by default.
- Aurora creates `pg_stat_statements` in `postgres` by default. RDS preloads it but does not create it, and
  `pg_statement_stats` reports `EXTENSION_MISSING` until someone runs `CREATE EXTENSION pg_stat_statements`.
- The reader instance gets the catalog's recovery gates (`pg_autovacuum_stats`, `pg_index_bloat` and others are off).
- With the AWS identity (#12288, Aurora 17.9 writer and reader): every AWS-routed collector ran. With `full` they landed
  rows or reported an empty window. With `bare` (Performance Insights off) `pg_cpu_utilization` and `pg_wait_insights`
  report `EXTENSION_MISSING`. Aurora's own defaults for `track_io_timing` (on) and `log_autovacuum_min_duration`
  (10000) equal the `full` values, so a reset does not change what the target shows for those two.

## What a managed target cannot test

- Superuser-only paths: the master user holds `rds_superuser`, not superuser. Anything that needs `pg_read_file` on the
  server's log directory or `ALTER SYSTEM` behaves as it does for a customer's RDS login.
- The AWS routes under an AWS role: the kit's identity is read through the default credential chain, so the
  per-server role path (`AwsRoleKey`, STS assume-role) is not exercised.
- Extensions outside the RDS allow list (see above). Each run prints the allow list answer as a `FACT` line.
- Operating system metrics and failover timing: the host is not reachable and a failover is not part of a run.
