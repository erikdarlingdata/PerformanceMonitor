<#
.SYNOPSIS
  Starts, stops, or describes the throwaway PostgreSQL clusters the Darling.Tests live classes need (#6656).

.DESCRIPTION
  Lifted from build.yml's darling-pg job (the "Initialize and start throwaway PostgreSQL" and "Initialize and start the
  log-format PostgreSQL clusters" steps, the "Warn if a PostgreSQL worker crashed" and "Stop PostgreSQL" steps, and the
  DARLING_TEST_PG* env block of "Run Darling PG tests"), so the new PR workflow's test legs set up the same eight
  clusters the old shards did. Run from the repository root, after Darling/artifacts/pg-runtime.zip was extracted to
  Darling/artifacts/pg-runtime.

  -Mode Start   initdb + start the 5541 store and the nine log-format clusters (5542-5550), create the `darling`
                database on each, and run the 5545 workload (one real error, connection and lock-wait event in its log).
  -Mode Env     print the DARLING_TEST_PG* variables the live classes read, one NAME=VALUE per line, and nothing else.
                run-ci-leg.ps1 reads them from here so the ports live in one place.
  -Mode Stop    warn on a worker that died with an exception, then stop every cluster that has a data directory
                (the old-target clusters of -Mode StartTargets too, each with its own pg_ctl).
                Best-effort and always exits 0, so it can sit in an always() step.
  -Mode StartTargets
                #6985: for each major in -Majors, fetch that real old PostgreSQL (Darling/tools/fetch-pg-target.ps1, cached),
                initdb and start ONE trust-auth loopback cluster on port 5600 + the major (10 -> 5610) with
                shared_preload_libraries = 'pg_stat_statements', create the `darling` database and the extension in it, and
                run a small workload so the statement, table and index views have rows. These are monitored TARGETS only:
                they never hold a store, and the 5541 store and the 5542-5550 clusters are untouched. Needs the 18 runtime
                extracted too (the store), but starts nothing of it. Env prints DARLING_TEST_PG_TARGET_<major> for the same
                -Majors.

  Ports. Every port named above is a base port. -PortOffset (default: the DARLING_TEST_PG_PORT_OFFSET environment
  variable, else 0) is added to each one, in Start, StartTargets and Env: the store listens on 5541 + the offset, the
  log-format clusters on 5542-5550 + the offset and an old-major target on 5600 + the major + the offset. With no offset
  every port is its base port. -Mode Stop takes no offset: it finds the clusters by their data directories under -TempDir.
  The offset is a whole number, 0 or more, that keeps the highest port (5550, or 5600 + the largest -Majors entry, plus
  the offset) at or below 65535; anything else stops the script with an error.

  A second run on one machine uses its own -TempDir (the data directories and logs are named by -TempDir, not by the
  port), its own -PortOffset and its own repository checkout (the runtimes under Darling\artifacts belong to -Root). The
  same offset goes to Start, StartTargets and Env; run-ci-leg.ps1 reads -Mode Env, so the environment variable carries
  the offset to it. Offsets 100 apart keep the runs' port ranges apart (the store and log-format clusters take ten ports,
  the targets 5600 + the major):
      $env:DARLING_TEST_PG_PORT_OFFSET = 100
      .github\scripts\start-test-pg.ps1 -Mode Start -TempDir C:\pg-b
      .github\scripts\run-ci-leg.ps1 ...
      .github\scripts\start-test-pg.ps1 -Mode Stop -TempDir C:\pg-b

  The superuser is `darling` with trust auth: acceptable only on an ephemeral, loopback-only CI runner with throwaway
  data. The worker settings on 5541 are at least the product's own derivation (timescaledb.max_background_workers =
  HypertableCount + 2, max_worker_processes = 3 + that + 8; #1888), with room for new hypertables.
  CiClusterWorkerSizingTests keys on the literal `"$dataDir\postgresql.conf"` line below, so keep that variable name for the store cluster.
#>
param(
    [ValidateSet('Start', 'Env', 'Stop', 'StartTargets')][string] $Mode = 'Start',
    # #6985: the old PostgreSQL majors to start as monitored targets (StartTargets) or to name in Env. Empty: none, which
    # leaves Env's output exactly what it was.
    [string[]] $Majors = @(),
    # The repository root (the workspace). Default: the current directory.
    [string] $Root = (Get-Location).Path,
    # Where the data directories and logs go. Default: the runner temp folder, else the system temp folder.
    [string] $TempDir = $(if ($env:RUNNER_TEMP) { $env:RUNNER_TEMP } else { [System.IO.Path]::GetTempPath().TrimEnd('\', '/') }),
    # Added to every port (see the Ports paragraph above). Empty or unset: 0. A string, not an int, so a bad value from the
    # environment variable is rejected below with a message that names it, not by the parameter binder.
    [string] $PortOffset = $env:DARLING_TEST_PG_PORT_OFFSET
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
$bin = Join-Path $Root 'Darling\artifacts\pg-runtime\pgsql\bin'
$targetsRoot = Join-Path $Root 'Darling\artifacts\pg-targets'
# The base ports, before the offset. One loopback port per old major, clear of the store (5541) and the log-format
# clusters (5542-5550).
$targetBasePort = 5600

# -Mode Stop finds its clusters by data directory and never reads a port, so it neither reads nor rejects an offset (it
# has to exit 0).
$offset = 0
if ($Mode -ne 'Stop') {
    $highestBasePort = 5550
    foreach ($m in $Majors) { $highestBasePort = [Math]::Max($highestBasePort, $targetBasePort + [int]$m) }
    $offsetText = "$PortOffset".Trim()
    if ($offsetText -ne '') {
        $parsed = 0
        if (-not [int]::TryParse($offsetText, [System.Globalization.NumberStyles]::Integer, [System.Globalization.CultureInfo]::InvariantCulture, [ref] $parsed)) {
            throw "-PortOffset / DARLING_TEST_PG_PORT_OFFSET must be a whole number, not '$offsetText'"
        }
        if ($parsed -lt 0) { throw "-PortOffset / DARLING_TEST_PG_PORT_OFFSET must not be negative, not $parsed" }
        if (($highestBasePort + [long]$parsed) -gt 65535) {
            throw "-PortOffset / DARLING_TEST_PG_PORT_OFFSET $parsed puts the highest port ($highestBasePort + $parsed) past 65535"
        }
        $offset = $parsed
    }
}

# Every port the clusters and the Env output use: the base port plus the offset.
$storePort = 5541 + $offset
$csvlogPort = 5542 + $offset
$jsonlogPort = 5543 + $offset
$stderrCsvlogPort = 5544 + $offset
$logTargetPort = 5545 + $offset
$rotateStderrPort = 5546 + $offset
$rotateCsvlogPort = 5547 + $offset
$rotateJsonlogPort = 5548 + $offset
$logzoneBerlinPort = 5549 + $offset
$logzoneLaPort = 5550 + $offset
function Get-TargetPort([string] $major) { return $targetBasePort + [int]$major + $offset }

if ($Mode -eq 'Env') {
    $c = { param($port) "Host=127.0.0.1;Port=$port;Username=darling;Database=darling" }
    $vars = [ordered]@{
        DARLING_TEST_PG                     = & $c $storePort
        DARLING_TEST_PGRUNTIME              = (Join-Path $Root 'Darling\artifacts\pg-runtime')
        DARLING_TEST_PG_CSVLOG              = & $c $csvlogPort
        DARLING_TEST_PG_CSVLOG_AUTOEXPLAIN  = & $c $csvlogPort
        # csvlog-only from its first start, with log_timezone = 'UTC': PgLogTailStderrSiblingLiveTests' #4019 case.
        DARLING_TEST_PG_CSVLOG_ONLY         = & $c $csvlogPort
        DARLING_TEST_PG_JSONLOG             = & $c $jsonlogPort
        DARLING_TEST_PG_AUTOEXPLAIN         = & $c $stderrCsvlogPort
        DARLING_TEST_PG_CSVLOG_SIBLING      = & $c $stderrCsvlogPort
        DARLING_TEST_PG_LOG_TARGET          = & $c $logTargetPort
        DARLING_TEST_PG_UTC_LOG_TARGET      = & $c $logTargetPort
        # #4704: dedicated rotation clusters (base ports 5546 stderr, 5547 csvlog, 5548 jsonlog).
        DARLING_TEST_PG_LOGROTATE           = & $c $rotateStderrPort
        DARLING_TEST_PG_LOGROTATE_CSV       = & $c $rotateCsvlogPort
        DARLING_TEST_PG_LOGROTATE_JSON      = & $c $rotateJsonlogPort
        # #6866: log_timezone is a named local zone (base ports 5549 Europe/Berlin on stderr, 5550 America/Los_Angeles on csvlog).
        DARLING_TEST_PG_LOGZONE_BERLIN      = & $c $logzoneBerlinPort
        DARLING_TEST_PG_LOGZONE_LA          = & $c $logzoneLaPort
    }
    # #6985: the old-target clusters StartTargets starts, named only for the majors the caller asks for.
    foreach ($m in $Majors) { $vars["DARLING_TEST_PG_TARGET_$m"] = & $c (Get-TargetPort $m) }
    foreach ($k in $vars.Keys) { Write-Output "$k=$($vars[$k])" }
    exit 0
}

if ($Mode -eq 'Stop') {
    # PR #5480: a TimescaleDB job worker died with 0xC0000005 in two CI runs and both read "success", because the
    # postmaster restarts and the tests retry. The crash shows only in the PostgreSQL log, so this turns it into a warning.
    $log = Join-Path $TempDir 'darling-pg.log'
    if (Test-Path $log) {
        $hits = @(Select-String -Path $log -Pattern 'terminated by exception' -SimpleMatch)
        foreach ($hit in ($hits | Select-Object -First 5)) {
            $line = $hit.Line
            if ($line.Length -gt 300) { $line = $line.Substring(0, 300) }
            Write-Host "::warning title=PostgreSQL worker terminated by exception::$line"
        }
        if ($hits.Count -gt 0) { Write-Host "$($hits.Count) 'terminated by exception' line(s) in darling-pg.log" }
    }
    # #4160: each stop is independent and best-effort: a cluster that never started has no data dir to stop, and one
    # stop failing must not skip the others' cleanup.
    if (Test-Path (Join-Path $bin 'pg_ctl.exe')) {
        foreach ($name in 'darling-pgdata', 'darling-pgdata-csvlog', 'darling-pgdata-jsonlog', 'darling-pgdata-stderrcsvlog',
                          'darling-pgdata-logtarget', 'darling-pgdata-rotate-stderr', 'darling-pgdata-rotate-csvlog',
                          'darling-pgdata-rotate-jsonlog', 'darling-pgdata-logzone-berlin', 'darling-pgdata-logzone-la') {
            $dataDir = Join-Path $TempDir $name
            if (Test-Path $dataDir) { & (Join-Path $bin 'pg_ctl.exe') -D $dataDir -m fast -w stop }
        }
    }
    # #6985: an old-target cluster is stopped by its own major's pg_ctl, found from the data directory's name.
    foreach ($dir in @(Get-ChildItem -Path $TempDir -Directory -Filter 'darling-pgtarget-*' -ErrorAction SilentlyContinue)) {
        $targetCtl = Join-Path $targetsRoot "$($dir.Name.Substring('darling-pgtarget-'.Length))\pgsql\bin\pg_ctl.exe"
        if (Test-Path $targetCtl) { & $targetCtl -D $dir.FullName -m fast -w stop }
    }
    exit 0
}

if ($Mode -eq 'StartTargets') {
    foreach ($m in $Majors) {
        $port = Get-TargetPort $m
        $treeLines = @(& (Join-Path $Root 'Darling\tools\fetch-pg-target.ps1') -Major $m -OutputDirectory $targetsRoot)
        $targetBin = Join-Path ($treeLines | Select-Object -Last 1) 'bin'
        $targetData = Join-Path $TempDir "darling-pgtarget-$m"
        $targetLog = Join-Path $TempDir "darling-pgtarget-$m.log"
        & "$targetBin\initdb.exe" -D $targetData -U darling -A trust --encoding=UTF8
        if ($LASTEXITCODE -ne 0) { throw "initdb failed for the PostgreSQL $m target ($LASTEXITCODE)" }
        Add-Content -Path "$targetData\postgresql.conf" -Value "port = $port"
        Add-Content -Path "$targetData\postgresql.conf" -Value "listen_addresses = '127.0.0.1'"
        Add-Content -Path "$targetData\postgresql.conf" -Value "shared_preload_libraries = 'pg_stat_statements'"
        # No compute_query_id: the setting exists from 14 and an older server refuses to start on an unknown one.
        Add-Content -Path "$targetData\postgresql.conf" -Value "track_io_timing = on"
        Add-Content -Path "$targetData\postgresql.conf" -Value "fsync = off"
        # synchronous_commit stays on (#7012): a commit that returns before its WAL is flushed leaves the committed hint bits unset, so VACUUM cannot mark pages all-visible and an index scan cannot mark dead entries. With fsync off the flush never waits on disk.
        Add-Content -Path "$targetData\postgresql.conf" -Value "full_page_writes = off"
        & "$targetBin\pg_ctl.exe" -D $targetData -l $targetLog -w start
        if ($LASTEXITCODE -ne 0) { if (Test-Path $targetLog) { Get-Content $targetLog -Tail 50 }; throw "pg_ctl start failed for the PostgreSQL $m target ($LASTEXITCODE)" }
        & "$PSScriptRoot\wait-pg-ready.ps1" -Bin $bin -Port $port -LogFile $targetLog
        & "$targetBin\createdb.exe" -h 127.0.0.1 -p $port -U darling darling
        if ($LASTEXITCODE -ne 0) { throw "createdb failed for the PostgreSQL $m target ($LASTEXITCODE)" }

        # The extension, then a small workload: a table with a primary key, rows, an index scan, a sequential scan, an
        # update and a plain statement or two, so pg_stat_statements, pg_stat_user_tables and pg_stat_user_indexes have
        # rows the collectors can read. Bounded and loud, like the 5545 workload below.
        $targetArgs = @("-h", "127.0.0.1", "-p", "$port", "-U", "darling", "-d", "darling", "-v", "ON_ERROR_STOP=1")
        & "$targetBin\psql.exe" @targetArgs -c "CREATE EXTENSION pg_stat_statements"
        if ($LASTEXITCODE -ne 0) { throw "CREATE EXTENSION pg_stat_statements failed on the PostgreSQL $m target ($LASTEXITCODE)" }
        # pg_buffercache (contrib, in the EDB zip) is what pg_buffer_usage reads; the runner raises the #6888 precondition without it.
        & "$targetBin\psql.exe" @targetArgs -c "CREATE EXTENSION pg_buffercache"
        if ($LASTEXITCODE -ne 0) { throw "CREATE EXTENSION pg_buffercache failed on the PostgreSQL $m target ($LASTEXITCODE)" }
        & "$targetBin\psql.exe" @targetArgs -c "CREATE TABLE target_workload (id int PRIMARY KEY, payload text); INSERT INTO target_workload SELECT g, md5(g::text) FROM generate_series(1, 2000) AS g; ANALYZE target_workload"
        if ($LASTEXITCODE -ne 0) { throw "the PostgreSQL $m target workload (setup) failed ($LASTEXITCODE)" }
        & "$targetBin\psql.exe" @targetArgs -c "SELECT payload FROM target_workload WHERE id = 42" -c "SELECT count(*) FROM target_workload WHERE payload LIKE 'a%'" -c "UPDATE target_workload SET payload = payload || 'x' WHERE id <= 100" -c "SELECT pg_sleep(0.1)"
        if ($LASTEXITCODE -ne 0) { throw "the PostgreSQL $m target workload (queries) failed ($LASTEXITCODE)" }
    }
    exit 0
}

# ---- Start ----
if (-not (Test-Path (Join-Path $bin 'pg_ctl.exe'))) { throw "pg-runtime is not extracted: no $bin\pg_ctl.exe" }

# The store cluster (port 5541). #1888: the worker settings are not optional: PostgreSQL's default
# max_worker_processes = 8 cannot launch TimescaleDB's per-hypertable policy jobs, and the tests would run a
# configuration no customer runs.
$dataDir = Join-Path $TempDir 'darling-pgdata'
$logFile = Join-Path $TempDir 'darling-pg.log'
& "$bin\initdb.exe" -D $dataDir -U darling -A trust --encoding=UTF8
if ($LASTEXITCODE -ne 0) { throw "initdb failed ($LASTEXITCODE)" }
# #7098: initdb runs once. This is a copy of the new, never-started, never-edited data directory, taken before the 5541
# block below writes its settings; every log-format cluster starts from a copy of it (initdb took about 2.7 s a cluster).
# The clusters share a system identifier, which only matters to physical replication between them, and none is set up.
$pristineDir = Join-Path $TempDir 'darling-pg-initdb-template'
$currentUserSid = [System.Security.Principal.WindowsIdentity]::GetCurrent().User.Value
& robocopy.exe $dataDir $pristineDir /E /NFL /NDL /NJH /NJS /NP /NC /NS | Out-Null
# robocopy exits 0-7 for success (1 = files copied) and 8 or more for a failure.
if ($LASTEXITCODE -ge 8) { throw "robocopy of the initdb template failed ($LASTEXITCODE)" }
$global:LASTEXITCODE = 0
Add-Content -Path "$dataDir\postgresql.conf" -Value "shared_preload_libraries = 'timescaledb,pg_stat_statements'"
Add-Content -Path "$dataDir\postgresql.conf" -Value "port = $storePort"
Add-Content -Path "$dataDir\postgresql.conf" -Value "listen_addresses = '127.0.0.1'"
Add-Content -Path "$dataDir\postgresql.conf" -Value "timescaledb.max_background_workers = 96"
Add-Content -Path "$dataDir\postgresql.conf" -Value "max_worker_processes = 107"
# #12639: the lock-stats live test prepares transactions, which the default of 0 refuses.
Add-Content -Path "$dataDir\postgresql.conf" -Value "max_prepared_transactions = 10"
Add-Content -Path "$dataDir\postgresql.conf" -Value "fsync = off"
# synchronous_commit stays on (#7012): a commit that returns before its WAL is flushed leaves the committed hint bits unset, so VACUUM cannot mark pages all-visible and an index scan cannot mark dead entries. With fsync off the flush never waits on disk.
Add-Content -Path "$dataDir\postgresql.conf" -Value "full_page_writes = off"
# #5549: the session id (%c) on every line, so a pooled connection reused by the next test can be told from two sessions. The database (%d) too (#11697): PgOwnErrorsNotInTargetLogLiveTests keeps only the ERROR lines of its own scratch database in this shared log.
Add-Content -Path "$dataDir\postgresql.conf" -Value "log_line_prefix = '%m [%p] %c %d '"
& "$bin\pg_ctl.exe" -D $dataDir -l $logFile -w start
if ($LASTEXITCODE -ne 0) { if (Test-Path $logFile) { Get-Content $logFile -Tail 50 }; throw "pg_ctl start failed ($LASTEXITCODE)" }
& "$PSScriptRoot\wait-pg-ready.ps1" -Bin $bin -Port $storePort -LogFile $logFile
& "$bin\createdb.exe" -h 127.0.0.1 -p $storePort -U darling darling
if ($LASTEXITCODE -ne 0) { throw "createdb failed ($LASTEXITCODE)" }

# #4160: nine more small clusters, one per log-format shape, so the csvlog/jsonlog/auto_explain/rotation live tests stop
# skipping in CI. No TimescaleDB jobs run on these, so 8/16 workers is plenty. The ports below are base ports: each cluster
# listens on its base port plus the offset.
#   5542 csvlog: PgLogEventsCsvlogLiveTests, PgDeadlocksCsvlogLiveTests, PgRaiseShapedRecordsLiveTests and
#     PgPlanCaptureCsvLiveTests (auto_explain). deadlock_timeout is short so a two-session deadlock fires inside a test's
#     patience; log_min_messages is notice because LOG ranks above ERROR in the server-log severity order and a
#     stricter filter would drop the deadlock/duration LOG rows these tests read.
#   5543 jsonlog: PgLogEventsJsonlogLiveTests (it asserts csvlog is OFF, so no csvlog sibling here).
#   5544 stderr+csvlog with the %Q prefix: PgLogTailStderrSiblingLiveTests.
#   5545 stderr, %u@%d prefix, UTC: the two self-hosted log end-to-end tests; the workload below leaves one real event
#     of each family (error, connection, lock_wait) in its log before the tests read it.
#   5546 stderr, 5547 csvlog, 5548 jsonlog: the #4699 log-rotation pins. They call pg_rotate_logfile(), so each gets its
#     own cluster: a rotation on 5542/5543/5545 would move the file under the other log classes reading them (#4702).
#   5549 stderr in Europe/Berlin, 5550 csvlog in America/Los_Angeles: PgLogNamedZoneLiveTests (#6866), a log written in a
#     named local zone, whose lines Darling has to store at the true UTC instant.
# clusterDataDir, not dataDir: CiClusterWorkerSizingTests' ConfAppend regex is keyed on the literal path
# "$dataDir\postgresql.conf" the 5541 cluster's block writes, and these clusters' own worker counts (8/16, not the
# hypertable-derived 74/85) would fail that guard as drift if this function reused the same variable name.
function Start-LogFormatCluster($clusterDataDir, $logFile, $port, $extraConfLines) {
    # A copy of the one initdb run above (#7098), then this cluster's own port and settings, appended below.
    # The CI runner is an elevated admin. pg_ctl starts postgres under a restricted token with Administrators deny-only, so
    # a file robocopy creates as that admin, whose access comes only through Administrators, fails with `could not open
    # file "global/pg_control": Permission denied` (run 41319948034). initdb's own files open fine because it runs under the
    # same restricted token. So the empty folder gets one inheritable full-control grant for this user before the copy, and
    # every copied file inherits it (robocopy without /SEC takes the destination's inherited ACL). One icacls call on the
    # empty folder, not a /T pass over the copied tree. The SID form avoids quoting a domain-qualified user name.
    New-Item -ItemType Directory -Force -Path $clusterDataDir | Out-Null
    & icacls.exe $clusterDataDir /grant "*${currentUserSid}:(OI)(CI)F" | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "icacls grant failed for $clusterDataDir ($LASTEXITCODE)" }
    & robocopy.exe $pristineDir $clusterDataDir /E /NFL /NDL /NJH /NJS /NP /NC /NS | Out-Null
    if ($LASTEXITCODE -ge 8) { throw "copying the initdb template failed for port $port ($LASTEXITCODE)" }
    $global:LASTEXITCODE = 0
    Add-Content -Path "$clusterDataDir\postgresql.conf" -Value "port = $port"
    Add-Content -Path "$clusterDataDir\postgresql.conf" -Value "listen_addresses = '127.0.0.1'"
    Add-Content -Path "$clusterDataDir\postgresql.conf" -Value "timescaledb.max_background_workers = 8"
    Add-Content -Path "$clusterDataDir\postgresql.conf" -Value "max_worker_processes = 16"
    Add-Content -Path "$clusterDataDir\postgresql.conf" -Value "fsync = off"
    # synchronous_commit stays on (#7012): a commit that returns before its WAL is flushed leaves the committed hint bits unset, so VACUUM cannot mark pages all-visible and an index scan cannot mark dead entries. With fsync off the flush never waits on disk.
    Add-Content -Path "$clusterDataDir\postgresql.conf" -Value "full_page_writes = off"
    Add-Content -Path "$clusterDataDir\postgresql.conf" -Value "deadlock_timeout = '100ms'"
    Add-Content -Path "$clusterDataDir\postgresql.conf" -Value "compute_query_id = on"
    Add-Content -Path "$clusterDataDir\postgresql.conf" -Value "log_min_messages = notice"
    foreach ($line in $extraConfLines) { Add-Content -Path "$clusterDataDir\postgresql.conf" -Value $line }
    & "$bin\pg_ctl.exe" -D $clusterDataDir -l $logFile -w start
    if ($LASTEXITCODE -ne 0) { if (Test-Path $logFile) { Get-Content $logFile -Tail 50 }; throw "pg_ctl start failed for port $port ($LASTEXITCODE)" }
    & "$PSScriptRoot\wait-pg-ready.ps1" -Bin $bin -Port $port -LogFile $logFile
    & "$bin\createdb.exe" -h 127.0.0.1 -p $port -U darling darling
    if ($LASTEXITCODE -ne 0) { throw "createdb failed for port $port ($LASTEXITCODE)" }
}

function Get-TempPath([string] $name) { return (Join-Path $TempDir $name) }

Start-LogFormatCluster (Get-TempPath 'darling-pgdata-csvlog') (Get-TempPath 'darling-pg-csvlog.log') $csvlogPort @(
    "logging_collector = on",
    "log_destination = 'csvlog'",
    "log_timezone = 'UTC'"
)
Start-LogFormatCluster (Get-TempPath 'darling-pgdata-jsonlog') (Get-TempPath 'darling-pg-jsonlog.log') $jsonlogPort @(
    "logging_collector = on",
    "log_destination = 'jsonlog'"
)
Start-LogFormatCluster (Get-TempPath 'darling-pgdata-stderrcsvlog') (Get-TempPath 'darling-pg-stderrcsvlog.log') $stderrCsvlogPort @(
    "logging_collector = on",
    "log_destination = 'stderr,csvlog'",
    "log_line_prefix = '%m [%p] %Q '"
)
Start-LogFormatCluster (Get-TempPath 'darling-pgdata-logtarget') (Get-TempPath 'darling-pg-logtarget.log') $logTargetPort @(
    "logging_collector = on",
    "log_destination = 'stderr'",
    "log_timezone = 'UTC'",
    "log_line_prefix = '%m %u@%d [%p] '",
    "log_connections = on",
    "log_disconnections = on",
    "log_lock_waits = on"
)
Start-LogFormatCluster (Get-TempPath 'darling-pgdata-rotate-stderr') (Get-TempPath 'darling-pg-rotate-stderr.log') $rotateStderrPort @(
    "logging_collector = on",
    "log_destination = 'stderr'",
    "log_timezone = 'UTC'",
    "log_line_prefix = '%m [%p] %Q '",
    "log_lock_waits = on"
)
Start-LogFormatCluster (Get-TempPath 'darling-pgdata-rotate-csvlog') (Get-TempPath 'darling-pg-rotate-csvlog.log') $rotateCsvlogPort @(
    "logging_collector = on",
    "log_destination = 'csvlog'",
    "log_timezone = 'UTC'",
    "log_lock_waits = on"
)
Start-LogFormatCluster (Get-TempPath 'darling-pgdata-rotate-jsonlog') (Get-TempPath 'darling-pg-rotate-jsonlog.log') $rotateJsonlogPort @(
    "logging_collector = on",
    "log_destination = 'jsonlog'",
    "log_timezone = 'UTC'",
    "log_lock_waits = on"
)
Start-LogFormatCluster (Get-TempPath 'darling-pgdata-logzone-berlin') (Get-TempPath 'darling-pg-logzone-berlin.log') $logzoneBerlinPort @(
    "logging_collector = on",
    "log_destination = 'stderr'",
    "log_timezone = 'Europe/Berlin'"
)
Start-LogFormatCluster (Get-TempPath 'darling-pgdata-logzone-la') (Get-TempPath 'darling-pg-logzone-la.log') $logzoneLaPort @(
    "logging_collector = on",
    "log_destination = 'csvlog'",
    "log_timezone = 'America/Los_Angeles'"
)

# The workload the first 5545 test's doc comment promises: one real event of each family (error, connection, lock_wait)
# written by the server itself before the tests read the log. Bounded and loud: a missing precondition throws rather
# than leaving the log quiet and the later assertion to fail with no explanation. psql takes libpq flags, not an
# Npgsql-style connection string.
$logTargetArgs = @("-h", "127.0.0.1", "-p", "$logTargetPort", "-U", "darling", "-d", "darling")

# Connection + disconnection: an ordinary short-lived connection.
& "$bin\psql.exe" @logTargetArgs -v ON_ERROR_STOP=1 -c "SELECT 1"
if ($LASTEXITCODE -ne 0) { throw "5545 connection-event workload failed ($LASTEXITCODE)" }

# Error: a division by zero the server itself reports at ERROR.
& "$bin\psql.exe" @logTargetArgs -c "SELECT 1/0"
if ($LASTEXITCODE -eq 0) { throw "5545 error-event workload: SELECT 1/0 unexpectedly succeeded" }

# Lock wait: one background session holds LOCK TABLE inside a transaction and sleeps past deadlock_timeout (100ms) while
# a second session requests the same table and blocks, so log_lock_waits fires a "still waiting for"/"acquired" pair.
# Both are bounded jobs so a stuck lock can never hang the workflow.
& "$bin\psql.exe" @logTargetArgs -v ON_ERROR_STOP=1 -c "CREATE TABLE IF NOT EXISTS lock_target_5545 (id int)"
if ($LASTEXITCODE -ne 0) { throw "5545 lock-wait workload: table setup failed ($LASTEXITCODE)" }
$holder = Start-Job -ScriptBlock {
    param($bin, $connArgs)
    & "$bin\psql.exe" @connArgs -v ON_ERROR_STOP=1 -c "BEGIN; LOCK TABLE lock_target_5545; SELECT pg_sleep(3); COMMIT;"
} -ArgumentList $bin, $logTargetArgs
Start-Sleep -Milliseconds 500
& "$bin\psql.exe" @logTargetArgs -v ON_ERROR_STOP=1 -c "BEGIN; LOCK TABLE lock_target_5545; COMMIT;"
if ($LASTEXITCODE -ne 0) { throw "5545 lock-wait workload: waiter session failed ($LASTEXITCODE)" }
Wait-Job $holder -Timeout 15 | Out-Null
if ($holder.State -ne 'Completed') { throw "5545 lock-wait workload: holder job did not complete ($($holder.State))" }
Receive-Job $holder | Out-Null
Remove-Job $holder

# Failed login: a FATAL the target's own authentication path writes, distinct from the ERROR above. Targets a
# deliberately nonexistent database.
& "$bin\psql.exe" "-h" "127.0.0.1" "-p" "$logTargetPort" "-U" "darling" "-d" "does_not_exist_5545" -c "SELECT 1" 2>$null
if ($LASTEXITCODE -eq 0) { throw "5545 failed-login workload: connecting to a nonexistent database unexpectedly succeeded" }
# the failed login is expected; don't let its exit code end the step
$global:LASTEXITCODE = 0
exit 0
