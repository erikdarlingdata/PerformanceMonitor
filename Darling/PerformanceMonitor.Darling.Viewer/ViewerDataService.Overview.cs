/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Windows.Media;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Overview server-cards read, from Lite's <c>LocalDataService.Overview.cs</c> (GetServerSummaryAsync and
/// ServerSummaryItem) on the Darling Postgres store, enriched toward the Dashboard's <c>ServerHealthCard</c>: Threads
/// (worker-thread pressure from the latest <c>cpu_scheduler_stats</c>), Collectors (healthy and failing counts via
/// <see cref="CollectorHealthRow.HealthStatus"/>), Memory (resource-semaphore waiters, timeouts, forced grants from
/// <c>memory_grant_stats</c>), and a Blocking duration (max wait in the window). Each metric's severity band mirrors
/// <c>ServerHealthStatus</c>. The reads run over the <c>v_*</c> passthrough views, with SQL in public constants so tests
/// pin the load-bearing clauses without a live Postgres.
///
/// <para>The viewer has no live connection to monitored servers (#1262), so Lite's <c>IsOnline</c> ping is replaced by
/// collection freshness, the age of the newest <c>v_collection_log</c> row (<see cref="ServerSummaryItem.ClassifyFreshness"/>):
/// fresh is Online, older than twice the fastest collector's cadence is Warning, and no collection or long-dead is Offline.
/// Live-queried Dashboard state (blocked sessions, scheduler state) is read from the newest collected snapshot.</para>
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>Latest SQL and other-process CPU for one server (newest ring-buffer sample). $1 server_id, $2 now
    /// (naive UTC), $3 the freshness floor in minutes. The read is cut off on <c>collection_time</c> at now minus the larger of
    /// the floor and twice this server's <c>cpu_utilization</c> interval (<see cref="CpuReadingFreshnessSql"/>), so a stopped
    /// collector's reading is not shown as current (#7196). <c>DarlingFleetReader.FleetCpuSql</c> carries the same bound.
    /// Ordered on <c>collection_time</c>, the hypertable's partition column, which earns TimescaleDB's ordered ChunkAppend and
    /// touches one chunk, with <c>sample_time</c> as the tiebreak. No predicate on <c>sample_time</c>: it is the monitored
    /// server's local wall clock, so bounding on it against store time returns zero rows for a server behind the store. See
    /// <c>DarlingWorker.LatestCpuSql</c>.</summary>
    public static readonly string ServerSummaryCpuSql = $@"
SELECT sqlserver_cpu_utilization, other_process_cpu_utilization
FROM v_cpu_utilization_stats
WHERE server_id = $1
AND   collection_time >= {CpuReadingFreshnessSql.Cutoff("$1", "$2", "$3")}
ORDER BY collection_time DESC, sample_time DESC
LIMIT 1";

    /// <summary>The newest instance-CPU reading for one PostgreSQL/Aurora target, from Performance Insights'
    /// <c>os.cpuUtilization.total.avg</c> (#2719). $1 server_id, $2 the freshness cutoff (naive UTC).
    ///
    /// <para>A second read because a PostgreSQL target has no row in <c>v_cpu_utilization_stats</c> and this table has
    /// different columns (#3267). It runs unconditionally and gates itself, since the summary reads carry no engine column.
    /// The bound and predicates are <c>DarlingFleetReader.FleetPgCpuSql</c>'s, and the window is the shared
    /// <c>DarlingPgCpuUtilizationReader.Freshness</c>.</para></summary>
    public const string ServerSummaryPgCpuSql = @"
SELECT cpu_percent,
       acu_utilization_percent,
       max_configured_acu,
       " + DarlingPgCpuUtilizationReader.HasCapacityHistoryColumn + @"
FROM pg_cpu_utilization c
WHERE server_id = $1
AND   collection_time >= $2
AND   sample_time >= $2
AND   cpu_percent IS NOT NULL
ORDER BY collection_time DESC, sample_time DESC
LIMIT 1";

    /// <summary>Latest total server memory + buffer pool (MB) for one server. $1 server_id.</summary>
    public const string ServerSummaryMemorySql = @"
SELECT
    CAST(total_server_memory_mb AS double precision),
    CAST(buffer_pool_mb AS double precision)
FROM v_memory_stats
WHERE server_id = $1
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// The latest resource-semaphore pressure for one server, the signal behind the Dashboard's <c>get_resource_semaphore</c>
    /// and <c>ServerHealthStatus.MemorySeverity</c>: grant waiters, timeout-error and forced-grant deltas, and granted MB,
    /// summed across every pool at the newest collection instant. The Dashboard live-sums <c>waiter_count</c> of the regular
    /// semaphore (WHERE max_target_memory_kb IS NOT NULL). This read filters <c>resource_semaphore_id = 0</c> because the
    /// <c>memory_grant_stats</c> collector also keeps the small-query row (#7676). $1 server_id.
    /// </summary>
    public const string ServerSummaryMemoryPressureSql = @"
SELECT
    CAST(COALESCE(SUM(waiter_count), 0) AS bigint),
    CAST(COALESCE(SUM(timeout_error_count_delta), 0) AS bigint),
    CAST(COALESCE(SUM(forced_grant_count_delta), 0) AS bigint),
    CAST(COALESCE(SUM(granted_memory_mb), 0) AS double precision)
FROM v_memory_grant_stats
WHERE server_id = $1
AND   COALESCE(resource_semaphore_id, 0) = 0 /* #7676: the small-query semaphore (id 1) is collected too; the Dashboard's filter now lives here */
AND   collection_time = (SELECT MAX(collection_time) FROM v_memory_grant_stats WHERE server_id = $1)";

    /// <summary>
    /// The latest worker-thread pressure for one server, the Dashboard's Threads row inputs
    /// (<c>ServerHealthStatus.ThreadsSeverity</c>) from the newest <c>cpu_scheduler_stats</c> snapshot: worker ceiling
    /// (<c>max_workers_count</c>), workers in use (<c>total_current_workers_count</c>), runnable tasks
    /// (<c>total_runnable_tasks_count</c>) and requests starved of a worker (<c>total_work_queue_count</c>). NULL on Azure SQL
    /// DB (the collector does not apply there), rendered as "--". $1 server_id.
    ///
    /// <para>#5710: the newest <c>collection_time</c> is found first, then all of its rows are combined
    /// (<see cref="CpuSchedulerCollectionSql"/>), because a collection written before the collector fix can be split across
    /// rows that each cover some schedulers, so workers and runnable tasks are their SUM.</para>
    /// </summary>
    public static readonly string ServerSummaryThreadsSql = $@"
WITH newest AS
(
    {CpuSchedulerCollectionSql.PerCollection("v_cpu_scheduler_stats", "server_id = $1", newestOnly: true)}
)
SELECT
    max_workers_count,
    total_current_workers_count,
    total_runnable_tasks_count,
    total_work_queue_count
FROM newest";

    /// <summary>
    /// Blocking in the window with its worst wait, plus the newest blocking event ever. XE blocked-process reports are
    /// preferred and the DMV blocking snapshot is the fallback (AWS RDS has no XE). The count and the max wait (ms) come from
    /// the same source so the card's count and "max: Ns" never come from different feeds. The last two columns are each
    /// source's newest event_time (unbounded, the collector's own watermark read) for the "Last: N ago" detail. The caller
    /// applies the fallback in C# (use XE when it has any row, else DMV). $1 server_id, $2 window start, $3 the
    /// <see cref="EventWindowFloor"/> for $2 (both naive UTC).
    ///
    /// <para>$3 is the partition-column bound the four windowed reads cannot get from <c>event_time</c> (#3895, also in
    /// <c>DarlingFleetReader.FleetBlockingSql</c>), so they probe only the window's chunks. The two "ever" reads keep no bound
    /// because a floor would change their answer.</para>
    /// </summary>
    /* #5644 W1: the two counts are WAITS (BlockingWaits.WaitsCteSql), not report rows, as the fleet tile's are.
       #7028: the band bands on these waits (the card's window is one hour, so XE-or-DMV for the window is the per-hour
       choice the blocking alerts make for their rolling hour) and on the last column, the Blocking Wait Time alert's own
       measure: the largest total blocked wait of one DMV snapshot in the window after the alert's persistence gate,
       in milliseconds, taken from the DMV snapshots whichever source the count chose. The gate is the one shared definition
       (DailySummarySql.BlockingSnapshotGateSql): the server's own snapshot cadence, snapshots read from before the window
       start so a streak that began before it counts. */
    public static readonly string ServerSummaryBlockingSql = @"
WITH dmv_src AS (
    /* #7028: ONE scan of the snapshots, shared by the wait count and the snapshot gate (reading them once for each
       took the statement to 1.3 times the buffers of the statement before the gate). */
    SELECT server_id, blocked_spid, blocking_spid, event_time, collection_time, wait_time_ms FROM v_dmv_blocking_snapshots
    WHERE server_id = $1 AND collection_time >= $3
),"
    + BlockingWaits.WaitsCteSql(
        BlockingWaits.SqlDialect.Postgres, "xe_waits",
        @"SELECT blocked_spid, blocking_spid, event_time, wait_time_ms FROM v_blocked_process_reports
    WHERE server_id = $1 AND event_time >= $2 AND collection_time >= $3") + "," + BlockingWaits.WaitsCteSql(
        BlockingWaits.SqlDialect.Postgres, "dmv_waits",
        @"SELECT blocked_spid, blocking_spid, event_time, collection_time, wait_time_ms FROM dmv_src
    WHERE event_time >= $2") + ","
    + DailySummarySql.BlockingSnapshotGateSql("dmv_gated", "$2", null, false, "$1", "$3", "dmv_src") + @"
SELECT
    (SELECT COUNT(*)          FROM xe_waits),
    (SELECT MAX(wait_time_ms) FROM xe_waits),
    (SELECT COUNT(*)          FROM dmv_waits),
    (SELECT MAX(wait_time_ms) FROM dmv_waits),
    (SELECT MAX(event_time)   FROM v_blocked_process_reports WHERE server_id = $1),
    (SELECT MAX(event_time)   FROM v_dmv_blocking_snapshots   WHERE server_id = $1),
    (SELECT CAST(ROUND(MAX(peak_snapshot_wait_ms)) AS bigint) FROM dmv_gated)";

    /// <summary>
    /// Deadlock count in the window plus the newest deadlock ever (unbounded MAX(deadlock_time), for "Last: N ago"). $1
    /// server_id, $2 window start, $3 the <see cref="EventWindowFloor"/> for $2 (both naive UTC), applied to the windowed count
    /// only, for <see cref="ServerSummaryBlockingSql"/>'s reason (#3895).
    /// </summary>
    public const string ServerSummaryDeadlockSql = @"
SELECT
    (SELECT COUNT(*)           FROM v_deadlocks WHERE server_id = $1 AND deadlock_time >= $2 AND collection_time >= $3),
    (SELECT MAX(deadlock_time) FROM v_deadlocks WHERE server_id = $1)";

    /// <summary>
    /// The PostgreSQL twin of <see cref="ServerSummaryDeadlockSql"/> (#3539): deadlocks in the window from the server's
    /// <c>pg_stat_database.deadlocks</c> counter, plus the sample that first showed the newest increase. It runs for every
    /// server like <see cref="ServerSummaryPgCpuSql"/>: a SQL Server has no <c>pg_database_stats</c> row, so the read returns
    /// a zero and a NULL, which the caller adds to the extended-event count. One engine's arm is always a structural zero.
    ///
    /// <para>A difference per <c>database_name</c> series, clamped at zero, summed: the shape of
    /// <c>DarlingPgDatabaseReader.PgDatabaseSql</c> and the service's fleet card, so the three agree. The column is a lifetime
    /// counter repeated in every one-minute sample, so <c>SUM(deadlocks)</c> is meaningless and last-minus-first goes negative
    /// across <c>pg_stat_reset()</c>. Only intervals that stepped up count.</para>
    ///
    /// <para>"Last" is bounded to the window, unlike the SQL Server arm's unbounded <c>MAX(deadlock_time)</c>: finding the
    /// counter's last step over all history scans the whole series, and the "Last: N ago" detail renders only when the window
    /// is clear.</para>
    ///
    /// <para><c>intervals</c> is how many differences were taken (<c>DarlingFleetReader.FleetPgDeadlockSql</c>'s reasoning):
    /// a difference needs two samples, and a zero over no differences is not an observation that nothing deadlocked.
    /// <see cref="ServerSummaryItem.DeadlockCountForBand"/> bands the PostgreSQL arm only when this is positive.
    /// $1 server_id, $2 window start (naive UTC).</para>
    /// </summary>
    public const string ServerSummaryPgDeadlockSql = @"
SELECT
    CAST(COALESCE(SUM(GREATEST(sampled.raw_delta, 0)), 0) AS bigint) AS cnt,
    MAX(sampled.collection_time) FILTER (WHERE sampled.raw_delta > 0) AS last_seen,
    CAST(count(sampled.raw_delta) AS bigint) AS intervals
FROM
(
    SELECT
        collection_time,
        deadlocks - LAG(deadlocks) OVER (PARTITION BY database_name ORDER BY collection_time) AS raw_delta
    FROM pg_database_stats
    WHERE server_id = $1
    AND   collection_time >= $2
) AS sampled";

    /// <summary>
    /// Newest successful collection time across all collectors for one server. $1 server_id. #8464: only a <c>SUCCESS</c> row
    /// counts (<see cref="CollectionRunSql.SuccessfulCollectorRun"/>), because every attempt writes a row and a failed one
    /// would move this stamp and the freshness band forward, so a dark server read fresh.
    ///
    /// <para>#3976: <c>ORDER BY collection_time DESC LIMIT 1</c>, not <c>MAX(collection_time)</c>. Same answer, but
    /// <c>collection_log</c> keeps 60 days (<c>DarlingRetentionHorizons.CollectionLogRetentionDays</c>), so any bound that
    /// keeps the MAX identical is the retention horizon itself. This is the per-server LATERAL shape of
    /// <see cref="ServerFreshnessSql"/> (#3895) and <c>DarlingDataReader.ServerListSql</c>: an ordered per-chunk descent that
    /// stops at the newest chunk with a row.</para>
    /// </summary>
    public const string ServerSummaryLastCollectionSql = $@"
SELECT collection_time
FROM v_collection_log
WHERE server_id = $1
AND   {CollectionRunSql.SuccessfulCollectorRun}
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// The identity columns at the warning bar or past it on one server (#6875) for its Overview card, from each database's
    /// newest scan in the last seven days through <see cref="DarlingIdentityCapacityReader.ReadNewestScansAsync"/> and
    /// <see cref="IdentityCapacityMath.Band(double)"/>, the read and band the web fleet card, the tool and the alert use. A
    /// column an Identity Capacity exclusion covers (#10154) is not counted. Null when no column is.
    /// </summary>
    public async Task<IdentityCapacityCard?> GetIdentityCapacityCardAsync(int serverId, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        var read = await DarlingIdentityCapacityReader.ReadNewestScansAsync(
            _dataSource, serverId, DatabaseFilter.All, nowUtc.AddHours(-168), nowUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerStoreLogger.Instance, cancellationToken);
        return IdentityCapacityCardFrom(read);
    }

    /// <summary>The card chip of one server's newest identity scans (#6875): the part of <see cref="GetIdentityCapacityCardAsync"/> after the read, shared with the fleet read (#11968).</summary>
    internal static IdentityCapacityCard? IdentityCapacityCardFrom(IdentityCapacityRead read)
    {
        var bands = read.Columns.Select(c => c.CountedBand).Where(b => b is IdentityCapacityMath.BandWarning or IdentityCapacityMath.BandCritical).ToList();
        /* #8818: a column at the critical band outranks a fuller one at warning, so the tile names the column that bands the server. */
        var worst = read.Columns.Where(c => c.CountedBand is IdentityCapacityMath.BandWarning or IdentityCapacityMath.BandCritical)
            .OrderByDescending(c => IdentityCapacityMath.Rank(c.Band)).ThenByDescending(c => c.PercentUsed ?? 0).FirstOrDefault();
        return bands.Count == 0
            ? null
            : new IdentityCapacityCard(bands.Contains(IdentityCapacityMath.BandCritical) ? IdentityCapacityMath.BandCritical : IdentityCapacityMath.BandWarning, bands.Count, bands.Count(b => b == IdentityCapacityMath.BandCritical),
                read.Columns.Count(c => c.CountedBand == IdentityCapacityMath.BandCritical && c.AtLimit), worst);
    }

    /// <summary>One server's PostgreSQL instance readings for its Overview card (#12094, #12095), through <see cref="DarlingPgInstanceReader"/>, the statement the service's fleet card reads too.
    /// Null for a server with nothing collected (a SQL Server target reads nothing from these tables).</summary>
    public async Task<DarlingPgInstanceReader.Row?> GetPgInstanceAsync(int serverId, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        var rows = await DarlingPgInstanceReader.ReadAsync(
            _dataSource, [serverId], nowUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));
        return rows.TryGetValue(serverId, out var row) ? row : null;
    }

    /// <summary>
    /// One server's database states for its Overview card (#7647), through <see cref="DarlingDatabaseStateDeviations.ReadAsync"/>, the Database State alert's own statement
    /// the service's fleet card reads too. <see cref="DatabaseStateRead.Collected"/> false is "not collected" (no snapshot that fresh), which is neither healthy nor zero.
    /// </summary>
    public async Task<DatabaseStateRead> GetDatabaseStatesAsync(int serverId, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(ViewerReadScope.Effective(cancellationToken));
        return await DarlingDatabaseStateDeviations.ReadAsync(
            connection, serverId, nowUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
    }

    /// <summary>
    /// #10161: the replicas this server, as an availability group primary, has in a state the AG health read grades Warning or worse, or null when there are none (or its AG
    /// sample is older than the offline mark). The service's fleet card reads the same rows through the same <see cref="DarlingAgReplicaBands"/>, so one primary bands alike on both.
    /// </summary>
    public async Task<FleetAgReplicaProblems?> GetAgReplicaProblemsAsync(int serverId, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        var problems = await DarlingAgReplicaBands.ReadAsync(_dataSource, serverId, nowUtc, ViewerReadScope.Effective(cancellationToken));
        return problems.GetValueOrDefault(serverId);
    }

    /// <summary>
    /// One server's Overview-card summary, from Lite's <c>GetServerSummaryAsync</c>. The caller sets
    /// <see cref="ServerSummaryItem.ServerName"/> and applies <see cref="ServerSummaryItem.ApplyFreshness"/> after the read.
    /// Blocking and deadlock counts use a one-hour window. The Threads and Memory-pressure reads take the newest snapshot.
    /// The Collectors row reuses the 7-day <see cref="GetCollectionHealthAsync"/> banding.
    /// </summary>
    /// <param name="deadlockTiers">The store's deadlock-rate tiers (#3368), read once by the caller for the whole refresh.
    /// The Overview fan-out calls this once per server concurrently, so reading here would add a round-trip per card and let a
    /// store reload mid-refresh band cards on different pairs (<c>DarlingFleetReader.GetFleetOverviewAsync</c> hoists its copy
    /// for the same reason). Null bands on the shipped pair. <c>GetDeadlockRateThresholdsAsync</c> is the read.</param>
    public async Task<ServerSummaryItem> GetServerSummaryAsync(
        int serverId,
        string displayName,
        DeadlockRateThresholds? deadlockTiers = null,
        CancellationToken cancellationToken = default)
    {
        SummaryReadHookForTests?.Invoke(serverId);
        var nowUtc = DateTime.UtcNow;
        /* #3368: the window's LENGTH is named once and the start derived from it, so the card's deadlock
           rate can only ever be normalised over the span its count was actually taken from. Two independent
           expressions of "one hour" is how a denominator drifts away from its numerator. */
        var window = ServerHealthThresholds.DeadlockRateMinimumWindow;
        var windowStart = DateTime.SpecifyKind(nowUtc - window, DateTimeKind.Unspecified);
        var collectionFloor = EventWindowFloor.For(windowStart);

        double? cpuPercent = null;
        double? otherProcessCpuPercent = null;
        double? instanceCpuPercent = null;
        double? hostCpuPercent = null;
        double? hostMemoryMb = null;
        double? acuUtilizationPercent = null;
        double? maxConfiguredAcu = null;
        var hasCapacityHistory = false;
        double? memoryMb = null;
        double? bufferPoolMb = null;
        var blockingCount = 0;
        long peakSnapshotWaitMs = 0;
        long maxBlockingWaitMs = 0;
        int? lastBlockingMinutesAgo = null;
        var deadlockCount = 0;
        int? lastDeadlockMinutesAgo = null;
        DateTime? lastCollection = null;

        int? totalThreads = null;
        int? currentWorkers = null;
        var threadsWaitingForCpu = 0;
        long requestsWaitingForThreads = 0;

        long memoryWaiterCount = 0;
        long memoryTimeoutCount = 0;
        long memoryForcedCount = 0;
        double? grantedMemoryMb = null;

        /* Latest CPU — SQL and other-process, so the card can show total non-idle CPU with the SQL-only
           number alongside (Lite's headline). */
        await using (var command = _dataSource.CreateCommand(ServerSummaryCpuSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime>
            {
                TypedValue = DateTime.SpecifyKind(nowUtc, DateTimeKind.Unspecified),
            });
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = CpuReadingFreshnessSql.FloorMinutes });
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            if (await reader.ReadAsync(cancellationToken))
            {
                cpuPercent = reader.IsDBNull(0) ? null : Convert.ToDouble(reader.GetValue(0));
                otherProcessCpuPercent = reader.IsDBNull(1) ? null : Convert.ToDouble(reader.GetValue(1));
            }
        }

        /* Latest instance CPU, for a PostgreSQL/Aurora target (#3267). Returns nothing for a SQL Server
           target, which is why it needs no engine test — see ServerSummaryPgCpuSql. */
        await using (var command = _dataSource.CreateCommand(ServerSummaryPgCpuSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime>
            {
                TypedValue = DateTime.SpecifyKind(nowUtc - DarlingPgCpuUtilizationReader.Freshness, DateTimeKind.Unspecified),
            });
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            if (await reader.ReadAsync(cancellationToken))
            {
                instanceCpuPercent = reader.IsDBNull(0) ? null : Convert.ToDouble(reader.GetValue(0));
                /* The capacity gauge the CPU band reads on this arm (#3281), and the ceiling it is a
                   fraction of, from the SAME row so the two describe the same minute. Independently
                   nullable: a card can have a current CPU reading and no capacity sample, which bands
                   Unknown rather than Healthy. */
                acuUtilizationPercent = reader.IsDBNull(1) ? null : Convert.ToDouble(reader.GetValue(1));
                maxConfiguredAcu = reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2));
                hasCapacityHistory = reader.GetBoolean(3);
            }
        }

        /* #12100: a self-hosted PostgreSQL target has no Performance Insights row, so its host CPU and memory come from
           pg_host_stats through the Storage reader the service's fleet card agrees with. A SQL Server target has no row, which is why
           it needs no engine test here either (see ServerSummaryPgCpuSql). */
        if (await DarlingPgHostStatsReader.GetLatestHostAsync(_dataSource, serverId, nowUtc, ViewerReadScope.Effective(cancellationToken)) is { } host)
        {
            hostCpuPercent = host.CpuBusyPercent;
            hostMemoryMb = host.MemoryTotalMb;
        }

        /* Latest total server memory + buffer pool. */
        await using (var command = _dataSource.CreateCommand(ServerSummaryMemorySql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            if (await reader.ReadAsync(cancellationToken))
            {
                memoryMb = reader.IsDBNull(0) ? null : Convert.ToDouble(reader.GetValue(0));
                bufferPoolMb = reader.IsDBNull(1) ? null : Convert.ToDouble(reader.GetValue(1));
            }
        }

        /* Latest resource-semaphore pressure (grant waiters / timeouts / forced grants + granted MB). */
        await using (var command = _dataSource.CreateCommand(ServerSummaryMemoryPressureSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            if (await reader.ReadAsync(cancellationToken))
            {
                memoryWaiterCount = reader.IsDBNull(0) ? 0 : Convert.ToInt64(reader.GetValue(0));
                memoryTimeoutCount = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1));
                memoryForcedCount = reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2));
                grantedMemoryMb = reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3));
            }
        }

        /* Latest worker-thread pressure (max / in-use / runnable-waiting / work-queue). Absent on Azure. */
        await using (var command = _dataSource.CreateCommand(ServerSummaryThreadsSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            if (await reader.ReadAsync(cancellationToken))
            {
                totalThreads = reader.IsDBNull(0) ? null : Convert.ToInt32(reader.GetValue(0));
                currentWorkers = reader.IsDBNull(1) ? null : Convert.ToInt32(reader.GetValue(1));
                threadsWaitingForCpu = reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2));
                requestsWaitingForThreads = reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3));
            }
        }

        /* An Azure master's events for databases monitored as their own targets belong to those servers'
           cards; empty for every other server. */
        var separate = await GetSeparatelyMonitoredAsync(serverId, cancellationToken);
        /* The card's own unscoped statements have no upper bound (everything newer than windowStart counts),
           so the scoped reads, which take an explicit end, get one a day ahead: a row stamped ahead of this
           machine's clock by skew still counts, the same as it does in the unscoped statement. */
        var scopeEnd = nowUtc.AddDays(1);

        /* Blocking count + worst wait in the last hour (XE preferred, DMV fallback — same source for both). */
        await using (var command = _dataSource.CreateCommand(ServerSummaryBlockingSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = windowStart });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = collectionFloor });
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            if (await reader.ReadAsync(cancellationToken))
            {
                var xeCount = reader.IsDBNull(0) ? 0 : Convert.ToInt32(reader.GetValue(0));
                var xeMaxWait = reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1));
                peakSnapshotWaitMs = reader.IsDBNull(6) ? 0L : Convert.ToInt64(reader.GetValue(6));
                if (separate.Count > 0)
                {
                    /* The XE arm without the separately monitored databases' reports; the DMV arm and the
                       XE-then-DMV fallback below are unchanged. */
                    try
                    {
                        (xeCount, xeMaxWait) = await ReadScopedBlockingAsync(serverId, windowStart, scopeEnd, separate, cancellationToken);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        /* A failed scoped read leaves the unscoped XE count and wait above: a double count
                           is better than a card with no blocking figure. */
                        ViewerLogger.Warn("ViewerDataService", $"Scoped blocking read failed for server {serverId}; showing unscoped counts: {ex.Message}");
                    }
                }
                var dmvCount = reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2));
                var dmvMaxWait = reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3));

                /* Lite's fallback: use XE when it has any row this window, else the DMV snapshot. Both the
                   count and the max wait come from whichever source wins, so they never disagree. */
                if (xeCount > 0)
                {
                    blockingCount = xeCount;
                    maxBlockingWaitMs = xeMaxWait;
                }
                else
                {
                    blockingCount = dmvCount;
                    maxBlockingWaitMs = dmvMaxWait;
                }

                /* Newest blocking event across both sources (unbounded) → "Last: N ago" when the window is
                   clear. Stored times are naive UTC; the tick subtraction against UtcNow is a true elapsed. */
                DateTime? lastBlocking = reader.IsDBNull(4) ? null : reader.GetDateTime(4);
                var dmvLast = reader.IsDBNull(5) ? (DateTime?)null : reader.GetDateTime(5);
                if (dmvLast.HasValue && (!lastBlocking.HasValue || dmvLast.Value > lastBlocking.Value))
                {
                    lastBlocking = dmvLast;
                }
                /* A master with separately monitored databases shows no "Last" for blocking: the card's "Last"
                   looks back over all history, and the master's own newest would need a cached all-history read.
                   Its lists keep every row, with the note. */
                lastBlockingMinutesAgo = separate.Count > 0 ? null : MinutesAgo(lastBlocking, nowUtc);
            }
        }

        /* Deadlock count in the last hour + the newest deadlock ever (for "Last: N ago"). */
        DateTime? lastDeadlock = null;
        long pgDeadlockIntervals = 0;
        await using (var command = _dataSource.CreateCommand(ServerSummaryDeadlockSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = windowStart });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = collectionFloor });
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            if (await reader.ReadAsync(cancellationToken))
            {
                deadlockCount = reader.IsDBNull(0) ? 0 : Convert.ToInt32(reader.GetValue(0));
                /* "Last" is the server's newest deadlock; a master with separately monitored databases shows none (below). */
                lastDeadlock = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
            }
        }

        if (separate.Count > 0)
        {
            try
            {
                deadlockCount = (int)Math.Min(
                    await ReadScopedDeadlocksAsync(serverId, windowStart, scopeEnd, separate, cancellationToken), int.MaxValue);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* The unscoped deadlock count read above stays. */
                ViewerLogger.Warn("ViewerDataService", $"Scoped deadlock read failed for server {serverId}; showing unscoped counts: {ex.Message}");
            }
        }

        /* The PostgreSQL arm of the same reading (#3539), added rather than chosen: this method does not
           know the engine (the loader stamps IsPostgres afterwards), and one arm is always a structural
           zero, so the sum IS the engine's own count - the same engine-test-free shape ServerSummaryPgCpuSql
           takes. The newest of the two "last" instants wins, and on a PostgreSQL target only this arm can
           have one. Saturated rather than wrapped into the int the card carries, for the fleet reader's
           reason: a wrapped count could band a catastrophe Healthy. */
        await using (var command = _dataSource.CreateCommand(ServerSummaryPgDeadlockSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = windowStart });
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            if (await reader.ReadAsync(cancellationToken))
            {
                var pgCount = reader.IsDBNull(0) ? 0L : Convert.ToInt64(reader.GetValue(0));
                deadlockCount = (int)Math.Min(deadlockCount + pgCount, int.MaxValue);
                var pgLast = reader.IsDBNull(1) ? (DateTime?)null : reader.GetDateTime(1);
                if (pgLast.HasValue && (!lastDeadlock.HasValue || pgLast.Value > lastDeadlock.Value))
                {
                    lastDeadlock = pgLast;
                }

                pgDeadlockIntervals = reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2));
            }
        }

        /* #7616: a PostgreSQL target's blocking is read from its capture, through the reader the Blocking tab uses. Like the deadlock arm above it
           is read for every card (this method does not know the engine yet): a SQL Server has no such capture, so its total is 0 and the card
           ignores both numbers. */
        var pgBlockingCaptures = await DarlingPgBlockingReader.GetPgBlockingCaptureCountsAsync(_dataSource, serverId, windowStart, scopeEnd, cancellationToken);

        /* No deadlock "Last" for a master with separately monitored databases, for the blocking reason above. */
        lastDeadlockMinutesAgo = separate.Count > 0 ? null : MinutesAgo(lastDeadlock, nowUtc);

        /* Newest collection time across all collectors — drives the freshness status. */
        await using (var command = _dataSource.CreateCommand(ServerSummaryLastCollectionSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            var result = await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken));
            if (result is not null && result != DBNull.Value)
            {
                lastCollection = Convert.ToDateTime(result);
            }
        }

        /* Collectors row — REUSE the viewer's own 7-day per-collector health banding (the same STALE /
           FAILING / NEVER_RUN / HEALTHY logic the Collection Health tab renders), mirroring the Dashboard's
           SUM(CASE health_status = 'HEALTHY' / 'FAILING') over report.collection_health. */
        var (healthyCollectors, warningCollectors, failingCollectors, notCollectedCollectors, noPermissionCollectors, totalCollectors, deadlockBand, pgDeadlockBand, cpuBand) = await GetCollectorHealthCountsAsync(serverId, cancellationToken);


        var protectionChip = await GetDatabaseProtectionChipAsync(serverId, nowUtc, cancellationToken);

        var identityCapacity = await GetIdentityCapacityCardAsync(serverId, nowUtc, cancellationToken);
        var databaseStates = await GetDatabaseStatesAsync(serverId, nowUtc, cancellationToken);
        var agReplicaProblems = await GetAgReplicaProblemsAsync(serverId, nowUtc, cancellationToken);
        var pgInstance = await GetPgInstanceAsync(serverId, nowUtc, cancellationToken);
        /* #8645: the card reads on its own server's clock, never the active server tab's (every card took that one clock). */
        var cardClock = ViewerTimeHelper.ClockForServerOrMachine(await _alertClocks.GetAsync(cancellationToken), serverId, TimeZoneInfo.Local, nowUtc);
        return new ServerSummaryItem
        {
            Clock = cardClock,
            IdentityCapacity = identityCapacity,
            DatabaseStates = databaseStates,
            AgReplicaProblems = agReplicaProblems,
            PgInstance = pgInstance,
            DisplayName = displayName,
            ServerId = serverId,
            CpuPercent = cpuPercent,
            OtherProcessCpuPercent = otherProcessCpuPercent,
            InstanceCpuPercent = instanceCpuPercent,
            HostCpuPercent = hostCpuPercent,
            AcuUtilizationPercent = acuUtilizationPercent,
            MaxConfiguredAcu = maxConfiguredAcu,
            HasCapacityHistory = hasCapacityHistory,
            MemoryMb = memoryMb ?? hostMemoryMb,
            BufferPoolMb = bufferPoolMb,
            GrantedMemoryMb = grantedMemoryMb,
            MemoryWaiterCount = memoryWaiterCount,
            MemoryTimeoutCount = memoryTimeoutCount,
            MemoryForcedCount = memoryForcedCount,
            BlockingCount = blockingCount,
            PeakSnapshotWaitMs = peakSnapshotWaitMs,
            MaxBlockingWaitMs = maxBlockingWaitMs,
            LastBlockingMinutesAgo = lastBlockingMinutesAgo,
            DeadlockCount = deadlockCount,
            LastDeadlockMinutesAgo = lastDeadlockMinutesAgo,
            PgDeadlockIntervals = pgDeadlockIntervals,
            PgBlockingCapturesTotal = pgBlockingCaptures.CapturesTotal,
            PgBlockingCapturesWithBlocking = pgBlockingCaptures.CapturesWithBlocking,
            /* #3368: the count's denominator and the store's tiers, so this card bands on the same rate and
               the same numbers the service's fleet card does. #3539 A3: the blocking count was read over the
               same window, and carries it on its own terms. */
            DeadlockWindow = window,
            BlockingWindow = window,
            DeadlockRateThresholds = deadlockTiers,
            TotalThreads = totalThreads,
            CurrentWorkers = currentWorkers,
            ThreadsWaitingForCpu = threadsWaitingForCpu,
            RequestsWaitingForThreads = requestsWaitingForThreads,
            HealthyCollectorCount = healthyCollectors,
            WarningCollectorCount = warningCollectors,
            NotCollectedCollectorCount = notCollectedCollectors,
            NoPermissionCollectorCount = noPermissionCollectors,
            FailedCollectorCount = failingCollectors,
            CollectorCount = totalCollectors,
            DeadlockCollectorBand = deadlockBand,
            PgDeadlockCollectorBand = pgDeadlockBand,
            CpuCollectorBand = cpuBand,
            LastCollectionTime = lastCollection,
            AgentAlertGaps = await GetAgentAlertGapsAsync(serverId, nowUtc, cancellationToken),
            DatabaseProtectionChipValue = protectionChip.Value,
            DatabaseProtectionOverdueCount = protectionChip.Count,
            DatabaseProtectionChipDetail = protectionChip.Detail,
        };
    }

    /// <summary>The deadlock health band's two tiers from the store's singleton control-plane row (#3368,
    /// V120). $1-less: this is the current configuration, not history.</summary>
    public const string DeadlockRateThresholdSql = @"
SELECT deadlock_warn_per_hour, deadlock_critical_per_hour
FROM config_alert_settings
WHERE id = 1";

    /// <summary>
    /// The store's deadlock-rate tiers (#3368), or the shipped pair when the singleton row is absent. <c>config_alert_settings</c>
    /// is seeded on the service's first start, so a viewer opened first has no row, and the card must still render. Values come
    /// back raw and <see cref="DeadlockRateThresholds"/> clamps on read.
    /// </summary>
    /// <summary>The store's blocking-band tiers (#6927), or today's constants when the singleton row is absent, read as the
    /// service does (<see cref="BlockingBandStore"/>).</summary>
    public Task<BlockingBandThresholds> GetBlockingBandThresholdsAsync(CancellationToken cancellationToken = default) =>
        BlockingBandStore.ReadAsync(_dataSource, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    public async Task<DeadlockRateThresholds> GetDeadlockRateThresholdsAsync(CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(DeadlockRateThresholdSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        if (await reader.ReadAsync(cancellationToken))
        {
            return new DeadlockRateThresholds(reader.GetDouble(0), reader.GetDouble(1));
        }

        return DeadlockRateThresholds.Default;
    }

    /// <summary>
    /// Healthy and failing collector counts for one server, from the 7-day collection health banding
    /// (<see cref="GetCollectionHealthAsync"/>, <see cref="CollectorHealthRow.HealthStatus"/>), like the Dashboard's
    /// <c>GetCollectorStatusAsync</c>. STALE, WARNING, NO_PERMISSIONS, EXTENSION_MISSING and NEVER_RUN count as neither.
    ///
    /// <para>The <c>deadlocks</c> collector's band comes back beside the tallies because it is in the rows already enumerated
    /// and the Overview fans this call out per server (#3029). The fleet deadlock total's coverage turns on it, and neither
    /// tally can stand in for it: STOPPED, NEVER_RUN, NO_PERMISSIONS and EXTENSION_MISSING count as neither HEALTHY nor
    /// FAILING.</para>
    ///
    /// <para>Null when the collector left no row in the window. Matched from <see cref="DeadlocksCollector"/>'s name, not a
    /// literal, so a rename cannot silently match nothing. The PostgreSQL deadlock-source band
    /// (<see cref="PgDatabaseStatsCollector"/>, #3539) comes back on the same terms, since this method does not know the
    /// engine and <see cref="ServerSummaryItem.DeadlockSource"/> picks.</para>
    /// </summary>
    private async Task<(int Healthy, int Warning, int Failing, int NotCollected, int NoPermission, int Total, string? DeadlockBand, string? PgDeadlockBand, string? CpuBand)> GetCollectorHealthCountsAsync(int serverId, CancellationToken cancellationToken)
    {
        /* #4226: the fleet-wide rollup-backed read, memoized, instead of this server's OWN raw
           CollectionHealthSql scan — the Overview loader's per-server loop now shares one store round trip
           (or a handful, on a cold cache) instead of issuing 43. A server absent from the fleet result (never
           collected, or disabled between the fleet read and this call) reads as no rows, same as the old
           per-server scan finding none. */
        var byServer = await GetFleetCollectionHealthByServerAsync(cancellationToken);
        var rows = byServer.TryGetValue(serverId, out var serverRows) ? serverRows : new List<CollectorHealthRow>();
        /* #6828: the one shared tally, so a WARNING collector is not counted healthy here and the counts match get_collection_health's rows
           and the service's fleet card for the same server. */
        var tally = new CollectorHealthClassifier.BandTally();
        foreach (var row in rows)
        {
            tally = tally.Add(row.CollectorName, row.HealthStatus, row.ServerAlwaysOnOff, row.EngineGated);
        }

        /* #6912: a deadlocks collector the engine does not run keeps its old rows' band, so it reads as no band, as the service's fleet card
           reads it (DarlingFleetReader.AddCollector). */
        var deadlockBand = rows
            .FirstOrDefault(r => string.Equals(r.CollectorName, DeadlocksCollector.Instance.Name, StringComparison.Ordinal))
            is { EngineGated: false } deadlockRow ? deadlockRow.HealthStatus : null;
        var pgDeadlockBand = rows
            .FirstOrDefault(r => string.Equals(r.CollectorName, PgDatabaseStatsCollector.Instance.Name, StringComparison.Ordinal))
            ?.HealthStatus;
        /* #12431: the CPU collector's band, null where the engine does not run it, as the service's fleet card reads it (DarlingFleetReader.AddCollector). */
        var cpuBand = rows
            .FirstOrDefault(r => string.Equals(r.CollectorName, CollectorHealthClassifier.PgCpuUtilizationCollectorName, StringComparison.Ordinal))
            is { EngineGated: false } cpuRow ? cpuRow.HealthStatus : null;
        /* #3539 A8d: every banded row is the share's denominator — the service's CollectorCounts.Total. */
        return (tally.Healthy, tally.Warning, tally.Failing, tally.NotCollected, tally.NoPermission, tally.Total, deadlockBand, pgDeadlockBand, cpuBand);
    }

    /// <summary>Whole minutes elapsed from a stored naive-UTC instant to now (UTC), floored at 0, or null
    /// when there is no instant. Both sides are UTC instants, so the tick subtraction is a true elapsed
    /// regardless of Kind (the same reasoning the freshness classification documents).</summary>
    private static int? MinutesAgo(DateTime? instantUtc, DateTime nowUtc) =>
        instantUtc.HasValue ? Math.Max(0, (int)(nowUtc - instantUtc.Value).TotalMinutes) : null;
}

/* The card's status discriminant used to be declared here, as ServerCardStatus. It is now
   PerformanceMonitor.Common's ServerCollectionStatus, because three OTHER places derived the same ladder and
   two of them are in the headless service, which cannot reference WPF (#2473). The argument for having one
   discriminant at all is unchanged and is written down on the enum; what changed is how far "one" reaches.

   The rename is not cosmetic. Lite has its own ServerCardStatus meaning a CONNECTION check, and #2457 kept
   the two axes apart on purpose; giving the shared type the collection name (beside Common's existing
   ServerConnectionStatus) means the two can no longer be confused for each other by a reader or by a
   using directive. */

/// <summary>
/// One Overview server card's view-model, from Lite's <c>ServerSummaryItem</c>, enriched toward the Dashboard's
/// <c>ServerHealthStatus</c> (Threads and Collectors rows, the resource-semaphore Memory signal, blocking duration, a
/// severity band per row). Viewer adaptations (#1262): <see cref="CpuPercentForAlert"/> is always total non-idle CPU (the
/// alert engine's default), and connection status derives from collection freshness, not a live ping
/// (<see cref="ClassifyFreshness"/>, <see cref="ApplyFreshness"/>). Each severity band reproduces <c>ServerHealthStatus</c>.
/// </summary>
public sealed class ServerSummaryItem
{
    /// <summary>This card's own server's clock (#8645), read from the fleet's held clocks, else the viewer machine's. <see cref="LastCollectionDisplay"/>
    /// converts on it in Server Time. Null on a hand-built card, which reads on the machine's clock.</summary>
    public PerformanceMonitor.Analysis.Baselines.ServerClock? Clock { get; init; }

    /// <summary>The identity columns at the warning bar or past it (#6875), the same worst band and count the web fleet card's "Identity capacity" chip
    /// carries. Null when none is, and on a server that never scans. Shown as its own row and never changes the card's band.</summary>
    public IdentityCapacityCard? IdentityCapacity { get; set; }

    /// <summary>#7647: the databases whose state deviates, from the Database State alert's own read. Null before it is read. <see cref="DatabaseStateRead.Collected"/> false
    /// is not collected: no reading, and no claim either way. A Critical state (SUSPECT, RECOVERY_PENDING, EMERGENCY) bands the card Critical, as the service's fleet card does.</summary>
    public DatabaseStateRead? DatabaseStates { get; set; }

    /// <summary>#12094, #12095: a PostgreSQL target's backend count, max_connections, uptime and pending restarts. Null before it is read, and with nothing collected. Read only for a PostgreSQL target's card.</summary>
    public DarlingPgInstanceReader.Row? PgInstance { get; set; }

    /// <summary>#10161: the replicas under this server, as an availability group primary, that the AG health read grades Warning or worse. Null when there are none. It bands the card at least
    /// Warning, never Critical, as the service's fleet card does.</summary>
    public FleetAgReplicaProblems? AgReplicaProblems { get; set; }

    /// <summary>The Needs attention clause for the unhealthy replicas, or empty when there are none.</summary>
    public string AgReplicaReason => AgReplicaProblems is { Count: > 0 } problems ? problems.Reason : "";

    /// <summary>The deviating databases the alert grades Critical.</summary>
    public int DatabaseStateCriticalCount => DatabaseStates is { Collected: true } ? DarlingDatabaseStateDeviations.Critical(DatabaseStates.Deviations).Count : 0;

    /// <summary>The Needs attention clause for the databases whose state deviates, or empty when none does or the state is not collected.</summary>
    public string DatabaseStateReason => DatabaseStates is { Collected: true, Deviations.Count: > 0 } ? DarlingDatabaseStateDeviations.Reason(DatabaseStates.Deviations) : "";

    /// <summary>True when the Database state row shows: collected, and at least one database deviates (#7647).</summary>
    public bool HasDatabaseStateDeviations => DatabaseStates is { Collected: true, Deviations.Count: > 0 };

    /// <summary>Database state value, "1 database" or "N databases" (the web chip's words).</summary>
    public string DatabaseStateDisplay => DatabaseStates is { Collected: true, Deviations.Count: > 0 } ? (DatabaseStates.Deviations.Count == 1 ? "1 database" : $"{DatabaseStates.Deviations.Count} databases") : "";

    /// <summary>Database state detail: the databases named, Critical first, at most <see cref="DarlingDatabaseStateDeviations.NamesShown"/> then "and N more".</summary>
    public string DatabaseStateDetail => DatabaseStateReason;

    /// <summary>The row's dot and value brush: the card's critical red when a Critical state bands the card, else its warning amber.</summary>
    public SolidColorBrush DatabaseStateBrush => DatabaseStateCriticalCount > 0 ? s_criticalBrush : s_warningBrush;

    /// <summary>True when the Identity capacity row shows.</summary>
    public bool HasIdentityCapacity => IdentityCapacity is { ColumnsAtBar: > 0 };

    /// <summary>Identity capacity value, "1 column" or "N columns" (the web chip's words).</summary>
    public string IdentityCapacityDisplay => IdentityCapacity is null ? "" : IdentityCapacity.ColumnsAtBar == 1 ? "1 column" : $"{IdentityCapacity.ColumnsAtBar} columns";

    /// <summary>Identity capacity detail: the fullest column's band.</summary>
    public string IdentityCapacityDetail => IdentityCapacity is null ? "" : IdentityCapacity.Detail;

    /// <summary>The row's dot and value brush: the card's critical red when the fullest is critical, else its warning amber.</summary>
    public SolidColorBrush IdentityCapacityBrush => IdentityCapacity?.WorstBand == IdentityCapacityMath.BandCritical ? s_criticalBrush : s_warningBrush;

    /* Freshness + per-metric severity thresholds live once in PerformanceMonitor.Common's
       ServerHealthThresholds / ServerHealthClassifier (#1562); this card keeps only the brush mapping. */

    /* Per-severity dot / value brushes. Read from the current theme each time (#8221): they were frozen once under whichever theme
       loaded first. The Overview binds its cards again on a theme change. */
    private static SolidColorBrush s_criticalBrush => MakeBrush("#E57373");
    private static SolidColorBrush s_warningBrush => MakeBrush("#FFD54F");
    private static SolidColorBrush s_healthyBrush => MakeBrush("#81C784");
    private static SolidColorBrush s_unknownBrush => MakeBrush("#888888");

    public string DisplayName { get; set; } = "";

    /// <summary>What a screen reader announces for an Overview card: UI Automation names a list item by its text, and the default text is
    /// the type name ("PerformanceMonitor.Darling.Viewer.ServerSummaryItem").</summary>
    public override string ToString() => DisplayName;

    public string ServerName { get; set; } = "";
    public int ServerId { get; set; }
    public bool? IsOnline { get; set; }

    /// <summary>The server's tags as coloured pills, empty when it has none. Stamped by the Overview loader
    /// from the loaded tag list (the summary carries no tag query of its own), so it survives a re-sort —
    /// which reuses these item instances rather than rebuilding them.</summary>
    public System.Collections.Generic.IReadOnlyList<ServerTagPill> TagPills { get; set; } =
        System.Array.Empty<ServerTagPill>();

    /// <summary>Warning (amber) state: the newest collection has lagged past
    /// <see cref="ServerHealthThresholds.StaleThreshold"/>. Freshness only — collectors that are failing are
    /// counted by <see cref="FailedCollectorCount"/> and banded by <see cref="CollectorSeverity"/>, and the two
    /// axes disagree routinely and correctly (#3098).</summary>
    public bool CollectionStale { get; set; }

    /// <summary>
    /// True when no collection has ever landed for this server (<see cref="ServerFreshness.NeverCollected"/>): the service has
    /// not reached it yet. Drives the amber "Awaiting first collection" status instead of red Offline.
    /// </summary>
    public bool AwaitingFirstCollection { get; set; }

    /// <summary>SQL Server scheduler ProcessUtilization from sys.dm_os_ring_buffers. NULL on Azure SQL DB.</summary>
    public double? CpuPercent { get; set; }

    /// <summary>Non-SQL-Server CPU on the host (100 - SystemIdle - ProcessUtilization). NULL on Azure SQL DB.</summary>
    public double? OtherProcessCpuPercent { get; set; }

    /// <summary>
    /// Instance CPU from AWS Performance Insights (<c>os.cpuUtilization.total.avg</c>) for a PostgreSQL/Aurora target
    /// (#2719/#3267). It is the host total with no per-process split, so it is not written into <see cref="CpuPercent"/>. NULL
    /// on every SQL Server target and on a PostgreSQL target this build collects no instance CPU for (<see cref="CpuSource"/>
    /// separates the two).
    /// </summary>
    public double? InstanceCpuPercent { get; set; }

    /// <summary>A self-hosted PostgreSQL target's host CPU busy percent from <c>pg_host_stats</c> (#12100), the share of every processor the
    /// host has. NULL on every other target. Read for every card and used only where <see cref="IsPostgres"/> is set, as the service's fleet
    /// card does, and only when no Performance Insights reading exists.</summary>
    public double? HostCpuPercent { get; set; }

    /// <summary>
    /// Percent of the configured capacity ceiling in use, Aurora Serverless v2's <c>os.general.acuUtilization.avg</c> (#3281),
    /// which <see cref="CpuSeverity"/> bands on this arm. NULL on every SQL Server target and where Performance Insights
    /// returned no capacity sample, so the band reads Unknown rather than claiming health it never measured.
    /// </summary>
    public double? AcuUtilizationPercent { get; set; }

    /// <summary>True when this target's stored Performance Insights rows of the last 7 days carry an ACU figure (#12274), so a reading with no
    /// ACU figure is not read as plain RDS. Set with <see cref="AcuUtilizationPercent"/> from the same read.</summary>
    public bool HasCapacityHistory { get; set; }

    /// <summary>The configured ACU ceiling at this reading (#3281). Carried so
    /// <see cref="CpuDetail"/> can state the headroom in ACUs beside the percentage, which is what stops a
    /// green 100% CPU card reading as a contradiction.</summary>
    public double? MaxConfiguredAcu { get; set; }

    /// <summary>Total non-idle CPU on the host: sql_server + other_process where the ring buffer reached it, else the
    /// Performance Insights instance reading (#3267). The fallback lives in <see cref="FleetCpuProvenance"/> so this card and
    /// the service's fleet card cannot drift.
    ///
    /// <para>On the Performance Insights arm it is percent of the capacity currently allocated, so the band does not read it
    /// (#3281, see <see cref="CpuSeverity"/>).</para></summary>
    public double? TotalCpuPercent =>
        FleetCpuProvenance.TotalNonIdleCpuPercent(CpuPercent, OtherProcessCpuPercent, InstanceCpuPercent ?? (IsPostgres ? HostCpuPercent : null));

    /// <summary>
    /// The CPU value the headline display and colour band use: total non-idle CPU, falling back to SQL-only when other-process
    /// is unavailable. The viewer has no per-app CpuAlertMode.
    /// </summary>
    public double? CpuPercentForAlert => TotalCpuPercent ?? CpuPercent;

    public double? MemoryMb { get; set; }

    /// <summary>Latest buffer-pool MB (v_memory_stats.buffer_pool_mb) — the "BP" figure in the Memory detail.</summary>
    public double? BufferPoolMb { get; set; }

    /// <summary>Total granted query-memory MB across all pools at the newest grant snapshot — the "QMG" figure.</summary>
    public double? GrantedMemoryMb { get; set; }

    /// <summary>Grant waiters at the newest snapshot — the primary resource-semaphore pressure signal.</summary>
    public long MemoryWaiterCount { get; set; }

    /// <summary>Grant timeout-error delta at the newest snapshot (a query gave up waiting for memory).</summary>
    public long MemoryTimeoutCount { get; set; }

    /// <summary>Forced-grant delta at the newest snapshot (a grant was forced through under pressure).</summary>
    public long MemoryForcedCount { get; set; }

    public int BlockingCount { get; set; }

    /// <summary>#7616: how many of a PostgreSQL target's per-minute blocking captures ran in the card's window, and how many of those saw any
    /// blocking. Both are 0 on a SQL Server. A PostgreSQL target with 0 captures has no blocking reading (shown as "--"), which is not a 0.</summary>
    public long PgBlockingCapturesTotal { get; set; }

    public long PgBlockingCapturesWithBlocking { get; set; }

    /// <summary>Whether a PostgreSQL target's blocking was measured: at least one capture ran in the window.</summary>
    public bool PgBlockingMeasured => PgBlockingCapturesTotal > 0;

    /// <summary>The worst blocking wait (ms) observed in the window — the "max: Ns" detail + Critical band input.</summary>
    public long MaxBlockingWaitMs { get; set; }

    /// <summary>Minutes since the most recent blocking event ever — the "Last: N ago" detail when the window is clear;
    /// null for an Azure master with separately monitored databases.</summary>
    public int? LastBlockingMinutesAgo { get; set; }

    public int DeadlockCount { get; set; }

    /// <summary>Minutes since the most recent deadlock ever — the "Last: N ago" deadlock detail;
    /// null for an Azure master with separately monitored databases.</summary>
    public int? LastDeadlockMinutesAgo { get; set; }

    /// <summary>How many <c>pg_stat_database.deadlocks</c> counter differences <see cref="DeadlockCount"/>'s PostgreSQL arm
    /// was summed over in the window (#3539). Zero on every SQL Server and on a PostgreSQL target with fewer than two samples per
    /// series, where the count is not a measurement. The default zero reads as unmeasured, the direction that cannot claim
    /// health.</summary>
    public long PgDeadlockIntervals { get; set; }

    /// <summary>
    /// Whether the store says this target is PostgreSQL, stamped by the Overview loader from the registry row
    /// (<c>DarlingServer.IsPostgres</c>) because the per-server summary reads carry no engine column.
    ///
    /// <para>It selects which deadlock-source collector's band the coverage reads (#3539) and tells the memory and blocking
    /// bands their zero is structural. Absence is not evidence for either engine, so the default false keeps the SQL Server
    /// reading, like <c>DarlingServer.IsPostgres</c>.</para>
    /// </summary>
    public bool IsPostgres { get; set; }

    /// <summary>
    /// Whether the store says this target is Amazon Aurora PostgreSQL, stamped by the Overview loader from the registry row
    /// (<c>DarlingServer.IsAurora</c>) like <see cref="IsPostgres"/>.
    ///
    /// <para>For <see cref="CpuSource"/>: instance CPU comes from Performance Insights, which
    /// <c>PgCpuUtilizationCollector.AppliesTo</c> gates to Aurora, so this flag separates a reading that has not arrived from one
    /// this build never collects. Default false claims a gap someone can act on rather than a structural absence.</para>
    /// </summary>
    public bool IsAurora { get; set; }

    /// <summary>Whether the store says this target is an Azure flexible server (#12299), stamped from the registry row like <see cref="IsAurora"/>.</summary>
    public bool IsAzurePostgres { get; set; }

    /// <summary>Whether an Azure resource id is stored for this server (#12299): without one the Azure Monitor read cannot run.</summary>
    public bool HasAzureResourceId { get; set; }

    /// <summary>
    /// Which collector produced this card's CPU number, and when there is none, which of the two reasons (#3267), through
    /// <see cref="FleetCpuProvenance.ClassifyCpuSource"/> so this card and the service's fleet card agree.
    ///
    /// <para>Derived rather than assigned, for <see cref="DeadlockSource"/>'s reason: a card whose path sets no reading reads
    /// as <see cref="FleetCpuSource.NotCollected"/> instead of an enum default that would mean a measurement.</para>
    /// </summary>
    public FleetCpuSource CpuSource =>
        FleetCpuProvenance.ClassifyCpuSource(
            CpuPercent, InstanceCpuPercent, IsPostgres, IsAurora, IsPostgres ? HostCpuPercent : null, IsAzurePostgres, HasAzureResourceId, CpuCollectorBand);

    /// <summary>
    /// The words the card's CPU row says for the two Azure sources (#12299) and for Performance Insights off (#12431), and null for every other
    /// source, whose row reads as it did. An Azure Monitor reading is named for its source. A server with no resource id has nothing to wait on,
    /// so the row says what to set, and so does a target whose Performance Insights is off.
    /// </summary>
    internal static string? CpuSourceLabel(FleetCpuSource source) => source switch
    {
        FleetCpuSource.AzureMonitor => "Azure Monitor",
        FleetCpuSource.PreconditionAzureResourceId => "set the Azure resource id",
        FleetCpuSource.PerformanceInsightsOff => "Performance Insights is off",
        _ => null,
    };

    /// <summary>
    /// The <c>deadlocks</c> collector's own 7-day band for this server, or null when it left no row in the health window
    /// (#3029). Retained from the <see cref="ViewerDataService.GetCollectionHealthAsync"/> read behind
    /// <see cref="HealthyCollectorCount"/> and <see cref="FailedCollectorCount"/>, so it costs no extra round trip.
    ///
    /// <para>The counts cannot answer this: a FAILING tally does not say which collector, and the one
    /// <see cref="DeadlockCount"/> depends on can be STOPPED, NEVER_RUN or permission-denied while that tally reads zero.</para>
    /// </summary>
    public string? DeadlockCollectorBand { get; set; }

    /// <summary>
    /// The <c>pg_database_stats</c> collector's band on the same terms as <see cref="DeadlockCollectorBand"/> (#3539), the
    /// deadlock-source collector on a PostgreSQL target. Both bands ride the card because the summary read does not know the
    /// engine, and <see cref="DeadlockSource"/> picks.
    /// </summary>
    public string? PgDeadlockCollectorBand { get; set; }

    /// <summary>The <c>pg_cpu_utilization</c> collector's band on the same terms (#12431), or null when it left no row or the engine does not run it.
    /// <see cref="CpuSource"/> reads <c>EXTENSION_MISSING</c> as Performance Insights off.</summary>
    public string? CpuCollectorBand { get; set; }

    /// <summary>
    /// Whether <see cref="DeadlockCount"/> read a deadlock source for this server, and when not, which cause (#3029), through
    /// <see cref="FleetDeadlockCoverage.ClassifyDeadlockSource"/> so this card and the service's fleet card agree. The band
    /// handed in is the engine's deadlock-source collector's (#3539).
    ///
    /// <para>Derived rather than assigned, so a card whose path sets no inputs reads as uncovered
    /// (<see cref="FleetDeadlockSource.CollectorSilent"/>) instead of an enum default meaning "read" that would inflate the
    /// fleet's coverage.</para>
    /// </summary>
    public FleetDeadlockSource DeadlockSource =>
        FleetDeadlockCoverage.ClassifyDeadlockSource(IsPostgres, IsPostgres ? PgDeadlockCollectorBand : DeadlockCollectorBand);

    /// <summary>Worker-thread ceiling (max_workers_count). NULL = no scheduler snapshot (e.g. Azure SQL DB).</summary>
    public int? TotalThreads { get; set; }

    /// <summary>Workers in use (total_current_workers_count); available = ceiling − in-use.</summary>
    public int? CurrentWorkers { get; set; }

    /// <summary>Runnable tasks waiting for a CPU (total_runnable_tasks_count).</summary>
    public int ThreadsWaitingForCpu { get; set; }

    /// <summary>Requests starved of a worker thread (total_work_queue_count) — thread-pool starvation.</summary>
    public long RequestsWaitingForThreads { get; set; }

    /// <summary>Worker threads the ceiling leaves after the current workers, never below 0, or NULL when there is no
    /// scheduler snapshot. Current workers include idle pooled workers and the workers of system tasks, which the
    /// ceiling leaves out, so the count can pass it on a server where nothing waits (#8778).</summary>
    public int? AvailableThreads =>
        TotalThreads.HasValue ? Math.Max(0, TotalThreads.Value - (CurrentWorkers ?? 0)) : null;

    /// <summary>Collectors whose 7-day band is HEALTHY (mirrors report.collection_health).</summary>
    public int HealthyCollectorCount { get; set; }

    /// <summary>#6828: collectors banded WARNING, shown beside the healthy and failing counts so the card does not leave them out or call them healthy.</summary>
    public int WarningCollectorCount { get; set; }

    /// <summary>#6828: Always On collectors on a server with Always On off, which <c>get_collection_health</c> lists as not_collected.</summary>
    public int NotCollectedCollectorCount { get; set; }

    /// <summary>#6932: collectors the monitored server refused (NO_PERMISSIONS) or lacks an extension for (EXTENSION_MISSING). Does not change the card's severity.</summary>
    public int NoPermissionCollectorCount { get; set; }

    /// <summary>Collectors whose 7-day band is FAILING (no success in over 24h).</summary>
    public int FailedCollectorCount { get; set; }

    /// <summary>Every collector banded for this server in the 7-day window, on any band (#3539 A8d) — the
    /// denominator <see cref="CollectorSeverity"/> grades the failing count against. Not healthy + failing:
    /// STALE, WARNING, STOPPED and the permission bands are banded collectors that are neither.</summary>
    public int CollectorCount { get; set; }

    /// <summary>#6873: "3 overdue" when a full backup, a log backup or a CHECKDB is overdue on this server, else null. Not a band: nothing reads it for the card's band.</summary>
    public string? DatabaseProtectionChipValue { get; set; }

    /// <summary>#7561: how many facts are overdue, for the Needs attention reason ("Protection 3 overdue items"). 0 with <see cref="DatabaseProtectionChipValue"/> null.</summary>
    public int DatabaseProtectionOverdueCount { get; set; }

    /// <summary>#6873: the overdue facts in words, for the chip's detail. Null with <see cref="DatabaseProtectionChipValue"/>.</summary>
    public string? DatabaseProtectionChipDetail { get; set; }

    /// <summary>The chip shows only when something is overdue, and not on an offline card (its figures are old).</summary>
    public bool HasDatabaseProtectionOverdue => DatabaseProtectionChipValue is not null && !IsOffline;

    /// <summary>#7561: the tiles no band reads and that still want a person (a warning Identity capacity column, an Agent alerts gap, an overdue backup or CHECKDB), by name,
    /// from <see cref="ServerHealthClassifier.AdvisoryTiles"/>, the one rule the web fleet card and <c>get_fleet_overview</c> read too. Empty when there are none.</summary>
    public System.Collections.Generic.IReadOnlyList<string> AdvisoryTiles => ServerHealthClassifier.AdvisoryTiles(
        AgentAlertGaps.Count,
        HasDatabaseProtectionOverdue ? 1 : 0,
        IdentityCapacity?.ColumnsAtBar ?? 0,
        IdentityCapacity?.WorstBand == IdentityCapacityMath.BandCritical,
        DatabaseStates is { Collected: true } ? DatabaseStates.Deviations.Count : 0,
        DatabaseStateCriticalCount > 0);

    /// <summary>#7561: true when <see cref="AdvisoryTiles"/> names any. The band stays what the metrics say; the fleet's Needs attention list and ranking count the server.</summary>
    public bool HasAdvisoryTile => AdvisoryTiles.Count > 0;

    /// <summary>The chip's colour: always the Warning tone, like the web chip.</summary>
    public SolidColorBrush DatabaseProtectionBrush => s_warningBrush;

    public DateTime? LastCollectionTime { get; set; }

    /// <summary>
    /// The server's registration, <c>servers.created_date</c> (its first successful connect), stamped by the Overview loader
    /// from the registry row like <see cref="IsPostgres"/> (#3967). Null when not stamped. <see cref="ApplyFreshness"/> reads
    /// it to tell a server whose whole history retention has dropped (Offline) from one that never collected.
    /// </summary>
    public DateTime? RegisteredAt { get; set; }

    /// <summary>#8464: whether any collector has run against this server, a failed attempt included, copied from the registry row the card
    /// was built from. With no successful collection, <see cref="ApplyFreshness(DateTime)"/> bands a tried-and-refused server Offline and a
    /// server no collector has reached yet as awaiting its first collection.</summary>
    public bool Attempted { get; set; }

    /// <summary>When the service's connect to this server first failed (UTC), or null (#7590). Copied from the registry row the card was built
    /// from; set, <see cref="ApplyFreshness(DateTime)"/> bands the card Offline and <see cref="FleetRollup.BuildReason"/> says why.</summary>
    public DateTime? ConnectDownSince { get; set; }

    /// <summary>The last connect error text while <see cref="ConnectDownSince"/> is set (#7590).</summary>
    public string? LastConnectError { get; set; }

    /// <summary>
    /// Headline CPU display: total non-idle CPU with the SQL-only number alongside, e.g. "64% (SQL 60%)". A single number
    /// when only one value is available.
    ///
    /// <para>A PostgreSQL/Aurora target reaches the single-number form (#3267): the reading is the host total with no
    /// per-process share. It renders through <see cref="TotalCpuPercent"/> so one place chooses the headline number. "--" means
    /// no reading, distinct from a real 0%, and <see cref="CpuSource"/> says which kind of absence it is.</para>
    /// </summary>
    public string CpuDisplay
    {
        get
        {
            if (IsOffline || (!TotalCpuPercent.HasValue && !CpuPercent.HasValue)) return "--";

            /* #3281: on the Performance Insights arm the headline is percent of the capacity CURRENTLY
               ALLOCATED, which is NOT the figure the band read — so the figure that did is shown beside
               it, in the same parenthetical shape the ring-buffer arm already uses for its own share.
               Without it a serverless card sits at a green 100% and the reader concludes the band is
               broken. The headline stays the raw reading because it answers a real question. */
            if (AcuUtilizationPercent.HasValue)
            {
                return $"{TotalCpuPercent:F0}% (ACU {AcuUtilizationPercent:F0}%)";
            }

            /* #7682: a ring-buffer reading with no other-process share (SQL Server on Linux before 2025 CU1 cannot report
               host CPU) has no known total, so the figure is the SQL Server's own and the headline says so. */
            if (CpuPercent.HasValue && !OtherProcessCpuPercent.HasValue) return $"SQL CPU {CpuPercent:F0}%";
            if (!CpuPercent.HasValue) return $"{TotalCpuPercent:F0}%";
            return $"{TotalCpuPercent:F0}% (SQL {CpuPercent:F0}%)";
        }
    }

    /// <summary>The detail under the CPU headline: the capacity the reading is a fraction of on a
    /// serverless target (#3281 — "ACU 33% of 12 configured", the sentence that makes a green 100%
    /// headline make sense), else the non-SQL host CPU (the Dashboard's CPU detail), when known.</summary>
    public string CpuDetail =>
        IsOffline ? StaleDetail
        : AcuUtilizationPercent.HasValue && MaxConfiguredAcu.HasValue
            ? $"ACU {AcuUtilizationPercent:F0}% of {MaxConfiguredAcu:0.#} configured"
            : CpuSourceLabel(CpuSource) ?? (OtherProcessCpuPercent.HasValue ? $"Other: {OtherProcessCpuPercent:F0}%" : "");

    public string MemoryDisplay => MemoryMb.HasValue && !IsOffline ? $"{MemoryMb / 1024.0:F1} GB" : "--";

    /// <summary>
    /// #5489, the twin of the web fleet card's stale chips: the detail an Offline card's measurement rows carry in place of a
    /// reading. A server whose newest collection is past the fleet's offline mark has only a days-old value, which would read
    /// as live health, so those rows read "--" in the neutral tone and this says when it was last collected.
    /// </summary>
    public string StaleDetail =>
        LastCollectionTime.HasValue
            ? "last collected " + FormatMinutesAgo(Math.Max(0, (int)(DateTime.UtcNow - LastCollectionTime.Value).TotalMinutes))
            : "no recent collection";

    /// <summary>
    /// The Memory detail: under resource-semaphore pressure it names the pressure (grant waiters, then timeouts and forced
    /// grants), like the Dashboard's "N waiting". When calm it shows buffer-pool and query-memory-grant sizes ("BP: x, QMG: y").
    /// </summary>
    public string MemoryDetail
    {
        get
        {
            if (IsOffline) return "";
            if (HasMemoryPressure)
            {
                var parts = new List<string>();
                if (MemoryWaiterCount > 0) parts.Add($"{MemoryWaiterCount} grant waiter{(MemoryWaiterCount == 1 ? "" : "s")}");
                if (MemoryTimeoutCount > 0) parts.Add($"{MemoryTimeoutCount} timeout{(MemoryTimeoutCount == 1 ? "" : "s")}");
                if (MemoryForcedCount > 0) parts.Add($"{MemoryForcedCount} forced");
                return string.Join(", ", parts);
            }

            var sizes = new List<string>();
            if (BufferPoolMb.HasValue) sizes.Add($"BP {BufferPoolMb.Value / 1024.0:F1}");
            if (GrantedMemoryMb is > 0) sizes.Add($"QMG {GrantedMemoryMb.Value / 1024.0:F1}");
            return sizes.Count > 0 ? string.Join(", ", sizes) + " GB" : "";
        }
    }

    /* #7616: a PostgreSQL card shows how many of its blocking captures saw blocking. "--" is the word the tile uses for a reading it does
       not have: a target with no capture in the window (#7654), and an offline server. */
    public string BlockingDisplay => IsOffline ? "--"
        : IsPostgres ? (PgBlockingMeasured ? PgBlockingCapturesWithBlocking + (PgBlockingCapturesWithBlocking == 1 ? " capture" : " captures") : "--")
        : BlockingCount > 0 ? BlockingCount.ToString() : "0";

    /// <summary>
    /// The blocking detail (Dashboard's BlockingDetailText): while blocking is present in the window, the banded rate then the
    /// worst wait ("2.0/hr, max: 42s", #3539 A3, so both arms that can colour the dot are named). Else how long since the last
    /// blocking event ever ("Last: 3h ago"), else blank. The rate is omitted when the window was too short to normalise, as in
    /// the band.
    /// </summary>
    public string BlockingDetail
    {
        get
        {
            if (IsOffline) return "";
            /* #7616: PostgreSQL has captures, not waits, so no longest wait and no "Last"; the rate it banded on, then the sample size. */
            if (IsPostgres)
            {
                if (!PgBlockingMeasured) return "no capture in the hour";
                if (PgBlockingCapturesTotal < ServerHealthClassifier.PostgresBlockingMinimumCaptures)
                {
                    return ServerHealthClassifier.PostgresBlockingTooFewCapturesDetail;
                }

                var of = $"of {PgBlockingCapturesTotal} sampled";
                return BlockingRatePerHour.HasValue
                    ? $"{DailyHealthBandCalculator.RatePerHourText(BlockingRatePerHour.Value)}/hr, {of}"
                    : of;
            }

            if (BlockingCount > 0)
            {
                var max = $"max: {MaxBlockedSeconds:F0}s";
                return BlockingRatePerHour.HasValue
                    ? $"{DailyHealthBandCalculator.RatePerHourText(BlockingRatePerHour.Value)}/hr, {max}"
                    : max;
            }

            if (LastBlockingMinutesAgo.HasValue) return $"Last: {FormatMinutesAgo(LastBlockingMinutesAgo.Value)}";
            return "";
        }
    }

    /// <summary>The worst blocking wait in the window, in seconds.</summary>
    public double MaxBlockedSeconds => MaxBlockingWaitMs / 1000.0;

    public string DeadlockDisplay => IsOffline ? "--" : DeadlockCount > 0 ? DeadlockCount.ToString() : "0";

    /// <summary>
    /// The deadlock detail: the banded rate, then how long since the last deadlock ever ("Last: N ago").
    ///
    /// <para>The rate leads because it is what coloured the dot (#3368). The value beside it is the count, so without the rate
    /// "Deadlocks 3" against an amber dot reads the same over an hour and over a day. The web fleet chip renders the same pair
    /// in the same order. Omitted when the window was too short to normalise, as in the band.</para>
    /// </summary>
    public string DeadlockDetail
    {
        get
        {
            /* Round-1 L7: an Offline card's Deadlocks value reads "--", so the rate and "Last: N ago" of the old
               collection must not sit beside it as if they were current (the web fleet card's offline chip also
               swaps them for the stale sentence). Blocking and Threads already blank their detail here. */
            if (IsOffline) return "";

            var parts = new List<string>(2);
            if (DeadlockRatePerHour.HasValue)
            {
                parts.Add($"{DailyHealthBandCalculator.RatePerHourText(DeadlockRatePerHour.Value)}/hr");
            }

            if (LastDeadlockMinutesAgo.HasValue)
            {
                parts.Add($"Last: {FormatMinutesAgo(LastDeadlockMinutesAgo.Value)}");
            }

            return string.Join(" · ", parts);
        }
    }

    /// <summary>The tile's label: a PostgreSQL target has no worker-thread reading, so its tile is the backend count (#12095).</summary>
    public string ThreadsLabel => IsPostgres ? "Connections:" : "Threads:";

    /// <summary>Threads value — the pressure headline (Dashboard's ThreadsDisplayText), or "--" with no snapshot. On a PostgreSQL target: "N of M" backends against max_connections (#12095).</summary>
    public string ThreadsDisplay
    {
        get
        {
            if (IsPostgres)
            {
                if (IsOffline || PgInstance?.Connections is not { } used) return "--";
                return PgInstance.MaxConnections is { } ceiling ? $"{used:N0} of {ceiling:N0}" : $"{used:N0}";
            }

            if (!TotalThreads.HasValue || IsOffline) return "--";
            if (RequestsWaitingForThreads > 0) return $"{RequestsWaitingForThreads} starved";
            if (ThreadsWaitingForCpu >= 20) return $"{ThreadsWaitingForCpu} runnable";
            return "OK";
        }
    }

    /// <summary>Threads detail: "N workers / M max", blank with no snapshot. It names the worker count, not threads in
    /// use, because idle pooled workers are counted (#8778).</summary>
    public string ThreadsDetail =>
        IsPostgres ? PgConnectionsDetail : IsOffline ? "" : TotalThreads is > 0 ? $"{CurrentWorkers ?? 0:N0} workers / {TotalThreads:N0} max" : "";

    /// <summary>A PostgreSQL target's tile detail (#12094, #12095): the percent of max_connections, the uptime, and the settings waiting for a restart. Blank when offline or nothing is collected.</summary>
    public string PgConnectionsDetail
    {
        get
        {
            if (IsOffline || PgInstance is not { } pg) return "";
            var parts = new List<string>();
            if (DarlingPgInstanceReader.ConnectionPercent(pg.Connections, pg.MaxConnections) is { } percent)
            {
                parts.Add($"{percent:0.#}% of max_connections");
            }

            if (pg.PostmasterStartTime is { } started)
            {
                parts.Add("up " + DarlingPgInstanceReader.UptimeText(Math.Max(0, (long)(DateTime.UtcNow - started).TotalSeconds)));
            }

            if (pg.PendingRestartCount is > 0)
            {
                parts.Add(DarlingPgInstanceReader.PendingRestartAdvisory(pg.PendingRestartCount, pg.PendingRestartSettings) ?? "");
            }

            return string.Join(" · ", parts);
        }
    }

    /// <summary>
    /// Collectors value: "Stale" when the server is offline, else "N failed" or "OK" (Dashboard's CollectorDisplayText). #2784
    /// mirrors the web #2779/#2783 fix: the verdict keys only on the FAILING count, and a stale collector is neither healthy nor
    /// failing, so a dark server would read a green "OK". It reuses the card's <see cref="IsOffline"/> signal instead of a
    /// stale-count threshold.
    ///
    /// <para>#3539 A6: a reachable server with no collector banded reads "--" (the word for no reading, as
    /// <see cref="ThreadsDisplay"/> uses), because the shared band paints its dot Unknown and a green "OK" under a grey dot
    /// contradicts it.</para>
    /// </summary>
    public string CollectorDisplay =>
        IsOffline ? "Stale"
        : FailedCollectorCount > 0 ? $"{FailedCollectorCount} failed"
        : CollectorCount > 0 ? "OK"
        : "--";

    /// <summary>The gaps in this server's SQL Server Agent alert setup (#6874), from the newest fresh capture: the same gaps the web fleet
    /// card's "Agent alerts" chip counts. Empty when the setup is complete, the capture is not fresh, or the server never captures. It is
    /// shown as its own row and never changes the card's band.</summary>
    public System.Collections.Generic.IReadOnlyList<AgentAlertGap> AgentAlertGaps { get; set; } = System.Array.Empty<AgentAlertGap>();

    /// <summary>True when the Agent alerts row shows (there is at least one gap).</summary>
    public bool HasAgentAlertGaps => AgentAlertGaps.Count > 0;

    /// <summary>Agent alerts value, "1 gap" or "N gaps" (the web chip's words).</summary>
    public string AgentAlertsDisplay => AgentAlertGaps.Count == 1 ? "1 gap" : $"{AgentAlertGaps.Count} gaps";

    /// <summary>Agent alerts detail, the gaps' sentences in order.</summary>
    public string AgentAlertsDetail => string.Join(" ", AgentAlertGaps.Select(g => g.Message));

    /// <summary>The row's dot and value brush: the card's warning amber.</summary>
    public SolidColorBrush AgentAlertsBrush => s_warningBrush;

    /// <summary>Collectors detail — "No recent collection" when offline, else "Healthy: N, Failing: M" (Dashboard's CollectorDetailText).</summary>
    public string CollectorDetail =>
        IsOffline ? "No recent collection"
        /* #6828: a WARNING collector is not healthy and is not left out. The warning and not-collected counts show only when there is one,
           so the card reads as it always did for a server with none. */
        : $"Healthy: {HealthyCollectorCount}, "
            + (WarningCollectorCount > 0 ? $"Warning: {WarningCollectorCount}, " : "")
            + $"Failing: {FailedCollectorCount}"
            + (NotCollectedCollectorCount > 0 ? $", Not collected: {NotCollectedCollectorCount}" : "")
            + (NoPermissionCollectorCount > 0 ? $", Need setup: {NoPermissionCollectorCount}" : "");

    /// <summary>
    /// The stored collection_time is naive UTC and shows in the viewer machine's local time.
    ///
    /// <para>With no collection to show, "None retained" only for a server registered before the collection log's retention
    /// horizon (#3967, <see cref="HistoryAgedOut"/>), whose collections are gone. Every other such card reads "Never".</para>
    ///
    /// <para>#9094: the Last Collect line wraps, so the Server Time offset keeps "UTC" and its sign together
    /// (<see cref="ZoneLabelText.KeepWhole"/>) and moves to the next line whole. <see cref="LastCollectLabelled"/> stays plain.</para>
    /// </summary>
    public string LastCollectionDisplay => LastCollectionTime.HasValue
        ? ZoneLabelText.KeepWhole(LastCollectLabelled(LastCollectionTime.Value, ViewerTimeHelper.CurrentDisplayMode, Clock ?? ViewerTimeHelper.MachineClock(), WordingNowUtc))
        : HistoryAgedOut(RegisteredAt, WordingNowUtc) ? "None retained" : "Never";

    /* #8722, #8464: the instant this card's Last Collect wording reads. It is the clock ApplyFreshness banded the card on, so the band
       and the words cannot disagree about whether the server's history has aged out. The wall clock is only the fallback for a card
       nobody has banded yet. Before this, a caller that banded on its own clock (a test pinned in September) got "None retained"
       once the wall clock passed the 60-day horizon. */
    private DateTime? _freshnessNowUtc;
    private DateTime WordingNowUtc => _freshnessNowUtc ?? DateTime.UtcNow;

    /// <summary>
    /// The card's Last Collect text for <paramref name="mode"/> on <paramref name="clock"/>: the time
    /// <see cref="FormatLastCollect"/> words in that mode's zone, plus in Server Time the clock's offset, "09:56:40 (UTC-04:00)"
    /// (<see cref="ViewerTimeHelper.WithServerZoneLabel"/>).
    /// </summary>
    internal static string LastCollectLabelled(DateTime lastCollectionUtc, TimeDisplayMode mode, PerformanceMonitor.Analysis.Baselines.ServerClock clock, DateTime nowUtc) =>
        ViewerTimeHelper.WithServerZoneLabel(
            FormatLastCollect(lastCollectionUtc, ViewerTimeHelper.DisplayZoneFor(mode, clock), nowUtc), mode, clock, lastCollectionUtc);

    /// <summary>#3967, #8464: true when <paramref name="registeredAtUtc"/> precedes the collection log's retention horizon at
    /// <paramref name="nowUtc"/>, so a server with no retained collection collected before everything the store keeps. The
    /// Overview card and Manage Servers word their empty Last Collect from this alone; the band is a separate question.</summary>
    public static bool HistoryAgedOut(DateTime? registeredAtUtc, DateTime nowUtc) =>
        registeredAtUtc is { } registered && registered < DarlingRetentionHorizons.CollectionLogHorizon(nowUtc);

    /// <summary>
    /// The Last Collect time as the card words it (the twin of Lite's <c>FormatLastCollect</c>): <paramref name="lastCollectionUtc"/>
    /// (naive UTC) in <paramref name="zone"/>, as "HH:mm:ss" on today's date in that zone and "yyyy-MM-dd HH:mm:ss" otherwise.
    /// </summary>
    internal static string FormatLastCollect(DateTime lastCollectionUtc, TimeZoneInfo zone, DateTime nowUtc)
    {
        var isToday = DisplayZone.ToDisplay(lastCollectionUtc, zone).Date == DisplayZone.ToDisplay(nowUtc, zone).Date;
        return ViewerTimeHelper.FormatForDisplay(lastCollectionUtc, zone, isToday ? "HH:mm:ss" : "yyyy-MM-dd HH:mm:ss");
    }

    /* Collection status. The (IsOnline, CollectionStale, AwaitingFirstCollection) triple is resolved by
       ServerCollectionStatusRules.Classify and nowhere else in the viewer — the sidebar row's dot carried its
       own four-state copy until #2473, which is how a never-collected server got a grey "Unknown" dot beside
       this card's amber "Awaiting first collection". Everything downstream — the word, the colour, the
       ranking's reason, the tooltip, the sidebar dot — renders the resulting ServerCollectionStatus, so no
       two of them can land on different answers for the same server. See ServerCollectionStatus for the
       contradictions that motivated collapsing it.

       The null arm distinguishes "not reached yet" (bootstrap) from a legacy unknown. */
    public ServerCollectionStatus CardStatus =>
        ServerCollectionStatusRules.Classify(IsOnline, CollectionStale, AwaitingFirstCollection);

    public string StatusDisplay => CardStatus.Word();

    /// <summary>#11954: true on the card painted from the server list before this server's own summary read has returned. It names the
    /// server and reads Loading; the read's own card replaces it, and the metric rows stay hidden until then.</summary>
    public bool IsLoading { get; init; }

    /// <summary>The words the card's status line shows: "Loading…" on a card painted before its read returned (#11954), else <see cref="StatusDisplay"/>.</summary>
    public string StatusLine => IsLoading ? "Loading…" : StatusDisplay;

    /// <summary>The colour of the card's status dot and line: grey while the card is loading, else <see cref="StatusBrush"/>.</summary>
    public SolidColorBrush StatusLineBrush => IsLoading ? MakeBrush("#888888") : StatusBrush;

    /* The palette stays here rather than moving to the rules class: these are the viewer's dark-theme hexes,
       and the sidebar dot paints the same states from the THEME dictionaries instead (a DynamicResource, so
       it follows the light / cool-breeze themes the cards do not). The states agree; only the colour source
       differs, and ViewerSidebarDotRendersTheCardStatusTests pins that every state the card paints has a
       trigger on the dot. */
    public SolidColorBrush StatusBrush => MakeBrush(CardStatus switch
    {
        ServerCollectionStatus.Stale => "#FFD54F",  // amber — stale collection
        ServerCollectionStatus.Online => "#81C784",
        ServerCollectionStatus.Offline => "#E57373",
        ServerCollectionStatus.AwaitingFirstCollection => "#FFD54F",  // amber — queued, not dead
        _ => "#888888",
    });

    /// <summary>
    /// What the status word means on this card, for the status line's tooltip (#2422). <see cref="FleetRollup.BuildReason"/>
    /// builds the sentence from this card's own metric displays, delegated so two derivations of "why is this amber" cannot
    /// disagree.
    /// </summary>
    public string StatusTooltip => IsLoading ? "Reading this server's latest metrics." : FleetRollup.BuildStatusTooltip(this);

    public bool IsOffline => IsOnline == false;

    // ── Per-metric severity bands (delegated to the SHARED ServerHealthClassifier — one place for the
    //    thresholds; this card keeps only the brush mapping) ────────────────────────────────────────────

    /// <summary>CPU band: &gt;= 95% Critical, &gt;= 80% Warning — over total non-idle CPU where that is a
    /// fraction of fixed capacity, and over <see cref="AcuUtilizationPercent"/> where it is not (#3281).
    /// Through the SAME shared classifier the service's fleet card calls, so the two cannot disagree about
    /// which figure a server was banded on.</summary>
    public HealthSeverity CpuSeverity =>
        ServerHealthClassifier.CpuSeverity(
            CpuPercentForAlert, FleetCpuProvenance.CapacityInputPercent(AcuUtilizationPercent, CpuPercentForAlert, CpuSource, IsAurora || HasCapacityHistory), CpuSource);

    /// <summary>True when the resource semaphore shows grant waiters, timeouts, or forced grants. The raw
    /// reading, unqualified by whether there was anything to read — see
    /// <see cref="MemoryPressureForBand"/>.</summary>
    public bool HasMemoryPressure => MemoryWaiterCount > 0 || MemoryTimeoutCount > 0 || MemoryForcedCount > 0;

    /* The two DMV-sourced readings with "not measured" expressed as null (#3272), through the SAME shared
       decision the service's fleet card uses so the two cannot disagree about whether this server's zero
       means anything. The raw counts above and beside stay as they are: they are what the fleet total is
       summed from, and #3017's coverage block is what explains that total. Deadlocks left this pair in
       #3539 - see DeadlockCountForBand. */

    /// <summary>Resource-semaphore pressure as a BANDABLE reading — null when this target's engine has no
    /// semaphore to read (every PostgreSQL target).</summary>
    public bool? MemoryPressureForBand => ServerMetricSources.DmvSourced(HasMemoryPressure, IsPostgres);

    /// <summary>Blocking as a BANDABLE reading - null when this card reads no blocking source for this engine. It is
    /// the wait count the card shows (<see cref="BlockingCount"/>, #5644 W1 and #7028): the unit the blocking alerts
    /// count, so a tier set to the alert's number means the same thing on the card.</summary>
    public int? BlockingCountForBand => IsPostgres
        ? (PgBlockingMeasured ? (int)Math.Min(PgBlockingCapturesWithBlocking, int.MaxValue) : null)
        : BlockingCount;

    /// <summary>#7028: the blocking band's snapshot arm in milliseconds, the largest total blocked wait of one DMV
    /// snapshot in the window after the Blocking Wait Time alert's persistence gate. 0 when the window holds no
    /// snapshot wait; the arm is off unless a snapshot tier is above 0.</summary>
    public long PeakSnapshotWaitMs { get; set; }

    /// <summary>The snapshot arm as a BANDABLE reading in seconds - null on a card that reads no blocking source.</summary>
    public double? PeakSnapshotWaitSecondsForBand => BlockingCountForBand.HasValue ? PeakSnapshotWaitMs / 1000.0 : null;

    /// <summary>Deadlocks as a bandable reading (#3539). On a SQL Server card it is the count itself (a graph count is an
    /// observation even at zero, #3272). On a PostgreSQL card it is the <c>pg_stat_database</c> counter differenced over the
    /// window, a measurement only when at least one difference was taken (<see cref="PgDeadlockIntervals"/>). With fewer than
    /// two samples per series the zero is the arithmetic of an empty set and the band reads Unknown, which also keeps an online
    /// PostgreSQL target nothing has collected from measuring nothing (#3539 A6). The read sums both engines' arms and one is
    /// always a structural zero. <see cref="DeadlockSource"/> names the instrument and whether its collector ran (#3017).</summary>
    public int? DeadlockCountForBand => !IsPostgres || PgDeadlockIntervals > 0 ? DeadlockCount : null;

    /// <summary>Memory band — Critical on any resource-semaphore pressure, else Healthy; no source Unknown.</summary>
    public HealthSeverity MemorySeverity => ServerHealthClassifier.MemorySeverity(MemoryPressureForBand);

    /// <summary>
    /// The window <see cref="BlockingCount"/> covers (#3539 A3), the blocking rate's denominator, set by the read from the same
    /// bounds as <see cref="DeadlockWindow"/>. Never defaulted, so <see cref="TimeSpan.Zero"/> stays "no window was declared".
    /// </summary>
    public TimeSpan BlockingWindow { get; set; }

    /// <summary>Blocking events per HOUR over <see cref="BlockingWindow"/> — what the count arm of the band
    /// evaluates (#3539 A3), or null when the window is too short to normalise. BlockingCountForBand, not
    /// the raw count, for <see cref="DeadlockRatePerHour"/>'s reason: a PostgreSQL target's raw zero would
    /// render 0.0/hr on a card whose severity says Unknown.</summary>
    public double? BlockingRatePerHour =>
        IsPostgres
            ? ServerHealthClassifier.PostgresBlockingRatePerHour(BlockingCountForBand, PgBlockingCapturesTotal)
            : BlockingCountForBand.HasValue
            ? ServerHealthClassifier.BlockingRatePerHour(BlockingCountForBand.Value, BlockingWindow)
            : null;

    /// <summary>Blocking band (#3539 A3) — a 60 s block Critical whatever the rate; else blocking events per
    /// hour over the window against the store's tiers (#6927, 20/hr Critical, 5/hr Warning by default); a 10 s block
    /// Warning by default; no source Unknown.</summary>
    public HealthSeverity BlockingSeverity =>
        IsPostgres
            ? ServerHealthClassifier.PostgresBlockingSeverity(BlockingCountForBand, PgBlockingCapturesTotal, BlockingBandThresholds)
            : ServerHealthClassifier.BlockingSeverity(BlockingCountForBand, MaxBlockedSeconds, BlockingWindow, BlockingBandThresholds, PeakSnapshotWaitSecondsForBand);

    /// <summary>
    /// The window <see cref="DeadlockCount"/> and <see cref="BlockingCount"/> cover (#3368), the denominator of the deadlock
    /// rate this card bands on.
    ///
    /// <para>Set by the read, not defaulted to one hour, so <see cref="TimeSpan.Zero"/> stays "no window was declared". A
    /// default would let a card built by another path band a bare count as a per-hour rate (#3368).</para>
    /// </summary>
    public TimeSpan DeadlockWindow { get; set; }

    /// <summary>The store's deadlock-rate tiers (#3368), or null to band on the shipped pair — set by the
    /// read from <c>config_alert_settings</c>, so this card and the service's fleet card cannot disagree
    /// about which numbers are in force.</summary>
    public DeadlockRateThresholds? DeadlockRateThresholds { get; set; }

    /// <summary>The store's blocking-band tiers (#6927), or null to band on today's constants, set by the read from
    /// <c>config_alert_settings</c> so this card and the service's fleet card agree.</summary>
    public BlockingBandThresholds? BlockingBandThresholds { get; set; }

    /// <summary>Deadlocks per HOUR over <see cref="DeadlockWindow"/> — what the band evaluates (#3368), or
    /// null when the window is too short to normalise. Rendered beside the count so the dot's reason is
    /// legible.</summary>
    /* Through DeadlockCountForBand rather than the raw int so the rate and DeadlockSeverity below derive
       from ONE value - DeadlockDetail renders this on non-null alone, and a rate published for a count the
       band did not see is the #3017 confusion one field over. Null exactly when the PostgreSQL arm took
       no difference (#3539). */
    public double? DeadlockRatePerHour =>
        DeadlockCountForBand.HasValue
            ? ServerHealthClassifier.DeadlockRatePerHour(DeadlockCountForBand.Value, DeadlockWindow)
            : null;

    /// <summary>Deadlock band — deadlocks per hour over the window against the store's tiers (#3368); no
    /// source Unknown.</summary>
    public HealthSeverity DeadlockSeverity => ServerHealthClassifier.DeadlockSeverity(
        DeadlockCountForBand,
        DeadlockWindow,
        DeadlockRateThresholds ?? PerformanceMonitor.Common.DeadlockRateThresholds.Default);

    /// <summary>Threads band: a task waiting for a worker Critical; >= 20 runnable-waiting Warning; no snapshot Unknown.</summary>
    public HealthSeverity ThreadsSeverity =>
        ServerHealthClassifier.ThreadsSeverity(TotalThreads, ThreadsWaitingForCpu, RequestsWaitingForThreads);

    /// <summary>
    /// Collectors band: neutral Unknown when the server is offline (its collectors are unmeasured, #2784), else the shared
    /// graded band (#3539 A8d): Warning on any FAILING collector, Critical when the FAILING share of
    /// <see cref="CollectorCount"/> passes the classifier's 20% bar, and Unknown when <see cref="CollectorCount"/> is zero with
    /// nothing failing (#3539 A6). Offline is already painted by the card border and status word, so this governs only the
    /// per-metric dot, which must not show green on a dark server. The overall band reads the counts from ToHealthMetrics(),
    /// so the neutral offline reading never leaks into the worst-band or fleet score.
    /// </summary>
    public HealthSeverity CollectorSeverity =>
        IsOffline ? HealthSeverity.Unknown : ServerHealthClassifier.CollectorSeverity(FailedCollectorCount, CollectorCount);

    /// <summary>The card's worst metric band (offline handled separately by the border and status word).</summary>
    public HealthSeverity OverallMetricSeverity => ServerHealthClassifier.OverallMetricSeverity(ToHealthMetrics());

    /// <summary>
    /// How many of the card's per-metric severities carried a real reading when it banded (#3528), through the shared fold the
    /// service's fleet card publishes as <c>measured_metric_count</c>. The fold behind <see cref="OverallMetricSeverity"/>
    /// skips Unknown, so a card can read Healthy off one measured metric of six, and this count lets the label say so
    /// ("Healthy, 1 of 6 measured"). Descriptive only: it feeds neither the band nor the worst-first score.
    /// </summary>
    public int MeasuredMetricCount => ServerHealthClassifier.MeasuredMetricCounts(ToHealthMetrics()).Measured;

    /// <summary>The denominator for <see cref="MeasuredMetricCount"/> — from the shared classifier rather
    /// than a hardcoded six, so a new metric row moves both counts at once (the service's
    /// <c>metric_count</c>).</summary>
    public int MetricCount => ServerHealthClassifier.MeasuredMetricCounts(ToHealthMetrics()).Total;

    /// <summary>The card's raw per-metric inputs, for the shared classifier (banding + fleet score).</summary>
    public ServerHealthMetrics ToHealthMetrics() => new()
    {
        CpuPercentForAlert = CpuPercentForAlert,
        /* #3281: the three travel together. Without them <see cref="OverallMetricSeverity"/> and the
           worst-first score fall back to percent-of-allocated while <see cref="CpuSeverity"/> bands the
           ceiling, so the CPU dot goes green and this card's own border still turns red. */
        CapacityUtilizationPercent = FleetCpuProvenance.CapacityInputPercent(AcuUtilizationPercent, CpuPercentForAlert, CpuSource, IsAurora || HasCapacityHistory),
        CpuSource = CpuSource,
        HasMemoryPressure = MemoryPressureForBand,
        BlockingCount = BlockingCountForBand,
        BlockingCapturesTaken = IsPostgres ? PgBlockingCapturesTotal : null,
        MaxBlockedSeconds = MaxBlockedSeconds,
        /* #3539 A3: the count's denominator, for the reason the deadlock trio below travels together. */
        BlockingWindow = BlockingWindow,
        PeakSnapshotWaitSeconds = PeakSnapshotWaitSecondsForBand,
        DeadlockCount = DeadlockCountForBand,
        /* #3368: the three travel together. Without them the card's overall band and its border would
           re-band the same count against no window while the deadlock dot banded a rate — a card
           contradicting itself, which is the shape #3281 fixed on the CPU arm. */
        DeadlockWindow = DeadlockWindow,
        DeadlockRateThresholds = DeadlockRateThresholds,
        BlockingBandThresholds = BlockingBandThresholds,
        TotalThreads = TotalThreads,
        AvailableThreads = AvailableThreads,
        ThreadsWaitingForCpu = ThreadsWaitingForCpu,
        RequestsWaitingForThreads = RequestsWaitingForThreads,
        FailedCollectorCount = FailedCollectorCount,
        /* #3539 A8d: the share's denominator, or the overall band would grade presence-flat again. */
        CollectorCount = CollectorCount,
        /* #7561: a column at its critical bar is a failing insert, so the card bands Critical, as the service's fleet card does. */
        IdentityCapacityCritical = IdentityCapacity is { ColumnsAtBar: > 0 } && IdentityCapacity.WorstBand == IdentityCapacityMath.BandCritical,
        /* #7647: a database in a state the alert grades Critical bands the card, as the service's fleet card does. Not collected leaves it false. */
        DatabaseStateCritical = DatabaseStateCriticalCount > 0,
        /* #10161: an unhealthy replica under this primary bands the card at least Warning, as the service's fleet card does. */
        AgReplicaUnhealthy = AgReplicaProblems is { Count: > 0 },
    };

    // ── Per-metric dot / value brushes ───────────────────────────────────────────────────────────────

    public SolidColorBrush CpuSeverityBrush => IsOffline ? s_unknownBrush : SeverityBrush(CpuSeverity);
    public SolidColorBrush MemorySeverityBrush => IsOffline ? s_unknownBrush : SeverityBrush(MemorySeverity);
    public SolidColorBrush BlockingSeverityBrush => IsOffline ? s_unknownBrush : SeverityBrush(BlockingSeverity);
    public SolidColorBrush DeadlockSeverityBrush => IsOffline ? s_unknownBrush : SeverityBrush(DeadlockSeverity);
    public SolidColorBrush ThreadsSeverityBrush => IsOffline ? s_unknownBrush : SeverityBrush(ThreadsSeverity);
    public SolidColorBrush CollectorSeverityBrush => SeverityBrush(CollectorSeverity);

    /// <summary>Whether the card has a current blocking or deadlock count to flag. An Offline card has no current data
    /// (its values read "--"), so the counts of the last collection are not an alert (round-1 L7).</summary>
    public bool HasAlerts => !IsOffline && (BlockingCount > 0 || DeadlockCount > 0);

    /// <summary>
    /// The card border reflects the worst signal: offline (red), a Critical metric (red), a Warning metric (amber-orange), a
    /// stale collection, a never-collected server or a card with nothing measured (amber), else calm (the theme's neutral
    /// border). Uses <see cref="OverallMetricSeverity"/> for the Threads, Memory and Collectors bands beyond Lite's.
    ///
    /// <para>The nothing-measured arm (#3539 A6) paints the Warning brush: <see cref="OverallMetricSeverity"/> folds an
    /// all-Unknown card to Unknown and <see cref="FleetRollup.ClassifyBand"/> bands that Warning like a server awaiting its
    /// first collection, and both amber arms are the same hex (<c>#FFD54F</c>). Each read builds a fresh frozen brush (#8221:
    /// the band takes the current theme's color, so nothing is cached across a theme change), and the Overview rebinds its
    /// cards on a theme change.</para>
    /// </summary>
    public SolidColorBrush CardBorderBrush
    {
        get
        {
            if (IsOnline == false) return s_criticalBrush;
            return OverallMetricSeverity switch
            {
                HealthSeverity.Critical => s_criticalBrush,
                HealthSeverity.Warning => s_warningBrush,
                HealthSeverity.Unknown => s_warningBrush,
                _ => CollectionStale || AwaitingFirstCollection ? MakeBrush("#FFD54F") : ThemeNeutralBorderBrush(),
            };
        }
    }

    /// <summary>#8221: the current theme's card border (the <c>CardBorderBrush</c> resource), as a frozen copy, for a calm card. The old
    /// fixed <c>#2a2d35</c> was a Dark hex shown in every theme: near-black on Light and Cool Breeze. The Dark value when there is no
    /// running application to ask, as in a unit test. The Overview binds its cards again on a theme change.</summary>
    private static SolidColorBrush ThemeNeutralBorderBrush()
    {
        if (System.Windows.Application.Current?.TryFindResource("CardBorderBrush") is SolidColorBrush themed)
        {
            var copy = new SolidColorBrush(themed.Color);
            copy.Freeze();
            return copy;
        }

        return MakeBrush("#3A3D45");
    }

    /// <summary>
    /// The viewer's status derivation (#1262): classify how fresh the newest collection is. Pure over (last-collection, now).
    /// Both instants are UTC (the store is naive UTC), so the subtraction is true elapsed time regardless of Kind.
    /// </summary>
    public static ServerFreshness ClassifyFreshness(DateTime? lastCollectionUtc, DateTime nowUtc) =>
        ServerHealthClassifier.ClassifyFreshness(lastCollectionUtc, nowUtc);

    /// <summary>
    /// The same derivation with the registration rule (#3967), and the one the sidebar dot and the Overview
    /// card both call. Their newest-collection reads have no window, but the collection log's retention bounds
    /// what they can see (<see cref="DarlingRetentionHorizons.CollectionLogHorizon"/>), so a server whose whole
    /// history retention has dropped comes back null. Registered before that horizon, it reads Offline;
    /// registered after it, or with no registration, it keeps the ladder's never-collected reading. One
    /// horizon for both surfaces, so the dot and the card cannot disagree about the same server.
    /// </summary>
    public static ServerFreshness ClassifyFreshness(DateTime? lastCollectionUtc, DateTime? registeredAtUtc, DateTime nowUtc) =>
        ServerHealthClassifier.ClassifyFreshness(
            lastCollectionUtc, registeredAtUtc, DarlingRetentionHorizons.CollectionLogHorizon(nowUtc), nowUtc);

    /// <summary>The registration rule with the service's own connection answer folded in (#7590): a failed connect is Offline at once.
    /// One rule for every surface, <see cref="ServerHealthClassifier.ClassifyFreshness(DateTime?, DateTime?, DateTime, DateTime, DateTime?)"/>.</summary>
    public static ServerFreshness ClassifyFreshness(DateTime? lastCollectionUtc, DateTime? registeredAtUtc, DateTime nowUtc, DateTime? connectDownSinceUtc) =>
        ServerHealthClassifier.ClassifyFreshness(
            lastCollectionUtc, registeredAtUtc, DarlingRetentionHorizons.CollectionLogHorizon(nowUtc), nowUtc, connectDownSinceUtc);

    /// <summary>The rule above with the log's failed rows folded in (#8464): a server any collector has run against and none has
    /// collected from is Offline, not awaiting its first collection. The card, the sidebar dot and the server tab's header call this one.</summary>
    public static ServerFreshness ClassifyFreshness(
        DateTime? lastCollectionUtc, DateTime? registeredAtUtc, DateTime nowUtc, DateTime? connectDownSinceUtc, bool attempted) =>
        ServerHealthClassifier.ClassifyFreshness(
            lastCollectionUtc, registeredAtUtc, DarlingRetentionHorizons.CollectionLogHorizon(nowUtc), nowUtc, connectDownSinceUtc, attempted);

    /// <summary>
    /// Maps the freshness band onto the card's three status flags, taking the live-ping's place: Fresh →
    /// Online, Stale → the amber Warning state, Offline → the red Offline status, NeverCollected → the amber
    /// "Awaiting first collection" state (IsOnline stays null: the truth is "unknown, not reached yet", not
    /// "was up and died").
    ///
    /// <para>The mapping itself is <see cref="ServerCollectionStatusRules.FlagsFor"/>, shared with the sidebar
    /// row and the service's fleet reader. It was written out here in longhand, and the sidebar's longhand
    /// copy set two of the three flags and dropped <c>AwaitingFirstCollection</c> — an omission that is
    /// invisible in a block of assignments and impossible when the three arrive together (#2473).</para>
    /// </summary>
    public void ApplyFreshness(DateTime nowUtc)
    {
        _freshnessNowUtc = nowUtc;
        /* #7590: as on the sidebar row, a collection newer than the first failed connect makes the stored flag stale. */
        ConnectDownSince = ServerHealthClassifier.EffectiveConnectDownSince(LastCollectionTime, ConnectDownSince);
        var flags = ServerCollectionStatusRules.FlagsFor(ClassifyFreshness(LastCollectionTime, RegisteredAt, nowUtc, ConnectDownSince, Attempted));
        IsOnline = flags.IsOnline;
        CollectionStale = flags.CollectionStale;
        AwaitingFirstCollection = flags.AwaitingFirstCollection;
    }

    private static SolidColorBrush SeverityBrush(HealthSeverity severity) => severity switch
    {
        HealthSeverity.Critical => s_criticalBrush,
        HealthSeverity.Warning => s_warningBrush,
        HealthSeverity.Healthy => s_healthyBrush,
        _ => s_unknownBrush,
    };

    /// <summary>Human "N ago" rendering of an elapsed minutes count: <see cref="MinutesAgoText"/>, the wording Lite's card
    /// shares (#8465).</summary>
    private static string FormatMinutesAgo(int minutes) => MinutesAgoText.Format(minutes);

    private static SolidColorBrush MakeBrush(string hex)
    {
        /* #8221: on Light and Cool Breeze a band takes the theme's status brush (the Dark pale tones are 1.4:1 to 2.5:1 as card text). */
        if (ThemedBandBrush.ForLightTheme(hex) is { } themedBrush)
        {
            return themedBrush;
        }

        var color = (Color)ColorConverter.ConvertFromString(hex);
        var brush = new SolidColorBrush(color);
        brush.Freeze();
        return brush;
    }
}

/// <summary>One tag pill on an Overview card (#2008 stage 2a): the tag name plus the brushes to render it,
/// resolved once from the stored colour via <see cref="TagColorBrushes"/> (neutral when the tag has no
/// colour). The label brush is a constant readable light, so a pill looks the same in either theme.</summary>
public sealed class ServerTagPill
{
    public ServerTagPill(string name, string? colour, System.Collections.Generic.IReadOnlyList<string>? ancestorNames = null)
    {
        Name = name;
        Fill = TagColorBrushes.Fill(colour);
        AncestorNames = ancestorNames ?? System.Array.Empty<string>();
    }

    public string Name { get; }

    /// <summary>The names of the tags above this one, nearest first (#7984). The Overview search matches them, so a
    /// server tagged HOSTS under PROD &gt; BULK is found by "BULK"; the pill itself shows only <see cref="Name"/>.</summary>
    public System.Collections.Generic.IReadOnlyList<string> AncestorNames { get; }

    public System.Windows.Media.Brush Fill { get; }

    public System.Windows.Media.Brush TextBrush => TagColorBrushes.PillText;
}

/// <summary>The identity columns at a bar on one server, as the Overview card carries them (#6875): the worst band and how many columns are at warning or critical.</summary>
public sealed record IdentityCapacityCard(string WorstBand, int ColumnsAtBar, int CriticalColumns, int ExhaustedColumns, IdentityColumnFact? Worst = null)
{
    /// <summary>The tile's second line (#7416): the fullest column and its figures, as the web tile says them, and where the rest are listed. The generic
    /// sentence when no column is known.</summary>
    public string Detail
    {
        get
        {
            if (Worst is null)
                return $"At or past 70% used, or under 30 days left (the shipped bars, the alert's own percent bars may differ). The worst is {WorstBand}.";
            var name = string.Join(".", new[] { Worst.DatabaseName, Worst.SchemaName, Worst.TableName, Worst.ColumnName }.Where(p => !string.IsNullOrEmpty(p)));
            var percent = Worst.PercentUsed is { } p
                ? string.Create(CultureInfo.InvariantCulture, $": {(p >= 99.95 || p == 0 ? p.ToString("0", CultureInfo.InvariantCulture) : p.ToString("0.0", CultureInfo.InvariantCulture))}% used")
                : "";
            var left = Worst.ValuesRemaining is { } r ? ", " + r.ToString("N0", CultureInfo.InvariantCulture) + " left" : "";
            /* #8818: a column banded on its days left says so, so a column at 67% used reads as intended. */
            var days = Worst.BandReason == IdentityCapacityMath.ReasonDays && Worst.Exhaustion is { } e
                ? string.Create(CultureInfo.InvariantCulture, $", about {(e.DaysLeft >= 10 ? e.DaysLeft.ToString("0", CultureInfo.InvariantCulture) : e.DaysLeft.ToString("0.0", CultureInfo.InvariantCulture))} days to exhaustion at the current rate")
                : "";
            return name + percent + left + days + (ColumnsAtBar > 1
                ? string.Create(CultureInfo.InvariantCulture, $". The worst of {ColumnsAtBar} columns at 70% or more used, or under 30 days left. The Identity Capacity tab lists them.")
                : ". The Identity Capacity tab lists it.");
        }
    }
}
