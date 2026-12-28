/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #11968: the fleet Overview's cards from one set-based pass over every enabled server. Each statement is the per-server
/// one of <c>ViewerDataService.Overview.cs</c> probed per id, so a card equals <see cref="GetServerSummaryAsync"/> for
/// the same window, including offline, never-collected and NULL-metric servers.
/// <para>Not read here: the identity-capacity, database-state, agent-alert and database-protection facts
/// (<c>Read...ExtraAsync</c> reads them), and blocking and deadlock counts of an Azure SQL Database master with
/// separately monitored databases, which <see cref="GetServerSummaryAsync"/> reads whole.</para>
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>A test seam (#11968): called once per <see cref="GetServerSummaryAsync"/> with the server id, so a test counts the per-server reads a load makes.</summary>
    internal Action<int>? SummaryReadHookForTests { get; set; }

    /// <summary>What <see cref="GetServerSummariesAsync"/> read: a card per server id, and the ids whose card is already whole.</summary>
    public sealed record FleetSummaryRead(IReadOnlyDictionary<int, ServerSummaryItem> Cards, IReadOnlySet<int> Whole);

    /* $1 server ids, $2 now (naive UTC), $3 the freshness floor in minutes. */
    private static readonly string FleetSummaryCpuSql = $@"
SELECT s.server_id, latest.sqlserver_cpu_utilization, latest.other_process_cpu_utilization
FROM unnest($1::int[]) AS s(server_id)
CROSS JOIN LATERAL
(
    SELECT sqlserver_cpu_utilization, other_process_cpu_utilization
    FROM v_cpu_utilization_stats
    WHERE server_id = s.server_id
    AND   collection_time >= {CpuReadingFreshnessSql.Cutoff("s.server_id", "$2", "$3")}
    ORDER BY collection_time DESC, sample_time DESC
    LIMIT 1
) AS latest";

    /* $1 server ids, $2 the freshness cutoff. */
    private const string FleetSummaryPgCpuSql = @"
SELECT DISTINCT ON (server_id) server_id, cpu_percent, acu_utilization_percent, max_configured_acu,
       " + DarlingPgCpuUtilizationReader.CapacityHistoryColumns + @"
FROM pg_cpu_utilization c
WHERE server_id = ANY($1)
AND   collection_time >= $2
AND   sample_time >= $2
AND   cpu_percent IS NOT NULL
ORDER BY server_id, collection_time DESC, sample_time DESC";

    private const string FleetSummaryMemorySql = @"
SELECT s.server_id, latest.total_server_memory_mb, latest.buffer_pool_mb
FROM unnest($1::int[]) AS s(server_id)
CROSS JOIN LATERAL
(
    SELECT CAST(total_server_memory_mb AS double precision) AS total_server_memory_mb,
           CAST(buffer_pool_mb AS double precision) AS buffer_pool_mb
    FROM v_memory_stats
    WHERE server_id = s.server_id
    ORDER BY collection_time DESC
    LIMIT 1
) AS latest";

    /* A server with no grant snapshot has no row here. The per-server read answers it with zeros (an aggregate over no rows), which the caller reproduces. */
    private const string FleetSummaryMemoryPressureSql = @"
SELECT s.server_id, pressure.waiter_count, pressure.timeout_error_count, pressure.forced_grant_count, pressure.granted_memory_mb, pressure.read_at
FROM unnest($1::int[]) AS s(server_id)
CROSS JOIN LATERAL
(
    SELECT collection_time
    FROM v_memory_grant_stats
    WHERE server_id = s.server_id
    ORDER BY collection_time DESC
    LIMIT 1
) AS latest
CROSS JOIN LATERAL
(
    SELECT
        CAST(COALESCE(SUM(m.waiter_count), 0) AS bigint) AS waiter_count,
        CAST(COALESCE(SUM(m.timeout_error_count_delta), 0) AS bigint) AS timeout_error_count,
        CAST(COALESCE(SUM(m.forced_grant_count_delta), 0) AS bigint) AS forced_grant_count,
        CAST(COALESCE(SUM(m.granted_memory_mb), 0) AS double precision) AS granted_memory_mb,
        MAX(m.collection_time) AS read_at
    FROM v_memory_grant_stats AS m
    WHERE m.server_id = s.server_id
    AND   m.collection_time = latest.collection_time
    AND   COALESCE(m.resource_semaphore_id, 0) = 0
) AS pressure";

    private static readonly string FleetSummaryThreadsSql = $@"
SELECT s.server_id, latest.max_workers_count, latest.total_current_workers_count, latest.total_runnable_tasks_count, latest.total_work_queue_count
FROM unnest($1::int[]) AS s(server_id)
CROSS JOIN LATERAL
(
    SELECT max_workers_count, total_current_workers_count, total_runnable_tasks_count, total_work_queue_count
    FROM
    (
        {CpuSchedulerCollectionSql.PerCollection("v_cpu_scheduler_stats", "server_id = s.server_id", newestOnly: true)}
    ) AS combined
    LIMIT 1
) AS latest";

    /* $1 server ids, $2 window start, $3 its EventWindowFloor. The per-server statement's reports, snapshots, waits and gate, over every id at once. */
    private static readonly string FleetSummaryBlockingSql = @"
WITH dmv_src AS (
    SELECT server_id, blocked_spid, blocking_spid, event_time, collection_time, wait_time_ms, " + SnapshotSessionScope.OfRow("") + @" AS session_scope FROM v_dmv_blocking_snapshots
    WHERE server_id = ANY($1) AND collection_time >= $3
),"
        + BlockingWaits.WaitsCteSql(
            BlockingWaits.SqlDialect.Postgres, "xe_waits",
            @"SELECT server_id, blocked_spid, blocking_spid, event_time, wait_time_ms, " + SnapshotSessionScope.OfRow("") + @" AS session_scope FROM v_blocked_process_reports
    WHERE server_id = ANY($1) AND event_time >= $2 AND collection_time >= $3", new[] { "server_id", "session_scope" }) + "," + BlockingWaits.WaitsCteSql(
            BlockingWaits.SqlDialect.Postgres, "dmv_waits",
            @"SELECT server_id, blocked_spid, blocking_spid, event_time, collection_time, wait_time_ms, session_scope FROM dmv_src
    WHERE event_time >= $2", new[] { "server_id", "session_scope" }) + ","
        + DailySummarySql.BlockingSnapshotGateSql("dmv_gated", "$2", null, false, null, "$3", "dmv_src") + @",
xe AS (SELECT server_id, COUNT(*) AS c, MAX(wait_time_ms) AS m FROM xe_waits GROUP BY server_id),
dmv AS (SELECT server_id, COUNT(*) AS c, MAX(wait_time_ms) AS m FROM " + BlockingWaits.DmvWaitsWithoutXeSql("xe_waits", "dmv_waits", new[] { "server_id", "session_scope" }) + @" AS u GROUP BY server_id),
peak AS (SELECT server_id, CAST(ROUND(MAX(peak_snapshot_wait_ms)) AS bigint) AS p FROM dmv_gated GROUP BY server_id)
SELECT
    s.server_id,
    xe.c,
    xe.m,
    dmv.c,
    dmv.m,
    (SELECT MAX(event_time) FROM v_blocked_process_reports WHERE server_id = s.server_id),
    (SELECT MAX(event_time) FROM v_dmv_blocking_snapshots   WHERE server_id = s.server_id),
    peak.p
FROM unnest($1::int[]) AS s(server_id)
LEFT JOIN xe   ON xe.server_id   = s.server_id
LEFT JOIN dmv  ON dmv.server_id  = s.server_id
LEFT JOIN peak ON peak.server_id = s.server_id";

    private const string FleetSummaryDeadlockSql = @"
SELECT
    s.server_id,
    (SELECT COUNT(*)           FROM v_deadlocks WHERE server_id = s.server_id AND deadlock_time >= $2 AND collection_time >= $3),
    (SELECT MAX(deadlock_time) FROM v_deadlocks WHERE server_id = s.server_id)
FROM unnest($1::int[]) AS s(server_id)";

    internal const string FleetSummaryPgDeadlockSql = @"
SELECT s.server_id, d.cnt, d.last_seen, d.intervals
FROM unnest($1::int[]) AS s(server_id)
CROSS JOIN LATERAL
(
    SELECT
        CAST(COALESCE(SUM(GREATEST(sampled.raw_delta, 0)), 0) AS bigint) AS cnt,
        MAX(sampled.collection_time) FILTER (WHERE sampled.raw_delta > 0) AS last_seen,
        CAST(count(sampled.raw_delta) AS bigint) AS intervals
    FROM
    (
        SELECT
            collection_time,
            CASE WHEN NOT " + PostmasterRestart.OtherNodeByStatsResetSql + @" THEN deadlocks - LAG(deadlocks) OVER series END AS raw_delta
        FROM pg_database_stats
        WHERE server_id = s.server_id
        AND   collection_time >= $2
        WINDOW series AS (PARTITION BY database_name ORDER BY collection_time)
    ) AS sampled
) AS d";

    private static readonly string FleetSummaryLastCollectionSql = $@"
SELECT s.server_id, latest.collection_time
FROM unnest($1::int[]) AS s(server_id)
CROSS JOIN LATERAL
(
    SELECT collection_time
    FROM v_collection_log
    WHERE server_id = s.server_id
    AND   {CollectionRunSql.SuccessfulCollectorRun}
    ORDER BY collection_time DESC
    LIMIT 1
) AS latest";

    private sealed record CpuRow(double? Sql, double? Other);

    private sealed record PgCpuRow(double? Cpu, double? Acu, double? MaxAcu, bool HasCapacityHistory, bool HasHourOfHistory);

    private sealed record MemoryRow(double? TotalMb, double? BufferPoolMb);

    private sealed record PressureRow(long Waiters, long Timeouts, long Forced, double? GrantedMb, DateTime? ReadAt);

    private sealed record ThreadsRow(int? Total, int? Current, int Runnable, long Queue);

    private sealed record BlockingRow(int XeCount, long XeMax, int DmvCount, long DmvMax, DateTime? XeLast, DateTime? DmvLast, long Peak);

    private sealed record DeadlockRow(int Count, DateTime? Last);

    private sealed record PgDeadlockRow(long Count, DateTime? Last, long Intervals);

    /// <summary>One statement of the fleet read, booked on <paramref name="timer"/> as <paramref name="part"/> with its wait for a connection (#13938).</summary>
    private async Task<Dictionary<int, T>> ReadFleetRowsAsync<T>(
        ViewerLoadTimer? timer, string part, string sql, int[] ids, Action<NpgsqlCommand> bind, Func<NpgsqlDataReader, T> read, CancellationToken cancellationToken)
    {
        var rows = new Dictionary<int, T>();
        var started = timer?.ElapsedMs ?? 0;
        long? connected = null;
        try
        {
            /* ConfigureAwait(false) down to the last row: the UI thread is laying out cards meanwhile, and would hold each step back. */
            var connection = await _dataSource.OpenConnectionAsync(ViewerReadScope.Effective(cancellationToken)).ConfigureAwait(false);
            await using var connectionScope = connection.ConfigureAwait(false);
            connected = timer?.ElapsedMs;
            var command = new NpgsqlCommand(sql, connection) { CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds };
            await using var commandScope = command.ConfigureAwait(false);
            command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = ids });
            bind(command);
            var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken)).ConfigureAwait(false);
            await using var readerScope = reader.ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                rows[reader.GetInt32(0)] = read(reader);
            }

            return rows;
        }
        finally
        {
            timer?.BookPart(new ViewerLoadTimer.LoadPart(FleetOverviewLoad.FleetPhase, part, started, timer.ElapsedMs, (connected ?? timer.ElapsedMs) - started));
        }
    }

    /// <summary>Books <paramref name="read"/>, already started, as a part of the fleet read. Its wait for a connection is inside its time.</summary>
    internal static async Task<T> BookFleetPartAsync<T>(ViewerLoadTimer? timer, string part, Task<T> read, Func<string>? note = null, Func<string?>? steps = null)
    {
        var started = timer?.ElapsedMs ?? 0;
        try
        {
            return await read.ConfigureAwait(false);
        }
        finally
        {
            timer?.BookPart(new ViewerLoadTimer.LoadPart(FleetOverviewLoad.FleetPhase, part, started, timer.ElapsedMs, null, note?.Invoke(), steps?.Invoke()));
        }
    }

    private static double? Dbl(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : Convert.ToDouble(reader.GetValue(ordinal));

    private static void AddTimestamp(NpgsqlCommand command, DateTime value) =>
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(value, DateTimeKind.Unspecified) });

    /// <summary>Test seam (#12862): the collector health read the fleet summaries start with their statements.</summary>
    internal Func<CancellationToken, Task<Dictionary<int, List<CollectorHealthRow>>>>? FleetHealthReadOverride { get; set; }

    /// <summary>
    /// The Overview cards of <paramref name="servers"/> in one set-based pass (#11968), without the facts the <c>Read...ExtraAsync</c>
    /// methods read. The caller stamps the registry facts and applies freshness. A failed statement throws and the caller falls back to
    /// the per-server reads.
    /// </summary>
    public Task<FleetSummaryRead> GetServerSummariesAsync(
        IReadOnlyList<DarlingServer> servers,
        DateTime nowUtc,
        DeadlockRateThresholds? deadlockTiers,
        CancellationToken cancellationToken = default) =>
        GetServerSummariesAsync(servers, nowUtc, deadlockTiers, null, cancellationToken);

    /// <summary>The same read, with each of its reads booked on <paramref name="timer"/>. With <paramref name="deadlockTiers"/> null the caller
    /// stamps the tiers before it shows a card (#13938).</summary>
    internal async Task<FleetSummaryRead> GetServerSummariesAsync(
        IReadOnlyList<DarlingServer> servers,
        DateTime nowUtc,
        DeadlockRateThresholds? deadlockTiers,
        ViewerLoadTimer? timer,
        CancellationToken cancellationToken)
    {
        var cards = new Dictionary<int, ServerSummaryItem>(servers.Count);
        var whole = new HashSet<int>();
        if (servers.Count == 0)
        {
            return new FleetSummaryRead(cards, whole);
        }

        var ids = servers.Select(s => s.ServerId).ToArray();

        /* An Azure master with separately monitored databases scopes its blocking and deadlock counts with reads of its own: read whole, per server. A
           failed lookup is the unscoped reading, as GetSeparatelyMonitoredAsync gives it. #13938: it runs beside the statements below, which
           read every id, and a whole card's rows from them are not used. */
        async Task ReadWholeCardsAsync()
        {
            var scopedMasters = await BookFleetPartAsync(timer, "scoped masters", ReadScopedMasterIdsAsync(ids, cancellationToken));
            foreach (var server in servers.Where(s => scopedMasters.Contains(s.ServerId)))
            {
                cards[server.ServerId] = await BookFleetPartAsync(
                    timer, $"scoped master {server.DisplayName}", GetServerSummaryAsync(server.ServerId, server.DisplayName, deadlockTiers, cancellationToken));
                whole.Add(server.ServerId);
            }
        }

        var wholeTask = ReadWholeCardsAsync();

        var window = ServerHealthThresholds.DeadlockRateMinimumWindow;
        var windowStart = DateTime.SpecifyKind(nowUtc - window, DateTimeKind.Unspecified);
        var collectionFloor = EventWindowFloor.For(windowStart);
        var scopeEnd = nowUtc.AddDays(1);
        var pgCpuCutoff = nowUtc - DarlingPgCpuUtilizationReader.Freshness;

        var cpuTask = ReadFleetRowsAsync(timer, "cpu", FleetSummaryCpuSql, ids,
            c =>
            {
                AddTimestamp(c, nowUtc);
                c.Parameters.Add(new NpgsqlParameter<int> { TypedValue = CpuReadingFreshnessSql.FloorMinutes });
            },
            r => new CpuRow(Dbl(r, 1), Dbl(r, 2)), cancellationToken);
        var pgCpuTask = ReadFleetRowsAsync(timer, "pg cpu", FleetSummaryPgCpuSql, ids, c => AddTimestamp(c, pgCpuCutoff),
            r => new PgCpuRow(Dbl(r, 1), Dbl(r, 2), Dbl(r, 3), r.GetBoolean(4), r.GetBoolean(5)), cancellationToken);
        var memoryTask = ReadFleetRowsAsync(timer, "memory", FleetSummaryMemorySql, ids, _ => { },
            r => new MemoryRow(Dbl(r, 1), Dbl(r, 2)), cancellationToken);
        var pressureTask = ReadFleetRowsAsync(timer, "memory grants", FleetSummaryMemoryPressureSql, ids, _ => { },
            r => new PressureRow(
                r.IsDBNull(1) ? 0 : Convert.ToInt64(r.GetValue(1)), r.IsDBNull(2) ? 0 : Convert.ToInt64(r.GetValue(2)),
                r.IsDBNull(3) ? 0 : Convert.ToInt64(r.GetValue(3)), Dbl(r, 4), r.IsDBNull(5) ? null : r.GetDateTime(5)), cancellationToken);
        var threadsTask = ReadFleetRowsAsync(timer, "threads", FleetSummaryThreadsSql, ids, _ => { },
            r => new ThreadsRow(
                r.IsDBNull(1) ? null : Convert.ToInt32(r.GetValue(1)), r.IsDBNull(2) ? null : Convert.ToInt32(r.GetValue(2)),
                r.IsDBNull(3) ? 0 : Convert.ToInt32(r.GetValue(3)), r.IsDBNull(4) ? 0L : Convert.ToInt64(r.GetValue(4))), cancellationToken);
        var blockingTask = ReadFleetRowsAsync(timer, "blocking", FleetSummaryBlockingSql, ids,
            c =>
            {
                AddTimestamp(c, windowStart);
                AddTimestamp(c, collectionFloor);
            },
            r => new BlockingRow(
                r.IsDBNull(1) ? 0 : Convert.ToInt32(r.GetValue(1)), r.IsDBNull(2) ? 0L : Convert.ToInt64(r.GetValue(2)),
                r.IsDBNull(3) ? 0 : Convert.ToInt32(r.GetValue(3)), r.IsDBNull(4) ? 0L : Convert.ToInt64(r.GetValue(4)),
                r.IsDBNull(5) ? null : r.GetDateTime(5), r.IsDBNull(6) ? null : r.GetDateTime(6),
                r.IsDBNull(7) ? 0L : Convert.ToInt64(r.GetValue(7))), cancellationToken);
        var deadlockTask = ReadFleetRowsAsync(timer, "deadlocks", FleetSummaryDeadlockSql, ids,
            c =>
            {
                AddTimestamp(c, windowStart);
                AddTimestamp(c, collectionFloor);
            },
            r => new DeadlockRow(r.IsDBNull(1) ? 0 : Convert.ToInt32(r.GetValue(1)), r.IsDBNull(2) ? null : r.GetDateTime(2)), cancellationToken);
        var pgDeadlockTask = ReadFleetRowsAsync(timer, "pg deadlocks", FleetSummaryPgDeadlockSql, ids, c => AddTimestamp(c, windowStart),
            r => new PgDeadlockRow(
                r.IsDBNull(1) ? 0L : Convert.ToInt64(r.GetValue(1)), r.IsDBNull(2) ? null : r.GetDateTime(2),
                r.IsDBNull(3) ? 0L : Convert.ToInt64(r.GetValue(3))), cancellationToken);
        var lastCollectionTask = ReadFleetRowsAsync(timer, "last collection", FleetSummaryLastCollectionSql, ids, _ => { },
            r => r.GetDateTime(1), cancellationToken);
        var pgBlockingTask = BookFleetPartAsync(timer, "pg blocking",
            DarlingPgBlockingReader.GetPgBlockingCaptureCountsByServerAsync(_dataSource, ids, windowStart, scopeEnd, cancellationToken));
        var agTask = BookFleetPartAsync(timer, "availability groups",
            DarlingAgReplicaBands.ReadAsync(_dataSource, null, nowUtc, ViewerReadScope.Effective(cancellationToken)));
        var clocksTask = BookFleetPartAsync(timer, "server clocks", _alertClocks.GetAsync(cancellationToken));
        /* #12862: the collector health read needs none of the twelve's answers, so it starts with them. The loop below takes its
           rows from this answer: the cache can have expired by then, when the whole cards took longer. */
        var (healthRead, healthSource) = FleetHealthReadOverride is { } replaced
            ? (replaced(cancellationToken), static () => "replaced")
            : StartFleetCollectionHealthRead(cancellationToken);
        var healthTask = BookFleetPartAsync(timer, "collector health", healthRead, healthSource,
            () => healthSource() == "cached" ? null : FleetHealthReadSteps);

        await Task.WhenAll(
            cpuTask, pgCpuTask, memoryTask, pressureTask, threadsTask, blockingTask, deadlockTask, pgDeadlockTask, lastCollectionTask,
            pgBlockingTask, agTask, clocksTask, healthTask, wholeTask);

        var cpu = await cpuTask;
        var pgCpu = await pgCpuTask;
        var memory = await memoryTask;
        var pressure = await pressureTask;
        var threads = await threadsTask;
        var blocking = await blockingTask;
        var deadlocks = await deadlockTask;
        var pgDeadlocks = await pgDeadlockTask;
        var lastCollections = await lastCollectionTask;
        var pgBlocking = await pgBlockingTask;
        var agProblems = await agTask;
        var clocks = await clocksTask;
        var health = await healthTask;

        foreach (var server in servers.Where(s => !whole.Contains(s.ServerId)))
        {
            var id = server.ServerId;
            cpu.TryGetValue(id, out var c);
            pgCpu.TryGetValue(id, out var pg);
            memory.TryGetValue(id, out var m);
            /* No grant snapshot is a row of zeros, as the per-server aggregate returns it. */
            var p = pressure.TryGetValue(id, out var pr) ? pr : new PressureRow(0, 0, 0, 0.0, null);
            threads.TryGetValue(id, out var t);
            blocking.TryGetValue(id, out var b);
            deadlocks.TryGetValue(id, out var d);
            pgDeadlocks.TryGetValue(id, out var pd);
            var pgCaptures = pgBlocking.TryGetValue(id, out var pbc) ? pbc : new DarlingPgBlockingReader.PgBlockingCaptureCounts(0, 0, null, null);

            /* As the per-server read: the reports, plus the snapshots of each session scope without one. */
            var blockingCount = b is null ? 0 : b.XeCount + b.DmvCount;
            var maxBlockingWait = b is null ? 0L : Math.Max(b.XeMax, b.DmvMax);
            DateTime? lastBlocking = b?.XeLast;
            if (b?.DmvLast is { } dmvLast && (!lastBlocking.HasValue || dmvLast > lastBlocking.Value))
            {
                lastBlocking = dmvLast;
            }

            var deadlockCount = d?.Count ?? 0;
            DateTime? lastDeadlock = d?.Last;
            if (pd is not null)
            {
                deadlockCount = (int)Math.Min(deadlockCount + pd.Count, int.MaxValue);
                if (pd.Last is { } pgLast && (!lastDeadlock.HasValue || pgLast > lastDeadlock.Value))
                {
                    lastDeadlock = pgLast;
                }
            }

            var (healthy, warning, failing, notCollected, noPermission, total, deadlockBand, pgDeadlockBand, cpuBand) =
                CollectorHealthCounts(health, id);

            cards[id] = new ServerSummaryItem
            {
                Clock = ViewerTimeHelper.ClockForServerOrMachine(clocks, id, TimeZoneInfo.Local, nowUtc),
                AgReplicaProblems = agProblems.GetValueOrDefault(id),
                DisplayName = server.DisplayName,
                ServerId = id,
                CpuPercent = c?.Sql,
                OtherProcessCpuPercent = c?.Other,
                InstanceCpuPercent = pg?.Cpu,
                AcuUtilizationPercent = pg?.Acu,
                MaxConfiguredAcu = pg?.MaxAcu,
                HasCapacityHistory = pg?.HasCapacityHistory ?? false,
                HasHourOfHistory = pg?.HasHourOfHistory ?? false,
                MemoryMb = m?.TotalMb,
                BufferPoolMb = m?.BufferPoolMb,
                GrantedMemoryMb = p.ReadAt >= windowStart ? p.GrantedMb : null,
                MemoryWaiterCount = p.Waiters,
                MemoryPressureRead = p.ReadAt >= windowStart,
                MemoryTimeoutCount = p.Timeouts,
                MemoryForcedCount = p.Forced,
                BlockingCount = blockingCount,
                PeakSnapshotWaitMs = b?.Peak ?? 0L,
                MaxBlockingWaitMs = maxBlockingWait,
                LastBlockingMinutesAgo = MinutesAgo(lastBlocking, nowUtc),
                DeadlockCount = deadlockCount,
                LastDeadlockMinutesAgo = MinutesAgo(lastDeadlock, nowUtc),
                PgDeadlockIntervals = pd?.Intervals ?? 0L,
                PgBlockingCapturesTotal = pgCaptures.CapturesTotal,
                PgBlockingCapturesWithBlocking = pgCaptures.CapturesWithBlocking,
                DeadlockWindow = window,
                BlockingWindow = window,
                DeadlockRateThresholds = deadlockTiers,
                TotalThreads = t?.Total,
                CurrentWorkers = t?.Current,
                ThreadsWaitingForCpu = t?.Runnable ?? 0,
                RequestsWaitingForThreads = t?.Queue ?? 0L,
                HealthyCollectorCount = healthy,
                WarningCollectorCount = warning,
                NotCollectedCollectorCount = notCollected,
                NoPermissionCollectorCount = noPermission,
                FailedCollectorCount = failing,
                CollectorCount = total,
                DeadlockCollectorBand = deadlockBand,
                PgDeadlockCollectorBand = pgDeadlockBand,
                CpuCollectorBand = cpuBand,
                LastCollectionTime = lastCollections.TryGetValue(id, out var lastCollection) ? lastCollection : null,
            };
        }

        return new FleetSummaryRead(cards, whole);
    }

    /* #11968: the facts GetServerSummariesAsync leaves off a card, each one read for every listed server at once and handed back as the step that
       stamps a card. Each equals what the per-server read (GetIdentityCapacityCardAsync, GetDatabaseStatesAsync, GetAgentAlertGapsAsync,
       GetDatabaseProtectionChipAsync) gives the same server, the servers with no rows and the PostgreSQL targets included (a live test holds them equal).
       None needs the summaries read's answer, so the Overview starts them beside it. */

    /// <summary>The gate every extras read takes a permit from (#11968), so at most <see cref="ViewerExtrasGate.MaxAtOnce"/> hold a connection together.
    /// A test swaps it to watch the reads.</summary>
    internal ViewerExtrasGate ExtrasGate { get; set; } = ViewerExtrasGate.Shared;

    /// <summary>#13911: this store's last good extras, shown on a reload's cards while they are read again.</summary>
    internal FleetOverviewLoad.KeptFacts OverviewFacts { get; } = new();

    /// <summary>The identity-capacity chip of every server in <paramref name="serverIds"/>, from one scan read, one snapshot read and one exclusions read.</summary>
    public async Task<Action<ServerSummaryItem>> ReadIdentityCapacityExtraAsync(IReadOnlyList<int> serverIds, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        var reads = await ExtrasGate.RunAsync(() => DarlingIdentityCapacityReader.ReadNewestScansFleetAsync(
            _dataSource, serverIds, nowUtc.AddHours(-168), nowUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerStoreLogger.Instance, cancellationToken), cancellationToken);
        return card => card.IdentityCapacity = reads.TryGetValue(card.ServerId, out var read) ? IdentityCapacityCardFrom(read) : null;
    }

    /// <summary>The database states of every server in <paramref name="serverIds"/>, from one statement.</summary>
    public async Task<Action<ServerSummaryItem>> ReadDatabaseStatesExtraAsync(IReadOnlyList<int> serverIds, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        var reads = await ExtrasGate.RunAsync(async () =>
        {
            await using var connection = await _dataSource.OpenConnectionAsync(ViewerReadScope.Effective(cancellationToken));
            return await DarlingDatabaseStateDeviations.ReadFleetAsync(
                connection, serverIds, nowUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        }, cancellationToken);
        return card => card.DatabaseStates = reads.TryGetValue(card.ServerId, out var read) ? read : new DatabaseStateRead(false, Array.Empty<DatabaseStateDeviation>());
    }

    /// <summary>The PostgreSQL instance readings (#12094, #12095) of every server in <paramref name="serverIds"/>, from one statement. A server with nothing collected reads null.</summary>
    public async Task<Action<ServerSummaryItem>> ReadPgInstanceExtraAsync(IReadOnlyList<int> serverIds, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        var reads = await ExtrasGate.RunAsync(() => DarlingPgInstanceReader.ReadAsync(
            _dataSource, serverIds.ToArray(), nowUtc, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken)), cancellationToken);
        return card => card.PgInstance = reads.TryGetValue(card.ServerId, out var read) ? read : null;
    }

    /// <summary>The soonest capacity date (#12770) of every server in <paramref name="serverIds"/>, from one statement. A failed read leaves every card without one.</summary>
    public async Task<Action<ServerSummaryItem>> ReadPgCapacityExtraAsync(IReadOnlyList<int> serverIds, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        var rows = await ExtrasGate.RunAsync(() => PgCapacityForecastStore.ReadFleetAsync(_dataSource, nowUtc, ViewerReadScope.Effective(cancellationToken)), cancellationToken);
        var soonest = PgCapacityForecastStore.SoonestByServer(rows, nowUtc);
        return card => card.PgCapacity = serverIds.Contains(card.ServerId) ? soonest.GetValueOrDefault(card.ServerId) : null;
    }

    /// <summary>The agent-alert gaps of every server in <paramref name="serverIds"/>, from one capture read and one coverage read.</summary>
    public async Task<Action<ServerSummaryItem>> ReadAgentAlertGapsExtraAsync(IReadOnlyList<int> serverIds, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        var gaps = await ExtrasGate.RunAsync(() => GetAgentAlertGapsFleetAsync(serverIds, nowUtc, cancellationToken), cancellationToken);
        return card => card.AgentAlertGaps = gaps.TryGetValue(card.ServerId, out var found) ? found : Array.Empty<AgentAlertGap>();
    }

    /// <summary>
    /// The database-protection chip of every server in <paramref name="serverIds"/> (#11968). Fleet-wide inputs are read once
    /// (thresholds only when a capture came back). Each capture is read through <see cref="ExtrasGate"/> and judged by
    /// <see cref="ProtectionChipOf"/>, as <see cref="GetDatabaseProtectionChipAsync"/> does. A failed capture read leaves
    /// that server with no chip and in <see cref="FleetOverviewLoad.ExtrasRead.NotRead"/>. A store older than V223 has no table and no chip, which is no failure.
    /// </summary>
    internal async Task<FleetOverviewLoad.ExtrasRead> ReadDatabaseProtectionExtraAsync(IReadOnlyList<int> serverIds, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        var captures = new Dictionary<int, (List<DatabaseProtectionFact> Facts, DateTime Newest)>();
        var notRead = new HashSet<int>();
        var lanes = ViewerReadFanOut.Lanes(serverIds.Distinct().ToList());
        var seconds = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        await Task.WhenAll(lanes.Select(async lane =>
        {
            foreach (var serverId in lane)
            {
                try
                {
                    var (facts, newest) = await ExtrasGate.RunAsync(() => DarlingDatabaseProtectionReader.ReadNewestCaptureRowsAsync(
                        _dataSource, serverId, nowUtc - DatabaseProtectionBands.CaptureFreshness, nowUtc, seconds, cancellationToken), cancellationToken);
                    if (newest is { } at)
                    {
                        lock (captures)
                        {
                            captures[serverId] = (facts, at);
                        }
                    }
                }
                catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
                {
                    /* A store older than V223: no chip, as the per-server read answers it. */
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    ViewerLogger.Warn("Overview", $"database protection read failed for server {serverId}: {ex.Message}");
                    lock (captures)
                    {
                        notRead.Add(serverId);
                    }
                }
            }
        }));

        var chips = new Dictionary<int, (string? Value, string? Detail, int Count)>();
        if (captures.Count > 0)
        {
            var excluded = await ExtrasGate.RunAsync(
                () => DarlingDatabaseProtectionReader.ReadFleetExcludedAsync(_dataSource, seconds, cancellationToken), cancellationToken);
            var resolverFor = await ExtrasGate.RunAsync(
                () => DatabaseProtectionThresholdSettings.ReadFleetAsync(_dataSource, seconds, cancellationToken), cancellationToken);
            foreach (var (serverId, (facts, newest)) in captures)
            {
                var kept = excluded.TryGetValue(serverId, out var list) && facts.Count > 0
                    ? DarlingDatabaseProtectionReader.WithoutExcluded(facts, list)
                    : facts;
                chips[serverId] = ProtectionChipOf(kept, newest, resolverFor(serverId));
            }
        }

        return new FleetOverviewLoad.ExtrasRead(ProtectionStep(chips), notRead);
    }

    /// <summary>The step that puts each server's chip on its card. The load keeps it until the next read ends, so it holds the chips alone and not
    /// the captures they came from (#13911). A server with no chip is cleared: the card may hold the earlier read's.</summary>
    private static Action<ServerSummaryItem> ProtectionStep(Dictionary<int, (string? Value, string? Detail, int Count)> chips) => card =>
    {
        var chip = chips.GetValueOrDefault(card.ServerId);
        card.DatabaseProtectionChipValue = chip.Value;
        card.DatabaseProtectionOverdueCount = chip.Count;
        card.DatabaseProtectionChipDetail = chip.Detail;
    };

    /// <summary>The ids among <paramref name="ids"/> that are Azure SQL Database masters with databases monitored as their own targets (one read of the master
    /// candidates, and of the registry only when there is one). A failed lookup is none, the unscoped reading <see cref="GetSeparatelyMonitoredAsync"/> falls back to.</summary>
    private async Task<HashSet<int>> ReadScopedMasterIdsAsync(int[] ids, CancellationToken cancellationToken)
    {
        var scoped = new HashSet<int>();
        try
        {
            var masters = new List<int>();
            await using (var command = _dataSource.CreateCommand(FleetMasterCandidatesSql))
            {
                command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
                await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
                while (await reader.ReadAsync(cancellationToken))
                {
                    masters.Add(reader.GetInt32(0));
                }
            }

            masters.RemoveAll(m => !ids.Contains(m));
            if (masters.Count == 0)
            {
                return scoped;
            }

            var registry = await ReadScopeRegistryAsync(cancellationToken);
            foreach (var master in masters.Where(m => SeparatelyMonitoredFrom(m, registry).Count > 0))
            {
                scoped.Add(master);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("ViewerDataService", $"Master scope lookup for the Overview failed; showing unscoped counts: {ex.Message}");
        }

        return scoped;
    }
}
