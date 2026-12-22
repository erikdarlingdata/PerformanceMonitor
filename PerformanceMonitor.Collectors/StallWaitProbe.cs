/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// What the client knows about a server-scoped read still in flight, sampled by <see cref="StallProbeArm"/> (#2880).
/// </summary>
/// <param name="ElapsedMs">Milliseconds since <c>ExecuteReaderAsync</c>, open and drain, as a stall can hit either.</param>
/// <param name="RowsRead">
/// Rows handed to the collector so far, or <c>-1</c> before the reader exists. Not <c>rows_collected</c> (rows stored).
/// </param>
/// <param name="BytesRead">
/// String and binary payload bytes so far (<see cref="DrainCountingDataReader.PayloadBytes"/>), UTF-16 not wire size,
/// or <c>-1</c> before the reader exists.
/// </param>
/// <param name="LastReadMs">
/// Drain clock at the last successful read, or <c>-1</c> with no row. Recorded but not part of
/// <see cref="StallWaitProbePolicy.Decide"/>, as abandoned runs show almost no terminal silence.
/// </param>
public readonly record struct StallProbeObservation(long ElapsedMs, long RowsRead, long BytesRead, long LastReadMs)
{
    /// <summary>
    /// Milliseconds the reader has sat with nothing arriving, or <c>-1</c> when no row has arrived. <c>drain_ms - last_read_ms</c>,
    /// the V109 discriminator, computed live. Reported on the probe row, never gated on.
    /// </summary>
    public long TerminalSilenceMs => LastReadMs < 0 ? -1 : Math.Max(0, ElapsedMs - LastReadMs);

    /// <summary>
    /// Delivered bytes per second over the whole in-flight read, or <c>-1</c> when nothing has been measured yet. The rate that
    /// separates abandoned from successful runs of the same collectors in #2880.
    /// </summary>
    public double BytesPerSecond =>
        BytesRead < 0 || ElapsedMs <= 0 ? -1 : BytesRead * 1000.0 / ElapsedMs;
}

/// <summary>
/// Whether to spend an out-of-band probe, and the reason — one value so a caller cannot read the verdict
/// without the reason it can log, and cannot log a reason that disagrees with the verdict.
/// </summary>
public readonly record struct StallProbeDecision(bool Fire, string Reason);

/// <summary>One wait type's share of a server-wide sample.</summary>
public readonly record struct StallWaitRow(string WaitType, long WaitingTasks, long TotalWaitMs, long MaxWaitMs);

/// <summary>
/// One out-of-band, server-wide wait sample taken inside a collector stall.
/// </summary>
/// <param name="WaitingTaskCount">Every waiting task except the probe's own, summed before the top-N cut.</param>
/// <param name="DistinctWaitTypes">Distinct wait types among them, before the cut.</param>
/// <param name="TopWaitType">
/// The top total-wait type among user tasks, without idle or background waits
/// (<see cref="StallWaitProbePolicy.QueryText"/>), or <c>null</c>. Null with schedulers present means waiting on nothing.
/// </param>
/// <param name="SchedulerCount">
/// <c>VISIBLE ONLINE</c> schedulers. Zero means no instance was described
/// (<see cref="StallWaitProbePolicy.OutcomeNoSample"/>).
/// </param>
/// <param name="BackgroundWaitingTasks">Background system session tasks, counted but not ranked.</param>
/// <param name="BackgroundWaitTypes">Distinct wait types among those background tasks.</param>
/// <param name="CollectorSessions">Sessions matching this service's application name and client host that have a
/// request, 0 when none is visible.</param>
/// <param name="CollectorWaitType">The oldest such request's current wait, or <c>null</c> while it is running.</param>
/// <param name="CollectorWaitMs">That wait's duration in milliseconds, or <c>null</c> when no session is visible.</param>
/// <param name="CollectorLastWaitType">That request's last wait type.</param>
public sealed record StallWaitSample(
    long WaitingTaskCount,
    int DistinctWaitTypes,
    string? TopWaitType,
    long TopWaitTotalMs,
    long TopWaitMaxMs,
    string? WaitSummary,
    int SchedulerCount,
    long RunnableTasks,
    long WorkQueueLength,
    long PendingDiskIo,
    int MaxRunnableTasks,
    long BackgroundWaitingTasks = 0,
    int BackgroundWaitTypes = 0,
    long CollectorSessions = 0,
    string? CollectorWaitType = null,
    long? CollectorWaitMs = null,
    string? CollectorLastWaitType = null);

/// <summary>
/// The out-of-band server-wide wait sample (#2880): bounds, firing condition, query and outcomes. Pure, so it is
/// testable without a host.
///
/// <para>Collectors run sequentially per server, so a stall also stops the collectors that would record it.</para>
///
/// <para>Server-wide because <c>collection_log.target_session_id</c> is not populated and the degradation is on the
/// server side. This service's own session is sampled beside it: <c>ASYNC_NETWORK_IO</c> there means the server was
/// waiting on this client.</para>
/// </summary>
public static class StallWaitProbePolicy
{
    /// <summary>
    /// Fraction of a collector's wall-clock budget at which the probe fires, as budgets differ widely. A quarter is past
    /// healthy runs and leaves room for <see cref="HardBudget"/> (<see cref="FitsUnderBudget"/>).
    /// </summary>
    public const double TriggerFractionOfBudget = 0.25;

    /// <summary>
    /// Throughput floor in bytes per second under which a read counts as stalled (#2880). Not sufficient alone, since slow
    /// successful runs are short, so <see cref="Decide"/> also needs the elapsed floor.
    /// </summary>
    public const long ThroughputFloorBytesPerSecond = 1_048_576;

    /// <summary>
    /// Ceiling for the whole probe (connect, execute, read), so it cannot outlive the stall it explains (#2880).
    /// <see cref="FitsUnderBudget"/> fails a test if raised past the headroom.
    /// </summary>
    public static readonly TimeSpan HardBudget = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Command timeout in seconds, leaving part of <see cref="HardBudget"/> for connect.
    /// <para>No connect override: the probe shares the monitored server's pool, so <c>connect_ms</c> is time to a usable
    /// connection, not a fresh login.</para>
    /// </summary>
    public const int CommandTimeoutSeconds = 5;

    /// <summary>How many wait types the sample carries in detail. The rest are counted, never named.</summary>
    public const int TopWaitTypeCount = 5;

    /// <summary>
    /// Character ceiling on <see cref="StallWaitSample.WaitSummary"/>. The summary is a human-read convenience beside the queryable
    /// columns, so a cap rather than a widened column.
    /// </summary>
    public const int WaitSummaryMaxLength = 512;

    /// <summary>A server-wide sample was taken and describes a live instance.</summary>
    public const string OutcomeSampled = "SAMPLED";

    /// <summary>
    /// The probe ran and the target answered, but not with a live instance: no row, or zero <c>VISIBLE ONLINE</c> schedulers.
    /// Distinct from <see cref="OutcomeSampled"/> with an empty wait list, which is a genuine all-clear.
    /// </summary>
    public const string OutcomeNoSample = "NO_SAMPLE";

    /// <summary>
    /// No usable connection for a reason other than the probe's deadline. Stored as a measurement, because whether a
    /// connection can be had mid-stall is unknown (#2880).
    /// </summary>
    public const string OutcomeConnectFailed = "CONNECT_FAILED";

    /// <summary>The probe's own <see cref="HardBudget"/> or the connect timeout expired before the connection was usable.</summary>
    public const string OutcomeConnectTimedOut = "CONNECT_TIMED_OUT";

    /// <summary>The connection opened and the query failed for a reason that was not the probe's deadline.</summary>
    public const string OutcomeQueryFailed = "QUERY_FAILED";

    /// <summary>The connection opened and <see cref="CommandTimeoutSeconds"/> or <see cref="HardBudget"/> expired inside the query.</summary>
    public const string OutcomeQueryTimedOut = "QUERY_TIMED_OUT";

    /// <summary>
    /// Every outcome this probe can record. Named as a set so a read can bucket by explicit list instead of by complement: a value
    /// added later joins no bucket rather than the wrong one.
    /// </summary>
    public static readonly IReadOnlyList<string> Outcomes = new[]
    {
        OutcomeSampled,
        OutcomeNoSample,
        OutcomeConnectFailed,
        OutcomeConnectTimedOut,
        OutcomeQueryFailed,
        OutcomeQueryTimedOut,
    };

    /// <summary>
    /// When the probe fires, relative to the start of the in-flight read, or <c>null</c> for a collector with no wall-clock budget,
    /// which is never armed because there is no budget to take a fraction of.
    /// </summary>
    public static TimeSpan? TriggerElapsedFor(TimeSpan? wallClockBudget) =>
        wallClockBudget is { } budget && budget > TimeSpan.Zero
            ? TimeSpan.FromMilliseconds(budget.TotalMilliseconds * TriggerFractionOfBudget)
            : null;

    /// <summary>
    /// A probe fired at <see cref="TriggerElapsedFor"/> and running its full <see cref="HardBudget"/> must still finish inside the
    /// budget it is diagnosing (#2880). False is a regression, and it is asserted for every shipped budget.
    /// </summary>
    public static bool FitsUnderBudget(TimeSpan wallClockBudget) =>
        TriggerElapsedFor(wallClockBudget) is { } trigger && trigger + HardBudget <= wallClockBudget;

    /// <summary>
    /// Whether an in-flight server-scoped read earns one sample (#2880): elapsed past the floor and delivering below the
    /// floor rate, as neither is enough alone. See <see cref="TriggerFractionOfBudget"/> and
    /// <see cref="ThroughputFloorBytesPerSecond"/>.
    ///
    /// <para>Terminal silence is stored but not consulted, as the measured failure streams slowly to the end.</para>
    /// <para>A read with no reader yet (<c>-1</c> bytes) fires. Asked once, at the trigger, so a later degradation is not
    /// sampled.</para>
    /// </summary>
    /// <param name="engine">
    /// PostgreSQL never fires, as <see cref="QueryText"/> is T-SQL over <c>sys.dm_os_*</c> (#2213).
    /// </param>
    public static StallProbeDecision Decide(
        CollectorTargetEngine engine, TimeSpan? wallClockBudget, StallProbeObservation observation)
    {
        if (engine != CollectorTargetEngine.SqlServer)
        {
            return new StallProbeDecision(false, $"target engine is {engine}; the probe query is T-SQL");
        }

        if (TriggerElapsedFor(wallClockBudget) is not { } trigger)
        {
            return new StallProbeDecision(false, "collector declares no wall-clock budget");
        }

        /* The constraint-2 invariant, enforced rather than merely asserted: a collector whose budget is too
           short for a fired probe to finish underneath it is not armed at all. That makes
           FitsUnderBudget total — the probe never runs where it would not fit — instead of a property that
           happens to hold for today's two budgets and would quietly stop holding for a future collector
           declaring a tight one. */
        if (!FitsUnderBudget(wallClockBudget!.Value))
        {
            return new StallProbeDecision(
                false,
                string.Format(
                    CultureInfo.InvariantCulture,
                    "a {0:F0} ms trigger plus the {1:F0} ms probe budget does not fit under this collector's {2:F0} ms budget",
                    trigger.TotalMilliseconds,
                    HardBudget.TotalMilliseconds,
                    wallClockBudget.Value.TotalMilliseconds));
        }

        if (observation.ElapsedMs < trigger.TotalMilliseconds)
        {
            return new StallProbeDecision(
                false,
                string.Format(
                    CultureInfo.InvariantCulture,
                    "read has run {0} ms, under the {1:F0} ms trigger",
                    observation.ElapsedMs,
                    trigger.TotalMilliseconds));
        }

        var rate = observation.BytesPerSecond;
        if (rate >= ThroughputFloorBytesPerSecond)
        {
            return new StallProbeDecision(
                false,
                string.Format(
                    CultureInfo.InvariantCulture,
                    "delivering {0:F2} MB/s, at or above the {1:F2} MB/s floor",
                    rate / 1024 / 1024,
                    ThroughputFloorBytesPerSecond / 1024d / 1024d));
        }

        return new StallProbeDecision(
            true,
            string.Format(
                CultureInfo.InvariantCulture,
                "read has run {0} ms past the {1:F0} ms trigger delivering {2:F2} MB/s, under the {3:F2} MB/s floor",
                observation.ElapsedMs,
                trigger.TotalMilliseconds,
                rate < 0 ? 0 : rate / 1024 / 1024,
                ThroughputFloorBytesPerSecond / 1024d / 1024d));
    }

    /// <summary>
    /// The server-wide sample, one result set of at most <see cref="TopWaitTypeCount"/> rows. In-memory DMV reads and no
    /// temp table, as the instance may be stalled on tempdb or IO.
    /// <para>Two groups are counted but not ranked. Background sessions (<c>is_user_process = 0</c>) park threads for weeks
    /// (#5097), and an unseen session counts as user. Idle types (<c>IgnoredWaitDefaults.All</c>, #5267) and
    /// <c>%SP_SERVER_DIAGNOSTICS%</c>, the AG health check, cannot explain a stall (#10021). Each name must match
    /// <c>^[A-Z0-9_]+$</c>. The shared set is not changed here because it also feeds wait statistics.</para>
    /// <para>This service's session is matched by <c>APP_NAME()</c> and <c>HOST_NAME()</c>, so two services on one host, or
    /// the Query Store backfill, can supply the oldest request.</para>
    /// <para><c>OUTER APPLY</c> keeps a row when nothing waits. <c>COUNT_BIG</c> per <c>CONTRIBUTING.md</c>.</para>
    /// </summary>
    public static string QueryText => RenderedQuery.Value;

    /// <summary>
    /// Rendered on first read, not in the type initialiser, so a bad idle-list entry is recorded as <c>QUERY_FAILED</c>
    /// instead of making every member throw <c>TypeInitializationException</c>.
    /// </summary>
    private static readonly Lazy<string> RenderedQuery = new(() => BuildQueryText());

    /// <summary>The idle-wait placeholder in <see cref="QueryTemplate"/>, replaced by the rendered list.</summary>
    private const string IdleWaitToken = "<<idle-wait-list>>";

    private const string WaitNamePattern = "^[A-Z0-9_]+$";

    /// <summary>
    /// <see cref="QueryTemplate"/> with <see cref="IdleWaitToken"/> replaced by <paramref name="waitTypes"/> as <c>N'…'</c>
    /// literals, sorted ordinally, four to a line. A name that fails <c>^[A-Z0-9_]+$</c> could end the literal early and is refused.
    /// </summary>
    internal static string BuildQueryText(IEnumerable<string>? waitTypes = null)
    {
        var names = new List<string>(waitTypes ?? IgnoredWaitDefaults.All);

        /* The check runs before the sort: a null name would otherwise throw ArgumentNullException from the
           comparer, and the documented failure is InvalidOperationException. */
        foreach (var name in names)
        {
            if (name is null || !System.Text.RegularExpressions.Regex.IsMatch(name, WaitNamePattern, System.Text.RegularExpressions.RegexOptions.CultureInvariant))
            {
                throw new InvalidOperationException(
                    "An idle wait type is not a plain wait name and cannot be rendered into the stall probe: " + (name ?? "(null)"));
            }
        }

        names.Sort(StringComparer.Ordinal);

        if (names.Count == 0)
        {
            throw new InvalidOperationException("The idle wait list is empty, and the stall probe needs it.");
        }

        var list = new StringBuilder();

        for (var i = 0; i < names.Count; i++)
        {
            if (i > 0)
            {
                list.Append(i % 4 == 0 ? ",\n        " : ", ");
            }

            list.Append("N'").Append(names[i]).Append('\'');
        }

        return QueryTemplate.Replace(IdleWaitToken, list.ToString(), StringComparison.Ordinal);
    }

    private const string QueryTemplate = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

/* Sessionless tasks (dispatcher-pool and on-demand workers) are excluded from both the totals and the
   ranking, as before, by the explicit session_id IS NOT NULL. The ISNULL(es.is_user_process, 1) fallback
   applies only to a task whose session id is set but whose session this login cannot see. The idle list is
   rendered ONCE, here, as is_idle per task; the totals and the ranking both read that flag. */
WITH waiting AS
(
    SELECT
        wait_type = owt.wait_type,
        wait_duration_ms = owt.wait_duration_ms,
        is_user_process = es.is_user_process,
        is_idle =
            CASE WHEN owt.wait_type IN
            (
                <<idle-wait-list>>
            )
            OR owt.wait_type LIKE N'%SP_SERVER_DIAGNOSTICS%' THEN 1 ELSE 0 END
    FROM sys.dm_os_waiting_tasks AS owt
    LEFT JOIN sys.dm_exec_sessions AS es
      ON es.session_id = owt.session_id
    WHERE owt.wait_type IS NOT NULL
    AND   owt.session_id IS NOT NULL
    AND   owt.session_id <> @@SPID
)
SELECT /* PerformanceMonitorDarling stall probe */
    wait_type = w.wait_type,
    waiting_tasks = w.waiting_tasks,
    total_wait_ms = w.total_wait_ms,
    max_wait_ms = w.max_wait_ms,
    all_waiting_tasks = t.all_waiting_tasks,
    distinct_wait_types = t.distinct_wait_types,
    scheduler_count = s.scheduler_count,
    runnable_tasks = s.runnable_tasks,
    work_queue_length = s.work_queue_length,
    pending_disk_io = s.pending_disk_io,
    max_runnable_tasks = s.max_runnable_tasks,
    background_waiting_tasks = t.background_waiting_tasks,
    background_wait_types = t.background_wait_types,
    collector_sessions = cs.collector_sessions,
    collector_wait_type = c.collector_wait_type,
    collector_wait_ms = c.collector_wait_ms,
    collector_last_wait_type = c.collector_last_wait_type,
    idle_waiting_tasks = t.idle_waiting_tasks,
    idle_wait_types = t.idle_wait_types
FROM
(
    SELECT
        scheduler_count = CONVERT(integer, COUNT_BIG(*)),
        runnable_tasks = ISNULL(SUM(CONVERT(bigint, os.runnable_tasks_count)), 0),
        work_queue_length = ISNULL(SUM(CONVERT(bigint, os.work_queue_count)), 0),
        pending_disk_io = ISNULL(SUM(CONVERT(bigint, os.pending_disk_io_count)), 0),
        max_runnable_tasks = ISNULL(MAX(os.runnable_tasks_count), 0)
    FROM sys.dm_os_schedulers AS os
    WHERE os.status = N'VISIBLE ONLINE'
) AS s
CROSS JOIN
(
    SELECT
        all_waiting_tasks = COUNT_BIG(*),
        distinct_wait_types = CONVERT(integer, COUNT_BIG(DISTINCT wt.wait_type)),
        background_waiting_tasks =
            ISNULL(SUM(CASE WHEN wt.is_user_process = 0 THEN CONVERT(bigint, 1) ELSE CONVERT(bigint, 0) END), 0),
        background_wait_types =
            CONVERT(integer, COUNT_BIG(DISTINCT CASE WHEN wt.is_user_process = 0 THEN wt.wait_type END)),
        idle_waiting_tasks =
            ISNULL(SUM(CASE WHEN ISNULL(wt.is_user_process, 1) <> 0 AND wt.is_idle = 1 THEN CONVERT(bigint, 1) ELSE CONVERT(bigint, 0) END), 0),
        idle_wait_types =
            CONVERT(integer, COUNT_BIG(DISTINCT CASE WHEN ISNULL(wt.is_user_process, 1) <> 0 AND wt.is_idle = 1 THEN wt.wait_type END))
    FROM waiting AS wt
) AS t
OUTER APPLY
(
    SELECT TOP (5)
        wait_type = wt.wait_type,
        waiting_tasks = COUNT_BIG(*),
        total_wait_ms = SUM(CONVERT(bigint, wt.wait_duration_ms)),
        max_wait_ms = MAX(CONVERT(bigint, wt.wait_duration_ms))
    FROM waiting AS wt
    WHERE ISNULL(wt.is_user_process, 1) = 1
    AND   wt.is_idle = 0
    GROUP BY wt.wait_type
    ORDER BY SUM(CONVERT(bigint, wt.wait_duration_ms)) DESC, wt.wait_type ASC
) AS w
OUTER APPLY
(
    SELECT
        collector_sessions = COUNT_BIG(DISTINCT es.session_id)
    FROM sys.dm_exec_sessions AS es
    JOIN sys.dm_exec_requests AS er
      ON er.session_id = es.session_id
    WHERE es.program_name = APP_NAME()
    AND   es.host_name = HOST_NAME()
    AND   es.session_id <> @@SPID
) AS cs
OUTER APPLY
(
    SELECT TOP (1)
        collector_wait_type = er.wait_type,
        collector_wait_ms = CONVERT(bigint, er.wait_time),
        collector_last_wait_type = er.last_wait_type
    FROM sys.dm_exec_sessions AS es
    JOIN sys.dm_exec_requests AS er
      ON er.session_id = es.session_id
    WHERE es.program_name = APP_NAME()
    AND   es.host_name = HOST_NAME()
    AND   es.session_id <> @@SPID
    ORDER BY er.start_time ASC, er.session_id ASC
) AS c
ORDER BY w.total_wait_ms DESC, w.wait_type ASC
OPTION(RECOMPILE);";

    /// <summary>
    /// Folds the <see cref="QueryText"/> result into a <see cref="StallWaitSample"/>, or <c>null</c> with no row or no
    /// scheduler (<see cref="OutcomeNoSample"/>). Totals repeat on every row, so the first is used.
    /// </summary>
    public static async ValueTask<StallWaitSample?> ReadAsync(DbDataReader reader, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(reader);

        var waits = new List<StallWaitRow>(TopWaitTypeCount);
        var haveHeader = false;
        long allWaitingTasks = 0;
        var distinctWaitTypes = 0;
        var schedulerCount = 0;
        long runnableTasks = 0;
        long workQueueLength = 0;
        long pendingDiskIo = 0;
        var maxRunnableTasks = 0;
        long backgroundWaitingTasks = 0;
        var backgroundWaitTypes = 0;
        long idleWaitingTasks = 0;
        var idleWaitTypes = 0;
        long collectorSessions = 0;
        string? collectorWaitType = null;
        long? collectorWaitMs = null;
        string? collectorLastWaitType = null;

        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            if (!haveHeader)
            {
                allWaitingTasks = reader.IsDBNull(4) ? 0 : reader.GetInt64(4);
                distinctWaitTypes = reader.IsDBNull(5) ? 0 : reader.GetInt32(5);
                schedulerCount = reader.IsDBNull(6) ? 0 : reader.GetInt32(6);
                runnableTasks = reader.IsDBNull(7) ? 0 : reader.GetInt64(7);
                workQueueLength = reader.IsDBNull(8) ? 0 : reader.GetInt64(8);
                pendingDiskIo = reader.IsDBNull(9) ? 0 : reader.GetInt64(9);
                maxRunnableTasks = reader.IsDBNull(10) ? 0 : reader.GetInt32(10);
                backgroundWaitingTasks = reader.IsDBNull(11) ? 0 : reader.GetInt64(11);
                backgroundWaitTypes = reader.IsDBNull(12) ? 0 : reader.GetInt32(12);
                collectorSessions = reader.IsDBNull(13) ? 0 : reader.GetInt64(13);
                collectorWaitType = reader.IsDBNull(14) ? null : WaitTypeName.Trim(reader.GetString(14));
                collectorWaitMs = reader.IsDBNull(15) ? null : reader.GetInt64(15);
                collectorLastWaitType = reader.IsDBNull(16) ? null : WaitTypeName.Trim(reader.GetString(16));
                idleWaitingTasks = reader.IsDBNull(17) ? 0 : reader.GetInt64(17);
                idleWaitTypes = reader.IsDBNull(18) ? 0 : reader.GetInt32(18);
                haveHeader = true;
            }

            /* NULL across the OUTER APPLY's columns is the guaranteed row an instance with nothing waiting
               produces. It carries the header and no wait detail — an all-clear, not a missing sample. */
            if (reader.IsDBNull(0))
            {
                continue;
            }

            /* Trimmed at the read (see WaitTypeName): a wait name can carry a trailing space (a user-task wait
               can too), and it would land in top_wait_type and the summary. */
            waits.Add(new StallWaitRow(
                WaitTypeName.Trim(reader.GetString(0)),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3)));
        }

        if (!haveHeader || schedulerCount <= 0)
        {
            return null;
        }

        var top = waits.Count > 0 ? waits[0] : default;

        /* The summary renders whenever the header was read, even with nothing ranked: the exclusion tail is
           the evidence on an instance where only background sessions wait or nothing waits at all. */

        return new StallWaitSample(
            allWaitingTasks,
            distinctWaitTypes,
            waits.Count > 0 ? top.WaitType : null,
            waits.Count > 0 ? top.TotalWaitMs : 0,
            waits.Count > 0 ? top.MaxWaitMs : 0,
            RenderWaitSummary(
                waits, backgroundWaitingTasks, backgroundWaitTypes, collectorSessions, collectorWaitType,
                collectorWaitMs, collectorLastWaitType, idleWaitingTasks, idleWaitTypes),
            schedulerCount,
            runnableTasks,
            workQueueLength,
            pendingDiskIo,
            maxRunnableTasks,
            backgroundWaitingTasks,
            backgroundWaitTypes,
            collectorSessions,
            collectorWaitType,
            collectorWaitMs,
            collectorLastWaitType);
    }

    /// <summary>
    /// The sampled wait types as one line, <c>TYPE:Nx/Mms</c>, capped at <see cref="WaitSummaryMaxLength"/>. The excluded
    /// and 'ours' tail is reserved first, and whole top entries fill the rest.
    /// </summary>
    public static string RenderWaitSummary(
        IReadOnlyList<StallWaitRow> waits,
        long backgroundWaitingTasks = 0,
        int backgroundWaitTypes = 0,
        long collectorSessions = 0,
        string? collectorWaitType = null,
        long? collectorWaitMs = null,
        string? collectorLastWaitType = null,
        long idleWaitingTasks = 0,
        int idleWaitTypes = 0)
    {
        ArgumentNullException.ThrowIfNull(waits);

        string ours;
        if (collectorSessions <= 0)
        {
            ours = "ours: not visible";
        }
        else
        {
            var label = collectorSessions > 1
                ? string.Format(CultureInfo.InvariantCulture, "ours (oldest of {0})", collectorSessions)
                : "ours";
            var last = string.IsNullOrEmpty(collectorLastWaitType) ? "none" : collectorLastWaitType;

            ours = string.IsNullOrEmpty(collectorWaitType)
                ? string.Format(CultureInfo.InvariantCulture, "{0}: running (last {1})", label, last)
                : string.Format(
                    CultureInfo.InvariantCulture, "{0}: {1} {2}ms (last {3})", label, collectorWaitType, collectorWaitMs ?? 0, last);
        }

        var tail = string.Format(
            CultureInfo.InvariantCulture,
            "excluded from ranking: background {0} tasks/{1} types; idle {2} tasks/{3} types; {4}",
            backgroundWaitingTasks,
            backgroundWaitTypes,
            idleWaitingTasks,
            idleWaitTypes,
            ours);

        var summary = new StringBuilder();

        foreach (var wait in waits)
        {
            var entry = string.Format(
                CultureInfo.InvariantCulture,
                "{0}:{1}x/{2}ms",
                wait.WaitType,
                wait.WaitingTasks,
                wait.TotalWaitMs);

            /* Whole entries only, and the tail stays whole: a summary truncated mid-figure would read as a
               real, smaller number. */
            if (summary.Length + entry.Length + (summary.Length > 0 ? 2 : 0) + 2 + tail.Length > WaitSummaryMaxLength)
            {
                break;
            }

            if (summary.Length > 0)
            {
                summary.Append("; ");
            }

            summary.Append(entry);
        }

        if (summary.Length > 0)
        {
            summary.Append("; ");
        }

        summary.Append(tail);
        return summary.ToString();
    }
}
