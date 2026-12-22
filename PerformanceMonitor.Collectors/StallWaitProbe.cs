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
/// What the client knows about a server-scoped read that is still in flight, sampled by <see cref="StallProbeArm"/> (#2880).
/// </summary>
/// <param name="ElapsedMs">
/// Milliseconds since <c>ExecuteReaderAsync</c> was issued: the OPEN and the DRAIN together. A stall can present in either phase,
/// and a trigger scoped to the drain would miss one that presents at execute.
/// </param>
/// <param name="RowsRead">
/// Rows the counting reader has handed the collector so far, or <c>-1</c> before the reader exists. Never <c>rows_collected</c>,
/// which is rows STORED and is 0 on any abandoned cycle.
/// </param>
/// <param name="BytesRead">
/// String/binary payload bytes delivered so far (<see cref="DrainCountingDataReader.PayloadBytes"/>), or <c>-1</c> before the
/// reader exists. UTF-16 off the string getters, not wire size.
/// </param>
/// <param name="LastReadMs">
/// The drain clock at the last successful read, or <c>-1</c> when no row has arrived.
/// <para>Recorded but NOT part of the firing decision (see <see cref="StallWaitProbePolicy.Decide"/>): abandoned runs show almost no
/// terminal silence, so a condition keyed on it being large would never fire. It rides along so the probe row records what the
/// client believed when it fired.</para>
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
/// One out-of-band, server-wide wait sample: what the whole monitored instance was waiting on and how loaded its schedulers were,
/// at one instant inside a collector stall.
/// </summary>
/// <param name="WaitingTaskCount">
/// Every waiting task on the instance except the probe's own, summed before the top-N cut.
/// </param>
/// <param name="DistinctWaitTypes">How many distinct wait types those tasks span, again before the cut.</param>
/// <param name="TopWaitType">
/// The wait type holding the most total wait time among USER-task waits (background system sessions and the idle wait types in
/// <c>IgnoredWaitDefaults.All</c> are not ranked, see <see cref="StallWaitProbePolicy.QueryText"/>), or <c>null</c> when no
/// non-idle user task was waiting. NULL beside a positive <paramref name="SchedulerCount"/> is a real finding: an instance that is
/// slow to produce rows and waiting on nothing.
/// </param>
/// <param name="SchedulerCount">
/// <c>VISIBLE ONLINE</c> schedulers, the sample's denominator. Every live instance has at least one, so zero means the result set
/// did not describe an instance and <see cref="StallWaitProbePolicy.OutcomeNoSample"/> says so instead of storing zeros that read
/// as a measured all-clear.
/// </param>
/// <param name="BackgroundWaitingTasks">Waiting tasks owned by background system sessions, counted in
/// <paramref name="WaitingTaskCount"/> but left out of the ranking.</param>
/// <param name="BackgroundWaitTypes">Distinct wait types among those background tasks.</param>
/// <param name="CollectorSessions">How many distinct sessions matching this service's application name and client host
/// have a request; 0 when none is visible.</param>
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
/// The out-of-band server-wide wait sample #2880 asks for: the bounds it runs under, the condition that fires it, the query it
/// runs, and the vocabulary its outcomes are recorded in. Pure (no clock, connection or store), so each is pinnable without a host.
///
/// <para>Collectors run strictly sequentially per server, so a stalled collector holds the sequence <c>waiting_tasks</c>,
/// <c>dmv_blocking_snapshot</c> and <c>query_snapshots</c> would run in. The instrument stops sampling exactly when the thing being
/// measured happens, and client-side recording cannot fix that (#2880).</para>
///
/// <para>Server-wide, not the stalled session: <c>collection_log.target_session_id</c> is not populated in production. The
/// degradation is producer-side and payload-independent (even the cheapest collectors' <c>open_ms</c> degraded before each
/// abandoned run), so our session is one victim among many. This service's own session is sampled BESIDE the server-wide view,
/// matched by application name and client host: <c>ASYNC_NETWORK_IO</c> there means the instance was waiting on this service's
/// client.</para>
/// </summary>
public static class StallWaitProbePolicy
{
    /// <summary>
    /// How far into a collector's own wall-clock budget the probe fires, as a fraction of that budget. A fraction because the
    /// shipped budgets differ by 5x (120 s on <c>procedure_stats</c> / <c>query_stats</c> / <c>plan_correction</c>, 600 s on
    /// <c>query_store</c>) and a fixed number either fires on the other's healthy runs or never fires inside its stalls.
    /// Healthy runs of the collectors that abandon finish far inside 30 s, and the observed stall is a steady state of minutes, so
    /// firing at a quarter lands well inside it with room left for <see cref="HardBudget"/> (see <see cref="FitsUnderBudget"/>).
    /// </summary>
    public const double TriggerFractionOfBudget = 0.25;

    /// <summary>
    /// The delivered-throughput floor, in bytes per second, under which an in-flight read counts as the measured signature rather
    /// than a big query making honest progress. It sits well above the abandoned rates and well below the successful medians
    /// (#2880 throughput table). Throughput alone is NOT sufficient: slow successful runs overlap the abandoned band but are also
    /// SHORT, so <see cref="Decide"/> requires the elapsed floor as well.
    /// </summary>
    public const long ThroughputFloorBytesPerSecond = 1_048_576;

    /// <summary>
    /// The probe's whole-operation ceiling: connect, execute, read, and give up. One shot gets this long and is then abandoned as
    /// <see cref="OutcomeConnectTimedOut"/> or <see cref="OutcomeQueryTimedOut"/> depending on the phase.
    /// Sized so the watchdog cannot outlive the stall it explains (#2880): on the 120 s budget, firing at 30 s leaves 90 s.
    /// <see cref="FitsUnderBudget"/> states that as arithmetic, so raising this past its headroom fails a test. A few in-memory DMV
    /// reads cost far less than this on a degraded instance, so it is a ceiling for an instance that has stopped answering.
    /// </summary>
    public static readonly TimeSpan HardBudget = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Command timeout for the probe query, in seconds: half of <see cref="HardBudget"/>, so the query has its own ceiling where a
    /// provider honours its timeout over a cancellation token and budget remains for the connect phase.
    ///
    /// <para>There is no connect override. The probe uses the monitored server's OWN connection string, so it draws on the same pool
    /// instead of standing up a second one whose idle connections would outlive every probe. Its connect is bounded by
    /// <see cref="HardBudget"/>'s token, so the recorded <c>connect_ms</c> measures time-to-usable-connection, not a fresh login.</para>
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
    /// The probe could not get a usable connection, for a reason that was not its own deadline: a refused login, an exhausted pool,
    /// a network error. Expected, not an error: whether a connection can be obtained mid-stall is what #2880 says is unknown, so it
    /// is stored as a measurement rather than logged as a fault.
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
    /// Whether an in-flight server-scoped read has earned one out-of-band sample (#2880).
    ///
    /// <para>The condition is elapsed-past-the-floor AND delivering below the floor rate. Neither works alone: every abandoned run is
    /// long, but so is every legitimately large one, and every abandoned run is slow, but successful runs can be slow too (they are
    /// short). See <see cref="TriggerFractionOfBudget"/> and <see cref="ThroughputFloorBytesPerSecond"/>.</para>
    ///
    /// <para>Terminal silence (<see cref="StallProbeObservation.LastReadMs"/>, <see cref="StallProbeObservation.TerminalSilenceMs"/>)
    /// is stored but never consulted. The measured failure streams SLOWLY and the last row lands as the budget fires, so a gate on
    /// the reader going quiet would never fire on the actual defect. A delivered-and-hung stream still fires because it is also slow.</para>
    ///
    /// <para>A read that has delivered nothing measurable (<c>-1</c> bytes, the reader not yet created, still inside
    /// <c>ExecuteReaderAsync</c>) fires: a read still executing a quarter into its budget is worth a sample.</para>
    ///
    /// <para>Design bound: this is asked ONCE, at the trigger, because <see cref="StallProbeArm"/> is one-shot. A read that looks
    /// healthy at the trigger and degrades afterwards is never sampled, pinned in
    /// <c>StallWaitProbePolicyTests.TheArm_HealthyAtTheTrigger_IsNeverReconsidered_ByDesign</c>. The measured failure is uniformly
    /// slow, and it is already visible before the run, so re-evaluating would buy coverage of an unobserved shape at the price of
    /// the watchdog that keeps looking at a struggling target (#2880's first constraint).</para>
    /// </summary>
    /// <param name="engine">
    /// The target's engine. PostgreSQL never fires: <see cref="QueryText"/> is T-SQL over <c>sys.dm_os_*</c> and would fail in the
    /// parser. Gated here so the engine seam is pinnable (#2213).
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
    /// The server-wide sample, as one result set of at most <see cref="TopWaitTypeCount"/> rows.
    ///
    /// <para>Six in-memory DMV reads and no temp table: the instance may be stalled ON tempdb or IO, and creating an object there
    /// for a diagnostic makes the watchdog the second problem. The reads are <c>sys.dm_os_schedulers</c>,
    /// <c>sys.dm_os_waiting_tasks</c> twice (totals and ranking, each joined to <c>sys.dm_exec_sessions</c>), and
    /// <c>sys.dm_exec_sessions</c> with <c>sys.dm_exec_requests</c> twice for this service's own session. All are bounded by
    /// <see cref="HardBudget"/>.</para>
    ///
    /// <para>Two things do not rank, and both are counted. Waits held by background system sessions (<c>is_user_process = 0</c>)
    /// are left out because a thread parked for weeks cannot explain a stall (#5097). A session the DMV cannot show counts as a user
    /// session (<c>ISNULL(es.is_user_process, 1) = 1</c>), so the degraded case is the unfiltered ranking. The second exclusion is by
    /// wait TYPE, the shared <c>IgnoredWaitDefaults.All</c> set (#5267) plus any type matching <c>%SP_SERVER_DIAGNOSTICS%</c>: the
    /// availability-group health check runs <c>sp_server_diagnostics</c> on an ordinary connection, and its
    /// <c>PREEMPTIVE_SP_SERVER_DIAGNOSTICS</c> wait once named the top wait for a stall it could not have caused (#10021). The
    /// shared set itself is unchanged because it feeds wait statistics in both products. It holds none of the starvation, lock,
    /// latch or IO waits. It does hold a few XE-target and cluster-API waits, which do not block this service's collector, and when
    /// this service's OWN collector is stuck in one it is still named in the 'ours' tail. The list is rendered into the text on first
    /// read, sorted ordinally, each name checked against <c>^[A-Z0-9_]+$</c>, and a failing name fails the probe
    /// (<c>QUERY_FAILED</c>), not the policy. The match is on the wait name alone because a session-text join costs more than the
    /// probe may spend. The totals (<c>all_waiting_tasks</c>, <c>distinct_wait_types</c>) stay unfiltered. A task is counted in
    /// <c>background_waiting_tasks</c> / <c>background_wait_types</c> or <c>idle_waiting_tasks</c> / <c>idle_wait_types</c>, never
    /// both. The scheduler aggregate, the primary starvation evidence, is untouched.</para>
    ///
    /// <para>This service's own session is sampled beside the server-wide view by program and host name, not session id
    /// (<c>collection_log.target_session_id</c> is unusable). The probe connection shares the collector connection's application
    /// name and client host, so <c>APP_NAME()</c> and <c>HOST_NAME()</c> match its sessions. <c>collector_sessions</c> counts every
    /// distinct matching session with a request, apart from the single oldest request that supplies the wait columns. Limits: two
    /// services on one client host monitoring one server share both names, and a concurrent second reader on the same target (the
    /// Query Store backfill) can supply the oldest request. The summary says "oldest of N" when N is above one.</para>
    ///
    /// <para><c>OUTER APPLY</c> so the result set has a row even when nothing is waiting: an instance slow to produce rows and
    /// waiting on nothing is a finding the probe must return, not lose.</para>
    ///
    /// <para><c>COUNT_BIG</c> throughout per <c>CONTRIBUTING.md</c>'s function rule, wrapped in <c>CONVERT(integer, …)</c> where the
    /// destination is <c>integer</c> (the <see cref="SessionSummaryStatsCollector"/> pattern).</para>
    /// </summary>
    public static string QueryText => RenderedQuery.Value;

    /// <summary>
    /// Renders the text on first read of <see cref="QueryText"/>, not when <see cref="StallWaitProbePolicy"/> loads. A static field
    /// would run <see cref="BuildQueryText"/> in the type initialiser, and a bad entry in the shared idle list would make every
    /// member (<see cref="HardBudget"/>, <see cref="Decide"/>, <see cref="Outcomes"/>) throw <c>TypeInitializationException</c>.
    /// Here it surfaces only inside the probe's own try block (<c>StallWaitProbeRunner.RunAsync</c>'s catch) and is recorded as
    /// <c>QUERY_FAILED</c> with the builder's message, since <see cref="Lazy{T}"/> rethrows the original exception.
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
    /// Folds <see cref="QueryText"/>'s result set into one <see cref="StallWaitSample"/>, or <c>null</c> when it does not describe a
    /// live instance (no row, or zero <c>VISIBLE ONLINE</c> schedulers), which the caller records as <see cref="OutcomeNoSample"/>.
    /// The scheduler and total figures repeat on every row, so they are taken from the first row.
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
    /// Renders the sampled wait types as one line, <c>TYPE:Nx/Mms</c> per entry, semicolon separated, capped at
    /// <see cref="WaitSummaryMaxLength"/>. It carries the BREADTH the queryable columns cannot, and nothing keys on parsing it.
    ///
    /// <para>The tail is reserved first and the cap never cuts it: <c>excluded from ranking: background N tasks/M types; idle K
    /// tasks/J types; ours: WAIT Xms (last L)</c>. <c>ours: running (last L)</c> while the request has no current wait,
    /// <c>ours (oldest of N)</c> when several sessions match, <c>ours: not visible</c> when none does. The top entries fill what
    /// remains, whole entries only. The tail's worst case fits the cap.</para>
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
