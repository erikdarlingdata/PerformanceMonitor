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
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The Poison Wait alert's threshold shape, shared by both engines (#3539), plus the SQL Server evaluation that
/// consumes it. <see cref="PostgresAlertEvaluator.EvaluatePoisonWait"/> is the PostgreSQL half, and its three
/// constants alias the ones here so the engines cannot drift.
/// <para>One shape because "Poison Wait" is one alert name on both engines: one
/// <see cref="IAlertEngineSettings.PoisonWaitEnabled"/> switch, one mute key, one history filter. Presence-flat
/// CRITICAL on one row's avg-ms-per-wait crossing 500 ms pages on a single slow wait and misses a THREADPOOL storm of
/// thousands of short waits, so both engines grade accumulated wait over a window (#2711, #3539).</para>
/// <para>The bars sit about two orders of magnitude above the worst healthy window measured on each engine (#2711,
/// #3539). Rows with <c>delta_wait_time_ms &gt; 0</c> and <c>delta_waiting_tasks = 0</c> (a task still waiting across
/// the interval boundary) are summed.</para>
/// <para>No engine-specific reason to diverge was found, so the constants are shared and not merely equal. THREADPOOL,
/// RESOURCE_SEMAPHORE and RESOURCE_SEMAPHORE_QUERY_COMPILE share the PostgreSQL pair's trait (near-zero when healthy).
/// A wait type that needs its own bar gets its own documented constant here.</para>
/// </summary>
public static class PoisonWaitEvaluator
{
    /// <summary>
    /// The evaluation window on both engines. The read sums every collector delta whose collection_time falls inside
    /// it, and the evaluator divides by the window's wall clock, so partial coverage (service just started, collector
    /// gap) undercounts and under-fires, the right direction for an alert that pages.
    /// </summary>
    public const int WindowMinutes = 10;

    /// <summary>The window as milliseconds — the denominator every "average waiters" figure divides by.</summary>
    public const double WindowMs = WindowMinutes * 60_000.0;

    /// <summary>
    /// Warning fires when accumulated wait averages one task (SQL Server) or backend (PostgreSQL) continuously stuck
    /// across the whole window: 600 seconds of wait per 10 minutes.
    /// <para>Calibration (#2711 PostgreSQL, #3539 SQL Server): the worst healthy baselines measured sit about two orders
    /// of magnitude below this bar. These waits are near-zero when healthy, and a full task pinned for ten straight
    /// minutes is categorically not that.</para>
    /// <para>Defined once as <c>FindingPageFloor.WaitProfileAvgWaitersFloor</c> (PerformanceMonitor.Analysis), because the
    /// analysis findings' page floor must be this same bar and Analysis cannot reference this assembly (#7084).</para>
    /// </summary>
    public const double WarningAvgWaiters = PerformanceMonitor.Analysis.FindingPageFloor.WaitProfileAvgWaitersFloor;

    /// <summary>
    /// Critical at ten tasks/backends continuously stuck on average: a contention collapse where the pile-up itself
    /// throttles throughput. Same figure on both engines.
    /// </summary>
    public const double CriticalAvgWaiters = 10.0;

    /// <summary>
    /// The wait types the SQL Server alert watches, in the store's spelling. All three are near-zero when healthy, so
    /// one accumulation bar fits them.
    /// </summary>
    public static readonly IReadOnlyList<string> SqlServerWaitTypes = new[]
    {
        "THREADPOOL",
        "RESOURCE_SEMAPHORE",
        "RESOURCE_SEMAPHORE_QUERY_COMPILE",
    };

    /// <summary>Accumulated wait normalized to the window: "how many were continuously stuck, on average".</summary>
    public static double AvgWaiters(long accumulatedWaitMs) => accumulatedWaitMs / WindowMs;

    /// <summary>
    /// The shared grade: null under the Warning bar, Warning at or above it, Critical at or above
    /// <see cref="CriticalAvgWaiters"/>. Exactly-at fires and one millisecond below does not, the PostgreSQL
    /// evaluator's boundary rule pinned against the same figures.
    /// </summary>
    public static AlertSeverityLevel? Grade(long accumulatedWaitMs)
    {
        var avgWaiters = AvgWaiters(accumulatedWaitMs);
        if (avgWaiters < WarningAvgWaiters)
        {
            return null;
        }

        return avgWaiters >= CriticalAvgWaiters ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning;
    }

    /// <summary>
    /// One SQL Server poison wait type over the bar, with the figures and prose the engine fires with. The strings live
    /// here so the two engines' "Poison Wait" alerts read alike (same clauses, order and units), with only the noun
    /// differing (a SQL Server "task" waits for a worker or a memory grant, a PostgreSQL "backend" waits on a page).
    /// </summary>
    /// <param name="WaitType">The wait type, as the mute-rule and history dimension.</param>
    /// <param name="Severity">Warning or Critical per <see cref="Grade"/>.</param>
    /// <param name="AccumulatedWaitMs">The window's summed wait, the numeric history value (ms, the history formatter's
    /// unit for this metric).</param>
    /// <param name="AccumulatedWaits">Waits completed inside the window, display only.</param>
    /// <param name="AvgWaiters">The normalized figure the bars are stated in.</param>
    /// <param name="BreachedAvgWaiters">Whichever bar was crossed, so the threshold text names it.</param>
    /// <param name="NewestCollectionTime">For the #2704 guard, the collector's clock.</param>
    public sealed record SqlServerFinding(
        string WaitType,
        AlertSeverityLevel Severity,
        long AccumulatedWaitMs,
        long AccumulatedWaits,
        double AvgWaiters,
        double BreachedAvgWaiters,
        DateTime NewestCollectionTime)
    {
        /// <summary>Whole seconds of wait — the unit the prose speaks in.</summary>
        public long AccumulatedSeconds => AccumulatedWaitMs / 1000;

        /// <summary>The per-type clause of the alert's CurrentValue: "THREADPOOL (612s in 10m)".</summary>
        public string CurrentValueClause => string.Create(CultureInfo.InvariantCulture,
            $"{WaitType} ({AccumulatedSeconds:N0}s in {WindowMinutes}m)");

        /// <summary>The bar that was crossed, in the PostgreSQL twin's exact clause order.</summary>
        public string ThresholdValue => string.Create(CultureInfo.InvariantCulture,
            $"{BreachedAvgWaiters * WindowMinutes * 60:N0}s accumulated over {WindowMinutes}m "
            + $"(an average of {BreachedAvgWaiters:0.#} {(BreachedAvgWaiters == 1 ? "task" : "tasks")} continuously waiting)");

        /// <summary>The numeric twin of <see cref="ThresholdValue"/>: the breached bar as milliseconds.</summary>
        public double NumericThresholdValue => BreachedAvgWaiters * WindowMs;

        /// <summary>
        /// The toast/one-line body, server-name prefix excluded per the engine's contract. The remedy is not appended,
        /// unlike the PostgreSQL finding's ShortMessage: Lite renders this as a tray balloon, which truncates, so the
        /// remedy rides in the detail item.
        /// </summary>
        public string ShortMessage => string.Create(CultureInfo.InvariantCulture,
            $"[{WaitType}] {AccumulatedSeconds:N0}s of wait accumulated in the last {WindowMinutes} minutes "
            + $"across {AccumulatedWaits:N0} waits. On average {AvgWaiters:N1} {(AvgWaiters == 1 ? "task" : "tasks")} continuously stuck");
    }

    /// <summary>
    /// The SQL Server Poison Wait evaluation: one finding per wait type over the bar, worst first (severity, then
    /// accumulated wait). Pure, like <see cref="PostgresAlertEvaluator.EvaluatePoisonWaits"/>: the engine owns the active
    /// flag, the cooldown and the #2704 guard.
    /// <para>Per wait type, not summed: THREADPOOL (worker starvation), RESOURCE_SEMAPHORE (memory-grant queueing) and
    /// RESOURCE_SEMAPHORE_QUERY_COMPILE (compile-memory queueing) are different incidents with different remedies. Two
    /// types each just under the bar do not fire, as in the PostgreSQL twin.</para>
    /// <para>An empty input is both the healthy case and the collector-silent case. The engine tells them apart (it has
    /// the list and <see cref="PoisonWaitAccumulation.ObservedIntervals"/>), and this function only says what is over
    /// the bar.</para>
    /// </summary>
    public static List<SqlServerFinding> EvaluateSqlServer(IReadOnlyList<PoisonWaitAccumulation>? rows)
    {
        var findings = new List<SqlServerFinding>();
        if (rows is null)
        {
            return findings;
        }

        foreach (var row in rows)
        {
            var finding = EvaluateSqlServer(row);
            if (finding is not null)
            {
                findings.Add(finding);
            }
        }

        findings.Sort((a, b) =>
        {
            var bySeverity = b.Severity.CompareTo(a.Severity);
            return bySeverity != 0 ? bySeverity : b.AccumulatedWaitMs.CompareTo(a.AccumulatedWaitMs);
        });
        return findings;
    }

    /// <summary>One wait type against the shared bars; null when under the Warning bar.</summary>
    public static SqlServerFinding? EvaluateSqlServer(PoisonWaitAccumulation row)
    {
        ArgumentNullException.ThrowIfNull(row);

        var severity = Grade(row.AccumulatedWaitMs);
        if (severity is null)
        {
            return null;
        }

        return new SqlServerFinding(
            row.WaitType,
            severity.Value,
            row.AccumulatedWaitMs,
            row.AccumulatedWaits,
            AvgWaiters(row.AccumulatedWaitMs),
            severity == AlertSeverityLevel.Critical ? CriticalAvgWaiters : WarningAvgWaiters,
            row.NewestCollectionTime);
    }

    /// <summary>
    /// The SQL Server sibling of <see cref="PostgresAlertEvaluator.PoisonWaitRemedyFor"/>: the three poison types all
    /// present as "everything got slow at once" with different fixes, so the alert carries the fix. Matched
    /// case-insensitively, since the store spells them upper-case but a mute rule or hand-typed filter may not.
    /// </summary>
    public static string SqlServerRemedyFor(string? waitType) => waitType?.ToUpperInvariant() switch
    {
        "THREADPOOL" => "Tasks are queueing for a worker thread. The server has run out of workers, usually "
            + "because blocking or parallelism is holding the ones it has. Look at the blocking and active-query "
            + "snapshots for this window before touching max worker threads; adding workers to a blocked pile "
            + "adds to the pile.",
        "RESOURCE_SEMAPHORE" => "Queries are queueing for memory grants. The grants in flight have consumed the "
            + "query memory budget and new queries wait for one to finish. Look at the memory-grant snapshots "
            + "for the largest requested grants and the plans that asked for them (sorts, hashes, "
            + "over-estimated row counts).",
        "RESOURCE_SEMAPHORE_QUERY_COMPILE" => "Queries are queueing for compile memory. Too many large plans are "
            + "compiling at once, typically a burst of non-parameterized or freshly-evicted statements. Look at "
            + "the compile and recompile rates and at the statement shapes that are compiling in this window.",
        _ => "Sample the active-query snapshots for the sessions in this wait type.",
    };
}
