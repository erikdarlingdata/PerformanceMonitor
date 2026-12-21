/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The explicit command deadlines for the viewer's store reads (#2874). Npgsql's undocumented 30 s default was chosen by
/// nobody and is the defect class behind #2810, #2871 and #2796: exceeding it surfaces as
/// <c>Exception while reading from stream</c>, which reads as a network fault rather than a deadline.
///
/// <para>Three regimes. Interactive and background-refresh reads are one regime: the timers call the same
/// <c>ViewerDataService</c> methods a user gesture calls, so the command site cannot tell them apart. The command plane sits
/// inside an orchestration budget, and the connect-time gate runs before the window is usable and swallows its own failures.</para>
///
/// <para>Export is not a regime: <c>PerformanceMonitor.Ui.DataGridExport</c> is synchronous, store-unaware and formats rows a
/// loaded tab already holds. Long operations a user waits minutes for (snapshot_now, analyze_now, Get Actual Plan, and purge_now
/// since #4825) are commands on the command plane, not reads.</para>
///
/// <para>None of these is <c>StorageCommandDeadlines.McpReadSeconds</c>. That 30 s rests on an unbounded permit pool and a worst
/// read of 685 ms. The viewer's worst read is 3.0 s against a scarcer permit (<see cref="ViewerStorePool.MaxPoolSize"/>), and
/// one control fans out to ten concurrent reads, so slower reads against scarcer permits land below 30 s.</para>
/// </summary>
public static class ViewerCommandDeadlines
{
    /// <summary>
    /// The deadline for an interactive or refresh store read issued alone. It is the whole budget, since nothing encloses these
    /// reads (the viewer is a WPF <c>WinExe</c> with no request timeout). The regime is decided per command site, not per file.
    ///
    /// <para>ABOVE the measured worst case: <c>TopQueriesSql</c> cold took 588 ms on the 1-hour preset, 1.12 s on 7 days and 3.01 s
    /// on a 30-day custom range, on a store seeded to production density across the full 30-day retention. Fifteen seconds is 5x
    /// the worst.</para>
    ///
    /// <para>BELOW the point where a stalled read is worse than a failed one. A stalled read holds one of the store pool's permits
    /// (<see cref="ViewerStorePool.MaxPoolSize"/>) and starves the sidebar freshness dots, the alert poll and every other panel.
    /// Fifteen seconds is half the inherited 30 s, and the auto-refresh timer retries a failed panel anyway (#2882, #2888).</para>
    ///
    /// <para>A read that cannot get a permit never reaches this deadline. It waits <c>ConnectionTimeoutSeconds</c> (default 5) and
    /// fails with Npgsql's pool-exhaustion message (#3016). <c>ViewerCommandTimeoutTests</c> holds every literal fan-out width at or
    /// under <see cref="MeasuredFanOutWidth"/>.</para>
    ///
    /// <para>This value bounds a read issued ALONE (#3004). Ten concurrent 30-day reads took 24.4-64.1 s each against 3.01 s solo, so
    /// a ten-wide batch cannot finish under it. A read in a fan-out takes <see cref="FanOutReadSeconds"/>.</para>
    ///
    /// <para>The managed viewer role's <c>statement_timeout</c> is 60 s (#4442). This client deadline stays below it because the
    /// permit argument is the tighter bound, so a user sees the client timeout, not the server's <c>57014</c>.</para>
    /// </summary>
    public const int InteractiveReadSeconds = 15;

    /// <summary>
    /// The per-lane contention allowance a concurrent read gets on top of <see cref="InteractiveReadSeconds"/>, and the only
    /// number here derived from a CONCURRENT measurement.
    ///
    /// <para>#2901's rig (production-density store across 30-day retention) measured ten concurrent 30-day reads at 24.4-64.1 s
    /// each. A deadline has to cover the worst: 64.1 / 10 = 6.41 s per lane, rounded UP to 7 so rounding does not fail a legitimate
    /// panel. At ten lanes that is 70 s.</para>
    ///
    /// <para>Per lane, not one wider constant, because a number big enough for ten lanes would give 70 s to a read with no
    /// contention. Nothing enclosing this is smaller: the timers' fan-outs are single-flight (<c>_isRefreshing</c> in
    /// <see cref="CorrelatedTimelineLanesControl"/>, #2907), so a read outliving its tick is not joined by the next.</para>
    /// </summary>
    public const int FanOutLaneSeconds = 7;

    /// <summary>
    /// The width <see cref="FanOutLaneSeconds"/> was measured at, the widest fan-out priced from data. It equals
    /// <see cref="ViewerSettings.ManagedMaxPoolSize"/> because ten permits bounded #2901's rig, but the two are separate facts
    /// named apart so a sweep at another width can move one without the other (#3016). Exceeding ten needs the width sweep #3004 asked for.
    /// </summary>
    public const int MeasuredFanOutWidth = ViewerSettings.ManagedMaxPoolSize;

    /// <summary>
    /// The deadline for a read issued as one of <paramref name="concurrentReads"/> reads running together, covering contention
    /// with its siblings. Priced against the pool this seat has (<see cref="ViewerStorePool.MaxPoolSize"/>), because the managed
    /// constant is a guess on a bring-your-own store (#3016). Floored at <see cref="InteractiveReadSeconds"/>, so it never
    /// grants less than a solo read.
    /// </summary>
    public static int FanOutReadSeconds(int concurrentReads) =>
        FanOutReadSeconds(concurrentReads, ViewerStorePool.MaxPoolSize);

    /// <summary>
    /// The same ceiling against an EXPLICIT pool size, so tests can pin the derivation at pool sizes this machine is not set to.
    ///
    /// <para>The smaller of two ceilings bounds the lane count. PERMITS (<paramref name="maxPoolSize"/>): an eleventh read against
    /// ten connections waits on <c>ConnectionTimeoutSeconds</c> for a slot, which a deadline cannot help. MEASUREMENT
    /// (<see cref="MeasuredFanOutWidth"/>): <see cref="FanOutLaneSeconds"/> is one division of a batch measured ten wide, so a wider
    /// pool would multiply an allowance nothing has measured (100 permits would read 700 s). <c>ViewerReadFanOut</c> holds the
    /// CONCURRENCY to the same bound (#3016).</para>
    /// </summary>
    public static int FanOutReadSeconds(int concurrentReads, int maxPoolSize)
    {
        var permits = Math.Max(1, maxPoolSize);
        var priced = Math.Min(permits, MeasuredFanOutWidth);
        var lanes = Math.Clamp(concurrentReads, 1, priced);

        return Math.Max(InteractiveReadSeconds, FanOutLaneSeconds * lanes);
    }

    /// <summary>
    /// What every interactive command site stamps: <see cref="FanOutReadSeconds"/> for the width the enclosing fan-out declared
    /// through <see cref="ViewerReadFanOut"/>, else <see cref="InteractiveReadSeconds"/>.
    ///
    /// <para>Read at command construction, when the width is already in the task's execution context, and frozen onto that
    /// command. Sites use it uniformly, even where no fan-out reaches them, so a future <c>Task.WhenAll</c> over any of them is
    /// bounded when written. <c>ViewerCommandTimeoutTests</c> pins the uniformity.</para>
    /// </summary>
    public static int CurrentInteractiveReadSeconds => FanOutReadSeconds(ViewerReadFanOut.CurrentWidth);

    /// <summary>
    /// #8549: the deadline for the Query Store interval-table read of the grid and the slicer, whose cold first run is long. On the
    /// larger field store a cold 30-day read took 15.3 s (1.8 s warm), missed <see cref="InteractiveReadSeconds"/>, and the Viewer
    /// then paid 11 s more for the raw-history fallback. This lets a cold table read under about 22 s answer from the table. Only
    /// the two table statements take it. It stays under the managed store's 60 s server ceiling.
    /// </summary>
    public const int QueryStoreTableReadSeconds = 25;

    /// <summary><see cref="QueryStoreTableReadSeconds"/>, or the fan-out deadline <see cref="CurrentInteractiveReadSeconds"/> when a declared
    /// fan-out grants more, so this read never gets less time than any other interactive read in the same scope.</summary>
    public static int CurrentQueryStoreTableReadSeconds => Math.Max(QueryStoreTableReadSeconds, CurrentInteractiveReadSeconds);

    /// <summary>
    /// The store-service command plane: the three commands in <c>ViewerDataService.Commands.cs</c> (enqueue, poll, delete).
    ///
    /// <para>ABOVE the worst case: the poll is a single-row primary-key lookup on <c>config_command</c> (3.9 ms cold), and the
    /// enqueue and delete are single-row writes on that table. The delete removes a DPAPI credential-bearing <c>args_json</c> row
    /// after a <c>test_connect</c> and should not give up early.</para>
    ///
    /// <para>BELOW the budget it shares: <c>PollCommandResultAsync</c> loops until <c>DefaultCommandTimeout</c> or
    /// <c>ImperativeCommandTimeout</c>, checked only BETWEEN iterations, so a read with no deadline of its own can overshoot the
    /// loop's budget by Npgsql's 30 s. At this value the loop's budget is the binding one. Too short and the poll throws where the
    /// caller expects null and shows "still running".</para>
    /// </summary>
    public const int CommandPlaneSeconds = 5;

    /// <summary>
    /// The connect-time gate: <c>ReadOnlyProbeSql</c> in <c>DetectReadOnlyAsync</c> and <c>StoreSchemaProbeSql</c> in
    /// <c>GetStoreSchemaVersionAsync</c>.
    ///
    /// <para>ABOVE the worst case, which does not grow with the store: both read <c>information_schema</c> /
    /// <c>has_table_privilege</c> only. The schema probe took 79 ms cold on the seeded rig above.</para>
    ///
    /// <para>BELOW where startup hangs. These are the first two statements after connect, in <c>MainWindow.OnLoaded</c>, before
    /// any timer starts and with no splash. Ten seconds is twice the default connect budget and well under its ceiling.</para>
    ///
    /// <para>Both probes CATCH their own failures: <c>GetStoreSchemaVersionAsync</c> fails open (null) and
    /// <c>DetectReadOnlyAsync</c> fails safe (records read-only). A blown deadline therefore raises nothing and silently
    /// MIS-CLASSIFIES the store, hiding every write affordance on a writable one. A visible, reconnectable mis-classification beats
    /// a startup that never finishes.</para>
    /// </summary>
    public const int ConnectGateSeconds = 10;
}
