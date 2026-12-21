/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The one width of the liveness-touch guard, shared by every <c>last_seen</c> touch the Query Store fetch
/// probe issues: <see cref="QueryStorePlanMap.TouchAndProbeSql"/>'s <c>touched</c> CTE, that statement's
/// <c>dim_touch</c>, and the two sites of <see cref="QueryStoreTextStore.TouchSeenSql"/>.
///
/// <para><b>One constant</b>, so the map row and the dimension row cannot age out at different times.
/// <c>QueryStoreTouchGuardSingleSourceTests</c> pins the width's relation to its margin.</para>
///
/// <para><b>A per-row predicate.</b> A row that keeps being referenced has its stamp refreshed at least once per guard window.
/// Orphaning content needs a stamp as stale as the GC horizon. A wider guard reduces writes, not examinations: the verdict
/// <c>SELECT</c> joins the whole batch regardless of this predicate.</para>
///
/// <para><b>Derived from the margin, not the horizon.</b> <c>DarlingRetention.ComputeMapCutoff</c> prunes the map at
/// <c>now - (widestFactRetention + PruneMarginDays)</c> and <c>ComputeDimensionCutoff</c> at
/// <c>now - (widestFactRetention + ChunkIntervalDays + 1)</c>. The retention term is the operator's and varies, the margin is
/// reserved for this guard's staleness. So the width is a share of the margin and does not scale with retention.</para>
///
/// <para>It uses the TIGHTEST margin among the tables this touch writes, see <see cref="StampSkewMarginDays"/>.</para>
/// </summary>
public static class QueryStoreLivenessTouchGuard
{
    /// <summary>
    /// The allowance the guard's staleness is sized against, in days: the SMALLEST <c>PruneMarginDays</c> of any table whose
    /// <c>last_seen</c> this guard's touch writes, so one shared width is safe on all of them. A conservative proxy for the room
    /// actually available.
    ///
    /// <para><b>Inclusion criterion.</b> A table contributes a term exactly when the touch writes its <c>last_seen</c>:
    /// <c>query_store_plan_map</c> and <c>query_plan_dim</c> (<see cref="QueryStorePlanMap.TouchAndProbeSql"/>) and
    /// <c>query_store_text_seen</c> (<see cref="QueryStoreTextStore.TouchSeenSql"/>, term <see cref="QueryStoreTextStore.PruneMarginDays"/>).
    /// It is NOT every table with a <c>PruneMarginDays</c>.
    /// <c>QueryStoreTouchGuardSingleSourceTests</c> checks the value, not the membership.</para>
    ///
    /// <para><b>Proxy.</b> <c>PruneMarginDays</c> is the map's margin only while <c>ComputeMapCutoff</c>'s coupled arm wins. With
    /// the plan-content knob enabled (default 21) the knob is the map's cutoff. Across shipped retention the least room is TWO days
    /// (retention 1, knob off), 21 in the default configuration, so the one-day anchor keeps the guard inside it by a factor of two.</para>
    ///
    /// <para><c>query_plan_dim</c> needs no term: its room is <c>ChunkIntervalDays + 1</c> in <c>DarlingRetention.ComputeDimensionCutoff</c>, and
    /// <see cref="QueryStorePlanMap.MarginOrderingHolds"/> pins <c>PruneMarginDays &lt; ChunkIntervalDays + 1</c>.</para>
    ///
    /// <para><see cref="PgStatementText.PruneMarginDays"/> is excluded. <see cref="PgStatementText"/> has no guard site: its conflict arm
    /// advances <c>last_seen</c> under a monotonicity guard, and its margin keeps text outliving statistics rows, a different job. No
    /// test covers the exclusion.</para>
    /// </summary>
    public const int StampSkewMarginDays =
        QueryStorePlanMap.PruneMarginDays < QueryStoreTextStore.PruneMarginDays
            ? QueryStorePlanMap.PruneMarginDays
            : QueryStoreTextStore.PruneMarginDays;

    /// <summary>The same margin in hours, which is the unit the guard is expressed in.</summary>
    public const int StampSkewMarginHours = StampSkewMarginDays * 24;

    /// <summary>
    /// What share of <see cref="StampSkewMarginHours"/> the guard may consume, as a divisor.
    ///
    /// <para><b>Chosen, not measured.</b> Any value from 1 to <see cref="StampSkewMarginHours"/> stays inside the margin. The divisor
    /// trades write volume against stamp freshness: <c>last_seen</c> is indexed, so every touch is a non-HOT update. At the old
    /// 6-hour guard (#4250) the plan map and text tables took about 3.9 M touches a day, roughly 13.5% of one store's WAL.</para>
    ///
    /// <para>Half leaves 2x headroom inside the one-day margin for cadence, clock skew and a late sweep, and 4x against the
    /// worst-case two-day room.</para>
    /// </summary>
    public const int MarginShareDivisor = 2;

    /// <summary>
    /// The guard width in hours: <see cref="StampSkewMarginHours"/> divided by <see cref="MarginShareDivisor"/>.
    /// <see cref="GuardStaysInsideStampSkewMargin"/> refuses a divisor that does not divide the margin cleanly.
    /// </summary>
    public const int GuardHours = StampSkewMarginHours / MarginShareDivisor;

    /// <summary>
    /// The SQL fragment every guard site interpolates. Plural unconditionally: PostgreSQL accepts <c>interval '1 hours'</c>.
    /// </summary>
    public static readonly string GuardInterval =
        "interval '" + GuardHours.ToString(CultureInfo.InvariantCulture) + " hours'";

    /// <summary>
    /// The invariant the derivation has to satisfy: the guard is at least an hour, fits inside <see cref="StampSkewMarginHours"/>,
    /// and <see cref="MarginShareDivisor"/> divides the margin exactly. A function, like <see cref="QueryStorePlanMap.MarginOrderingHolds"/>,
    /// so a change to a prune margin or the divisor fails a test.
    /// </summary>
    public static bool GuardStaysInsideStampSkewMargin() =>
        GuardHours >= 1
        && GuardHours * MarginShareDivisor == StampSkewMarginHours;
}
