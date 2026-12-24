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
/// The one guard width for every <c>last_seen</c> touch by the Query Store fetch probe
/// (<see cref="QueryStorePlanMap.TouchAndProbeSql"/> and <see cref="QueryStoreTextStore.TouchSeenSql"/>), so map and
/// dimension rows cannot age out apart. <c>QueryStoreTouchGuardSingleSourceTests</c> pins it against its margin.
///
/// <para>A referenced row is restamped once per window, and orphaning needs a stamp as old as the GC horizon. The width is
/// a share of the prune margin, not of retention, using the tightest margin among the tables written
/// (<see cref="StampSkewMarginDays"/>).</para>
/// </summary>
public static class QueryStoreLivenessTouchGuard
{
    /// <summary>
    /// The smallest <c>PruneMarginDays</c> of any table whose <c>last_seen</c> this touch writes, so one width is safe on all.
    ///
    /// <para>The touch writes <c>query_store_plan_map</c>, <c>query_plan_dim</c> and <c>query_store_text_seen</c>. Tests check the
    /// value, not the membership. <c>query_plan_dim</c> needs no term, because
    /// <see cref="QueryStorePlanMap.MarginOrderingHolds"/> pins <c>PruneMarginDays &lt; ChunkIntervalDays + 1</c>.
    /// <see cref="PgStatementText.PruneMarginDays"/> is excluded: it has no guard site.</para>
    ///
    /// <para>With the plan-content knob on, the knob is the map's cutoff. The least room across shipped retention is two days,
    /// so the one-day anchor keeps a factor of two.</para>
    /// </summary>
    public const int StampSkewMarginDays =
        QueryStorePlanMap.PruneMarginDays < QueryStoreTextStore.PruneMarginDays
            ? QueryStorePlanMap.PruneMarginDays
            : QueryStoreTextStore.PruneMarginDays;

    /// <summary>The same margin in hours, which is the unit the guard is expressed in.</summary>
    public const int StampSkewMarginHours = StampSkewMarginDays * 24;

    /// <summary>
    /// The share of <see cref="StampSkewMarginHours"/> the guard may use, as a divisor. It trades write volume for stamp
    /// freshness, since <c>last_seen</c> is indexed and every touch is a non-HOT update (#4250). Half keeps headroom in the
    /// margin for cadence, clock skew and a late sweep.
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
