/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Bounds how far back an incremental collector catches up after an outage (#1556, #2102). A stale watermark
/// is floored to <c>now - 1h</c> by <see cref="ClampCatchup"/>. The per-database query_store query aggregates the
/// whole window before TOP or the byte budget can bound it, so its cost grows with window width, and a wider window
/// after a missed cycle timed out again. Anything older is the backfill worker's job (#2022, #2058).
///
/// <para>Scoped to exactly one collector, query_store's per-database cutoff. For a ring-buffer or rolling-trace source
/// such as <c>default_trace</c>, whose ring can span days, the clamp would truncate legitimate catch-up. The function
/// is pure so that placement is unit-testable.</para>
///
/// <para>Two call sites: the hosts' per-database watermark refresh (which also logs the WARNING) and
/// <c>QueryStoreCollector</c>'s own cutoff, which holds the bound on the Azure SQL DB per-database path (#1836).
/// Clamping twice is a no-op.</para>
/// </summary>
public static class WatermarkPolicy
{
    /// <summary>
    /// The maximum catch-up horizon, matched to <see cref="QueryStoreBackfillState.MaxSliceSpan"/> so no path windows
    /// wider than steady state (#2102). The number is written only here
    /// (<c>TheCatchUpHorizon_IsWrittenDownInExactlyOnePlace</c>), so comments name the concept and leave the value.
    /// </summary>
    public static readonly TimeSpan MaxCatchup = TimeSpan.FromHours(1);

    /// <summary>
    /// Floors a stale timestamp watermark to <c>now - <see cref="MaxCatchup"/></c>. A null watermark stays null and a
    /// watermark within the horizon is returned unchanged. A result that differs from the input means a clamp fired.
    /// </summary>
    /// <param name="watermark">The stored watermark (newest already-collected timestamp), or null.</param>
    /// <param name="now">The current collection time (the cutoff is measured back from here).</param>
    public static DateTime? ClampCatchup(DateTime? watermark, DateTime now)
    {
        if (watermark is null)
        {
            return null;
        }

        var floor = now - MaxCatchup;
        return watermark.Value < floor ? floor : watermark;
    }

    /// <summary>
    /// Extra history the watermark READ may look at beyond <see cref="MaxCatchup"/> (#2344), a margin for clock
    /// disagreement between a monitored server and the store.
    /// </summary>
    public static readonly TimeSpan ReadFloorMargin = TimeSpan.FromHours(2);

    /// <summary>
    /// The oldest <c>collection_time</c> a clamped watermark read has to consider (#2344), or null when
    /// <paramref name="now"/> is default. Callers pass it straight through to the store read as an optional bound.
    ///
    /// <para>It changes no answer: a consumer of a clamped watermark ends at <c>max(stored, now - MaxCatchup)</c>, and a
    /// NULL falls back to query_store's 60-minute first-run window, the same instant. The unbounded <c>MAX</c> cost scales
    /// with store size. The bound is on <c>collection_time</c>, the partitioning column, because a predicate on the
    /// watermark column alone prunes nothing. A watermark value never exceeds its own <c>collection_time</c>, so no
    /// qualifying row hides behind the bound.</para>
    ///
    /// <para>Only for readers whose value is clamped. A ring-buffer collector whose catch-up spans days must read its full
    /// history, so a definition wanting this bound adopts <see cref="ClampCatchup"/> first.</para>
    /// </summary>
    public static DateTime? ReadFloor(DateTime now) =>
        now == default ? null : now - MaxCatchup - ReadFloorMargin;

    /// <summary>
    /// Probe-then-confirm for the unclamped server-scoped watermark reads (#4197), whose catch-up can span days and so
    /// cannot take <see cref="ReadFloor"/>.
    ///
    /// <para>A caller tries <c>collection_time &gt; now - RecentWatermarkWindow</c> first, which excludes every older chunk
    /// and costs one recent, uncompressed chunk. A hit is the true unbounded MAX for a column that rises with
    /// <c>collection_time</c> (job_history's <c>run_datetime</c> does not, see <see cref="WidenedWatermarkWindow"/>). Only a
    /// miss moves to <see cref="WidenedWatermarkWindow"/> (#5515) and then the unbounded MAX, so nothing here substitutes a
    /// floor for a real answer, unlike <see cref="ClampCatchup"/>.</para>
    ///
    /// <para>Six hours against a 1-day chunk width and 1-day <c>compress_after</c> (<c>TimescaleSupport</c>, not
    /// referenced here because this project sits below <c>Darling.Storage</c>) keeps the probe in the current chunk for a
    /// collector polling every 1 to 15 minutes.</para>
    /// </summary>
    public static readonly TimeSpan RecentWatermarkWindow = TimeSpan.FromHours(6);

    /// <summary>
    /// The second rung of the probe-then-confirm ladder (#5515). A quiet server that misses
    /// <see cref="RecentWatermarkWindow"/> would go straight to the unbounded MAX, which opens every chunk in retention,
    /// compressed ones included. Only a server quiet for longer, or with no row, still pays that read, once, because the
    /// runner's watermark cache keeps the answer.
    ///
    /// <para>The answer equals the unbounded MAX for a column that rises with <c>collection_time</c>, by the argument
    /// <see cref="RecentWatermarkWindow"/> makes. job_history's <c>run_datetime</c> does not rise with it: sysjobhistory
    /// stamps a step with its START time but writes the row when the step ENDS, so a windowed MAX can come back older.
    /// That only widens the caller's re-read, and its natural-key dedupe drops the repeats. A miss here still falls to the
    /// unbounded read. The server-scoped, pair and per-database reads all use this window.</para>
    /// </summary>
    public static readonly TimeSpan WidenedWatermarkWindow = TimeSpan.FromDays(7);
}
