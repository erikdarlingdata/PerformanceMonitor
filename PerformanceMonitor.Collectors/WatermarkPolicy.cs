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
/// Bounds how far back an incremental collector catches up after an outage (#1556, #2102). The per-database query_store query
/// aggregates the whole window before TOP or the byte budget bites, so a wider window can time out again. Older data is the
/// backfill worker's job (#2022, #2058).
/// <para>Scoped to query_store's per-database cutoff only: for a ring-buffer source such as <c>default_trace</c> it would cut
/// legitimate catch-up. Called by the hosts' watermark refresh and by <c>QueryStoreCollector</c>, which holds it on Azure SQL
/// DB (#1836). Clamping twice is a no-op.</para>
/// </summary>
public static class WatermarkPolicy
{
    /// <summary>
    /// The maximum catch-up horizon, matched to <see cref="QueryStoreBackfillState.MaxSliceSpan"/> so no path windows
    /// wider than steady state (#2102). The number is written only here,
    /// so comments name the concept and leave the value.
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
    /// The oldest <c>collection_time</c> a clamped watermark read must consider (#2344), null when <paramref name="now"/> is default.
    /// <para>It changes no answer: a NULL falls back to query_store's first-run window, the same instant. The bound is on the
    /// partitioning column, since a predicate on the watermark column prunes nothing, and a watermark never exceeds its own
    /// <c>collection_time</c>.</para>
    /// <para>Only for clamped readers. A collector whose catch-up spans days adopts <see cref="ClampCatchup"/> first.</para>
    /// </summary>
    public static DateTime? ReadFloor(DateTime now) =>
        now == default ? null : now - MaxCatchup - ReadFloorMargin;

    /// <summary>
    /// Probe-then-confirm for the unclamped server-scoped watermark reads (#4197), whose catch-up can span days.
    /// <para>A caller reads <c>collection_time &gt; now - RecentWatermarkWindow</c> first, which stays in the recent uncompressed
    /// chunk. A hit is the true unbounded MAX for a column that rises with <c>collection_time</c>. A miss goes to
    /// <see cref="WidenedWatermarkWindow"/> (#5515), then the unbounded MAX.</para>
    /// </summary>
    public static readonly TimeSpan RecentWatermarkWindow = TimeSpan.FromHours(6);

    /// <summary>
    /// The second rung (#5515): a quiet server that misses <see cref="RecentWatermarkWindow"/> avoids the unbounded MAX, which
    /// opens every chunk, compressed included.
    /// <para>job_history's <c>run_datetime</c> does not rise with <c>collection_time</c> (stamped at step START, written at END),
    /// so a windowed MAX can be older. That only widens the re-read, and the natural-key dedupe drops repeats.</para>
    /// </summary>
    public static readonly TimeSpan WidenedWatermarkWindow = TimeSpan.FromDays(7);
}
