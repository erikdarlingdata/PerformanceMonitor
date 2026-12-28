/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Common;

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
    /// <para>It does not change the read window: a NULL falls back to query_store's first-run window, the same instant. A NULL also
    /// hides a skipped range, which <see cref="MayHaveSkipped"/> and <see cref="SkippedFrom"/> answer. The bound is on the partitioning
    /// column, since a watermark never exceeds its own <c>collection_time</c>.</para>
    /// <para>Only for clamped readers. A collector whose catch-up spans days adopts <see cref="ClampCatchup"/> first.</para>
    /// </summary>
    public static DateTime? ReadFloor(DateTime now) =>
        now == default ? null : now - MaxCatchup - ReadFloorMargin;

    /// <summary>
    /// True when a NULL from the <see cref="ReadFloor"/> read can hide a range no run read (#13932): the newest run that read the
    /// database is missing or older than <see cref="MaxCatchup"/>.
    /// </summary>
    public static bool MayHaveSkipped(DateTime now, DateTime? lastReadStart) =>
        lastReadStart is not DateTime start || start < now - MaxCatchup;

    /// <summary>
    /// Where the skipped range starts (#13932), null when the database was never read. The last run that read the database covers all up
    /// to its start except the interval still open then, so the range starts at most <see cref="MaxCatchup"/> before that run.
    /// </summary>
    public static DateTime? SkippedFrom(DateTime? stored, DateTime? lastReadStart) =>
        stored is DateTime value && lastReadStart is DateTime start && value < start - MaxCatchup ? start - MaxCatchup : stored;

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

/// <summary>The newest good Query Store run before this one, read at most once per collector run (#13932).</summary>
public sealed class NewestQueryStoreRun
{
    /// <summary>The run's start (null when there is none) and its note. Null until read.</summary>
    public (DateTime? Start, string? Note)? Value { get; set; }

    /// <summary>
    /// The start of the last run that read <paramref name="database"/>. <paramref name="runThatReadIt"/> finds the last run whose note rules a
    /// failure of the database out. It is asked when the newest run failed on the database (<paramref name="failing"/> or its note).
    /// <para>It is also asked when the newest run is from before <paramref name="processStart"/> and its note leaves names out, because the
    /// failure count is empty after a restart. When no run rules a failure out, the database counts as read: it may only be idle.</para>
    /// </summary>
    public async Task<DateTime?> LastReadOfAsync(string database, bool failing, DateTime processStart, Func<Task<DateTime?>> runThatReadIt)
    {
        var (start, note) = Value ?? default;
        if (failing || PartialDatabaseFailureNote.NamedDatabases(note).Contains(database, StringComparer.Ordinal))
        {
            return await runThatReadIt();
        }

        return start < processStart && PartialDatabaseFailureNote.LeavesOutNames(note) ? await runThatReadIt() ?? start : start;
    }
}
