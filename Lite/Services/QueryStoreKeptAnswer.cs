/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Helpers;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// #11757: everything about a Query Store by Duration grid read that is not the store's rows: the server, the window (a preset's width, or the exact
/// custom bounds), the database filter, the query tag choice, the page size and the outcome and module filters. Two reads with an equal key read the
/// same rows when the store has not changed.
/// </summary>
internal sealed record QueryStoreGridKey(
    int ServerId, int HoursBack, DateTime? From, DateTime? To, string? TagFilter, string DatabaseFilter, int Top, string? ExecutionType, string? ModuleName)
{
    /// <summary>The key of a read made with these arguments. A window is custom only when both bounds are given, as the read decides it; the tag
    /// choice is the filter the readers take, so "All tags" and no choice are one key.</summary>
    internal static QueryStoreGridKey For(
        int serverId, int hoursBack, DateTime? fromDate, DateTime? toDate, string? tagChoice, IReadOnlyList<string>? databases, int top,
        string? executionType = null, string? moduleName = null)
    {
        var custom = fromDate.HasValue && toDate.HasValue;
        return new QueryStoreGridKey(
            serverId,
            custom ? 0 : hoursBack,
            custom ? fromDate : null,
            custom ? toDate : null,
            QueryTagGrid.FilterValue(tagChoice),
            databases is null || databases.Count == 0 ? "" : string.Join('\u001f', databases),
            top,
            string.IsNullOrWhiteSpace(executionType) ? null : executionType,
            string.IsNullOrWhiteSpace(moduleName) ? null : moduleName);
    }

    /// <summary>True for a window with exact bounds, which does not slide.</summary>
    internal bool IsCustomWindow => From is not null;
}

/// <summary>
/// #11757: the whole answer of the Query Store by Duration grid read, kept and served again on the next read of the same tab when nothing the read reads has
/// changed. A Refresh shortly after the last read slides the window by that much and asks the store the same thing, and the answer is the same unless the
/// collector wrote a row, an archive pass moved rows, or an interval start crossed an edge of the window. The read ranks the whole window, and the probes that
/// show nothing changed are a few small statements and a folder listing.
///
/// <para>An answer is served again only when every one of these holds, and any change reads again, and the read's answer becomes the kept one:</para>
/// <list type="number">
/// <item>The key (<see cref="QueryStoreGridKey"/>) is equal.</item>
/// <item>The server's newest hot row (id and time) and its hot row count are the ones the answer was read at.</item>
/// <item>The archive files the read picks at the new floor are the same files with the same name, length and last write.</item>
/// <item>No interval start left or entered the window: the answer keeps the sorted distinct interval starts of the rows it covered, built with the read, and
/// neither edge of the window moved across one. The hot probe covers a row collected since.</item>
/// <item>The archive view generation is the one the answer was read at. It is the store's own counter for rows that left a table: an archive pass, a
/// retention cleanup and every archive view rebuild raise it. That is the purge signal.</item>
/// <item>The query tag state (rules and built versions) and the tag map's row count and newest build time are the ones the answer was read at, as each
/// row carries the tag the map gave it and a tag choice narrows the read.</item>
/// </list>
///
/// <para>The collection floor is the window's start less a day less the server's clock skew (#10959), so a row the new floor would drop would have to be
/// collected more than a day before its interval starts. The skew probe reads the server's newest rows, which the hot probe and the generation pin, and the
/// floor is recomputed at every Refresh the way the read recomputes it.</para>
///
/// <para>The probes run before the read gate, so an answer that is served again never waits behind a strip or another read. A probe that fails, or a store
/// whose files cannot be cut, keeps nothing and the read runs as it always did.</para>
/// </summary>
internal sealed class QueryStoreKeptAnswer
{
    private readonly Func<DateTime> _utcNow;
    private Kept? _kept;

    /// <param name="utcNow">The clock a preset window is anchored at. A test moves it by hand.</param>
    internal QueryStoreKeptAnswer(Func<DateTime>? utcNow = null) => _utcNow = utcNow ?? (() => DateTime.UtcNow);

    private sealed record Kept(QueryStoreGridKey Key, QueryStoreGridProbe Probe, DateTime Start, DateTime End, DateTime[] IntervalStarts, List<QueryStoreRow> Rows);

    /// <summary>
    /// The grid's rows for <paramref name="key"/>: the kept answer when every condition above holds, and otherwise <paramref name="read"/>'s, which is kept for the
    /// next call. <paramref name="read"/> is handed the instant a preset window ends (null for a custom window), so the window it reads is the one
    /// probed. A kept answer is a copy of the list over the same rows, and the load line names it (<see cref="TabFirstLoad.AnswerKeptPart"/>).
    /// </summary>
    internal async Task<List<QueryStoreRow>> ReadAsync(
        LocalDataService data, QueryStoreGridKey key, Func<DateTime?, Task<List<QueryStoreRow>>> read, CancellationToken ct)
    {
        DateTime? asOf = key.IsCustomWindow ? null : _utcNow();
        var (start, end) = LocalDataService.GetTimeRange(key.HoursBack, key.From, key.To, asOf);

        var floor = default(DateTime);
        QueryStoreGridProbe? probe = null;
        try
        {
            floor = await data.QueryStoreCollectionFloorAsync(key.ServerId, start, ct);
            probe = await data.ProbeQueryStoreGridAsync(key.ServerId, floor, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            AppLogger.Info("QueryStoreKept", $"The probes of the kept Query Store answer failed, so the grid is read: {ex.Message}");
        }

        var kept = Volatile.Read(ref _kept);
        if (kept is not null && CanServe(kept, key, probe, start, end))
        {
            ReadLockWaitTally.Current?.RecordAnswerKept();
            return new List<QueryStoreRow>(kept.Rows);
        }

        var rows = await read(asOf);

        /* The answer is kept only when no archive pass or view rebuild landed since the probe: the read then ran over the hot table and the picked files,
           the same rows the probe describes. A set that cannot be read keeps nothing. */
        Kept? next = null;
        if (probe is not null && data.QueryStoreArchiveViewGeneration == probe.Generation)
        {
            try
            {
                var starts = await data.ReadQueryStoreIntervalStartsAsync(key.ServerId, floor, end, probe.Files, ct);
                if (data.QueryStoreArchiveViewGeneration == probe.Generation)
                {
                    next = new Kept(key, probe, start, end, starts, new List<QueryStoreRow>(rows));
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                AppLogger.Info("QueryStoreKept", $"The interval starts of the Query Store answer could not be read, so it is not kept: {ex.Message}");
            }
        }

        Volatile.Write(ref _kept, next);
        return rows;
    }

    /// <summary>
    /// True when the kept answer (read at its probe over [its start, its end)) is the answer a read of <paramref name="key"/> at <paramref name="probe"/> over
    /// [<paramref name="start"/>, <paramref name="end"/>) would give: there is a probe, the key is equal, every probe agrees, and no interval
    /// start the answer covered lies between the old and the new start or between the old and the new end.
    /// </summary>
    private static bool CanServe(Kept kept, QueryStoreGridKey key, QueryStoreGridProbe? probe, DateTime start, DateTime end) =>
        probe is not null
        && kept.Key.Equals(key)
        && kept.Probe.SameAs(probe)
        && NoIntervalStartCrossedAnEdge(kept.IntervalStarts, kept.Start, start, kept.End, end);

    /// <summary>
    /// True when none of <paramref name="sortedStarts"/> lies in [old start, new start) or [old end, new end), whichever way the edge moved. The bounds are cut to
    /// the microsecond, the resolution the statement compares at. An edge that did not move crosses nothing.
    /// </summary>
    internal static bool NoIntervalStartCrossedAnEdge(DateTime[] sortedStarts, DateTime oldStart, DateTime newStart, DateTime oldEnd, DateTime newEnd) =>
        !AnyBetween(sortedStarts, oldStart, newStart) && !AnyBetween(sortedStarts, oldEnd, newEnd);

    private static bool AnyBetween(DateTime[] sortedStarts, DateTime a, DateTime b)
    {
        var low = DuckDbInitializer.CutToMicrosecond(a <= b ? a : b);
        var high = DuckDbInitializer.CutToMicrosecond(a <= b ? b : a);
        if (low >= high)
        {
            return false;
        }

        var at = Array.BinarySearch(sortedStarts, low);
        if (at < 0)
        {
            at = ~at;
        }

        return at < sortedStarts.Length && sortedStarts[at] < high;
    }
}
