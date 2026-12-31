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

namespace PerformanceMonitorLite.Services;

/// <summary>
/// What a table's Parquet archive holds, in time (#7256): its oldest and newest value of one time column. A <c>v_</c> view
/// is the hot table <c>UNION ALL</c> every Parquet file and reads each file's footer however narrow the window is. A read
/// whose window lies outside the span has no archive rows to find, so it can read the hot table alone.
/// </summary>
public sealed partial class LocalDataService
{
    /// <summary>
    /// The archive span of <paramref name="table"/> for <paramref name="timeColumn"/>, cached per archive view generation.
    /// Null is unknown (the read failed, or the view removes copies on a natural key, which can hide a hot row), so the
    /// caller reads the view.
    ///
    /// <para>The caller holds no database lock. A miss takes an <see cref="ArchiveReadLimiter"/> slot before the read lock
    /// (#5377), and an archive with no files takes neither. The generation is sampled before the read, so a rebuild mid-read
    /// is re-read by the next call.</para>
    /// </summary>
    internal Task<ArchiveSpan?> GetArchiveSpanAsync(string table, string timeColumn, CancellationToken cancellationToken) =>
        _duckDb.GetArchiveSpanAsync(table, timeColumn, cancellationToken, _archiveReadLimiter,
            (timer, token) => OpenConnectionAsync(timer, token));

    private async Task<IDisposable> WaitForArchiveSlotAsync(ReadPhaseTimer? timer, CancellationToken cancellationToken)
    {
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        var slot = await _archiveReadLimiter.EnterAsync(ReadScope.Effective(cancellationToken));
        timer?.Add(ReadPhaseTimer.ArchiveSlotWait, System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMilliseconds);
        return slot;
    }

    /// <summary>True when the archive provably holds no row at or after <paramref name="windowStartUtc"/>: its span is known and
    /// its newest value is older than the start, or it holds no rows. An unknown span (null) is false.</summary>
    internal static bool ArchiveHoldsNothingFrom(ArchiveSpan? span, DateTime windowStartUtc) =>
        DuckDbInitializer.ArchiveHoldsNothingFrom(span, windowStartUtc);

    /// <summary>
    /// Runs <paramref name="read"/> against the hot table alone when the archive of <paramref name="table"/> holds nothing
    /// at or after <paramref name="windowStartUtc"/>, else against the <c>v_</c> view (#7256). <paramref name="read"/> opens
    /// its own connection and is called with no lock held. A statement that names several archived views uses
    /// <see cref="ReadWindowSkippingEmptyArchivesAsync{T}"/>.
    /// </summary>
    internal Task<T> ReadWindowSkippingEmptyArchiveAsync<T>(
        string table, string timeColumn, DateTime windowStartUtc, Func<string, Task<T>> read, CancellationToken cancellationToken) =>
        ReadWindowSkippingEmptyArchivesAsync([table], timeColumn, windowStartUtc, relationFor => read(relationFor(table)), cancellationToken);

    /// <summary>
    /// The form for a statement over several archived views (#7256): each table reads hot only when its archive holds nothing
    /// at or after <paramref name="windowStartUtc"/>, else its <c>v_</c> view. <paramref name="read"/> gets the relation
    /// namer (<see cref="SwapViews"/>) with no lock held. Pass the earliest instant the statement reads from.
    ///
    /// <para>If the archive view generation changed since the spans were taken, the read goes to the views and can run twice,
    /// so it must not add to state outside its return value.</para>
    /// </summary>
    internal async Task<T> ReadWindowSkippingEmptyArchivesAsync<T>(
        IReadOnlyList<string> tables, string timeColumn, DateTime windowStartUtc, Func<Func<string, string>, Task<T>> read, CancellationToken cancellationToken)
    {
        var generation = _duckDb.ArchiveViewGeneration;
        var hot = await _duckDb.GetHotOnlyArchiveTablesAsync(
            tables.Select(table => new ArchiveWindow(table, timeColumn, windowStartUtc)), cancellationToken,
            _archiveReadLimiter, (timer, token) => OpenConnectionAsync(timer, token));

        if (hot.Count > 0)
        {
            var result = await read(table => hot.Contains(table) ? LiteTextDimensions.HotSource(table) : "v_" + table);
            if (_duckDb.ArchiveViewGeneration == generation)
            {
                return result;
            }
        }

        return await read(table => "v_" + table);
    }

    /// <summary><see cref="DuckDbInitializer.ReadWindowOverArchiveFilesAsync{T}"/> on this service's limiter and connection seams.</summary>
    internal Task<T> ReadWindowOverArchiveFilesAsync<T>(
        string table, string timeColumn, DateTime floorUtc, Func<string, Task<T>> read, CancellationToken cancellationToken) =>
        _duckDb.ReadWindowOverArchiveFilesAsync(table, timeColumn, floorUtc, read, cancellationToken,
            _archiveReadLimiter, (timer, token) => OpenConnectionAsync(timer, token));

    /// <summary>The plan for a reader that opens its own connection (#7256): which archived tables of <paramref name="windows"/>
    /// it can read as the hot table, taken with no lock held and on this service's limiter and connection seams. Pass each
    /// statement through <see cref="ArchiveReadPlan.Apply"/> once the connection is open.</summary>
    internal async Task<ArchiveReadPlan> PlanArchiveReadAsync(CancellationToken cancellationToken, params ArchiveWindow[] windows)
    {
        var generation = _duckDb.ArchiveViewGeneration;
        var hot = await _duckDb.GetHotOnlyArchiveTablesAsync(
            windows, cancellationToken, _archiveReadLimiter, (timer, token) => OpenConnectionAsync(timer, token));
        return new ArchiveReadPlan(_duckDb, generation, hot);
    }

    /// <summary>Replaces each <c>v_</c> view of <paramref name="tables"/> in <paramref name="sql"/> with the relation
    /// <paramref name="relationFor"/> names for it.</summary>
    internal static string SwapViews(string sql, IReadOnlyList<string> tables, Func<string, string> relationFor)
    {
        foreach (var table in tables)
        {
            sql = sql.Replace("v_" + table, relationFor(table), StringComparison.Ordinal);
        }

        return sql;
    }
}
