/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// A compare's cost read asks for its candidates' query text by id (#11672) and keeps what each hold looked up: the holds that ran the
/// two-step form of the statement, the ids they looked up, and the archive files their <c>texts</c> step read. It is written from the
/// holds of one read, which run one at a time but may end on different threads.
/// </summary>
internal sealed class PlanRegressionTextLookup
{
    private int _holds;
    private int _ids;
    private int _filesRead;
    private int _filesKept;

    /// <summary>A test seam: runs on the hold's connection after the candidates are in their temp table and before the text read, holding the read lock. Null in production.</summary>
    internal Action<DuckDBConnection>? AfterCandidatesForTests { get; set; }

    /// <summary>The holds that read their texts by id.</summary>
    internal int Holds => Volatile.Read(ref _holds);

    /// <summary>The ids the holds looked up, summed over the holds.</summary>
    internal int Ids => Volatile.Read(ref _ids);

    /// <summary>The archive files the holds' <c>texts</c> step read, summed over the holds.</summary>
    internal int FilesRead => Volatile.Read(ref _filesRead);

    /// <summary>The archive files the plan kept for the statement, the files a hold's <c>texts</c> step chooses from.</summary>
    internal int FilesKept => Volatile.Read(ref _filesKept);

    /// <summary>Notes one hold: <paramref name="ids"/> looked up, <paramref name="filesRead"/> of <paramref name="filesKept"/> archive files read.</summary>
    internal void Note(int ids, int filesRead, int filesKept)
    {
        Interlocked.Increment(ref _holds);
        Interlocked.Add(ref _ids, ids);
        Interlocked.Add(ref _filesRead, filesRead);
        Volatile.Write(ref _filesKept, filesKept);
    }

    /// <summary>
    /// Drops the two-step form's candidates table <paramref name="table"/> on <paramref name="connection"/>, whatever the read ended with
    /// and with no token, so a cancelled read drops it too. It is cleanup after the read, not a fact read, so it lives here and not in the
    /// fact collector: a drop that fails is logged and is never a collection failure, since the facts were read and the table is the
    /// connection's own and goes with it. The catch still classifies against the pass's <paramref name="passToken"/>, so an abandonment
    /// is never swallowed here (#11672).
    /// </summary>
    internal static async Task DropTempTableAsync(DuckDBConnection connection, string table, CancellationToken passToken)
    {
        try
        {
            using var drop = connection.CreateCommand();
            drop.CommandText = $"DROP TABLE IF EXISTS {table}";
            await drop.ExecuteNonQueryAsync(CancellationToken.None);
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, passToken))
        {
            AppLogger.Warn("DuckDbFactCollector", $"Could not drop the temp table {table} ({ex.GetType().Name}: {ex.Message}); it goes with its connection");
        }
    }

    /// <summary>The slow line's account of the lookup, empty when no hold read its texts by id.</summary>
    internal string Describe() =>
        Holds == 0
            ? ""
            : string.Create(CultureInfo.InvariantCulture,
                $", query text read by id: {Ids} ids looked up in {Holds} {(Holds == 1 ? "hold" : "holds")}, {FilesRead} archive file reads of {FilesKept} files kept");
}
