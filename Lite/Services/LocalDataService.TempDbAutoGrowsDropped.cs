/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The DuckDB execution of <see cref="TempDbAutoGrowsDropped"/> (#10366): the shared SQL definition runs over Lite's
/// <c>v_collection_log</c> (hot plus Parquet archive, the way the trace rows beside the count are read) and the sum is the shared one. Darling's twin is
/// <c>DarlingDefaultTraceReader.ReadTempDbAutoGrowsDroppedAsync</c> over PostgreSQL.
/// </summary>
public partial class LocalDataService
{
    /// <summary>
    /// How many sub-second tempdb auto-grows the collector's per-cycle cap dropped inside the window every other
    /// default trace read here takes (<c>GetTimeRange</c>), summed from the cycles' <c>tempdb_autogrows_dropped</c>
    /// measurements. Zero when <paramref name="databaseNames"/> does not reach tempdb (a selection of other
    /// databases dropped nothing). Reads <c>v_collection_log</c>, not the table: Lite archives <c>collection_log</c> to
    /// Parquet after 7 days and all of it on the size-triggered reset, and the table alone answers 0 for those windows.
    /// The server, collector and window predicates bound the view's scan, as every other read of the view does.
    /// </summary>
    public async Task<long> GetTempDbAutoGrowsDroppedAsync(
        int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null,
        IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null)
    {
        if (!TempDbAutoGrowsDropped.CoversTempDb(databaseNames, null))
        {
            return 0;
        }

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        command.CommandText = TempDbAutoGrowsDropped.SqlWithArchive;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });

        var notes = new List<string?>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            notes.Add(reader.IsDBNull(0) ? null : reader.GetString(0));
        }

        return TempDbAutoGrowsDropped.Sum(notes);
    }
}
