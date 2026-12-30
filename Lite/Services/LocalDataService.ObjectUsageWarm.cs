/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.ObjectReferences;

namespace PerformanceMonitorLite.Services;

/// <summary>What one parse-cache warm did (#9885): the statement texts it read, the ones it parsed, how long it took, and whether the time budget ended it.</summary>
internal sealed record ObjectUsageWarmResult(int Texts, long Parsed, TimeSpan Elapsed, bool StoppedByBudget, bool StoppedByCharCap);

public partial class LocalDataService
{
    /// <summary>The most statement text characters one warm reads for a server (about 64 MB held), newest statements first, so a store with
    /// more text than that keeps the rest for the first reader instead of holding it all in memory here (#9885).</summary>
    internal long ObjectUsageWarmMaxChars { get; init; } = 32_000_000;

    /// <summary>The span of <c>collection_time</c> one warm statement reads under the read lock (#14146). Every statement opens each
    /// archive file, so a shorter slice costs more in total.</summary>
    internal static readonly TimeSpan ObjectUsageWarmSlice = TimeSpan.FromDays(7);

    /// <summary>Test seam (#14146): runs after a slice's read lock is released and before its texts are parsed. Production leaves it null.</summary>
    internal Func<Task>? WarmSliceReadForTests { get; init; }

    /// <summary>
    /// The statement texts of one server over the window, one per (database, query), newest first (#9885), the text
    /// <see cref="ObjectUsageStatementsSql"/> reads for the same query. $1 server_id, $2 the window start (naive UTC).
    /// </summary>
    internal const string ObjectUsageWarmTextsSql = @"
SELECT
    MAX(query_text)
FROM v_query_store_stats
WHERE server_id = $1
AND   database_name IS NOT NULL
AND   query_text IS NOT NULL
AND   COALESCE(interval_start_time_utc, collection_time) >= $2
AND   collection_time >= $2 - INTERVAL '1 day'
GROUP BY
    database_name,
    query_id
ORDER BY
    MAX(last_execution_time) DESC NULLS LAST";

    /// <summary>
    /// Parses one server's Query Store statement texts into the object usage parse cache before the first <c>get_object_usage</c>
    /// needs them (#9885). Texts are read under the store's read lock and parsed after release, so a long parse never holds a writer
    /// back. It stops at <paramref name="budget"/> or on <paramref name="cancellationToken"/>, keeping what is parsed.
    /// <see cref="QueryTextScanCache"/> is thread-safe, so a concurrent reader at worst parses a text twice. Tests pass
    /// <paramref name="scanCache"/> to count parses.
    /// </summary>
    internal async Task<ObjectUsageWarmResult> WarmObjectUsageParseCacheAsync(
        int serverId, DateTime windowStartUtc, TimeSpan budget, QueryTextScanCache? scanCache = null, CancellationToken cancellationToken = default)
    {
        var cache = scanCache ?? ObjectUsageScanCache;
        var started = Stopwatch.GetTimestamp();
        var texts = new List<string>();
        long chars = 0;
        var charCap = false;

        using (var connection = await OpenConnectionAsync(timer: null, cancellationToken))
        using (var command = connection.CreateCommand())
        {
            command.CommandText = ObjectUsageWarmTextsSql;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified) });
            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var text = reader.GetString(0);
                if (string.IsNullOrWhiteSpace(text))
                {
                    continue;
                }

                if (chars + text.Length > ObjectUsageWarmMaxChars)
                {
                    charCap = true;
                    break;
                }

                chars += text.Length;
                texts.Add(text);
            }
        }

        if (WarmSliceReadForTests is { } sliceRead)
        {
            await sliceRead();
        }

        var scansBefore = cache.Scans;
        var budgetEnded = false;
        foreach (var text in texts)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (Stopwatch.GetElapsedTime(started) >= budget)
            {
                budgetEnded = true;
                break;
            }

            cache.GetOrScan(text);
        }

        return new ObjectUsageWarmResult(texts.Count, cache.Scans - scansBefore, Stopwatch.GetElapsedTime(started), budgetEnded, charCap);
    }
}
