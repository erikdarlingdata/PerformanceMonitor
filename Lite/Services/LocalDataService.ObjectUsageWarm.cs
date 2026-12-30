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

    /// <summary>The span of <c>collection_time</c> the first warm statement reads under the read lock (#14146); <see cref="NextWarmSlice"/>
    /// sets the later ones.</summary>
    internal static readonly TimeSpan ObjectUsageWarmSlice = TimeSpan.FromDays(7);

    /// <summary>Test seam (#14146): runs after a slice's read lock is released and before its texts are parsed. It gets the slice's length
    /// and the time the lock was held, and returns the time to count as held. Production leaves it null.</summary>
    internal Func<TimeSpan, TimeSpan, Task<TimeSpan>>? WarmSliceReadForTests { get; init; }

    /// <summary>The next slice's length. Every statement opens each archive file, so short slices cost more in total: a slice read in
    /// under a second doubles, one over two seconds halves, down to a day.</summary>
    private static TimeSpan NextWarmSlice(TimeSpan slice, TimeSpan held)
    {
        if (held < TimeSpan.FromSeconds(1))
        {
            return slice * 2;
        }

        var shorter = slice / 2;
        return held <= TimeSpan.FromSeconds(2) ? slice : shorter > TimeSpan.FromDays(1) ? shorter : TimeSpan.FromDays(1);
    }

    /// <summary>
    /// The statement texts one server collected in one slice of the window, one per (database, query, text), newest first (#9885):
    /// <see cref="ObjectUsageStatementsSql"/> reads every text of a reused query id (#14155).
    /// $1 server_id, $2 the window start, $3 the slice's first <c>collection_time</c>, $4 its end, not included. All naive UTC.
    /// </summary>
    internal const string ObjectUsageWarmTextsSql = @"
SELECT
    database_name,
    query_id,
    any_value(query_text),
    hash(query_text)
FROM v_query_store_stats
WHERE server_id = $1
AND   database_name IS NOT NULL
AND   query_text IS NOT NULL
AND   COALESCE(interval_start_time_utc, collection_time) >= $2
AND   collection_time >= $3
AND   collection_time < $4
GROUP BY
    database_name,
    query_id,
    hash(query_text)
ORDER BY
    MAX(last_execution_time) DESC NULLS LAST";

    /// <summary>
    /// Parses one server's Query Store statement texts into the object usage parse cache before the first <c>get_object_usage</c>
    /// needs them (#9885). It reads slices of <c>collection_time</c>, newest first, and parses each slice's texts after its read lock
    /// is released, so a waiting writer gets in between two slices (#14146). A query's text found in a newer slice is skipped in an
    /// older one. <paramref name="budget"/> and <see cref="ObjectUsageWarmMaxChars"/> end the reading too, and what is parsed is kept.
    /// <see cref="QueryTextScanCache"/> is thread-safe, so a concurrent reader at worst parses a text twice. Tests pass
    /// <paramref name="scanCache"/> to count parses.
    /// </summary>
    internal async Task<ObjectUsageWarmResult> WarmObjectUsageParseCacheAsync(
        int serverId, DateTime windowStartUtc, TimeSpan budget, QueryTextScanCache? scanCache = null, CancellationToken cancellationToken = default)
    {
        var cache = scanCache ?? ObjectUsageScanCache;
        var started = Stopwatch.GetTimestamp();
        long parsed = 0;
        var seen = new HashSet<(string Database, long? QueryId, ulong TextHash)>();
        long chars = 0;
        var charCap = false;
        var budgetEnded = false;
        var firstSlice = true;

        var window = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified);
        /* The same lower bound on collection_time as the reader this fills the cache for. */
        var oldest = window.AddDays(-1);
        /* The newest slice is open at the top: a server's clock can run ahead of this machine's. */
        var until = DateTime.SpecifyKind(DateTime.MaxValue.Date, DateTimeKind.Unspecified);
        var slice = ObjectUsageWarmSlice;
        var from = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified) - slice;
        while (true)
        {
            if (from < oldest)
            {
                from = oldest;
            }

            var texts = new List<string>();
            long lockedAt;
            using (var connection = await OpenConnectionAsync(timer: null, cancellationToken))
            using (var command = connection.CreateCommand())
            {
                lockedAt = Stopwatch.GetTimestamp();
                /* The wait for the lock counts: a slice whose texts nothing would parse is not read. */
                if (!firstSlice && Stopwatch.GetElapsedTime(started) >= budget)
                {
                    budgetEnded = true;
                    break;
                }

                command.CommandText = ObjectUsageWarmTextsSql;
                command.Parameters.Add(new DuckDBParameter { Value = serverId });
                command.Parameters.Add(new DuckDBParameter { Value = window });
                command.Parameters.Add(new DuckDBParameter { Value = from });
                command.Parameters.Add(new DuckDBParameter { Value = until });
                using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    (string, long?, ulong) query = (reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetInt64(1), reader.GetFieldValue<ulong>(3));
                    if (seen.Contains(query))
                    {
                        continue;
                    }

                    var text = reader.GetString(2);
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
                    seen.Add(query);
                    texts.Add(text);
                }
            }

            var held = Stopwatch.GetElapsedTime(lockedAt);
            if (WarmSliceReadForTests is { } sliceRead)
            {
                held = await sliceRead(slice, held);
            }

            var scansBefore = cache.Scans;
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

            parsed += cache.Scans - scansBefore;
            if (budgetEnded || charCap || from <= oldest)
            {
                break;
            }

            firstSlice = false;
            until = from;
            slice = NextWarmSlice(slice, held);
            from = until - slice;
            await _duckDb.YieldToPollingWriterAsync(cancellationToken);
        }

        return new ObjectUsageWarmResult(seen.Count, parsed, Stopwatch.GetElapsedTime(started), budgetEnded, charCap);
    }
}
