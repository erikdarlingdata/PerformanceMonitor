/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11356: does Lite's history gate read cost what the Darling one did? Lite measures the span over <c>v_wait_stats</c> (the hot
/// table plus the archived parquet files), where MIN and MAX of a column come from file statistics. This seeds a store with a
/// month of daily archives and a hot table, and times the gate's read on a new initializer each run (a cold DuckDB handle), against
/// the same read bounded to a recent range. It seeds a large store, so it does nothing unless PM_TIMING_HARNESS=1. The reading
/// goes to the console and, when PM_TIMING_OUT names a file, to it.
/// </summary>
[Collection("timing")]
public sealed class AnalysisDataSpanColdTimingHarness
{
    private const int ArchiveDays = 30;
    private const int Runs = 9;

    [Fact]
    public async Task TheLiteGateRead_OnAMonthOfArchives_ColdReadTime()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness for #11356: set PM_TIMING_HARNESS=1 to run it.");
        var temp = Path.Combine(Path.GetTempPath(), "LiteSpan11356_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(temp);
        var dbPath = Path.Combine(temp, "test.duckdb");
        var archive = Path.Combine(temp, "archive");
        Directory.CreateDirectory(archive);
        try
        {
            using (var setup = new DuckDbInitializer(dbPath))
            {
                await setup.InitializeFromTemplateAsync();
            }

            using (var connection = new DuckDBConnection($"Data Source={dbPath}"))
            {
                await connection.OpenAsync(TestContext.Current.CancellationToken);
                for (var day = ArchiveDays; day >= 1; day--)
                {
                    var file = Path.Combine(archive, string.Create(CultureInfo.InvariantCulture, $"2026{(day / 28) + 1:00}{(day % 28) + 1:00}_0000_wait_stats.parquet")).Replace("\\", "/");
                    await ExecuteAsync(connection, $@"
COPY (SELECT row_number() OVER () + {day} * 1000000 AS collection_id, t AS collection_time, 1 AS server_id, 'S1' AS server_name, w.wait_type
      FROM generate_series(now()::TIMESTAMP - INTERVAL {day} DAY, now()::TIMESTAMP - INTERVAL {day - 1} DAY - INTERVAL 1 MINUTE, INTERVAL 1 MINUTE) AS g(t)
      CROSS JOIN (VALUES ('SOS_SCHEDULER_YIELD'), ('WRITELOG'), ('CXPACKET'), ('PAGEIOLATCH_SH')) AS w(wait_type))
TO '{file}' (FORMAT PARQUET)");
                }

                await ExecuteAsync(connection, @"
INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type)
SELECT 9000000 + row_number() OVER (), t, 1, 'S1', 'SOS_SCHEDULER_YIELD'
FROM generate_series(now()::TIMESTAMP - INTERVAL 6 HOUR, now()::TIMESTAMP, INTERVAL 1 MINUTE) AS g(t)");
            }

            var unbounded = new List<double>();
            var bounded = new List<double>();
            for (var run = 0; run < Runs; run++)
            {
                unbounded.Add(await TimeAsync(dbPath, archive, bounded: false));
                bounded.Add(await TimeAsync(dbPath, archive, bounded: true));
            }

            var text = $"lite span read over {ArchiveDays} daily archives: unbounded {Describe(unbounded)} ms, bounded to 48 hours {Describe(bounded)} ms";
            Console.WriteLine(text);
            if (Environment.GetEnvironmentVariable("PM_TIMING_OUT") is { Length: > 0 } outPath)
                await File.WriteAllTextAsync(outPath, text, TestContext.Current.CancellationToken);
        }
        finally
        {
            try
            {
                Directory.Delete(temp, recursive: true);
            }
            catch (IOException)
            {
                /* Best-effort cleanup of a scratch folder. */
            }
        }
    }

    /// <summary>One read on a new initializer and connection: what the first read after the service starts pays.</summary>
    private static async Task<double> TimeAsync(string dbPath, string archive, bool bounded)
    {
        using var initializer = new DuckDbInitializer(dbPath);
        await initializer.CreateArchiveViewsAsync();
        var watch = Stopwatch.StartNew();
        using var connection = initializer.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT EXTRACT(EPOCH FROM (MAX(collection_time) - MIN(collection_time))) / 3600.0
FROM v_wait_stats
WHERE server_id = $1
AND   collection_time <= $2" + (bounded ? @"
AND   collection_time > $3" : "");
        command.Parameters.Add(new DuckDBParameter { Value = 1 });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddMinutes(1) });
        if (bounded)
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow.AddHours(-48) });
        await command.ExecuteScalarAsync(TestContext.Current.CancellationToken);
        return watch.Elapsed.TotalMilliseconds;
    }

    private static string Describe(List<double> values)
    {
        var sorted = values.OrderBy(v => v).ToList();
        return string.Create(CultureInfo.InvariantCulture, $"median {sorted[sorted.Count / 2]:F1} (range {sorted[0]:F1} to {sorted[^1]:F1})");
    }

    private static async Task ExecuteAsync(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}
