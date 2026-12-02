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
using System.IO;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #9993: the timing of Lite's Query Heatmap read over a seeded DuckDB week of 168 hours at 20,000 rows each. It is a measurement and never runs in
/// CI (set <c>DARLING_9993_TIMING</c>): it prints three times and asserts only that the read answered cells. Lite's read is unchanged by #9993.
/// </summary>
[Collection("timing")]
public sealed class QueryHeatmapWeekTimingTests : IDisposable
{
    private const int ServerId = 9993;
    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;

    public QueryHeatmapWeekTimingTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir))
            {
                Directory.Delete(_tempDir, recursive: true);
            }
        }
        catch (IOException)
        {
        }
    }

    [Fact]
    public async Task Timing_LitesHeatmapReadOverAWeek()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_9993_TIMING")), "Set DARLING_9993_TIMING to run the #9993 timing.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        var weekStart = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-7 * 24);

        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(ct);
            using var command = connection.CreateCommand();
            command.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, delta_execution_count, delta_worker_time,
     delta_elapsed_time, delta_logical_reads, delta_logical_writes, query_text)
SELECT 2000000000 + g, $1::TIMESTAMP + INTERVAL 1 HOUR * (g // 20000) + INTERVAL 1 SECOND * CAST((g % 20000) * 3600 // 20000 AS BIGINT), $2, 'TestSrv',
       'db' || (g % 7), 'hash' || (g % 2500),
       1 + (g * 7919) % 400, 1000 * (1 + (g * 31) % 90000), 1000 * (1 + (g * 17) % 900000), (g * 13) % 50000, (g * 3) % 500, 'SELECT ' || (g % 2500)
FROM range(0, 168 * 20000) AS t(g)";
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = weekStart });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = ServerId });
            await command.ExecuteNonQueryAsync(ct);
        }

        var service = new LocalDataService(_duckDb);
        var times = new List<long>();
        for (var i = 0; i < 3; i++)
        {
            var clock = Stopwatch.StartNew();
            var result = await service.GetQueryHeatmapAsync(ServerId, HeatmapMetric.Duration, 7 * 24);
            times.Add(clock.ElapsedMilliseconds);
            Assert.True(result.TimeBuckets.Length > 0);
        }

        Console.WriteLine($"9993 timing: Lite heatmap read over the week {string.Join(" ", times)} ms");
    }
}
