/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14261: one collection after an outage stores hours of CPU samples, and a short window reads only the samples taken in it.</summary>
public sealed class CpuCatchUpWindowTests : IDisposable
{
    private const int ServerId = 14261;
    private static readonly DateTime End = new(2026, 6, 10, 12, 0, 0);
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);

    private string DbPath => Path.Combine(_tempDir, "test.duckdb");

    public CpuCatchUpWindowTests() => Directory.CreateDirectory(_tempDir);

    public void Dispose()
    {
        try
        {
            Directory.Delete(_tempDir, recursive: true);
        }
        catch (IOException)
        {
            /* Best-effort cleanup */
        }
    }

    [Fact]
    public async Task TheCpuShare_AveragesOnlyTheWindowsOwnSamples()
    {
        using var store = new DuckDbInitializer(DbPath);
        await SeedAsync(store);

        var cpu = await new LocalDataService(store).GetCpuWindowAggregateAsync(ServerId, End.AddHours(-1), End);

        Assert.Equal(60, cpu.SampleCount);
        Assert.Equal(10, cpu.AvgSqlCpuPercent!.Value, 3);
        Assert.Equal(End.AddMinutes(-59), cpu.FirstSample);
        Assert.Equal(End, cpu.LastSample);

        /* 180 CPU-seconds of queries against 10 percent of one core for an hour, 360 seconds. */
        var share = CpuAttribution.Compute(180, End.AddHours(-1), End, cpu.SampleCount, cpu.FirstSample, cpu.LastSample, cpu.AvgSqlCpuPercent, 1);
        Assert.Equal(0.5, share.AttributedCpuRatio);
    }

    [Fact]
    public async Task TheCpuFact_AveragesOnlyTheWindowsOwnSamples()
    {
        using var store = new DuckDbInitializer(DbPath);
        await SeedAsync(store);

        var facts = await new DuckDbFactCollector(store).CollectFactsAsync(new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = "cpu-catch-up",
            TimeRangeStart = End.AddHours(-1),
            TimeRangeEnd = End,
            CancellationToken = TestContext.Current.CancellationToken
        });

        var cpu = Assert.Single(facts, f => f.Key == "CPU_SQL_PERCENT");
        Assert.Equal(10, cpu.Value, 3);
        Assert.Equal(10, cpu.Metadata["max_sql_cpu"], 3);
        Assert.DoesNotContain(facts, f => f.Key == "CPU_SPIKE");
    }

    /// <summary>One collection at 12:00 of a sample a minute from 08:40: 90 percent before 11:00, 10 percent from then on.</summary>
    private async Task SeedAsync(DuckDbInitializer store)
    {
        await store.InitializeFromTemplateAsync();
        using var connection = new DuckDBConnection($"Data Source={DbPath}");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = @"
INSERT INTO cpu_utilization_stats
    (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT g, $1, $2, 'cpu-catch-up', $1 - to_minutes(g), $1 - to_minutes(g), CASE WHEN g > 60 THEN 90 ELSE 10 END, 0
FROM range(0, 201) AS r(g)";
        command.Parameters.Add(new DuckDBParameter { Value = End });
        command.Parameters.Add(new DuckDBParameter { Value = ServerId });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}
