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
using PerformanceMonitor.Analysis.Baselines;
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

        var facts = await new DuckDbFactCollector(store).CollectFactsAsync(Context(End.AddHours(-1)));

        var cpu = Assert.Single(facts, f => f.Key == "CPU_SQL_PERCENT");
        Assert.Equal(10, cpu.Value, 3);
        Assert.Equal(10, cpu.Metadata["max_sql_cpu"], 3);
        Assert.DoesNotContain(facts, f => f.Key == "CPU_SPIKE");
    }

    [Fact]
    public async Task AServerWhoseClockIsFast_KeepsItsSamplesInAWindowEndingNow()
    {
        using var store = new DuckDbInitializer(DbPath);
        await SeedAsync(store, clockFastMinutes: 10, samples: 5);
        var start = End.AddMinutes(-5);

        var share = await new LocalDataService(store).GetCpuWindowAggregateAsync(ServerId, start, End);
        var facts = await new DuckDbFactCollector(store).CollectFactsAsync(Context(start));

        Assert.Equal(5, share.SampleCount);
        Assert.Equal(End.AddMinutes(-4), share.FirstSample);
        Assert.Equal(End, share.LastSample);
        var cpu = Assert.Single(facts, f => f.Key == "CPU_SQL_PERCENT");
        Assert.Equal(10, cpu.Value, 3);
        Assert.Equal(5, cpu.Metadata["sample_count"]);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(10)]
    public async Task ASpikeInACatchUpBatch_IsJudgedInTheHourItWasMeasuredIn(int clockFastMinutes)
    {
        using var store = new DuckDbInitializer(DbPath);
        await SeedAsync(store, End.AddMinutes(-1), clockFastMinutes);
        await ExecuteAsync(@"
INSERT INTO cpu_utilization_stats
    (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT 20000 + g, taken, $2, 'cpu-catch-up', taken, taken, 10 + g % 3, 0
FROM (SELECT g, $1 - to_minutes(241 + g * 15) AS taken FROM range(0, 2784) AS r(g)) AS t", End, ServerId);

        var found = await new AnomalyDetector(store, new BaselineProvider(store)).DetectAnomaliesAsync(Context(End.AddHours(-2)));

        var spike = Assert.Single(found, f => f.Key == "ANOMALY_CPU_SPIKE");
        Assert.Equal((double)End.AddMinutes(-61).Ticks, spike.Metadata["peak_time_ticks"]);
        Assert.Equal((double)End.AddHours(-2).Ticks, spike.Metadata["tile_start_ticks"]);
        Assert.Equal(90, spike.Metadata["avg_cpu_in_window"], 3);
        Assert.Equal(60, spike.Metadata["window_samples"]);
    }

    [Fact]
    public async Task ACatchUpBatch_CountsInTheBaselineHoursItWasMeasuredIn()
    {
        using var store = new DuckDbInitializer(DbPath);
        await SeedAsync(store, samples: 0);
        var collected = End.AddDays(-7);

        /* A normal sample every 15 minutes for 30 days, except in the four hours the batch holds. */
        await ExecuteAsync(@"
INSERT INTO cpu_utilization_stats
    (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT 20000 + g, taken, $2, 'cpu-catch-up', taken, taken, 10, 0
FROM (SELECT g, $1 - to_minutes(g * 15) AS taken FROM range(1, 2881) AS r(g)) AS t
WHERE taken < $3 - INTERVAL 4 HOUR OR taken >= $3", End, ServerId, collected);
        await ExecuteAsync(@"
INSERT INTO cpu_utilization_stats
    (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT g, $1, $2, 'cpu-catch-up', taken, taken, 90, 0
FROM (SELECT g, $1 - to_minutes(g) AS taken FROM range(1, 241) AS r(g)) AS t", collected, ServerId);

        var ct = TestContext.Current.CancellationToken;
        var provider = new BaselineProvider(store);
        var atCollection = await provider.GetBaselineAsync(ServerId, MetricNames.Cpu, End, ct);
        Assert.Equal((16L, 10.0), ((long)atCollection.SampleCount, Math.Round(atCollection.Mean, 3)));

        /* Three normal weeks of 4 samples, and the batch's 60. */
        var measured = await provider.GetBaselineAsync(ServerId, MetricNames.Cpu, End.AddHours(-1), ct);
        Assert.Equal((72L, Math.Round((12 * 10 + 60 * 90) / 72.0, 3)), ((long)measured.SampleCount, Math.Round(measured.Mean, 3)));
    }

    private static AnalysisContext Context(DateTime start) => new()
    {
        ServerId = ServerId,
        ServerName = "cpu-catch-up",
        TimeRangeStart = start,
        TimeRangeEnd = End,
        CancellationToken = TestContext.Current.CancellationToken
    };

    /// <summary>One collection, at 12:00 unless told otherwise, of a sample a minute up to 12:00: 90 percent before 11:00, 10 percent from
    /// then on. The server's own clock is <paramref name="clockFastMinutes"/> fast.</summary>
    private async Task SeedAsync(DuckDbInitializer store, DateTime? collected = null, int clockFastMinutes = 0, int samples = 201)
    {
        await store.InitializeFromTemplateAsync();
        await ExecuteAsync(@"
INSERT INTO cpu_utilization_stats
    (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT g, $3, $2, 'cpu-catch-up', taken + to_minutes(CAST($4 AS BIGINT)), taken + to_minutes(CAST($4 AS BIGINT)), CASE WHEN g > 60 THEN 90 ELSE 10 END, 0
FROM (SELECT g, $1 - to_minutes(g) AS taken FROM range(0, CAST($5 AS BIGINT)) AS r(g)) AS t
WHERE taken <= $3", End, ServerId, collected ?? End, clockFastMinutes, samples);
    }

    private async Task ExecuteAsync(string sql, params object[] values)
    {
        using var connection = new DuckDBConnection($"Data Source={DbPath}");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}
