/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints its own scratch database through ScratchPostgres, so the class is deliberately NOT
   [Collection("live-postgres")]. */
/// <summary>#14261: one collection after an outage stores hours of CPU samples, and a short window reads only the samples taken in it.</summary>
public sealed class CpuCatchUpWindowLiveTests
{
    private const int QuietNow = 14261;
    private const int BusyNow = 14262;

    /* The window's end: a whole hour of the running day, so the baseline's hours line up with the window's. */
    private static readonly DateTime End = DateTime.SpecifyKind(DateTime.UtcNow.Date.AddHours(DateTime.UtcNow.Hour), DateTimeKind.Unspecified);

    [Fact]
    public async Task TheCpuShare_AveragesOnlyTheWindowsOwnSamples()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateStoreAsync(ct);
        await using var postgres = await SeedAsync(scratch, End, ct);

        var cpu = await DarlingDataReader.GetCpuWindowAggregateAsync(postgres, QuietNow, End.AddHours(-1), End, ct);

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
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateStoreAsync(ct);
        await using var postgres = await SeedAsync(scratch, End, ct);

        var facts = await new PgFactCollector(postgres).CollectFactsAsync(Context(QuietNow, ct));

        var cpu = Assert.Single(facts, f => f.Key == "CPU_SQL_PERCENT");
        Assert.Equal(10, cpu.Value, 3);
        Assert.Equal(10, cpu.Metadata["max_sql_cpu"], 3);
        Assert.DoesNotContain(facts, f => f.Key == "CPU_SPIKE");
    }

    [Fact]
    public async Task TheCpuAnomaly_JudgesOnlyTheWindowsOwnSamples()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateStoreAsync(ct);
        /* The detector's window leaves its end out, so the collection is a minute before it. */
        await using var postgres = await SeedAsync(scratch, End.AddMinutes(-1), ct);
        await SeedHistoryAsync(postgres, ct);

        var detector = new PgAnomalyDetector(postgres, new PgBaselineProvider(postgres), NullLogger.Instance);
        var quiet = await detector.DetectAnomaliesAsync(Context(QuietNow, ct));
        var busy = await detector.DetectAnomaliesAsync(Context(BusyNow, ct));

        Assert.DoesNotContain(quiet, f => f.Key == "ANOMALY_CPU_SPIKE");
        var spike = Assert.Single(busy, f => f.Key == "ANOMALY_CPU_SPIKE");
        Assert.Equal(90, spike.Metadata["avg_cpu_in_window"], 3);
        Assert.Equal(60, spike.Metadata["window_samples"]);
    }

    [Fact]
    public async Task AServerWhoseClockIsFast_KeepsItsSamplesInAWindowEndingNow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateStoreAsync(ct);
        await using var postgres = await SeedAsync(scratch, End, ct, clockFastMinutes: 10, samples: 5);
        var start = End.AddMinutes(-5);

        var share = await DarlingDataReader.GetCpuWindowAggregateAsync(postgres, QuietNow, start, End, ct);
        var facts = await new PgFactCollector(postgres).CollectFactsAsync(Context(QuietNow, ct, start));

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
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateStoreAsync(ct);
        await using var postgres = await SeedAsync(scratch, End.AddMinutes(-1), ct, clockFastMinutes);
        await SeedHistoryAsync(postgres, ct);

        var detector = new PgAnomalyDetector(postgres, new PgBaselineProvider(postgres), NullLogger.Instance);
        var found = await detector.DetectAnomaliesAsync(Context(QuietNow, ct, End.AddHours(-2)));

        var spike = Assert.Single(found, f => f.Key == "ANOMALY_CPU_SPIKE");
        Assert.Equal((double)End.AddMinutes(-61).Ticks, spike.Metadata["peak_time_ticks"]);
        Assert.Equal((double)End.AddHours(-2).Ticks, spike.Metadata["tile_start_ticks"]);
        Assert.Equal(90, spike.Metadata["avg_cpu_in_window"], 3);
        Assert.Equal(60, spike.Metadata["window_samples"]);
    }

    [Fact]
    public async Task ACatchUpBatch_CountsInTheBaselineHoursItWasMeasuredIn()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateStoreAsync(ct);
        await using var postgres = await SeedAsync(scratch, End, ct, samples: 0);
        var collected = End.AddDays(-7);
        await using (var connection = await postgres.OpenConnectionAsync(ct))
        {
            /* A normal sample every 15 minutes for 30 days, except in the four hours the batch holds. */
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO cpu_utilization_stats
                    (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
                SELECT 20000 + g, t.at, $1, 'cpu-catch-up', t.at, t.at, 10, 0
                FROM generate_series(1, 2880) AS g
                CROSS JOIN LATERAL (SELECT $2::timestamp - make_interval(mins => g * 15) AS at) AS t
                WHERE t.at < $3::timestamp - INTERVAL '4 hours' OR t.at >= $3::timestamp
                """, QuietNow, End, collected);
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO cpu_utilization_stats
                    (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
                SELECT g, $2::timestamp, $1, 'cpu-catch-up', t.at, t.at, 90, 0
                FROM generate_series(1, 240) AS g
                CROSS JOIN LATERAL (SELECT $2::timestamp - make_interval(mins => g) AS at) AS t
                """, QuietNow, collected);
        }

        var provider = new PgBaselineProvider(postgres);
        var atCollection = await provider.GetBaselineAsync(QuietNow, MetricNames.Cpu, DateTime.SpecifyKind(End, DateTimeKind.Utc), ct);
        Assert.Equal((16L, 10.0), ((long)atCollection.SampleCount, Math.Round(atCollection.Mean, 3)));

        /* Three normal weeks of 4 samples, and the batch's 60. */
        var measured = await provider.GetBaselineAsync(QuietNow, MetricNames.Cpu, DateTime.SpecifyKind(End.AddHours(-1), DateTimeKind.Utc), ct);
        Assert.Equal((72L, Math.Round((12 * 10 + 60 * 90) / 72.0, 3)), ((long)measured.SampleCount, Math.Round(measured.Mean, 3)));
    }

    private static AnalysisContext Context(int serverId, CancellationToken ct, DateTime? start = null) => new()
    {
        ServerId = serverId,
        ServerName = "cpu-catch-up",
        TimeRangeStart = DateTime.SpecifyKind(start ?? End.AddHours(-1), DateTimeKind.Utc),
        TimeRangeEnd = DateTime.SpecifyKind(End, DateTimeKind.Utc),
        ServerUtcOffset = TimeSpan.Zero,
        CancellationToken = ct
    };

    private static async Task<ScratchPostgres> CreateStoreAsync(CancellationToken ct)
    {
        var baseConnection = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnection), "Set DARLING_TEST_PG to a Postgres connection string to run the CPU catch-up window live tests.");
        return await ScratchPostgres.CreateAsync(baseConnection!, ct);
    }

    /// <summary>A month of ordinary samples for the baseline, up to four hours before the window's end.</summary>
    private static async Task SeedHistoryAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, """
            INSERT INTO cpu_utilization_stats
                (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
            SELECT 20000 + s.id * 10000 + g, t.at, s.id, 'cpu-catch-up', t.at, t.at, 10 + g % 3, 0
            FROM (VALUES ($1), ($2)) AS s(id)
            CROSS JOIN generate_series(0, 2783) AS g
            CROSS JOIN LATERAL (SELECT $3::timestamp - make_interval(mins => 241 + g * 15) AS at) AS t
            """, QuietNow, BusyNow, End);
        await TimescaleSupport.EnsureBaselineFallbackViewsAsync(connection, null, ct);
    }

    /// <summary>One collection of a sample a minute, up to the window's end. The quiet server is at 90 percent before the
    /// last hour and at 10 in it, the busy server the other way round. The servers' own clocks are <paramref name="clockFastMinutes"/> fast.</summary>
    private static async Task<NpgsqlDataSource> SeedAsync(ScratchPostgres scratch, DateTime collected, CancellationToken ct, int clockFastMinutes = 0, int samples = 201)
    {
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString;
        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO cpu_utilization_stats
                    (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
                SELECT s.id * 1000 + g, $3::timestamp, s.id, 'cpu-catch-up', t.at + make_interval(mins => $5), t.at + make_interval(mins => $5), CASE WHEN (g > 60) = (s.id = $1) THEN 90 ELSE 10 END, 0
                FROM (VALUES ($1), ($2)) AS s(id)
                CROSS JOIN generate_series(0, $6 - 1) AS g
                CROSS JOIN LATERAL (SELECT $4::timestamp - make_interval(mins => g) AS at) AS t
                WHERE t.at <= $3::timestamp
                """, QuietNow, BusyNow, collected, End, clockFastMinutes, samples);
        }

        return NpgsqlDataSource.Create(connectionString);
    }
}
