/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12100 part B2: what a self-hosted target's <c>pg_host_stats</c> rows do to the analysis facts, the High CPU alert's read and the
/// fleet card. The pure arms run anywhere, the live ones need <c>DARLING_TEST_PG</c>.
/// #1776 own-store: the live test mints its own database through <c>ScratchPostgres</c>, so it does not race the shared store.
/// </summary>
public sealed class PgHostStatsAnalysisTests
{
    private const int ServerId = 912101;
    private const string ServerName = "hoststats-analysis";
    private const long GiB = 1024L * 1024 * 1024;

    [Fact]
    public void AHostCpuReading_BandsOnItsOwnPercent_AndNeverLosesToNoSource()
    {
        Assert.Equal(FleetCpuSource.HostStats, FleetCpuProvenance.ClassifyCpuSource(null, null, true, false, 42.0));
        Assert.Equal(FleetCpuSource.NoSourceForEngine, FleetCpuProvenance.ClassifyCpuSource(null, null, true, false, null));
        /* The Aurora source and the ring buffer keep priority: no target that had one changes arm. */
        Assert.Equal(FleetCpuSource.PerformanceInsights, FleetCpuProvenance.ClassifyCpuSource(null, 30.0, true, true, 42.0));
        Assert.Equal(FleetCpuSource.NotCollected, FleetCpuProvenance.ClassifyCpuSource(null, null, false, false, 42.0));

        Assert.Equal(HealthSeverity.Critical, ServerHealthClassifier.CpuSeverity(96.0, null, FleetCpuSource.HostStats));
        Assert.Equal(HealthSeverity.Healthy, ServerHealthClassifier.CpuSeverity(40.0, null, FleetCpuSource.HostStats));
    }

    [Theory]
    [InlineData(1L, 100L, true)]
    [InlineData(50L, 100L, false)]
    public void TheDataDirectoryMount_FiresWhenUnderTenPercentFree(long freeGiB, long totalGiB, bool fires)
    {
        var fact = new Fact
        {
            Source = PgTargetSources.KernelSource,
            Key = PgTargetFactKeys.HostDiskLow,
            Value = freeGiB * GiB,
            Metadata = { [PgTargetScorer.LocalStorageTotalBytesKey] = totalGiB * GiB },
        };

        Assert.Equal(fires, PgTargetScorer.ScoreBase(fact) > 0);
    }

    [Theory]
    [InlineData(90.0, true)]
    [InlineData(40.0, false)]
    public void AHostCpuFact_IsGradedOnTheFleetBars(double busy, bool fires)
    {
        var fact = new Fact
        {
            Source = PgTargetSources.CpuSource,
            Key = PgTargetFactKeys.CpuPercent,
            Value = busy,
            Metadata = { [PgTargetScorer.CpuCapacityMeasuredKey] = 1, [PgTargetScorer.HostSourceKey] = 1, [PgTargetScorer.CpuPeakCapacityPctKey] = busy },
        };

        Assert.Equal(fires, PgTargetScorer.ScoreBase(fact) > 0);
    }

    [Fact]
    public void TheAdvice_NamesTheHostRead_AndDoesNotTalkAboutAcus()
    {
        var disk = PgTargetAdvice.Static(PgTargetFactKeys.HostDiskLow)!;
        Assert.Contains("get_pg_host_stats", disk.Investigation, StringComparison.Ordinal);

        var cpu = new Fact
        {
            Source = PgTargetSources.CpuSource, Key = PgTargetFactKeys.CpuPercent, Value = 92,
            Metadata = { [PgTargetScorer.CpuCapacityMeasuredKey] = 1, [PgTargetScorer.HostSourceKey] = 1, [PgTargetScorer.CpuPeakCapacityPctKey] = 92, [PgTargetScorer.CpuAvgCapacityPctKey] = 70 },
        };
        var block = PgTargetAdvice.Compose(PgTargetFactKeys.CpuPercent, new System.Collections.Generic.Dictionary<string, Fact> { [cpu.Key] = cpu })!;
        Assert.Contains("Host CPU peaked at 92%", block.Headline, StringComparison.Ordinal);
        Assert.DoesNotContain("ACU", block.Investigation, StringComparison.Ordinal);

        Assert.Contains(PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.HostDiskLow)!, t => t.Tool == "get_pg_replication_slots");
    }

    [Fact]
    public async Task ASelfHostedTarget_GetsCpuMemoryAndDiskFacts_TheAlertReadAndAFleetCard_FromHostStats()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the host stats analysis live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 17, ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        /* Four five-minute snapshots, 16 GiB host, 2 GiB free plus 1 GiB cache (an 81 % used share), the data mount 6 of 100 GiB free. */
        for (var i = 0; i < 4; i++)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_host_stats
    (collection_id, collection_time, server_id, server_name, cpu_busy_percent, cpu_count, memory_total_bytes, memory_used_bytes, memory_free_bytes,
     memory_cache_bytes, data_dir_mount, data_dir_total_bytes, data_dir_used_bytes, data_dir_free_bytes)
VALUES ($1, $2, $3, $4, $5, 8, $6, $7, $8, $9, '/data', $10, $11, $12)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddMinutes(-12 + 4 * i)), ServerId, ServerName, 70.0 + 10 * i,
                16 * GiB, 13 * GiB, 2 * GiB, 1 * GiB, 100 * GiB, 94 * GiB, 6 * GiB);
        }

        await using var postgres = AgentIdentityLiveTests.PoolOfOne(scratch.ConnectionString);
        var context = new AnalysisContext
        {
            ServerId = ServerId, ServerName = ServerName, TimeRangeStart = now.AddHours(-1), TimeRangeEnd = now, ServerUtcOffset = TimeSpan.Zero,
            Coverage = new WindowCoverage { NominalMs = 3_600_000, ObservedMs = 3_600_000, SampleCount = 4 },
        };
        var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);

        var cpu = Assert.Single(facts, f => f.Key == PgTargetFactKeys.CpuPercent);
        Assert.Equal(100.0, cpu.Value);
        Assert.Equal(1, cpu.Metadata[PgTargetScorer.HostSourceKey]);
        Assert.Equal(1, cpu.Metadata[PgTargetScorer.CpuCapacityMeasuredKey]);
        Assert.Equal(4, cpu.Metadata[PgTargetScorer.CpuSampleCountKey]);

        var memory = Assert.Single(facts, f => f.Key == PgTargetFactKeys.HostMemoryPressure);
        Assert.False(memory.Metadata.ContainsKey("unavailable"));
        Assert.Equal(1, memory.Metadata[PgTargetScorer.HostSourceKey]);
        Assert.Equal(3.0 / 16.0, memory.Value, 6);

        var disk = Assert.Single(facts, f => f.Key == PgTargetFactKeys.HostDiskLow);
        Assert.Equal(6.0 * GiB, disk.Value);
        Assert.Equal(100.0 * GiB, disk.Metadata[PgTargetScorer.LocalStorageTotalBytesKey]);

        /* The alert's read: the host's busy percent stands in the capacity column the gate thresholds, oldest first. */
        var samples = await DarlingPgHostStatsReader.GetCpuSamplesSinceAsync(postgres, ServerId, null, now, ct);
        Assert.Equal(new[] { 70.0, 80.0, 90.0, 100.0 }, samples.Select(s => s.CpuPercent).ToArray());
        Assert.All(samples, s => Assert.Equal(s.CpuPercent, s.AcuUtilizationPercent));
        var latest = await DarlingPgHostStatsReader.GetLatestCpuAsync(postgres, ServerId, now, ct);
        Assert.Equal(100.0, latest!.CpuPercent);

        /* The fleet card: no longer NoSourceForEngine, banded on the host's own percent, memory_mb filled from the host. */
        var overview = await DarlingFleetReader.GetFleetOverviewAsync(postgres, now.AddHours(-1), now, now, cancellationToken: ct);
        var card = overview.Cards.Single(c => c.ServerId == ServerId);
        Assert.Equal(FleetCpuSource.HostStats, card.CpuSource);
        Assert.Equal(100.0, card.TotalCpuPercent);
        Assert.Equal(HealthSeverity.Critical, card.CpuSeverity);
        Assert.Equal(16 * 1024.0, card.MemoryMb);
    }

    /// <summary>#12100: the Viewer's fleet card reads the same host row the service's does. A self-hosted target with a stored host row shows
    /// HostStats, its busy percent and the host's memory, and one without a row stays NoSourceForEngine with no memory figure.</summary>
    [Fact]
    public async Task TheViewerCard_OfASelfHostedTarget_ReadsHostStats_AndStaysNoSourceWithoutARow()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the Viewer host stats card live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 17, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId + 1, ServerName + "-silent", MonitoredEngineKind.Postgres, 17, ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        /* An older row with another figure, then the newest: the card reads the newest. */
        foreach (var (minutesAgo, busy) in new[] { (20, 15.0), (2, 88.0) })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_host_stats (collection_id, collection_time, server_id, server_name, cpu_busy_percent, cpu_count, memory_total_bytes)
VALUES ($1, $2, $3, $4, $5, 8, $6)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddMinutes(-minutesAgo)), ServerId, ServerName, busy, 16 * GiB);
        }

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var card = await viewer.GetServerSummaryAsync(ServerId, ServerName, null, ct);
        card.IsPostgres = true;
        Assert.Equal(FleetCpuSource.HostStats, card.CpuSource);
        Assert.Equal(88.0, card.TotalCpuPercent);
        Assert.Equal(16 * 1024.0, card.MemoryMb);
        Assert.Equal(HealthSeverity.Warning, card.CpuSeverity);

        var silent = await viewer.GetServerSummaryAsync(ServerId + 1, ServerName + "-silent", null, ct);
        silent.IsPostgres = true;
        Assert.Equal(FleetCpuSource.NoSourceForEngine, silent.CpuSource);
        Assert.Null(silent.TotalCpuPercent);
        Assert.Null(silent.MemoryMb);
    }
}
