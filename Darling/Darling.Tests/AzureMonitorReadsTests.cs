/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12299 second change: the reads that said CPU and memory come only from Aurora now know an Azure flexible server with a stored resource id
/// has Azure Monitor rows in <c>pg_cpu_utilization</c>. The fleet card names the source, <c>get_pg_cpu_utilization</c> says to set the resource
/// id when there is none, and the analysis facts read the percent without ever making bytes from it. A plain self-hosted target is unchanged.
/// </summary>
public sealed class AzureMonitorReadsTests
{
    [Fact]
    public void CpuSource_NamesAzureMonitor_WithAnId_AndThePreconditionWithout_AndLeavesTheOtherKindsAlone()
    {
        Assert.Equal(FleetCpuSource.AzureMonitor, FleetCpuProvenance.ClassifyCpuSource(null, 40.0, true, false, null, isAzurePostgres: true, hasAzureResourceId: true));
        Assert.Equal(FleetCpuSource.NotCollected, FleetCpuProvenance.ClassifyCpuSource(null, null, true, false, null, isAzurePostgres: true, hasAzureResourceId: true));
        Assert.Equal(FleetCpuSource.PreconditionAzureResourceId, FleetCpuProvenance.ClassifyCpuSource(null, null, true, false, null, isAzurePostgres: true, hasAzureResourceId: false));
        /* Plain self-hosted and Aurora keep their words. */
        Assert.Equal(FleetCpuSource.NoSourceForEngine, FleetCpuProvenance.ClassifyCpuSource(null, null, true, false, null));
        Assert.Equal(FleetCpuSource.PerformanceInsights, FleetCpuProvenance.ClassifyCpuSource(null, 30.0, true, true, null));
        /* A fixed-capacity reading bands on itself, as plain RDS does. */
        Assert.Equal(40.0, FleetCpuProvenance.CapacityInputPercent(null, 40.0, FleetCpuSource.AzureMonitor, true));
    }

    [Fact]
    public void CpuSource_NamesGoogleCloudMonitoring_AndTheAlertReadsItsRows()
    {
        Assert.Equal(FleetCpuSource.GoogleMonitoring, FleetCpuProvenance.ClassifyCpuSource(null, 40.0, true, false, isGooglePostgres: true));
        Assert.Equal(FleetCpuSource.NotCollected, FleetCpuProvenance.ClassifyCpuSource(null, null, true, false, cpuCollectorBand: "HEALTHY", isGooglePostgres: true, hasGoogleResourceName: true));
        Assert.Equal(FleetCpuSource.PreconditionGoogleResourceName, FleetCpuProvenance.ClassifyCpuSource(null, null, true, false, cpuCollectorBand: "HEALTHY", isGooglePostgres: true));
        Assert.Equal(40.0, FleetCpuProvenance.CapacityInputPercent(null, 40.0, FleetCpuSource.GoogleMonitoring, true));

        var named = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAlloyDb = true, GoogleResourceName = GoogleCloudClientTests.AlloyDb };
        Assert.Equal(FleetCpuSource.GoogleMonitoring, DarlingWorker.PgCpuSource(named));
        Assert.False(DarlingWorker.PgCpuUsesHostStats(named));
        Assert.True(DarlingWorker.PgCpuUsesHostStats(new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAlloyDb = true }));
    }

    [Fact]
    public void MemoryPercent_BecomesAShare_NeverBytes_AndTheCompositionCheckIsNotMade()
    {
        var samples = new[] { 70.0, 92.0, 95.0, 96.0 }
            .Select(p => new PgTargetFactCollector.HostMemorySample(null, null, null, null, null, MemoryPercent: p)).ToList();
        var summary = PgTargetFactCollector.SummariseHostMemory(samples, 3);
        Assert.Null(summary.TotalMinBytes);
        Assert.Equal(0.04, summary.MinReclaimableShare!.Value, 6);
        /* The worst share held for three consecutive samples: the run 92, 95, 96 holds a reclaimable share of at most 0.08. */
        Assert.Equal(0.08, summary.SustainedMinReclaimableShare!.Value, 6);

        var facts = new System.Collections.Generic.List<PerformanceMonitor.Analysis.Fact>();
        PgTargetFactCollector.EmitMemoryFacts(new AnalysisContext { ServerId = 1 }, facts, summary, PgTargetFactCollector.ReadTerms(
            new System.Collections.Generic.Dictionary<string, (string?, string?)>
            {
                ["shared_buffers"] = ("16384", "8kB"), ["work_mem"] = ("4096", "kB"), ["max_connections"] = ("100", null),
            }), 60, isAurora: false, azureMonitor: true);
        var pressure = Assert.Single(facts);
        Assert.Equal(PgTargetFactKeys.HostMemoryPressure, pressure.Key);
        Assert.False(pressure.Metadata.ContainsKey("unavailable"));
        Assert.Equal(1, pressure.Metadata[PgTargetScorer.HostMemoryPercentSourceKey]);
        Assert.False(pressure.Metadata.ContainsKey(PgTargetScorer.MemoryTotalMinBytesKey));
    }

    [Fact]
    public void MemoryPercent_WithTheInstancesSize_KeepsThePercentShares_AndGivesTheTotalAndTheCompositionCheck()
    {
        const long Gb = 1024L * 1024 * 1024;
        var samples = new[] { (70.0, (long?)null), (92.0, 8 * Gb), (95.0, 4 * Gb), (96.0, 8 * Gb) }
            .Select(p => new PgTargetFactCollector.HostMemorySample(p.Item2, null, null, null, null, MemoryPercent: p.Item1)).ToList();
        var facts = new System.Collections.Generic.List<PerformanceMonitor.Analysis.Fact>();
        PgTargetFactCollector.EmitMemoryFacts(new AnalysisContext { ServerId = 1 }, facts, PgTargetFactCollector.SummariseHostMemory(samples, 3), PgTargetFactCollector.ReadTerms(
            new System.Collections.Generic.Dictionary<string, (string?, string?)>
            {
                ["shared_buffers"] = ("16384", "8kB"), ["work_mem"] = ("4096", "kB"), ["max_connections"] = ("100", null),
            }), 60, isAurora: false, isGoogle: true);

        var pressure = Assert.Single(facts, f => f.Key == PgTargetFactKeys.HostMemoryPressure);
        Assert.Equal(1, pressure.Metadata[PgTargetScorer.HostMemoryPercentSourceKey]);
        Assert.Equal(0.04, pressure.Value, 6);
        Assert.Equal(0.08, pressure.Metadata[PgTargetScorer.HostMemorySustainedMinReclaimableShareKey], 6);
        Assert.Equal(4.0 * Gb, pressure.Metadata[PgTargetScorer.MemoryTotalMinBytesKey]);
        Assert.Equal(8.0 * Gb, pressure.Metadata[PgTargetScorer.MemoryTotalMaxBytesKey]);
        /* 128 MB of shared_buffers and 100 connections of 4 MB, over the smallest size. */
        var sum = Assert.Single(facts, f => f.Key == PgTargetFactKeys.ConfigMemoryOvercommit);
        Assert.Equal(528.0 / 4096.0, sum.Value, 6);
    }

    [Fact]
    public void ZeroRows_OnAzureWithAnId_IsUnavailableNotNoSource_AndOnAPlainTargetStaysNoSource()
    {
        var empty = PgTargetFactCollector.SummariseHostMemory([], 3);
        var azure = new System.Collections.Generic.List<PerformanceMonitor.Analysis.Fact>();
        PgTargetFactCollector.EmitMemoryFacts(new AnalysisContext { ServerId = 1 }, azure, empty, null, null, isAurora: false, azureMonitor: true);
        var unavailable = Assert.Single(azure);
        Assert.Equal(1, unavailable.Metadata["unavailable"]);
        Assert.Equal(1, unavailable.Metadata[PgTargetScorer.HostMemoryReasonAzureNoRowsKey]);
        Assert.False(unavailable.Metadata.ContainsKey(PgTargetScorer.HostMemoryReasonNoSourceKey));

        var plain = new System.Collections.Generic.List<PerformanceMonitor.Analysis.Fact>();
        PgTargetFactCollector.EmitMemoryFacts(new AnalysisContext { ServerId = 1 }, plain, empty, null, null, isAurora: false);
        Assert.Equal(1, Assert.Single(plain).Metadata[PgTargetScorer.HostMemoryReasonNoSourceKey]);
    }
}

/// <summary>The same three reads against a live store, with a server of each kind and the rows an Azure Monitor read writes.</summary>
[Collection("live-postgres")]
public sealed class AzureMonitorReadsLiveTests
{
    private const int WithIdServerId = -991_2991;
    private const int NoIdServerId = -991_2992;
    private const int EmptyWithIdServerId = -991_2993;
    private const int PlainServerId = -991_2994;
    private static readonly int[] Ids = [WithIdServerId, NoIdServerId, EmptyWithIdServerId, PlainServerId];

    private const string ResourceId = "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/rg/providers/Microsoft.DBforPostgreSQL/flexibleServers/az1";

    [Fact]
    public async Task AzureTargets_ReadTheirRows_TheMissingIdIsAPrecondition_AndPlainTargetsStayNotCollected()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the Azure Monitor reads against a store.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await CleanAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, WithIdServerId, "az-with-id", "azure-postgres", 16, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, NoIdServerId, "az-no-id", "azure-postgres", 16, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, EmptyWithIdServerId, "az-empty", "azure-postgres", 16, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, PlainServerId, "plain-pg", "postgres", 16, ct);
            foreach (var (id, name) in new[] { (WithIdServerId, "az-with-id"), (NoIdServerId, "az-no-id"), (EmptyWithIdServerId, "az-empty") })
            {
                using var cmd = new NpgsqlCommand("INSERT INTO config_monitored_servers (server_id, name, host, is_enabled, azure_resource_id) VALUES ($1, $2, $2, TRUE, $3)", connection);
                cmd.Parameters.AddWithValue(id);
                cmd.Parameters.AddWithValue(name);
                cmd.Parameters.Add(new NpgsqlParameter { Value = id == NoIdServerId ? DBNull.Value : ResourceId, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
                await cmd.ExecuteNonQueryAsync(ct);
            }

            var now = DateTime.UtcNow;
            var windowEnd = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc).AddMinutes(-1);
            /* One row a minute, five minutes: the memory percent runs 70 to 96, so three consecutive rows sit above 90. */
            var memory = new[] { 70.0, 92.0, 95.0, 96.0, 93.0 };
            for (var i = 0; i < memory.Length; i++)
            {
                using var cmd = new NpgsqlCommand(@"
INSERT INTO pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent, memory_percent)
VALUES ($1, $2, $3, 'az-with-id', $2, $4, $5)", connection);
                cmd.Parameters.AddWithValue(CollectionIdGenerator.Next());
                cmd.Parameters.AddWithValue(DateTime.SpecifyKind(windowEnd.AddMinutes(-i - 1), DateTimeKind.Unspecified));
                cmd.Parameters.AddWithValue(WithIdServerId);
                cmd.Parameters.AddWithValue(40.0 + i * 5);
                cmd.Parameters.AddWithValue(memory[i]);
                await cmd.ExecuteNonQueryAsync(ct);
            }

            /* ── 3. get_pg_cpu_utilization ── */
            string Status(string json)
            {
                using var doc = JsonDocument.Parse(json);
                return doc.RootElement.TryGetProperty("status", out var s) ? s.GetString()! : "data";
            }

            var azureCpu = await DarlingMcpPgCpuUtilizationTools.GetPgCpuUtilization(postgres, "az-with-id", cancellationToken: ct);
            Assert.Equal("data", Status(azureCpu));
            using (var doc = JsonDocument.Parse(azureCpu))
            {
                /* The highest stored minute, every row counted as a memory sample, and no other cloud named as the source. */
                var samples = doc.RootElement.GetProperty("samples").EnumerateArray().ToList();
                Assert.Equal(96.0, samples.Max(s => s.GetProperty("memory_percent").GetDouble()));
                Assert.Equal(memory.Length, samples.Sum(s => s.GetProperty("memory_samples_in_bucket").GetInt64()));
                Assert.DoesNotContain("AWS", doc.RootElement.GetProperty("note").GetString()!, StringComparison.Ordinal);
                ViewsListPollBehaviourTests.AssertReadyMadeLineKeysAreIn("get_pg_cpu_utilization", doc.RootElement);
            }

            var stored = await DarlingPgCpuUtilizationReader.GetHistoryAsync(postgres, WithIdServerId, windowEnd.AddHours(-1), windowEnd, ct);
            Assert.Equal(memory.Reverse(), stored.Select(s => s.MemoryPercent ?? -1));
            var noId = await DarlingMcpPgCpuUtilizationTools.GetPgCpuUtilization(postgres, "az-no-id", cancellationToken: ct);
            Assert.Equal("precondition", Status(noId));
            Assert.Contains("azure_resource_id", noId);
            /* #12948: no run of the collector is logged for the range, so nothing was watched. */
            Assert.Equal("unavailable", Status(await DarlingMcpPgCpuUtilizationTools.GetPgCpuUtilization(postgres, "az-empty", cancellationToken: ct)));
            Assert.Equal("not_collected", Status(await DarlingMcpPgCpuUtilizationTools.GetPgCpuUtilization(postgres, "plain-pg", cancellationToken: ct)));

            /* ── 2. the fleet card's cpu_source ── */
            var fleet = await DarlingFleetReader.GetFleetOverviewAsync(postgres, now.AddHours(-1), now, now, cancellationToken: ct);
            FleetCpuSource SourceOf(int id) => fleet.Cards.Single(c => c.ServerId == id).CpuSource;
            Assert.Equal(FleetCpuSource.AzureMonitor, SourceOf(WithIdServerId));
            Assert.Equal(FleetCpuSource.PreconditionAzureResourceId, SourceOf(NoIdServerId));
            Assert.Equal(FleetCpuSource.NotCollected, SourceOf(EmptyWithIdServerId));
            Assert.Equal(FleetCpuSource.NoSourceForEngine, SourceOf(PlainServerId));

            /* ── 1. the analysis facts ── */
            async Task<System.Collections.Generic.List<PerformanceMonitor.Analysis.Fact>> FactsAsync(int id, string name)
            {
                var context = new AnalysisContext
                {
                    ServerId = id, ServerName = name, TimeRangeStart = windowEnd.AddHours(-1), TimeRangeEnd = windowEnd, ServerUtcOffset = TimeSpan.Zero,
                };
                return await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
            }

            var withId = await FactsAsync(WithIdServerId, "az-with-id");
            var cpu = Assert.Single(withId, f => f.Key == PgTargetFactKeys.CpuPercent);
            Assert.Equal(1, cpu.Metadata[PgTargetScorer.AzureMonitorKey]);
            Assert.Equal(1, cpu.Metadata[PgTargetScorer.CpuCapacityMeasuredKey]);
            Assert.False(cpu.Metadata.ContainsKey(PgTargetScorer.PlainRdsKey));
            Assert.Equal(60.0, cpu.Value);
            var pressure = Assert.Single(withId, f => f.Key == PgTargetFactKeys.HostMemoryPressure);
            Assert.False(pressure.Metadata.ContainsKey("unavailable"));
            Assert.Equal(1, pressure.Metadata[PgTargetScorer.HostMemoryPercentSourceKey]);
            Assert.False(pressure.Metadata.ContainsKey(PgTargetScorer.MemoryTotalMinBytesKey));
            Assert.DoesNotContain(withId, f => f.Key == PgTargetFactKeys.ConfigMemoryOvercommit);

            var empty = await FactsAsync(EmptyWithIdServerId, "az-empty");
            var emptyCpu = Assert.Single(empty, f => f.Key == PgTargetFactKeys.CpuPercent);
            Assert.Equal(1, emptyCpu.Metadata[PgTargetScorer.UnavailableKey]);
            var emptyMemory = Assert.Single(empty, f => f.Key == PgTargetFactKeys.HostMemoryPressure);
            Assert.Equal(1, emptyMemory.Metadata[PgTargetScorer.HostMemoryReasonAzureNoRowsKey]);
            Assert.False(emptyMemory.Metadata.ContainsKey(PgTargetScorer.HostMemoryReasonNoSourceKey));

            var noIdFacts = await FactsAsync(NoIdServerId, "az-no-id");
            Assert.DoesNotContain(noIdFacts, f => f.Key == PgTargetFactKeys.CpuPercent);
            Assert.Equal(1, Assert.Single(noIdFacts, f => f.Key == PgTargetFactKeys.HostMemoryPressure).Metadata[PgTargetScorer.HostMemoryReasonNoSourceKey]);

            var plain = await FactsAsync(PlainServerId, "plain-pg");
            Assert.DoesNotContain(plain, f => f.Key == PgTargetFactKeys.CpuPercent);
            Assert.Equal(1, Assert.Single(plain, f => f.Key == PgTargetFactKeys.HostMemoryPressure).Metadata[PgTargetScorer.HostMemoryReasonNoSourceKey]);
        }
        finally
        {
            await CleanAsync(connection, ct);
        }
    }

    /// <summary>#13238: an empty server-log read is a precondition for a flexible server with no id, a permanent gap for HorizonDB (told by its id
    /// or its host), and neither for a flexible server with an id.</summary>
    [Fact]
    public async Task TheServerLogReads_TellAMissingIdFromHorizonDb()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the server log reads against a store.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await CleanAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);
        try
        {
            var horizonId = "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/rg/providers/Microsoft.HorizonDb/clusters/hz1";
            foreach (var (id, name, host, resourceId) in new (int, string, string, string?)[]
            {
                (WithIdServerId, "az-with-id", "az-with-id", ResourceId), (NoIdServerId, "az-no-id", "az-no-id", null),
                (EmptyWithIdServerId, "hz-with-id", "hz-with-id", horizonId), (PlainServerId, "hz-no-id", "hz1.region.horizondb.azure.com", null),
            })
            {
                await PgTargetFactCollectorTests.RegisterServerAsync(connection, id, name, "azure-postgres", 17, ct);
                using var cmd = new NpgsqlCommand("INSERT INTO config_monitored_servers (server_id, name, host, is_enabled, azure_resource_id) VALUES ($1, $2, $3, TRUE, $4)", connection);
                cmd.Parameters.AddWithValue(id);
                cmd.Parameters.AddWithValue(name);
                cmd.Parameters.AddWithValue(host);
                cmd.Parameters.Add(new NpgsqlParameter { Value = (object?)resourceId ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
                await cmd.ExecuteNonQueryAsync(ct);
            }

            static string Status(string json)
            {
                using var doc = JsonDocument.Parse(json);
                return doc.RootElement.GetProperty("status").GetString()!;
            }

            foreach (var read in new Func<string, Task<string>>[]
            {
                name => DarlingMcpPgDeadlockTools.GetPgDeadlocks(postgres, server_name: name, cancellationToken: ct),
                name => DarlingMcpPgDeadlockTools.GetPgDeadlockDetail(postgres, name, cancellationToken: ct),
                name => DarlingMcpPgLogEventTools.GetPgLogSummary(postgres, server_name: name, cancellationToken: ct),
                name => DarlingMcpPgPlanTools.GetPgPlans(postgres, server_name: name, cancellationToken: ct),
            })
            {
                var noId = await read("az-no-id");
                Assert.Equal("precondition", Status(noId));
                Assert.Contains("azure_resource_id", noId, StringComparison.Ordinal);
                Assert.Contains("logfiles.download_enable", noId, StringComparison.Ordinal);
                foreach (var horizon in new[] { "hz-with-id", "hz-no-id" })
                {
                    var gap = await read(horizon);
                    Assert.Equal("not_collected", Status(gap));
                    Assert.Contains("HorizonDB", gap, StringComparison.Ordinal);
                }

                var withId = await read("az-with-id");
                Assert.NotEqual("not_collected", Status(withId));
                Assert.DoesNotContain("azure_resource_id", withId, StringComparison.Ordinal);
            }
        }
        finally
        {
            await CleanAsync(connection, ct);
        }
    }

    private static async Task CleanAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var table in new[] { "pg_cpu_utilization", "config_monitored_servers", "servers" })
        {
            using var cmd = new NpgsqlCommand($"DELETE FROM {table} WHERE server_id = ANY($1)", connection);
            cmd.Parameters.AddWithValue(Ids);
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }
}
