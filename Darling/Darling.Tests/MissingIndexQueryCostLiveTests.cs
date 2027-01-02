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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14567: the analysis pass measures what the queries that want a missing index cost in the window, and the drill-down lists the
/// index of the costliest query first, whatever impact the optimizer estimated.
///
/// <para>#1776 own-store: mints its own scratch database (<see cref="ScratchPostgres"/>).</para>
/// </summary>
public sealed class MissingIndexQueryCostLiveTests
{
    private const int ServerId = -1_456_701;
    private const string CostlyHash = PlanAdvisoryMissingIndexQueriesTests.FirstHash;
    private const string CheapHash = PlanAdvisoryMissingIndexQueriesTests.SecondHash;

    private static readonly string s_costlyPlan = PlanAdvisoryMissingIndexQueriesTests.Plan(CostlyHash, "SELECT costly", "c_costly", 20);
    private static readonly string s_cheapPlan = PlanAdvisoryMissingIndexQueriesTests.Plan(CheapHash, "SELECT cheap", "c_cheap", 99);

    private sealed record Row(string Database, string Hash, string? Plan, long? CpuUs, long Runs, long Reads, int IntervalSeconds = 60, string PlanKey = "plan");

    [Fact]
    public async Task CostlyQueryWithTheLowerImpact_ComesFirstWithItsShare()
    {
        var (fact, rows) = await RunPassAsync(
        [
            new("DbA", CostlyHash, s_costlyPlan, 6_000_000, 300, 3_000),
            new("DbB", CostlyHash, null, 1_000_000, 50, 100),
            new("DbA", CheapHash, s_cheapPlan, 1_000_000, 10, 50),
            new("DbA", "0x00000000000000C3", null, 2_000_000, 5, 10),
            new("DbA", CostlyHash, null, 90_000_000, 9_000, 9_000, IntervalSeconds: 0),
        ]);

        Assert.Equal(2, rows.Length);
        Assert.Equal(CostlyHash, rows[0].GetProperty("query_hash").GetString());
        Assert.Equal("db", rows[0].GetProperty("database").GetString());
        Assert.Contains("SELECT costly", rows[0].GetProperty("query_text").GetString());
        Assert.Equal(300, rows[0].GetProperty("runs").GetInt64());
        Assert.Equal(20, rows[0].GetProperty("avg_cpu_ms").GetDouble());
        Assert.Equal(10, rows[0].GetProperty("avg_reads").GetDouble());
        Assert.Equal(60, rows[0].GetProperty("cpu_share_percent").GetDouble());
        Assert.Equal(CheapHash, rows[1].GetProperty("query_hash").GetString());
        Assert.Equal(10, rows[1].GetProperty("cpu_share_percent").GetDouble());

        Assert.Equal(6_000, fact.Metadata["query_cpu_ms"], 6);
        Assert.Equal(0.6, fact.Metadata["query_cpu_share"], 6);
        Assert.Equal(300, fact.Metadata["query_runs"]);
        Assert.Equal(20, fact.Metadata["query_avg_cpu_ms"], 6);
        Assert.Equal(10, fact.Metadata["query_avg_reads"], 6);
    }

    [Fact]
    public async Task QueryWithUnknownCpu_HasNoCostAndComesLast()
    {
        var (fact, rows) = await RunPassAsync(
        [
            new("DbA", CostlyHash, s_costlyPlan, 3_000_000, 100, 1_000),
            new("DbA", CostlyHash, null, null, 0, 0),
            new("DbA", CheapHash, s_cheapPlan, null, 40, 400),
        ]);

        Assert.Equal([CostlyHash, CheapHash], rows.Select(r => r.GetProperty("query_hash").GetString()));
        Assert.Equal(100, rows[0].GetProperty("cpu_share_percent").GetDouble());
        Assert.All(new[] { "runs", "avg_cpu_ms", "avg_reads", "cpu_share_percent" },
            name => Assert.Equal(JsonValueKind.Null, rows[1].GetProperty(name).ValueKind));
        Assert.Equal(3_000, fact.Metadata["query_cpu_ms"], 6);
    }

    /// <summary>One query text has one hash in every database, and each database's index is shown with that database's own cost.</summary>
    [Fact]
    public async Task SameQueryInTwoDatabases_EachIndexHasItsOwnDatabasesCost()
    {
        var otherPlan = PlanAdvisoryMissingIndexQueriesTests.Plan(CostlyHash, "SELECT costly", "c_costly", 20, database: "DbB");
        var (fact, rows) = await RunPassAsync(
        [
            new("DbC", CostlyHash, null, 5_000_000, 500, 500),
            new("db", CostlyHash, s_costlyPlan, 1_000_000, 10, 100),
            new("DbB", CostlyHash, otherPlan, 4_000_000, 20, 400, PlanKey: "other"),
        ]);

        Assert.Equal(["DbB", "db"], rows.Select(r => r.GetProperty("database").GetString()));
        Assert.Equal([20L, 10L], rows.Select(r => r.GetProperty("runs").GetInt64()));
        Assert.Equal([40.0, 10.0], rows.Select(r => r.GetProperty("cpu_share_percent").GetDouble()));
        Assert.Equal(20, fact.Metadata["query_runs"]);
    }

    /// <summary>The query ran in the index's database, but its CPU there is not known: the other database's cost is not shown in its place.</summary>
    [Fact]
    public async Task UnknownCpuInTheIndexesDatabase_ShowsNoCostOfAnotherDatabase()
    {
        var (fact, rows) = await RunPassAsync(
        [
            new("DbC", CostlyHash, null, 5_000_000, 500, 500),
            new("db", CostlyHash, s_costlyPlan, null, 10, 100),
            new("db", CheapHash, s_cheapPlan, 1_000_000, 10, 50),
        ]);

        Assert.Equal([CheapHash, CostlyHash], rows.Select(r => r.GetProperty("query_hash").GetString()));
        Assert.Equal(JsonValueKind.Null, rows[1].GetProperty("runs").ValueKind);
        Assert.Equal(JsonValueKind.Null, rows[1].GetProperty("cpu_share_percent").ValueKind);
        Assert.Equal(1_000, fact.Metadata["query_cpu_ms"], 6);
    }

    /// <summary>The family's deadline that fires in the cost read leaves the family finished, without a failure. A stop of the whole pass still unwinds.</summary>
    [Fact]
    public async Task DeadlineInTheCostRead_KeepsTheFamily_AndAStopOfThePassDoesNot()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live missing index cost test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        var collector = new PgFactCollector(store);
        var details = PlanAdvisoryAggregator.ExtractCancellable([s_costlyPlan], ct);
        using var passStop = new CancellationTokenSource();
        var end = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var pass = new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = "MissingIndexCostSrv",
            TimeRangeStart = end.AddHours(-4),
            TimeRangeEnd = end,
            CancellationToken = passStop.Token,
        };
        var fact = new Fact { Source = "queries", Key = "MISSING_INDEX", Value = 1, ServerId = ServerId };

        using var deadline = new CancellationTokenSource();
        var finished = await StageDeadline.RunAsync(pass, async () =>
        {
            await deadline.CancelAsync();
            await collector.AddMissingIndexQueryCostAsync(pass, fact, details);
        }, deadline.Token);

        Assert.True(finished);
        Assert.Empty(pass.CollectionFailures);

        await passStop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => collector.AddMissingIndexQueryCostAsync(pass, fact, details));
    }

    /// <summary>Seeds the rows, runs the fact pass and the MISSING_INDEX drill-down, and returns the fact and the detail rows.</summary>
    private static async Task<(Fact Fact, JsonElement[] Rows)> RunPassAsync(Row[] seed)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live missing index cost test.");
        var ct = TestContext.Current.CancellationToken;

        var periodEnd = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            for (var i = 0; i < seed.Length; i++)
                await SeedAsync(connection, periodEnd.AddMinutes(-10 - i), seed[i], ct);
        }

        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        var pass = new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = "MissingIndexCostSrv",
            TimeRangeStart = periodEnd.AddHours(-4),
            TimeRangeEnd = periodEnd,
            ServerUtcOffset = TimeSpan.Zero,
        };
        var facts = await new PgFactCollector(store).CollectFactsAsync(pass);
        var finding = new AnalysisFinding { RootFactKey = "MISSING_INDEX", StoryPath = "MISSING_INDEX", PathKeys = ["MISSING_INDEX"], Severity = 1.0 };
        await new PgDrillDownCollector(store).EnrichFindingsAsync([finding], pass);

        Assert.NotNull(finding.DrillDown);
        return (Assert.Single(facts, f => f.Key == "MISSING_INDEX"),
            JsonSerializer.SerializeToElement(finding.DrillDown["missing_indexes"]).EnumerateArray().ToArray());
    }

    private static async Task SeedAsync(NpgsqlConnection connection, DateTime collectionTime, Row row, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle, query_plan_xml,
     delta_worker_time, delta_execution_count, delta_logical_reads, sample_interval_seconds)
VALUES ($1, $2, $3, 'MissingIndexCostSrv', $4, $5, $6, $7, $8, $9, $10, $11, $12)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(collectionTime);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(row.Database);
        command.Parameters.AddWithValue(row.Hash);
        command.Parameters.AddWithValue($"{row.Hash}-{row.PlanKey}");
        command.Parameters.AddWithValue($"{row.Hash}-{row.PlanKey}-handle");
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Text, (object?)row.Plan ?? DBNull.Value);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Bigint, (object?)row.CpuUs ?? DBNull.Value);
        command.Parameters.AddWithValue(row.Runs);
        command.Parameters.AddWithValue(row.Reads);
        command.Parameters.AddWithValue(row.IntervalSeconds);
        await command.ExecuteNonQueryAsync(ct);
    }
}
