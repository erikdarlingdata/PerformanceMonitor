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
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the class reads the seed the shared DarlingSpeedBudgetSeedFixture builds (its own database on the DARLING_TEST_PG cluster,
   dropped through LiveStoreCleanup.RunOwnedAsync). #11715 phase 2, part F3. */

/// <summary>The SQL Server state reads the first-call pass times answer with data on the seeded store, not an error or an empty read.</summary>
public sealed class DarlingSpeedBudgetStoreSqlServerStateTests : IClassFixture<DarlingSpeedBudgetSeedFixture>
{
    private readonly DarlingSpeedBudgetSeedFixture _fixture;

    public DarlingSpeedBudgetStoreSqlServerStateTests(DarlingSpeedBudgetSeedFixture fixture) => _fixture = fixture;

    private DarlingSeeded Seeded
    {
        get
        {
            Assert.SkipWhen(_fixture.Seeded is null, "Set DARLING_TEST_PG to a Postgres connection string to run the speed-budget seed tests.");
            return _fixture.Seeded!;
        }
    }

    private DarlingSeededServer Busy => Seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Busy);

    /// <summary>get_finops (utilization) and get_finops_inventory cast the CPU percent to DECIMAL(5,2): a seeded value above 999.99 answered 22003.</summary>
    [Fact]
    public async Task Utilization_read_answers_over_the_seeded_cpu_and_memory_samples()
    {
        await using var dataSource = NpgsqlDataSource.Create(Seeded.ConnectionString);
        var dto = await DarlingFinOpsUtilizationReader.GetUtilizationEfficiencyAsync(dataSource, Busy.ServerId, 120, TestContext.Current.CancellationToken);
        Assert.NotNull(dto);
        Assert.True(dto.CpuSamples > 0);
        Assert.InRange(dto.MaxCpuPct, 0, 100);
    }

    /// <summary>get_query_trend reads one (hash, database) of query_stats: the pair the pass resolves for its arguments has to be a pair the table holds.</summary>
    [Fact]
    public async Task Query_trend_finds_history_for_the_hash_and_database_the_pass_resolves()
    {
        var ct = TestContext.Current.CancellationToken;
        var facts = new DarlingFirstCallBudgetHarness.StoreFacts(Seeded.ConnectionString);
        await facts.LoadAsync(ct);
        /* The pass resolves the arguments of the tool from its schema: both required, as the served get_query_trend declares them. */
        var tool = new DarlingFirstCallBudgetHarness.ToolSpec("get_query_trend", [
            new("server_name", "string", false, null, null),
            new("query_hash", "string", true, null, null),
            new("database_name", "string", true, null, null)]);
        var resolved = await DarlingFirstCallBudgetHarness.ResolveArgumentsAsync(tool, Busy, Seeded.EndUtc, facts, ct);
        Assert.Empty(resolved.Missing);
        Assert.Empty(resolved.Fallbacks);
        var hash = resolved.Args["query_hash"]!.GetValue<string>();
        var database = resolved.Args["database_name"]!.GetValue<string>();

        await using var dataSource = NpgsqlDataSource.Create(Seeded.ConnectionString);
        var end = Seeded.EndUtc;
        var history = await DarlingTrendReader.GetQueryHistoryAsync(dataSource, Busy.ServerId, database, hash, end.AddHours(-24), end, nowUtc: end, cancellationToken: ct);
        string where;
        await using (var command = dataSource.CreateCommand("SELECT string_agg(DISTINCT database_name, ',') || ' rows=' || count(*) FROM collect.query_stats WHERE server_id = $1 AND query_hash = $2"))
        {
            command.Parameters.AddWithValue(Busy.ServerId);
            command.Parameters.AddWithValue(hash);
            where = Convert.ToString(await command.ExecuteScalarAsync(ct)) ?? "none";
        }

        Assert.True(history.Points.Count > 0, $"hash {hash} database {database} end {end:O}: query_stats holds the hash in {where}");
    }

    /// <summary>The store's own read telemetry is empty on a fresh store: get_read_latency and get_slow_reads answer from rows inside the default window.</summary>
    [Fact]
    public async Task Read_latency_and_slow_reads_hold_rows_inside_the_default_window()
    {
        await using var dataSource = NpgsqlDataSource.Create(Seeded.ConnectionString);
        var from = Seeded.EndUtc.AddHours(-24);
        foreach (var (table, column) in new[] { ("read_latency", "metric_time"), ("slow_reads", "read_time") })
        {
            await using var command = dataSource.CreateCommand($"SELECT count(*) FROM collect.{table} WHERE {column} >= $1");
            command.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
            Assert.True(Convert.ToInt64(await command.ExecuteScalarAsync(TestContext.Current.CancellationToken)) > 0, table + " holds no row in the last 24 hours");
        }
    }

    /// <summary>The SQL Agent reads answer "the collector has never run" when collection_log holds no good run of it: running_jobs must find rows and a logged run.</summary>
    [Fact]
    public async Task Running_jobs_read_finds_the_latest_snapshot_and_a_logged_run()
    {
        await using var dataSource = NpgsqlDataSource.Create(Seeded.ConnectionString);
        var read = await DarlingJobReader.ReadRunningJobsAsync(dataSource, Busy.ServerId, TestContext.Current.CancellationToken);
        Assert.NotEmpty(read.Jobs);
    }

    /// <summary>The Viewer's Overview deadlock trend and the web Overview read a 24-hour window ending when the pass runs, a little after the seed's end: the busy server needs a deadlock inside it.</summary>
    [Fact]
    public async Task Deadlock_trend_finds_a_deadlock_in_the_24_hours_before_the_pass_runs()
    {
        var ct = TestContext.Current.CancellationToken;
        var now = Seeded.EndUtc.AddMinutes(30);
        await using var viewer = new ViewerDataService(Seeded.ConnectionString, 30);
        var trend = await viewer.GetDeadlockTrendAsync(Busy.ServerId, now.AddHours(-24), now, ct);
        Assert.NotEmpty(trend);
    }

    /// <summary>The Performance Trends charts mark the baseline discontinuities of their window: the busy server needs one inside the last 24 hours.</summary>
    [Fact]
    public async Task Baseline_discontinuity_read_finds_a_marker_in_the_24_hours_before_the_pass_runs()
    {
        var ct = TestContext.Current.CancellationToken;
        var now = Seeded.EndUtc.AddMinutes(30);
        await using var viewer = new ViewerDataService(Seeded.ConnectionString, 30);
        var markers = await viewer.GetBaselineDiscontinuitiesAsync(Busy.ServerId, now.AddHours(-24), now, ct);
        Assert.NotEmpty(markers);
    }
}
