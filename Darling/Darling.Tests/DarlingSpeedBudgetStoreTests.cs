/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the class seeds its own database on the DARLING_TEST_PG cluster (DarlingSpeedBudgetStore.SeedAsync) and drops it
   through LiveStoreCleanup.RunOwnedAsync. #11715 phase 2. */

/// <summary>The seeded store the tests read: one seed at scale 0.01 with no service-state phases, shared by the class.</summary>
public sealed class DarlingSpeedBudgetSeedFixture : IAsyncLifetime
{
    internal const double Scale = 0.01;

    internal DarlingSeeded? Seeded { get; private set; }

    public async ValueTask InitializeAsync()
    {
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        if (string.IsNullOrEmpty(admin))
        {
            return;
        }

        Seeded = await DarlingSpeedBudgetStore.SeedAsync(admin, DateTime.UtcNow, Scale, phases: null, CancellationToken.None);
    }

    public async ValueTask DisposeAsync()
    {
        var seeded = Seeded;
        if (seeded is not null)
        {
            await LiveStoreCleanup.RunOwnedAsync(bodySucceeded: true, () => DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None));
        }
    }
}

public sealed class DarlingSpeedBudgetStoreTests : IClassFixture<DarlingSpeedBudgetSeedFixture>
{
    private readonly DarlingSpeedBudgetSeedFixture _fixture;

    public DarlingSpeedBudgetStoreTests(DarlingSpeedBudgetSeedFixture fixture) => _fixture = fixture;

    private DarlingSeeded Seeded
    {
        get
        {
            Assert.SkipWhen(_fixture.Seeded is null, "Set DARLING_TEST_PG to a Postgres connection string to run the speed-budget seed tests.");
            return _fixture.Seeded!;
        }
    }

    private static async Task<List<object?[]>> QueryAsync(DarlingSeeded seeded, string sql)
    {
        await using var connection = new NpgsqlConnection(seeded.ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await using var reader = await command.ExecuteReaderAsync();
        var result = new List<object?[]>();
        while (await reader.ReadAsync())
        {
            var row = new object[reader.FieldCount];
            reader.GetValues(row);
            result.Add(row.Select(v => v is DBNull ? null : v).ToArray());
        }

        return result;
    }

    /// <summary>The seed's day slices run from the seed's start, not from midnight.</summary>
    private static string DaySlice(DarlingSeeded seeded) =>
        $"floor(extract(epoch FROM collection_time - TIMESTAMP '{seeded.StartUtc:yyyy-MM-dd HH:mm:ss}') / 86400)";

    private static async Task<long> CountAsync(DarlingSeeded seeded, string sql) => Convert.ToInt64((await QueryAsync(seeded, sql))[0][0]);

    [Fact]
    public async Task EveryServerKind_IsRegistered_WithItsRegistryRow()
    {
        var seeded = Seeded;
        Assert.Equal(
            new[] { "Blocking", "Busy", "PostgreSql", "Quiet", "Quiet" },
            seeded.Servers.Select(s => s.Kind.ToString()).OrderBy(k => k, StringComparer.Ordinal).ToArray());

        var registered = await QueryAsync(seeded, "SELECT s.server_id, s.engine_kind, (SELECT count(*) FROM config.config_monitored_servers m WHERE m.server_id = s.server_id) FROM collect.servers s");
        Assert.Equal(seeded.Servers.Count, registered.Count);
        foreach (var server in seeded.Servers)
        {
            var row = Assert.Single(registered, r => (int)r[0]! == server.ServerId);
            Assert.Equal(server.Kind == DarlingSeededServerKind.PostgreSql ? "postgres" : "sqlserver", row[1]);
            Assert.Equal(1L, row[2]);
        }
    }

    [Fact]
    public async Task RowsPerServer_FollowTheServerScale_AndTheStoresCadence()
    {
        var seeded = Seeded;
        var busy = seeded.Servers.Single(s => s.Kind == DarlingSeededServerKind.Busy).ServerId;
        var blocking = seeded.Servers.Single(s => s.Kind == DarlingSeededServerKind.Blocking).ServerId;
        var quiet = seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Quiet).ServerId;

        /* 1,050,000 rows a day at scale 1.0, times 0.01, for 7 days. Each collection rounds its row count, so the bound is a quarter either way. */
        var expectedBusy = 1_050_000 * DarlingSpeedBudgetSeedFixture.Scale * 7;
        var busyRows = await CountAsync(seeded, $"SELECT count(*) FROM collect.query_stats WHERE server_id = {busy}");
        Assert.InRange(busyRows, expectedBusy * 0.75, expectedBusy * 1.25);

        var blockingRows = await CountAsync(seeded, $"SELECT count(*) FROM collect.query_stats WHERE server_id = {blocking}");
        var quietRows = await CountAsync(seeded, $"SELECT count(*) FROM collect.query_stats WHERE server_id = {quiet}");
        Assert.InRange(blockingRows, expectedBusy * 0.25 * 0.5, expectedBusy * 0.25 * 1.5);
        Assert.True(quietRows > 0 && quietRows < blockingRows, $"quiet {quietRows} should be under blocking {blockingRows}");

        /* The cadence is the store's own: a day of wait_stats has one collection time per interval of its schedule row. */
        var cadence = Convert.ToInt32((await QueryAsync(seeded,
            "SELECT coalesce(min(frequency_minutes) FILTER (WHERE frequency_minutes > 0), 1440) FROM config.config_collector_schedules WHERE collector_name = 'wait_stats' AND enabled IS NOT FALSE"))[0][0]);
        var perDay = await QueryAsync(seeded,
            $"SELECT {DaySlice(seeded)}, count(DISTINCT collection_time) FROM collect.wait_stats WHERE server_id = {busy} GROUP BY 1");
        Assert.Equal(7, perDay.Count);
        Assert.True(perDay.All(r => Convert.ToInt32(r[1]) == Math.Max(1, 1440 / cadence)), $"cadence {cadence} min wants {Math.Max(1, 1440 / cadence)} collections a day, got {string.Join(",", perDay.Select(r => r[1]))}");

        Assert.True(seeded.Timings.ContainsKey("inserts"));
        Assert.True(seeded.RowsByTable["query_stats"] >= busyRows + blockingRows + quietRows);
    }

    [Fact]
    public async Task EachDay_HoldsTheServersWholeHashPool_NotOneRepeatedHash()
    {
        var seeded = Seeded;
        var busy = seeded.Servers.Single(s => s.Kind == DarlingSeededServerKind.Busy).ServerId;
        var days = await QueryAsync(seeded,
            $"SELECT {DaySlice(seeded)}, count(*), count(DISTINCT query_hash) FROM collect.query_stats WHERE server_id = {busy} GROUP BY 1 ORDER BY 1");
        Assert.Equal(7, days.Count);
        foreach (var day in days)
        {
            Assert.Equal(Math.Min(10_000L, (long)day[1]!), (long)day[2]!);
        }
    }

    [Fact]
    public async Task CumulativeColumns_NeverDecreasePerKey()
    {
        var seeded = Seeded;
        var waits = await CountAsync(seeded, """
            SELECT count(*) FROM (
                SELECT waiting_tasks_count, wait_time_ms,
                       lag(waiting_tasks_count) OVER w AS prev_count, lag(wait_time_ms) OVER w AS prev_time
                FROM collect.wait_stats WINDOW w AS (PARTITION BY server_id, wait_type ORDER BY collection_time)) t
            WHERE waiting_tasks_count < prev_count OR wait_time_ms < prev_time
            """);
        Assert.Equal(0L, waits);

        var queries = await CountAsync(seeded, """
            SELECT count(*) FROM (
                SELECT execution_count, total_worker_time,
                       lag(execution_count) OVER w AS prev_count, lag(total_worker_time) OVER w AS prev_cpu
                FROM collect.query_stats WINDOW w AS (PARTITION BY server_id, query_hash, query_plan_hash ORDER BY collection_time)) t
            WHERE execution_count < prev_count OR total_worker_time < prev_cpu
            """);
        Assert.Equal(0L, queries);

        /* The check can fail: it sees keys that repeat, so it compared something. */
        var repeated = await CountAsync(seeded, "SELECT count(*) FROM (SELECT 1 FROM collect.wait_stats GROUP BY server_id, wait_type HAVING count(*) > 1) t");
        Assert.True(repeated > 0);
    }

    [Fact]
    public async Task TheBlockingServer_HoldsTheMostBlockedProcessReports()
    {
        var seeded = Seeded;
        var counts = (await QueryAsync(seeded, "SELECT server_id, count(*) FROM collect.blocked_process_reports GROUP BY server_id"))
            .ToDictionary(r => (int)r[0]!, r => (long)r[1]!);
        var blocking = seeded.Servers.Single(s => s.Kind == DarlingSeededServerKind.Blocking).ServerId;
        Assert.Equal(counts.Values.Max(), counts[blocking]);
        Assert.Equal(7 * 100, counts[blocking]);
        Assert.All(counts.Where(c => c.Key != blocking), c => Assert.True(c.Value < counts[blocking]));

        var deadlocks = await CountAsync(seeded, $"SELECT count(*) FROM collect.deadlocks WHERE server_id = {blocking}");
        Assert.Equal(7 * 100, deadlocks);
    }

    [Fact]
    public async Task EveryCollectTable_AnMcpReadReads_HasRows()
    {
        var seeded = Seeded;
        var docs = FindDocs();
        var tokens = Regex.Matches(File.ReadAllText(docs), @"`collect\.([a-z0-9_]+)`").Select(m => m.Groups[1].Value).Distinct(StringComparer.Ordinal).ToList();
        Assert.True(tokens.Count > 50, "the tool-table page names the tables the MCP reads read");

        /* The catalog's own list of collect tables written by a collector: its hypertables. */
        var hypertables = (await QueryAsync(seeded,
            "SELECT hypertable_name FROM timescaledb_information.hypertables WHERE hypertable_schema = 'collect'"))
            .Select(r => (string)r[0]!).ToHashSet(StringComparer.Ordinal);
        var read = tokens.Where(hypertables.Contains).ToList();
        Assert.True(read.Count > 30, "the MCP reads read many collector tables");

        var empty = new List<string>();
        foreach (var table in read)
        {
            if (await CountAsync(seeded, $"SELECT CASE WHEN EXISTS (SELECT 1 FROM collect.\"{table}\") THEN 1 ELSE 0 END") == 0)
            {
                empty.Add(table);
            }
        }

        Assert.True(empty.Count == 0, "Tables an MCP read reads that the seed left empty: " + string.Join(", ", empty));
    }

    private static string FindDocs()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null)
        {
            var candidate = Path.Combine(directory.FullName, "docs", "darling", "mcp-tool-tables.md");
            if (File.Exists(candidate))
            {
                return candidate;
            }

            directory = directory.Parent;
        }

        throw new FileNotFoundException("docs/darling/mcp-tool-tables.md is not above the test binaries.");
    }
}
