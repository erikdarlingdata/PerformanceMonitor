/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>Each fleet card carries its own server's rows: silence, tags, threads, deadlocks and PostgreSQL CPU.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so the class is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class FleetOverviewRowsLiveTests
{
    private static Task AddServerAsync(NpgsqlConnection connection, int id, string name, CancellationToken ct, string? display = null, bool enabled = true, string engine = "sqlserver") =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind) VALUES ($1, $2, $3::text, $4, $5)",
            id, name, (object?)display ?? DBNull.Value, enabled, engine);

    [Fact]
    public async Task OnlyAWholeServerRule_SilencesItsOwnServer()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var now = DateTime.UtcNow;
        var ruleId = 0;
        Task Rule(int? serverId, string? serverName, string column = "reason", object? value = null, bool enabled = true, DateTime? expires = null) =>
            DarlingMcpTestData.ExecAsync(connection, ct,
                $"INSERT INTO config_mute_rules (id, enabled, created_at_utc, expires_at_utc, server_id, server_name, {column}) VALUES ($1, $2, $3, $4::timestamp, $5::int, $6::text, $7::text)",
                "r" + ruleId++, enabled, Naive(now.AddDays(-1)), expires is { } e ? Naive(e) : DBNull.Value, (object?)serverId ?? DBNull.Value, (object?)serverName ?? DBNull.Value, value ?? DBNull.Value);

        await AddServerAsync(connection, 1, "s01", ct);
        await Rule(1, "s01", expires: now.AddHours(1));
        await AddServerAsync(connection, 2, "s02", ct, display: "Shown Two");
        await Rule(null, "SHOWN two");                             /* a rule with no id matches the shown name in any case */
        await AddServerAsync(connection, 3, "s03", ct);
        await Rule(null, "S03");                                   /* no display name: the stored name is shown */

        await AddServerAsync(connection, 4, "s04", ct);
        await Rule(99, "s04");                                     /* another server's id outranks the name */
        await AddServerAsync(connection, 5, "s05", ct, display: "Shown Five");
        await Rule(null, "s05");                                   /* the stored name is not the shown one */
        await AddServerAsync(connection, 6, "s06", ct);
        await Rule(6, "s06", enabled: false);
        await AddServerAsync(connection, 7, "s07", ct);
        await Rule(7, "s07", expires: now.AddMinutes(-1));
        var id = 8;
        foreach (var narrowing in new[] { "metric_name", "database_pattern", "query_text_pattern", "wait_type_pattern", "job_name_pattern", "client_app_pattern" })
        {
            await AddServerAsync(connection, id, $"s{id:00}", ct);
            await Rule(id, $"s{id:00}", narrowing, "x");
            id++;
        }

        await AddServerAsync(connection, id, "s-disabled", ct, enabled: false);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var result = await DarlingFleetReader.GetFleetOverviewAsync(postgres, now.AddHours(-1), now, now, cancellationToken: ct);

        Assert.Equal(Enumerable.Range(1, 13), result.Cards.Select(c => c.ServerId).Order());
        Assert.Equal(new[] { 1, 2, 3 }, result.Cards.Where(c => c.IsSilenced).Select(c => c.ServerId).Order());
        Assert.Equal("Shown Two", result.Cards.Single(c => c.ServerId == 2).DisplayName);
        Assert.Equal("s03", result.Cards.Single(c => c.ServerId == 3).DisplayName);
    }

    [Fact]
    public async Task TagsAndTheirTree_AreOrderedByPositionThenName()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, cCollation: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await AddServerAsync(connection, 1, "tagged", ct);
        await AddServerAsync(connection, 2, "other", ct);
        await AddServerAsync(connection, 3, "untagged", ct);
        /* Ids are against the order, and "alpha" sorts after "Zulu" only when case counts. */
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO server_tags (id, name, parent_id, sort_order, colour) OVERRIDING SYSTEM VALUE
VALUES (1, 'last', NULL, 2, NULL), (2, 'Zulu', NULL, 1, '#112233'), (3, 'alpha', NULL, 1, NULL), (4, 'child', 1, 0, '#445566')");
        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO server_tag_map (server_id, tag_id) VALUES (1, 1), (1, 2), (1, 3), (2, 4)");

        var now = DateTime.UtcNow;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var result = await DarlingFleetReader.GetFleetOverviewAsync(postgres, now.AddHours(-1), now, now, cancellationToken: ct);

        (int, string, string?)[] Pills(int server) => result.Cards.Single(c => c.ServerId == server).Tags.Select(t => (t.Id, t.Name, t.Colour)).ToArray();
        Assert.Equal(new (int, string, string?)[] { (3, "alpha", null), (2, "Zulu", "#112233"), (1, "last", null) }, Pills(1));
        Assert.Equal(new (int, string, string?)[] { (4, "child", "#445566") }, Pills(2));
        Assert.Empty(Pills(3));
        Assert.Equal(
            new (int, string, int?, int, string?)[] { (4, "child", 1, 0, "#445566"), (3, "alpha", null, 1, null), (2, "Zulu", null, 1, "#112233"), (1, "last", null, 2, null) },
            result.Tags.Select(t => (t.Id, t.Name, t.ParentId, t.SortOrder, t.Colour)));
    }

    [Fact]
    public async Task ThreadsAndDeadlocks_CoverTheNewestCollectionAndTheWindowOfOneServer()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var end = LiveClock.Now();
        end = end.AddTicks(-(end.Ticks % TimeSpan.TicksPerSecond));
        var start = end.AddHours(-1);
        foreach (var server in new[] { 1, 2 })
        {
            await AddServerAsync(connection, server, "s" + server, ct);
        }

        Task Threads(int server, DateTime at, int workers, int runnable) =>
            StoreRowSeed.InsertAsync(connection, "cpu_scheduler_stats", server, "s" + server, at, ct,
                ("max_workers_count", 512), ("total_current_workers_count", workers), ("total_runnable_tasks_count", runnable));
        await Threads(1, end.AddMinutes(-1), 30, 2);       /* one collection in two rows */
        await Threads(1, end.AddMinutes(-1), 12, 3);
        await Threads(1, end.AddMinutes(-2), 500, 90);
        await Threads(2, end.AddMinutes(-1), 7, 1);
        await AddServerAsync(connection, 3, "s3", ct, engine: MonitoredEngineKind.Postgres);
        await Threads(3, end.AddMinutes(-1), 9, 9);        /* the read skips a PostgreSQL target, which has no such rows */

        Task Deadlock(int server, DateTime at, DateTime collected) =>
            StoreRowSeed.InsertAsync(connection, "deadlocks", server, "s" + server, collected, ct, ("deadlock_time", Naive(at)));
        await Deadlock(1, start, start.AddMinutes(1));     /* the window leaves out its start */
        await Deadlock(1, end.AddMinutes(-30), end.AddMinutes(-29));
        await Deadlock(1, end, end.AddMinutes(1));         /* and includes its end, whenever it was collected */
        await Deadlock(1, end.AddSeconds(1), end.AddMinutes(1));
        await Deadlock(2, end.AddMinutes(-10), end.AddMinutes(-9));

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var result = await DarlingFleetReader.GetFleetOverviewAsync(postgres, start, end, end, cancellationToken: ct);

        var first = result.Cards.Single(c => c.ServerId == 1);
        Assert.Equal((512, 42, 5), (first.TotalThreads, first.CurrentWorkers, first.ThreadsWaitingForCpu));
        Assert.Equal(2, first.DeadlockCount);
        var second = result.Cards.Single(c => c.ServerId == 2);
        Assert.Equal((512, 7, 1), (second.TotalThreads, second.CurrentWorkers, second.ThreadsWaitingForCpu));
        Assert.Equal(1, second.DeadlockCount);

        var read = new List<int>();
        await using var threads = postgres.CreateCommand(DarlingFleetReader.FleetThreadsSql);
        await using var reader = await threads.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            read.Add(reader.GetInt32(0));
        }

        Assert.Equal(new[] { 1, 2 }, read.Order());
    }

    /// <summary>The fleet card and the viewer's own card read the same sample of the same server.</summary>
    [Fact]
    public async Task PostgresCpu_IsTheNewestMeasuredSample_OnTheFleetCardAndTheViewerCard()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var now = DateTime.UtcNow;
        for (var server = 1; server <= 4; server++)
        {
            await AddServerAsync(connection, server, "s" + server, ct, engine: MonitoredEngineKind.AuroraPostgres);
        }

        Task Cpu(int server, int collectedAgo, int sampledAgo, double? percent) =>
            StoreRowSeed.InsertAsync(connection, "pg_cpu_utilization", server, "s" + server, now.AddMinutes(-collectedAgo), ct,
                ("sample_time", Naive(now.AddMinutes(-sampledAgo))), ("cpu_percent", percent));
        await Cpu(1, 2, 3, 30);
        await Cpu(1, 2, 4, 20);
        await Cpu(1, 2, 2, null);      /* the newest point has no measurement */
        await Cpu(1, 5, 1, 99);        /* an older collection loses, whatever its sample time */
        await Cpu(2, 2, 300, 50);      /* collected now, measured long ago */
        await Cpu(3, 300, 2, 60);      /* collected long ago */
        await Cpu(4, 2, 2, 10);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var result = await DarlingFleetReader.GetFleetOverviewAsync(postgres, now.AddHours(-1), now, now, cancellationToken: ct);
        foreach (var (server, expected) in new (int, double?)[] { (1, 30), (2, null), (3, null), (4, 10) })
        {
            Assert.Equal((server, expected), (server, result.Cards.Single(c => c.ServerId == server).InstanceCpuPercent));
            Assert.Equal((server, expected), (server, (await viewer.GetServerSummaryAsync(server, "s" + server, null, ct)).InstanceCpuPercent));
        }
    }

    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
}
