/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact seeds its own server ids in the one scratch database, which is dropped with the fixture. */
public sealed class FirstRunFloorStore : IAsyncLifetime
{
    private ScratchPostgres? _scratch;
    private int _logId;

    public NpgsqlDataSource? DataSource { get; private set; }

    public DateTime Now { get; private set; }

    public async ValueTask InitializeAsync()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        if (string.IsNullOrEmpty(baseConnectionString))
        {
            return;
        }

        var now = DateTime.UtcNow;
        Now = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
        _scratch = await ScratchPostgres.CreateAsync(baseConnectionString, CancellationToken.None);
        await using (var connection = new NpgsqlConnection(_scratch.ConnectionString))
        {
            await connection.OpenAsync(CancellationToken.None);
            await PgMigrations.MigrateAsync(connection, CancellationToken.None);
        }

        DataSource = NpgsqlDataSource.Create(_scratch.ConnectionString);
    }

    /// <summary>A server registered 100 days ago, far before every window here.</summary>
    public async Task RegisterAsync(int serverId, string name)
    {
        await using var connection = await DataSource!.OpenConnectionAsync(CancellationToken.None);
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, name, CancellationToken.None);
        await DarlingMcpTestData.ExecAsync(connection, CancellationToken.None, "UPDATE collect.servers SET created_date = $2 WHERE server_id = $1",
            serverId, DarlingMcpTestData.Naive(Now.AddDays(-100)));
    }

    public Task LogAsync(int serverId, string collector, params double[] hoursBack) => LogStatusAsync("SUCCESS", serverId, collector, hoursBack);

    public async Task LogStatusAsync(string status, int serverId, string collector, params double[] hoursBack)
    {
        await using var connection = await DataSource!.OpenConnectionAsync(CancellationToken.None);
        foreach (var hours in hoursBack)
        {
            await DarlingMcpTestData.ExecAsync(connection, CancellationToken.None,
                "INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) "
                + "VALUES ($1, $2, 'first-run', $3, $4, 12, $5, 0)",
                -1284600 - Interlocked.Increment(ref _logId), serverId, collector, DarlingMcpTestData.Naive(Now.AddHours(-hours)), status);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (DataSource is not null)
        {
            await DataSource.DisposeAsync();
        }

        if (_scratch is not null)
        {
            await _scratch.DisposeAsync();
        }
    }
}

/// <summary>#12846: a collector that first ran inside the window starts coverage at that run, when the log shows the server before the window.</summary>
public sealed class DataWindowFloorFirstRunLiveTests : IClassFixture<FirstRunFloorStore>
{
    private const int TimeoutSeconds = 30;

    private readonly FirstRunFloorStore _store;

    public DataWindowFloorFirstRunLiveTests(FirstRunFloorStore store) => _store = store;

    [Theory]
    [InlineData(-1284601, false)]
    [InlineData(-1284602, true)]
    public async Task ACollectorThatStartedInsideTheWindow_StartsAtItsFirstRun_AgainstDevPostgres(int serverId, bool runsSource)
    {
        SkipWithoutStore();
        await _store.RegisterAsync(serverId, $"first-run-new-{runsSource}");
        await _store.LogAsync(serverId, "wait_stats", 250);
        await _store.LogAsync(serverId, "waiting_tasks", 6, 1);

        var source = runsSource
            ? DataWindowFloor.Source.ForCollectorRuns("waiting_tasks")
            : DataWindowFloor.Source.ForCollectorTable("waiting_tasks");

        Assert.Equal(_store.Now.AddHours(-6), await ProbeAsync(source, serverId));
    }

    [Fact]
    public async Task ACollectorWithRunsFromBeforeTheWindow_KeepsTheTablesEdge_AgainstDevPostgres()
    {
        SkipWithoutStore();
        await _store.RegisterAsync(-1284603, "first-run-before");
        await _store.LogAsync(-1284603, "wait_stats", 250);
        await _store.LogAsync(-1284603, "waiting_tasks", 245, 1);

        AssertBeforeWindow(await ProbeAsync(DataWindowFloor.Source.ForCollectorTable("waiting_tasks"), -1284603));
    }

    [Fact]
    public async Task ALogThatStartsInsideTheWindow_ProvesNothing_AgainstDevPostgres()
    {
        SkipWithoutStore();
        await _store.RegisterAsync(-1284604, "first-run-short-log");
        await _store.LogAsync(-1284604, "wait_stats", 6);
        await _store.LogAsync(-1284604, "waiting_tasks", 6, 1);

        AssertBeforeWindow(await ProbeAsync(DataWindowFloor.Source.ForCollectorTable("waiting_tasks"), -1284604));
    }

    [Fact]
    public async Task ADailyCollectorsFirstRun_WhenTheLogStartsJustBeforeTheWindow_AddsNoLateStart_AgainstDevPostgres()
    {
        SkipWithoutStore();
        await _store.RegisterAsync(-1284605, "first-run-daily");
        await _store.LogAsync(-1284605, "wait_stats", 241);
        await _store.LogAsync(-1284605, "object_inventory", 220);

        AssertBeforeWindow(await ProbeAsync(DataWindowFloor.Source.ForCollectorRuns("object_inventory"), -1284605));
    }

    [Fact]
    public async Task ACollectorStoppedLongBeforeTheWindow_ThatRestartsInsideIt_StartsAtTheRestart_AgainstDevPostgres()
    {
        SkipWithoutStore();
        await _store.RegisterAsync(-1284610, "first-run-restart");
        await _store.LogAsync(-1284610, "wait_stats", 400, 250);
        await _store.LogAsync(-1284610, "waiting_tasks", 400, 6, 1);

        Assert.Equal(_store.Now.AddHours(-6), await ProbeAsync(DataWindowFloor.Source.ForCollectorTable("waiting_tasks"), -1284610));
    }

    [Theory]
    [InlineData(-1284611, 1440)]
    [InlineData(-1284612, 0)]
    public async Task AScheduleSlowerThanTheLookback_AddsNoLateStart_AgainstDevPostgres(int serverId, int frequencyMinutes)
    {
        SkipWithoutStore();
        await _store.RegisterAsync(serverId, "first-run-slow");
        await _store.LogAsync(serverId, "wait_stats", 250);
        await _store.LogAsync(serverId, "waiting_tasks", 6);
        await using (var connection = await _store.DataSource!.OpenConnectionAsync(TestContext.Current.CancellationToken))
        {
            await DarlingMcpTestData.ExecAsync(connection, TestContext.Current.CancellationToken,
                "INSERT INTO config.config_collector_schedules (server_id, collector_name, enabled, frequency_minutes) VALUES ($1, 'waiting_tasks', TRUE, $2)",
                serverId, frequencyMinutes);
        }

        AssertBeforeWindow(await ProbeAsync(DataWindowFloor.Source.ForCollectorTable("waiting_tasks"), serverId));
    }

    [Fact]
    public async Task ATableRowOlderThanTheFirstLoggedRun_StartsCoverageAtTheRow_AgainstDevPostgres()
    {
        SkipWithoutStore();
        await _store.RegisterAsync(-1284606, "first-run-older-row");
        await _store.LogAsync(-1284606, "wait_stats", 250);
        await _store.LogAsync(-1284606, "waiting_tasks", 6);
        var row = _store.Now.AddHours(-48);
        await using (var connection = await _store.DataSource!.OpenConnectionAsync(TestContext.Current.CancellationToken))
        {
            await DarlingMcpTestData.ExecAsync(connection, TestContext.Current.CancellationToken,
                "INSERT INTO collect.waiting_tasks (collection_id, collection_time, server_id, server_name, wait_type, wait_duration_ms, database_name) "
                + "VALUES ($1, $2, $3, 'first-run-older-row', 'LCK_M_X', 250, 'FirstRunDb')",
                1, DarlingMcpTestData.Naive(row), -1284606);
        }

        Assert.Equal(row, await ProbeAsync(DataWindowFloor.Source.ForCollectorTable("waiting_tasks"), -1284606));
    }

    [Fact]
    public async Task TheFleetForm_AnswersEachServersOwnCollectorStart_AgainstDevPostgres()
    {
        SkipWithoutStore();
        await _store.RegisterAsync(-1284607, "first-run-fleet-new");
        await _store.LogAsync(-1284607, "wait_stats", 250);
        await _store.LogAsync(-1284607, "dmv_blocking_snapshot", 5);
        await _store.RegisterAsync(-1284608, "first-run-fleet-old");
        await _store.LogAsync(-1284608, "wait_stats", 250);
        await _store.LogAsync(-1284608, "dmv_blocking_snapshot", 245, 1);

        var end = DateTime.UtcNow.AddMinutes(1);
        var floors = await DataWindowFloor.GetPerServerAsync(
            _store.DataSource!, [DataWindowFloor.Source.ForCollectorRuns("dmv_blocking_snapshot")], end.AddDays(-10), end, TimeoutSeconds,
            TestContext.Current.CancellationToken);

        Assert.Equal(_store.Now.AddHours(-5), floors["first-run-fleet-new"]);
        Assert.True(floors["first-run-fleet-old"] < end.AddDays(-10));
    }

    [Fact]
    public async Task TheProgressPage_OverACollectorThatStartedToday_SaysWhereItsDataStarts_AgainstDevPostgres()
    {
        SkipWithoutStore();
        await _store.RegisterAsync(-1284609, "first-run-web");
        await _store.LogAsync(-1284609, "pg_database_stats", 180);
        await _store.LogAsync(-1284609, "pg_progress", 6, 1);

        var answered = await WebDataStartNote.AddAsync(
            _store.DataSource!, "get_pg_progress", "first-run-web", 168, null, "{\"server\":\"first-run-web\",\"rows\":[{\"n\":1}]}", null,
            TestContext.Current.CancellationToken);

        var answer = Assert.IsType<JsonObject>(JsonNode.Parse(answered));
        Assert.True(answer["window_truncated"]?.GetValue<bool>());
        Assert.StartsWith(_store.Now.AddHours(-6).ToString("yyyy-MM-ddTHH:mm", System.Globalization.CultureInfo.InvariantCulture), answer["effective_start"]?.GetValue<string>(), StringComparison.Ordinal);
    }

    /* #14583: failed runs stored nothing, so a range that opens with them is cut at the first good run, and one with no good run is not covered. */
    [Theory]
    [InlineData(-1284613, true)]
    [InlineData(-1284614, false)]
    public async Task ARangeThatOpensWithFailedRuns_IsCut_AgainstDevPostgres(int serverId, bool laterRunsWork)
    {
        SkipWithoutStore();
        var ct = TestContext.Current.CancellationToken;
        var name = $"first-run-failed-{laterRunsWork}";
        await _store.RegisterAsync(serverId, name);
        await _store.LogAsync(serverId, "wait_stats", 250);
        await _store.LogStatusAsync("ERROR", serverId, "deadlocks", [.. Enumerable.Range(49, 200).Select(h => (double)h)]);
        await _store.LogStatusAsync(laterRunsWork ? "SUCCESS" : "ERROR", serverId, "deadlocks", [.. Enumerable.Range(0, 49).Select(h => (double)h)]);
        if (laterRunsWork)
        {
            await using var connection = await _store.DataSource!.OpenConnectionAsync(ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml, database_name) "
                + "VALUES ($1, $2, $3, $4, $2, 'process1', 'select 1', '<deadlock/>', 'testdb')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(_store.Now.AddHours(-24)), serverId, name);
        }

        var root = Assert.IsType<JsonObject>(JsonNode.Parse(await DarlingMcpBlockingTools.GetDeadlocks(_store.DataSource!, name, 168, 10, cancellationToken: ct)));

        if (laterRunsWork)
        {
            Assert.True(root["window_truncated"]?.GetValue<bool>());
            Assert.StartsWith(_store.Now.AddHours(-48).ToString("yyyy-MM-ddTHH:mm", System.Globalization.CultureInfo.InvariantCulture), root["effective_start"]?.GetValue<string>(), StringComparison.Ordinal);
            return;
        }

        Assert.NotEqual("empty", root["status"]?.GetValue<string>());
        Assert.Null(await ProbeAsync(DataWindowFloor.Source.ForCollectorTable("deadlocks"), serverId));
    }

    private void SkipWithoutStore() =>
        Assert.SkipWhen(_store.DataSource is null, "Set DARLING_TEST_PG to a Postgres connection string to run the live data-start tests.");

    private static void AssertBeforeWindow(DateTime? floor)
    {
        Assert.NotNull(floor);
        Assert.True(floor < DateTime.UtcNow.AddDays(-6), $"coverage starts at {floor:O}");
    }

    private Task<DateTime?> ProbeAsync(DataWindowFloor.Source source, int serverId)
    {
        var end = DateTime.UtcNow.AddMinutes(1);
        return DataWindowFloor.GetForServerAsync(
            _store.DataSource!, source, serverId, end.AddDays(-10), end, TimeoutSeconds, TestContext.Current.CancellationToken);
    }
}
