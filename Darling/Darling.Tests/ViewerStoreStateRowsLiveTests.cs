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
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>What the viewer's reads return from a store state that a new, empty store does not have.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ViewerStoreStateRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 11, 13, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = Start.AddHours(1);

    /// <summary>A view of every column keeps the column list it had when it was created, so an upgraded store's views can lack the plan columns.</summary>
    [Fact]
    public async Task TheStoredPlans_AreRead_WhenTheViewsPredateThePlanColumns()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await ViewWithoutAsync("v_blocked_process_reports", "blocked_process_reports", "blocked_query_plan_xml", "blocking_query_plan_xml");
        await ViewWithoutAsync("v_deadlocks", "deadlocks", "victim_query_plan_xml");
        await StoreRowSeed.InsertAsync(connection, "blocked_process_reports", ServerId, "pm14673", Start.AddMinutes(10), ct,
            ("blocked_spid", 52), ("blocking_spid", 53), ("blocked_query_plan_xml", "<blocked />"), ("blocking_query_plan_xml", "<blocking />"));
        await StoreRowSeed.InsertAsync(connection, "deadlocks", ServerId, "pm14673", Start.AddMinutes(10), ct, ("victim_query_plan_xml", "<victim />"));

        var report = Assert.Single(await viewer.GetRecentBlockedProcessReportsAsync(ServerId, Start, End, null, ct));
        Assert.Equal(("<blocked />", "<blocking />"), (report.BlockedQueryPlanXml, report.BlockingQueryPlanXml));
        Assert.Equal("<victim />", Assert.Single(await viewer.GetRecentDeadlocksAsync(ServerId, Start, End, ct)).VictimQueryPlanXml);

        async Task ViewWithoutAsync(string view, string table, params string[] columns)
        {
            await using var read = new NpgsqlCommand(
                "SELECT string_agg(quote_ident(column_name), ', ' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = $1 AND column_name <> ALL ($2)", connection);
            read.Parameters.AddWithValue(table);
            read.Parameters.AddWithValue(columns);
            var kept = (string)(await read.ExecuteScalarAsync(ct))!;
            await ExecAsync(connection, $"DROP VIEW collect.{view} CASCADE; CREATE VIEW collect.{view} AS SELECT {kept} FROM collect.{table}", ct);
        }
    }

    [Fact]
    public async Task TheManagedServerList_CarriesEachServersEngine()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await StoreRowSeed.InsertAsync(connection, "servers", ServerId, "a", Start, ct, ("display_name", "a"), ("is_enabled", true), ("engine_kind", "postgres"));
        await StoreRowSeed.InsertAsync(connection, "servers", OtherServerId, "b", Start, ct, ("display_name", "b"), ("is_enabled", true), ("engine_kind", "sqlserver"), ("sql_engine_edition", 5));
        await ExecAsync(connection, $"INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ({ServerId}, 'a', 'a'), ({OtherServerId}, 'b', 'b')", ct);
        /* The managed list is read only from a store the service has seeded. */
        await ExecAsync(connection, "INSERT INTO config.config_service (id) VALUES (1) ON CONFLICT DO NOTHING", ct);
        Assert.NotNull(await viewer.GetConfigManagedServersAsync(ct));

        (int, string?, int)[] expected = [(ServerId, "postgres", 0), (OtherServerId, "sqlserver", 5)];
        Assert.Equal(expected, (await viewer.GetManagedServersAsync(ct)).Select(s => (s.ServerId, s.EngineKind, s.EngineEdition)).OrderBy(s => s.ServerId));
    }

    /// <summary>An idle WAITFOR is no work, but one that holds another session's lock is the head blocker.</summary>
    [Fact]
    public async Task TheLatestCapture_ShowsAWaitFor_OnlyWhenItBlocks()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        Task Add(int session, string? text, int cpu, int? blockedBy = null) =>
            StoreRowSeed.InsertAsync(connection, "query_snapshots", ServerId, "pm14673", Start, ct,
                ("session_id", session), ("database_name", "appdb"), ("query_text", text), ("program_name", "app"), ("cpu_time_ms", cpu), ("blocking_session_id", blockedBy));

        await Add(51, "waitfor delay '00:01:00'", 500);
        await Add(52, "WAITFOR DELAY '00:01:00'", 400);
        await Add(53, "SELECT 1", 300, blockedBy: 52);
        await Add(54, null, 200);

        Assert.Equal([52, 53, 54], (await viewer.GetLatestQuerySnapshotBatchAsync(ServerId, null, ct)).Rows.Select(r => r.SessionId));
    }

    [Fact]
    public async Task TheRunnableQueueSwitch_IsSavedOff()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var settings = AlertSettingsRow.Defaults();
        Assert.True(settings.RunnableQueueEnabled);
        await viewer.UpsertAlertSettingsAsync(settings, ct);

        (settings.RunnableQueueEnabled, settings.RunnableQueueWarningPerScheduler, settings.RunnableQueueCriticalPerScheduler) = (false, 7, 19);
        await viewer.UpsertAlertSettingsAsync(settings, ct);

        var saved = (await viewer.GetAlertSettingsAsync(ct))!;
        Assert.Equal((false, 7, 19), (saved.RunnableQueueEnabled, saved.RunnableQueueWarningPerScheduler, saved.RunnableQueueCriticalPerScheduler));
    }

    /// <summary>A collection with no known length has no rate: it is no point, not a 0.</summary>
    [Fact]
    public async Task WorkOfUnknownLength_IsNoPointOnTheDurationCharts()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        /* Minute 80 follows a gap of over an hour and minute 100 is a restart. The first collection has its stored length. */
        foreach (var (minute, seconds) in new[] { (10, 300), (80, 300), (90, 300), (100, 0) })
        {
            await StoreRowSeed.InsertAsync(connection, "procedure_stats", ServerId, "pm14673", Start.AddMinutes(minute), ct,
                ("database_name", "appdb"), ("sample_interval_seconds", seconds), ("delta_execution_count", 600_000), ("delta_elapsed_time", 600_000_000L));
        }

        var until = Start.AddHours(2);
        var procedures = (await viewer.GetProcedureDurationTrendAsync(ServerId, Start, until, null, until, ct)).Points;
        Assert.Equal([(Start.AddMinutes(10), 2_000d, 2_000L), (Start.AddMinutes(90), 1_000d, 1_000L)], procedures.Select(p => (p.CollectionTime, p.Value, p.ExecutionCount)));

        /* Rows that stored no interval: each one's length is the gap before it, so the first has none. */
        foreach (var minute in new[] { 10, 20 })
        {
            await StoreRowSeed.InsertAsync(connection, "query_store_stats", ServerId, "pm14673", Start.AddMinutes(minute), ct,
                ("database_name", "appdb"), ("query_id", 1), ("plan_id", 1), ("execution_count", 600_000), ("avg_duration_us", 1_000),
                ("interval_start_time_utc", null), ("interval_end_time_utc", null));
        }

        var queryStore = (await viewer.GetQueryStoreDurationTrendAsync(ServerId, Start, End, null, null, ct)).Points;
        Assert.Equal([(Start.AddMinutes(20), 1_000d, 1_000L)], queryStore.Select(p => (p.CollectionTime, p.Value, p.ExecutionCount)));
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live reads.");
        return await ScratchPostgres.CreateAsync(connectionString!, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }
}
