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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary><c>get_instance_events</c> over a live store (#13241): the rows of the SQL Server tables, and the two reasons that a setup gives.</summary>
// #1776 own-store: each test mints its store through ScratchPostgres.
public sealed class InstanceEventsToolLiveTests
{
    private const int ServerId = 913241;
    private const string ServerName = "g-sqlcloud";

    [Fact]
    public Task TheTool_ReturnsTheFourLists_FromTheSqlServerTablesOnly() => WithStoreAsync(isCloudSql: true, "projects/orders-project/instances/orders-db", async (connection, store, ct) =>
    {
        await SeedAsync(connection, "instance_cloud_events", "instance_cloud_metrics", "instance_cloud_state", "orders-db", ct);
        await SeedAsync(connection, "pg_instance_events", "pg_instance_metrics", "pg_instance_cluster", "postgres-row", ct);

        var answer = await ReadAsync(store, ct);

        Assert.Equal(("orders-db", "restart"), Assert.Single(answer.GetProperty("events").EnumerateArray().Select(e => (Text(e, "source_id"), Text(e, "event_kind")))));
        Assert.Equal(("orders-db", "storage_free"), Assert.Single(answer.GetProperty("instance_signals").EnumerateArray().Select(e => (Text(e, "source_id"), Text(e, "metric")))));
        var member = Assert.Single(answer.GetProperty("cluster_members").EnumerateArray());
        Assert.Equal("orders-db", Text(member, "member_id"));
        Assert.False(member.TryGetProperty("pending_reboot", out _));
        Assert.Equal(("orders-db", "maintenance-version"), Assert.Single(answer.GetProperty("pending_maintenance").EnumerateArray().Select(e => (Text(e, "source_id"), Text(e, "action")))));
    });

    [Fact]
    public Task AServerNotOnCloudSql_IsNotCollected() => WithStoreAsync(isCloudSql: false, null, async (_, store, ct) =>
        Assert.Equal("not_collected", Text(await ReadAsync(store, ct), "status")));

    [Fact]
    public Task ACloudSqlServerWithoutAName_IsAPrecondition() => WithStoreAsync(isCloudSql: true, null, async (_, store, ct) =>
    {
        var answer = await ReadAsync(store, ct);

        Assert.Equal("precondition", Text(answer, "events_status"));
        Assert.Equal("precondition", Text(answer, "cluster_status"));
        Assert.All(["events_note", "signals_note", "cluster_note", "pending_note"], note => Assert.Contains("edit_server", Text(answer, note), StringComparison.Ordinal));
    });

    [Fact]
    public Task AnAzureSqlServer_GivesItsRows_WithAnId_AndIsAPreconditionWithoutOne() => WithStoreAsync(isCloudSql: false, null, async (connection, store, ct) =>
    {
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE config.config_monitored_servers SET host = 'orders-sql.database.windows.net' WHERE server_id = $1", ServerId);
        var without = await ReadAsync(store, ct);
        Assert.Equal("precondition", Text(without, "events_status"));
        Assert.All(["events_note", "signals_note", "cluster_note", "pending_note"], note => Assert.Contains("Azure resource id", Text(without, note), StringComparison.Ordinal));

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE config.config_monitored_servers SET azure_resource_id = $2 WHERE server_id = $1", ServerId,
            "/subscriptions/11111111-2222-3333-4444-555555555555/resourceGroups/rg/providers/Microsoft.Sql/servers/orders-sql");
        await SeedAsync(connection, "instance_cloud_events", "instance_cloud_metrics", "instance_cloud_state", "orders", ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.instance_cloud_state WHERE row_kind = 'maintenance'");

        var answer = await ReadAsync(store, ct);
        Assert.Equal("orders", Text(Assert.Single(answer.GetProperty("events").EnumerateArray()), "source_id"));
        Assert.Equal("orders", Text(Assert.Single(answer.GetProperty("instance_signals").EnumerateArray()), "source_id"));
        Assert.Equal("orders", Text(Assert.Single(answer.GetProperty("cluster_members").EnumerateArray()), "member_id"));
        Assert.Null(Text(answer, "pending_maintenance_read_at"));
        Assert.DoesNotContain("Google", answer.GetRawText(), StringComparison.Ordinal);
        Assert.Null(Text(answer, "events_note"));

        /* #13242: rows do not say that reading has stopped, so the note does, until a run reads again. */
        async Task<string?> NoteAfterAsync(int logId, string status, string? message, int minutesAgo)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES ($1, $2, $3, 'instance_cloud_events', $4, 1, $5, 0, $6)",
                logId, ServerId, ServerName, DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-minutesAgo)), status, message ?? string.Empty);
            return Text(await ReadAsync(store, ct), "events_note");
        }

        Assert.Contains("the role is missing", await NoteAfterAsync(1, "PERMISSIONS", "the role is missing", 8), StringComparison.Ordinal);
        var failed = await NoteAfterAsync(2, "ERROR", "text of a driver", 6);
        Assert.Contains("ERROR", failed, StringComparison.Ordinal);
        Assert.DoesNotContain("text of a driver", failed, StringComparison.Ordinal);
        Assert.Null(await NoteAfterAsync(3, "SUCCESS", null, 4));

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE config.config_monitored_servers SET azure_resource_id = NULL WHERE server_id = $1", ServerId);
        Assert.Contains("Azure resource id", Text(await ReadAsync(store, ct), "events_note"), StringComparison.Ordinal);
    });

    /// <summary>#13407: one run reads 50 databases, so a short window can miss the others.</summary>
    [Fact]
    public Task DatabasesThatHadNoTurnInTheWindow_AreCountedBesideTheFigures() => WithStoreAsync(isCloudSql: false, null, async (connection, store, ct) =>
    {
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE config.config_monitored_servers SET host = 'orders-sql.database.windows.net', azure_resource_id = $2 WHERE server_id = $1", ServerId,
            "/subscriptions/11111111-2222-3333-4444-555555555555/resourceGroups/rg/providers/Microsoft.Sql/servers/orders-sql");
        await SeedAsync(connection, "instance_cloud_events", "instance_cloud_metrics", "instance_cloud_state", "db000", ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.instance_cloud_state (collection_id, collection_time, server_id, server_name, row_kind, item_id, role)
              SELECT collection_id, collection_time, server_id, server_name, row_kind, 'db' || lpad(d::text, 3, '0'), role
              FROM collect.instance_cloud_state, generate_series(1, 54) AS d WHERE row_kind = 'member'");

        Assert.Contains("54 of 55", Text(await ReadAsync(store, ct), "signals_note"), StringComparison.Ordinal);

        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.instance_cloud_metrics (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit)
              SELECT collection_id, collection_time, server_id, server_name, metric_time, 'db' || lpad(d::text, 3, '0'), metric_name, metric_value, unit
              FROM collect.instance_cloud_metrics, generate_series(1, 54) AS d");
        Assert.DoesNotContain("of 55", Text(await ReadAsync(store, ct), "signals_note"), StringComparison.Ordinal);
    });

    [Fact]
    public Task AServerWithManyDatabases_KeepsItsEvents_AndSaysWhatWasLeftOff() => WithStoreAsync(isCloudSql: false, null, async (connection, store, ct) =>
    {
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE config.config_monitored_servers SET host = 'orders-sql.database.windows.net', azure_resource_id = $2 WHERE server_id = $1", ServerId,
            "/subscriptions/11111111-2222-3333-4444-555555555555/resourceGroups/rg/providers/Microsoft.Sql/servers/orders-sql");
        await SeedAsync(connection, "instance_cloud_events", "instance_cloud_metrics", "instance_cloud_state", "db000", ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.instance_cloud_events (collection_id, collection_time, server_id, server_name, event_time, source_type, source_id, event_kind, categories, message)
              SELECT collection_id, collection_time, server_id, server_name, event_time - make_interval(secs => n), source_type, source_id, event_kind, categories, message
              FROM collect.instance_cloud_events, generate_series(1, 9) AS n");
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.instance_cloud_metrics (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit)
              SELECT collection_id, collection_time, server_id, server_name, metric_time, 'db' || lpad(d::text, 3, '0'), 'metric_' || m, metric_value, unit
              FROM collect.instance_cloud_metrics, generate_series(1, 50) AS d, generate_series(1, 8) AS m");
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.instance_cloud_state (collection_id, collection_time, server_id, server_name, row_kind, item_id, role)
              SELECT collection_id, collection_time, server_id, server_name, row_kind, 'db' || lpad(d::text, 3, '0'), role
              FROM collect.instance_cloud_state, generate_series(1, 600) AS d WHERE row_kind = 'member'");

        var answer = await ReadAsync(store, ct);
        Assert.Equal(10, answer.GetProperty("events_returned").GetInt32());
        Assert.InRange(System.Text.Encoding.UTF8.GetByteCount(answer.GetRawText()), 1, PerformanceMonitor.Common.McpResponseBudget.DefaultBytes);
        Assert.InRange(answer.GetProperty("instance_signals").GetArrayLength(), 1, 400);
        Assert.InRange(answer.GetProperty("cluster_members").GetArrayLength(), 1, 600);
        Assert.Contains("401", Text(answer, "signals_note"), StringComparison.Ordinal);
        Assert.Contains("601", Text(answer, "cluster_note"), StringComparison.Ordinal);
    });

    /// <summary>#13303: Azure and Google are asked for one day on a first read, not for the two weeks that AWS keeps.</summary>
    [Fact]
    public Task AFirstReadOfTheAzureLog_StartsTheEventsADayBeforeIt() => WithStoreAsync(isCloudSql: false, null, async (connection, store, ct) =>
    {
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE config.config_monitored_servers SET host = 'orders-sql.database.windows.net', azure_resource_id = $2 WHERE server_id = $1", ServerId,
            "/subscriptions/11111111-2222-3333-4444-555555555555/resourceGroups/rg/providers/Microsoft.Sql/servers/orders-sql");
        await SeedAsync(connection, "instance_cloud_events", "instance_cloud_metrics", "instance_cloud_state", "orders", ct);
        var firstRun = DateTime.UtcNow.AddHours(-3);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(firstRun));
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES (1, $1, $2, 'instance_cloud_events', $3, 1, 'SUCCESS', 1)", ServerId, ServerName, DarlingMcpTestData.Naive(firstRun));

        var tool = await DarlingMcpInstanceEventsTools.GetInstanceEvents(store, ServerName, 168, cancellationToken: ct);
        using var web = JsonDocument.Parse(await PerformanceMonitor.Darling.Service.WebDataStartNote.AddAsync(store, "get_instance_events", ServerName, 168, null, tool, null, ct));
        var start = web.RootElement.GetProperty("data_start_utc").GetDateTime().ToUniversalTime();
        Assert.InRange((firstRun.AddDays(-1) - start).TotalMinutes, -1, 1);
    });

    private static string? Text(JsonElement element, string property) => element.GetProperty(property).GetString();

    private static async Task<JsonElement> ReadAsync(NpgsqlDataSource store, CancellationToken ct)
    {
        using var doc = JsonDocument.Parse(await DarlingMcpInstanceEventsTools.GetInstanceEvents(store, ServerName, cancellationToken: ct));
        return doc.RootElement.Clone();
    }

    private static async Task SeedAsync(NpgsqlConnection connection, string events, string metrics, string state, string source, CancellationToken ct)
    {
        var at = DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-10));
        await DarlingMcpTestData.ExecAsync(connection, ct,
            $@"INSERT INTO collect.{events} (collection_id, collection_time, server_id, server_name, event_time, source_type, source_id, event_kind, categories, message)
               VALUES ($1, $2, $3, $4, $2, 'cloudsql-instance', $5, 'restart', 'RESTART', 'test')",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, source);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            $@"INSERT INTO collect.{metrics} (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit)
               VALUES ($1, $2, $3, $4, $2, $5, 'storage_free', 5000, 'bytes')",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, source);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            $@"INSERT INTO collect.{state} (collection_id, collection_time, server_id, server_name, row_kind, item_id, role)
               VALUES ($1, $2, $3, $4, 'member', $5, 'instance')",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, source);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            $@"INSERT INTO collect.{state} (collection_id, collection_time, server_id, server_name, row_kind, item_id, action, description)
               VALUES ($1, $2, $3, $4, 'maintenance', $5, 'maintenance-version', 'test')",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, source);
    }

    private static async Task WithStoreAsync(bool isCloudSql, string? resourceName, Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the cloud instance tool test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.SqlServer, 17, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET is_cloud_sql = $2 WHERE server_id = $1", ServerId, isCloudSql);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled) VALUES ($1, $2, $2, TRUE)", ServerId, ServerName);
        if (resourceName is not null)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE config.config_monitored_servers SET google_resource_name = $2 WHERE server_id = $1", ServerId, resourceName);
        }

        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, store, ct);
    }
}
