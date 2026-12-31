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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12809 on a live PostgreSQL: the read of the stored change log and <c>get_schema_changes</c> for a PostgreSQL target.</summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgSchemaChangesLiveTests
{
    private const int ServerId = 912809;
    private const string ServerName = "schema-pg-srv";

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection)> StoreAsync(CancellationToken ct)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the schema change live tests.");
        var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $1 WHERE server_id = $2", MonitoredEngineKind.Postgres, ServerId);
        return (scratch, connection);
    }

    private static Task ChangeAsync(
        NpgsqlConnection connection, DateTime at, string database, string name, string changeKind, string? previousName, string? parentName,
        string? detail, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_schema_changes
    (collection_id, collection_time, server_id, server_name, database_name, object_kind, object_oid, schema_name, object_name, parent_name,
     change_kind, previous_name, detail)
VALUES ($1, $2, 912809, 'schema-pg-srv', $3, 'table', 1, 'public', $4, $5, $6, $7, $8)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), database, name, (object?)parentName ?? DBNull.Value, changeKind,
            (object?)previousName ?? DBNull.Value, (object?)detail ?? DBNull.Value);

    private static Task CapturedAsync(NpgsqlConnection connection, DateTime baseline, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_schema_capture_state (server_id, database_name, database_oid, server_major, baseline_at, last_complete_read_at)
VALUES (912809, 'appdb', 1, 17, $1, $1)", DarlingMcpTestData.Naive(baseline));

    private static string[] Names(JsonElement root) =>
        root.GetProperty("changes").EnumerateArray().Select(c => c.GetProperty("object_name").GetString()!).ToArray();

    private static async Task<JsonDocument> AnswerAsync(NpgsqlDataSource dataSource, string? database, string? objectName, int limit, int offset, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpSchemaTools.ReadSchemaChanges(
            dataSource, ServerName, database, objectName, 24, null, false, limit, offset, ct));

    [Fact]
    public async Task TheRead_KeepsBothWindowEdges_AndMatchesARenameByItsOldNameAndAChildByItsTable()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await StoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var start = end.AddHours(-1);
        await ChangeAsync(connection, start.AddSeconds(-1), "appdb", "before", "created", null, null, null, ct);
        await ChangeAsync(connection, start, "appdb", "at_start", "created", null, null, null, ct);
        await ChangeAsync(connection, end, "appdb", "at_end", "created", null, null, null, ct);
        await ChangeAsync(connection, end.AddSeconds(1), "appdb", "after", "created", null, null, null, ct);
        await ChangeAsync(connection, end.AddMinutes(-10), "appdb", "new_name", "renamed", "public.old_name", null, null, ct);
        await ChangeAsync(connection, end.AddMinutes(-9), "appdb", "new_name_idx", "created", null, "public.old_name", null, ct);
        await ChangeAsync(connection, end.AddMinutes(-8), "other", "old_name", "created", null, null, null, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        async Task<string[]> ReadAsync(string? database, string? schema, string? name) =>
            (await DarlingPgSchemaChangesReader.GetChangesAsync(dataSource, ServerId, start, end, database, schema, name, 50, 0, ct))
                .Select(r => r.ObjectName).ToArray();

        Assert.Equal(new[] { "at_end", "old_name", "new_name_idx", "new_name", "at_start" }, await ReadAsync(null, null, null));
        Assert.Equal(new[] { "old_name", "new_name_idx", "new_name" }, await ReadAsync(null, null, "old_name"));
        Assert.Equal(new[] { "new_name_idx", "new_name" }, await ReadAsync("appdb", "public", "old_name"));
        Assert.Empty(await ReadAsync(null, "other_schema", "old_name"));
    }

    [Fact]
    public async Task TheTool_PagesWithoutRepeatingARow_AndServesDetailAsJson()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await StoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        var at = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-30);
        await CapturedAsync(connection, at.AddDays(-3), ct);
        /* One pass writes all its rows with one collection_time, so only the unique id orders them. */
        foreach (var name in new[] { "a", "b", "c" })
            await ChangeAsync(connection, at, "appdb", name, "altered", null, null, """{"columns_added":["x"]}""", ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var first = await AnswerAsync(dataSource, null, null, 2, 0, ct);
        using var second = await AnswerAsync(dataSource, null, null, 2, 2, ct);

        Assert.Equal(new[] { "c", "b" }, Names(first.RootElement));
        Assert.Equal(2, first.RootElement.GetProperty("next_offset").GetInt32());
        Assert.Equal(new[] { "a" }, Names(second.RootElement));
        Assert.False(second.RootElement.GetProperty("has_more").GetBoolean());
        Assert.False(first.RootElement.GetProperty("window_truncated").GetBoolean());
        var row = first.RootElement.GetProperty("changes")[0];
        Assert.Equal("altered", row.GetProperty("change_kind").GetString());
        Assert.Equal("x", row.GetProperty("detail").GetProperty("columns_added")[0].GetString());
    }

    [Fact]
    public async Task TheTool_TellsNotCapturedFromNoChange()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await StoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        using var never = await AnswerAsync(dataSource, null, null, 50, 0, ct);
        Assert.Equal("unavailable", never.RootElement.GetProperty("status").GetString());

        await CapturedAsync(connection, DateTime.UtcNow.AddMinutes(-30), ct);
        using var unwatched = await AnswerAsync(dataSource, null, null, 50, 0, ct);
        Assert.Equal("unavailable", unwatched.RootElement.GetProperty("status").GetString());

        await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "pg_schema_changes", DateTime.UtcNow.AddMinutes(-30), DateTime.UtcNow, ct);
        using var quiet = await AnswerAsync(dataSource, null, null, 50, 0, ct);
        Assert.Equal("empty", quiet.RootElement.GetProperty("status").GetString());
        Assert.True(quiet.RootElement.GetProperty("hints").GetProperty("window_truncated").GetBoolean());

        using var otherDatabase = await AnswerAsync(dataSource, "other", null, 50, 0, ct);
        Assert.Equal("unavailable", otherDatabase.RootElement.GetProperty("status").GetString());
    }

    [Fact]
    public async Task AFunction_IsFoundByItsNameWithoutArguments_AndAMissNamesTheFilter()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await StoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DateTime.UtcNow;
        await CapturedAsync(connection, now.AddMinutes(-30), ct);
        await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "pg_schema_changes", now.AddMinutes(-30), now, ct);
        await ChangeAsync(connection, now.AddMinutes(-9), "appdb", "calc_total(a integer, b other.kind)", "renamed", "public.calc_sum(a integer, b other.kind)", null, null, ct);
        await ChangeAsync(connection, now.AddMinutes(-8), "appdb", "calc_total_tax(a integer)", "created", null, null, null, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE pg_schema_changes SET object_kind = 'function'");

        foreach (var name in new[] { "calc_total", "public.calc_total", "calc_sum", "public.calc_sum", "calc_total(a integer, b other.kind)" })
        {
            using var found = await AnswerAsync(dataSource, null, name, 50, 0, ct);
            Assert.True(found.RootElement.TryGetProperty("changes", out var _), name);
            Assert.Equal(new[] { "calc_total(a integer, b other.kind)" }, Names(found.RootElement));
        }

        using var miss = await AnswerAsync(dataSource, null, "other.calc_total", 50, 0, ct);
        Assert.Equal("empty", miss.RootElement.GetProperty("status").GetString());
        Assert.Contains("other.calc_total", miss.RootElement.GetProperty("message").GetString());
    }

    [Fact]
    public async Task ARoleIsFoundByItsNameBeforeARename_AndByANameThatHoldsADot()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await StoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DateTime.UtcNow;
        await ChangeAsync(connection, now.AddMinutes(-9), "", "app2", "renamed", "app", null, null, ct);
        await ChangeAsync(connection, now.AddMinutes(-8), "", "john.smith", "created", null, null, null, ct);
        await ChangeAsync(connection, now.AddMinutes(-7), "", "jane.jones", "renamed", "jane.smith", null, null, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE pg_schema_changes SET object_kind = 'role', schema_name = ''");
        await ChangeAsync(connection, now.AddMinutes(-6), "appdb", "smith", "created", null, null, null, ct);

        foreach (var (filter, expected) in new[] { ("app", "app2"), ("app2", "app2"), ("john.smith", "john.smith"), ("jane.smith", "jane.jones"), ("smith", "smith") })
        {
            using var found = await AnswerAsync(dataSource, null, filter, 50, 0, ct);
            Assert.True(found.RootElement.TryGetProperty("changes", out var _), filter);
            Assert.Equal(new[] { expected }, Names(found.RootElement));
        }
    }

    [Fact]
    public async Task ADatabaseNotReadInTheWindow_IsNamed_AndIsNotEmpty()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await StoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DateTime.UtcNow;
        await CapturedAsync(connection, now.AddDays(-3), ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, """
            INSERT INTO pg_schema_capture_state (server_id, database_name, baseline_at, last_complete_read_at)
            VALUES (912809, '', $1, $2), (912809, 'gooddb', $1, $2), (912809, 'neverdb', NULL, NULL)
            """, DarlingMcpTestData.Naive(now.AddDays(-3)), DarlingMcpTestData.Naive(now.AddMinutes(-5)));
        await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "pg_schema_changes", now.AddDays(-2), now, ct);

        async Task<(string? Status, string[] Unread)> StatusAsync(string? database)
        {
            using var answer = await AnswerAsync(dataSource, database, null, 50, 0, ct);
            var unread = answer.RootElement.GetProperty("hints").TryGetProperty("not_read_completely", out var names)
                ? names.EnumerateArray().Select(n => n.GetString()!).ToArray() : [];
            return (answer.RootElement.GetProperty("status").GetString(), unread);
        }

        Assert.Equal("empty", (await StatusAsync("gooddb")).Status);
        var failed = await StatusAsync("appdb");
        Assert.Equal("unavailable", failed.Status);
        Assert.Equal(new[] { "appdb" }, failed.Unread);
        var all = await StatusAsync(null);
        Assert.Equal("unavailable", all.Status);
        Assert.Equal(new[] { "appdb", "neverdb" }, all.Unread);

        await ChangeAsync(connection, now.AddMinutes(-5), "gooddb", "t", "created", null, null, null, ct);
        using var rows = await AnswerAsync(dataSource, null, null, 50, 0, ct);
        Assert.Equal(new[] { "t" }, Names(rows.RootElement));
        Assert.Equal(2, rows.RootElement.GetProperty("not_read_completely").GetArrayLength());
    }

    [Fact]
    public async Task ADatabaseLastReadEarlyInTheWindow_IsNotFullyRead()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await StoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        var now = DateTime.UtcNow;
        await DarlingMcpTestData.ExecAsync(connection, ct, """
            INSERT INTO pg_schema_capture_state (server_id, database_name, baseline_at, last_complete_read_at)
            VALUES (912809, 'earlydb', $1, $2), (912809, 'gooddb', $1, $3)
            """, DarlingMcpTestData.Naive(now.AddDays(-3)), DarlingMcpTestData.Naive(now.AddHours(-20)), DarlingMcpTestData.Naive(now.AddHours(-2)));
        await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "pg_schema_changes", now.AddDays(-2), now, ct);

        using (var early = await AnswerAsync(dataSource, "earlydb", null, 50, 0, ct))
        {
            Assert.Equal("unavailable", early.RootElement.GetProperty("status").GetString());
        }

        async Task<IReadOnlyList<string>> UnreadAsync(DateTime start, DateTime end) =>
            (await viewer.GetPgSchemaChangesCoverageAsync(ServerId, start, end, ct)).Unread;

        Assert.Equal(new[] { "earlydb" }, await UnreadAsync(now.AddHours(-24), now));
        /* The part of a window that has not happened yet cannot be unread, and a read after a past window covers it. */
        Assert.Equal(new[] { "earlydb" }, await UnreadAsync(now.AddHours(-24), now.AddDays(1)));
        Assert.Empty(await UnreadAsync(now.AddHours(-30), now.AddHours(-21)));

        /* With a run every 12 hours, a read 20 hours ago is within 3 intervals. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_collector_schedules (server_id, collector_name, enabled, frequency_minutes) VALUES (912809, 'pg_schema_changes', TRUE, 720)");
        Assert.Empty(await UnreadAsync(now.AddHours(-24), now));
    }

    [Fact]
    public async Task TheViewerRead_ReturnsTheWindowsRows_AndSaysWhetherAPassHasReadTheServer()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await StoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        Assert.False((await viewer.GetPgSchemaChangesCoverageAsync(ServerId, end.AddHours(-1), end, ct)).Captured);

        await CapturedAsync(connection, end.AddDays(-3), ct);
        await ChangeAsync(connection, end.AddHours(-2), "appdb", "outside", "created", null, null, null, ct);
        await ChangeAsync(connection, end.AddMinutes(-10), "appdb", "inside", "altered", null, null, """{"body_changed":true}""", ct);

        var coverage = await viewer.GetPgSchemaChangesCoverageAsync(ServerId, end.AddHours(-1), end, ct);
        var row = PgDisplay.SchemaChange(Assert.Single(await viewer.GetPgSchemaChangesAsync(ServerId, end.AddHours(-1), end, cancellationToken: ct)));

        Assert.True(coverage.Captured);
        Assert.Equal(end.AddDays(-3), coverage.SinceUtc);
        Assert.Equal(("Altered", "table public.inside", "appdb", "body changed"), (row.Change, row.Object, row.Database, row.WhatChanged));
    }

    [Fact]
    public void TheRung_IsTheSchemaChangeTables()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == PgSchemaChangesTable.Version);
        Assert.Equal(402, rung.Version);
        Assert.Equal("pg-schema-changes", rung.Name);
        Assert.Equal(PgSchemaChangesTable.MigrationSql, rung.Sql);
    }
}
