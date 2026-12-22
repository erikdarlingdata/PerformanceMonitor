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
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12756: the progress sample against a real index build held up by an open transaction, and the read over seeded samples.
/// </summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
[Collection("live-postgres")]
public sealed class PgProgressLiveTests
{
    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the progress live tests.");
        return connectionString!;
    }

    [Fact]
    public async Task TheCollectorQuery_ShowsAConcurrentIndexBuildWaitingForAnOpenTransaction()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "CREATE TABLE public.progress_target (id int)");

        int major;
        await using (var version = new NpgsqlCommand("SELECT current_setting('server_version_num')::int / 10000", connection))
        {
            major = (int)(await version.ExecuteScalarAsync(ct))!;
        }

        await using var blocker = new NpgsqlConnection(scratch.ConnectionString);
        await blocker.OpenAsync(ct);
        await using var builder = new NpgsqlConnection(scratch.ConnectionString);
        await builder.OpenAsync(ct);

        var transaction = await blocker.BeginTransactionAsync(ct);
        Task? build = null;
        try
        {
            await DarlingMcpTestData.ExecAsync(blocker, ct, "INSERT INTO public.progress_target VALUES (1)");
            var command = new NpgsqlCommand("CREATE INDEX CONCURRENTLY progress_target_id ON public.progress_target (id)", builder) { CommandTimeout = 120 };
            build = command.ExecuteNonQueryAsync(ct);

            var rows = new List<PgProgressCollector.Row>();
            await TestWait.UntilAsync(
                async () =>
                {
                    await using var sample = new NpgsqlCommand(PgProgressCollector.BuildQueryText(major), connection);
                    await using var reader = await sample.ExecuteReaderAsync(ct);
                    var context = new CollectorContext
                    {
                        CollectionTime = DateTime.UtcNow, ServerId = 912_756, ServerName = "pg-progress-live", Deltas = new CollectorDeltaCalculator(),
                        Target = new CollectorTargetInfo { PostgresMajorVersion = major },
                    };
                    rows = await PgProgressCollector.Instance.ReadAsync(reader, context, ct);
                    return rows.Any(r => r.Relation == "public.progress_target" && r.CurrentLockerPid is not null);
                },
                "the concurrent index build to be seen waiting for the open transaction",
                TimeSpan.FromSeconds(60),
                ct);

            var row = Assert.Single(rows, r => r.Relation == "public.progress_target");
            Assert.Equal("create_index", row.Operation);
            Assert.Equal("CREATE INDEX CONCURRENTLY", row.Command);
            Assert.Equal(blocker.ProcessID, row.CurrentLockerPid);
            Assert.Equal(builder.ProcessID, row.Pid);
            Assert.NotNull(row.BackendStart);
            /* A wait has no counter, so there is nothing to make a percentage of. */
            Assert.Null(row.Total);
            Assert.Null(row.Unit);
        }
        finally
        {
            await transaction.RollbackAsync(CancellationToken.None);
            if (build is not null)
            {
                await build;
            }
        }
    }

    [Fact]
    public async Task TheRead_ListsTheStalledOperationTheFinishedOneAndAReusedPidAsSeparateOperations()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912_756, "progress-srv", ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var first = now.AddHours(-2);
        var second = now.AddMinutes(-10);

        /* pid 700 copied into a table and finished, then a new backend with the same pid started a build that has stalled at 40 of 100 for three samples. */
        await InsertAsync(connection, ct, now.AddMinutes(-8), 700, first, "public.old", "copy", null, 10, null, null);
        await InsertAsync(connection, ct, now.AddMinutes(-7), 700, first, "public.old", "copy", null, 20, null, null);
        await InsertAsync(connection, ct, now.AddMinutes(-3), 700, second, "public.big", "create_index", "building index: scanning table", 20, 100, null);
        await InsertAsync(connection, ct, now.AddMinutes(-2), 700, second, "public.big", "create_index", "building index: scanning table", 40, 100, null);
        await InsertAsync(connection, ct, now.AddMinutes(-1), 700, second, "public.big", "create_index", "building index: scanning table", 40, 100, null);
        await InsertAsync(connection, ct, now, 700, second, "public.big", "create_index", "building index: scanning table", 40, 100, 701);
        await LogRunAsync(connection, ct, now.AddSeconds(1), 1);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpPgProgressTools.GetPgProgress(dataSource, "progress-srv", 24, cancellationToken: ct));
        var operations = doc.RootElement.GetProperty("operations").EnumerateArray().ToList();

        Assert.Equal(2, operations.Count);
        var stalled = operations[0];
        Assert.True(stalled.GetProperty("running").GetBoolean());
        Assert.Equal("public.big", stalled.GetProperty("relation").GetString());
        Assert.Equal(40.0, stalled.GetProperty("percent").GetDouble());
        Assert.Equal(120, stalled.GetProperty("unmoved_seconds").GetInt64());
        Assert.Equal(701, stalled.GetProperty("waiting_on_pid").GetInt32());
        Assert.Equal(4, stalled.GetProperty("samples").GetInt32());

        var finished = operations[1];
        Assert.False(finished.GetProperty("running").GetBoolean());
        Assert.Equal("public.old", finished.GetProperty("relation").GetString());
        Assert.Equal(20, finished.GetProperty("done").GetInt64());
        Assert.Equal(JsonValueKind.Null, finished.GetProperty("percent").ValueKind);

        /* The counts cover the window, not the page that the limit leaves. */
        await InsertAsync(connection, ct, now, 702, second, "public.other", "create_index", "building index: scanning table", 1, 100, null);
        using var page = JsonDocument.Parse(await DarlingMcpPgProgressTools.GetPgProgress(dataSource, "progress-srv", 24, limit: 1, cancellationToken: ct));
        Assert.Equal(1, page.RootElement.GetProperty("operations").GetArrayLength());
        Assert.Equal(2, page.RootElement.GetProperty("running").GetInt32());
        Assert.Equal(3, page.RootElement.GetProperty("operations_in_window").GetInt32());
    }

    [Fact]
    public async Task TheRead_EndsEveryOperationAfterARunThatStoredNothing_AndAnIdleServerIsEmptyNotUnavailable()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912_756, "progress-srv", ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        await LogRunAsync(connection, ct, now.AddMinutes(-3), 0);
        using (var idle = JsonDocument.Parse(await DarlingMcpPgProgressTools.GetPgProgress(dataSource, "progress-srv", 24, cancellationToken: ct)))
        {
            Assert.Equal("empty", idle.RootElement.GetProperty("status").GetString());
        }

        await InsertAsync(connection, ct, now.AddMinutes(-2), 800, now.AddHours(-1), "public.done", "analyze", "acquiring sample rows", 5, 10, null);
        await LogRunAsync(connection, ct, now.AddMinutes(-2).AddSeconds(1), 1);
        await LogRunAsync(connection, ct, now.AddMinutes(-1), 0);

        using var doc = JsonDocument.Parse(await DarlingMcpPgProgressTools.GetPgProgress(dataSource, "progress-srv", 24, cancellationToken: ct));
        var operation = Assert.Single(doc.RootElement.GetProperty("operations").EnumerateArray());
        Assert.False(operation.GetProperty("running").GetBoolean());
        Assert.Equal(0, doc.RootElement.GetProperty("running").GetInt32());
    }

    private static Task InsertAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, int pid, DateTime backendStart, string relation, string operation,
        string? phase, long? done, long? total, int? locker) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_progress
    (collection_id, collection_time, server_id, server_name, pid, backend_start, query_start, datname, relid, relation, operation, command, phase, done, total, unit, current_locker_pid)
VALUES ($1, $2, 912756, 'progress-srv', $3, $4, $4, 'appdb', 16400, $5, $6, $6, $7, $8, $9, 'blocks', $10)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), pid, DarlingMcpTestData.Naive(backendStart), relation, operation,
            phase, done, total, locker);

    private static Task LogRunAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at, int rows) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, 912756, 'progress-srv', 'pg_progress', $2, 12, 'SUCCESS', $3)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), rows);
}
