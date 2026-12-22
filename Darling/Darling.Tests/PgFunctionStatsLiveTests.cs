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

/// <summary>#12757 on a live PostgreSQL: what the function collector reads, and what <c>get_pg_top_functions</c> answers from stored captures.</summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgFunctionStatsLiveTests
{
    private const int ServerId = 912757;
    private const string ServerName = "fn-srv";

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the function stats live tests.");
        return connectionString!;
    }

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection)> StoreAsync(CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        return (scratch, connection);
    }

    private static Task InsertAsync(
        NpgsqlConnection connection, DateTime at, long oid, string name, string? arguments, long calls, double totalMs, double selfMs,
        DateTime? statsReset, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_function_stats
    (collection_id, collection_time, server_id, server_name, database_name, function_oid, schema_name, function_name, identity_arguments,
     language_name, calls, total_time_ms, self_time_ms, stats_reset)
VALUES ($1, $2, 912757, 'fn-srv', 'appdb', $3, 'public', $4, $5, 'plpgsql', $6, $7, $8, $9)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), oid, name, (object?)arguments ?? DBNull.Value, calls, totalMs, selfMs,
            statsReset is { } reset ? DarlingMcpTestData.Naive(reset) : DBNull.Value);

    private static JsonElement[] Functions(JsonDocument doc) => doc.RootElement.GetProperty("functions").EnumerateArray().ToArray();

    [Fact]
    public async Task TheCollectorAndTheRead_KeepOverloadsApart_AndSplitSelfFromTotalTime()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await StoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        Assert.SkipWhen(connection.PostgreSqlVersion.Major < 15, "pg_stat_force_next_flush needs PostgreSQL 15.");

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
SET track_functions = 'pl';
CREATE FUNCTION public.fn_work(n int) RETURNS void LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.02); END $$;
CREATE FUNCTION public.fn_work(label text) RETURNS void LANGUAGE plpgsql AS $$ BEGIN PERFORM public.fn_work(1); END $$;");

        async Task<List<PgFunctionStatsCollector.Row>> CollectAsync()
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT public.fn_work('x'::text);");
            await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT pg_stat_force_next_flush();");
            await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT pg_stat_clear_snapshot();");
            await using var command = new NpgsqlCommand(PgFunctionStatsCollector.QueryText, connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            return await PgFunctionStatsCollector.Instance.ReadAsync(reader, null!, ct);
        }

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        foreach (var at in new[] { now.AddMinutes(-10), now.AddMinutes(-5) })
        {
            var rows = await CollectAsync();
            Assert.Equal(new[] { "label text", "n integer" }, rows.Select(r => r.IdentityArguments).OrderBy(a => a, StringComparer.Ordinal).ToArray());
            foreach (var r in rows)
                await InsertAsync(connection, at, r.FunctionOid, r.FunctionName, r.IdentityArguments, r.Calls, r.TotalTimeMs, r.SelfTimeMs, r.StatsReset, ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpPgFunctionTools.GetPgTopFunctions(dataSource, ServerName, cancellationToken: ct));
        var functions = Functions(doc);

        Assert.Equal(2, functions.Length);
        Assert.All(functions, f => Assert.Equal(1, f.GetProperty("calls").GetInt64()));
        /* The sleeping overload leads by self time. The caller's total holds the callee's time and its self time does not. */
        Assert.Equal("n integer", functions[0].GetProperty("identity_arguments").GetString());
        var caller = functions[1];
        Assert.True(caller.GetProperty("total_ms").GetDouble() > 15);
        Assert.True(caller.GetProperty("self_ms").GetDouble() < caller.GetProperty("total_ms").GetDouble() / 2);
    }

    [Fact]
    public async Task AFallenCounterIsANewStart_AGapIsNotCountedFromZero_AndAMovedStatsResetAloneIsNotAReset()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await StoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var t1 = now.AddMinutes(-20);
        var t2 = now.AddMinutes(-15);
        var t3 = now.AddMinutes(-10);
        var t4 = now.AddMinutes(-5);

        /* Left out of the third capture by the cap. */
        await InsertAsync(connection, t1, 1, "gap", "", 100, 1000, 1000, null, ct);
        await InsertAsync(connection, t2, 1, "gap", "", 150, 1500, 1500, null, ct);
        await InsertAsync(connection, t4, 1, "gap", "", 170, 1700, 1700, null, ct);
        /* Reset between the first and second capture. */
        await InsertAsync(connection, t1, 2, "reset", "", 500, 5000, 5000, null, ct);
        await InsertAsync(connection, t2, 2, "reset", "", 20, 200, 200, null, ct);
        await InsertAsync(connection, t3, 2, "reset", "", 30, 300, 300, null, ct);
        /* The database's stats_reset moved and the function counters did not fall. */
        await InsertAsync(connection, t1, 3, "kept", "", 10, 10, 10, t1.AddDays(-1), ct);
        await InsertAsync(connection, t2, 3, "kept", "", 15, 15, 15, t2, ct);
        /* One capture only: a starting point, not activity. */
        await InsertAsync(connection, t3, 4, "once", "", 999, 999, 999, null, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpPgFunctionTools.GetPgTopFunctions(dataSource, ServerName, cancellationToken: ct));
        var byName = Functions(doc).ToDictionary(f => f.GetProperty("function").GetString()!);

        Assert.Equal(new[] { "gap", "kept", "reset" }, byName.Keys.OrderBy(n => n, StringComparer.Ordinal).ToArray());
        Assert.Equal(70, byName["gap"].GetProperty("calls").GetInt64());
        Assert.Equal(700, byName["gap"].GetProperty("self_ms").GetDouble());
        Assert.Equal(30, byName["reset"].GetProperty("calls").GetInt64());
        Assert.Equal(300, byName["reset"].GetProperty("total_ms").GetDouble());
        Assert.True(byName["reset"].GetProperty("counter_reset").GetBoolean());
        Assert.Equal(5, byName["kept"].GetProperty("calls").GetInt64());
        Assert.False(byName["kept"].GetProperty("counter_reset").GetBoolean());

        /* 700 + 300 + 5 ms ran. The leader's share does not depend on how many rows were asked for. */
        using var one = JsonDocument.Parse(await DarlingMcpPgFunctionTools.GetPgTopFunctions(dataSource, ServerName, top: 1, cancellationToken: ct));
        Assert.Equal(69.7, Assert.Single(Functions(one)).GetProperty("self_share_pct").GetDouble());
    }

    /// <summary>pg_get_function_identity_arguments is NULL for a function dropped while the collector reads it.</summary>
    [Fact]
    public async Task AFunctionWithNoStoredArgumentList_IsStillListed()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await StoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        await InsertAsync(connection, now.AddMinutes(-10), 1, "dropped", null, 10, 100, 100, null, ct);
        await InsertAsync(connection, now.AddMinutes(-5), 1, "dropped", null, 30, 300, 300, null, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpPgFunctionTools.GetPgTopFunctions(dataSource, ServerName, cancellationToken: ct));

        var row = Assert.Single(Functions(doc));
        Assert.Equal("dropped", row.GetProperty("function").GetString());
        Assert.Equal(20, row.GetProperty("calls").GetInt64());
    }

    [Fact]
    public async Task AStepOverAServerChange_CountsNothing_AndMarksTheRow()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await StoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var times = new[] { now.AddMinutes(-20), now.AddMinutes(-15), now.AddMinutes(-10), now.AddMinutes(-5) };
        /* The target moved to a server that had already counted more, so no counter fell. */
        var calls = new long[] { 100, 110, 5000, 5007 };
        for (var i = 0; i < times.Length; i++)
        {
            await InsertAsync(connection, times[i], 1, "moved", "", calls[i], calls[i], calls[i], null, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, postmaster_start_time) VALUES ($1, $2, 912757, 'fn-srv', $3)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(times[i].AddSeconds(20)), DarlingMcpTestData.Naive(now.AddDays(i < 2 ? -9 : -30)));
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpPgFunctionTools.GetPgTopFunctions(dataSource, ServerName, cancellationToken: ct));
        var moved = Assert.Single(Functions(doc));

        Assert.True(moved.GetProperty("counter_reset").GetBoolean());
        Assert.Equal(10, moved.GetProperty("calls").GetInt64());
    }

    [Fact]
    public async Task WithTrackFunctionsNone_AnEmptyReadAnswersPrecondition()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await StoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting)
VALUES ($1, $2, 912757, 'fn-srv', 'track_functions', 'none')",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-30)));

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpPgFunctionTools.GetPgTopFunctions(dataSource, ServerName, cancellationToken: ct));

        Assert.Equal("precondition", doc.RootElement.GetProperty("status").GetString());
        Assert.Contains("track_functions", doc.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
    }
}
