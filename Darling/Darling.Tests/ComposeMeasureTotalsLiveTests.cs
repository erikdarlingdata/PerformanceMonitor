/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12594: a source that holds one row per program, file, pool, clerk or cache type reads as the total of a capture, and a stored -1
/// that means "not measured" reads as no data. Each case seeds several rows under one collection_time and runs the compiled panel.
/// </summary>
/* #1776 own-store: every test here works in its own database, which ScratchPostgres creates and drops. */
public sealed class ComposeMeasureTotalsLiveTests
{
    private const int ServerId = -125940;
    private const string ServerName = "measure-totals";

    private static readonly DateTime WindowStart = new(2026, 8, 1, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime WindowEnd = WindowStart.AddHours(1);
    private static readonly DateTime C1 = WindowStart.AddMinutes(10);
    private static readonly DateTime C2 = WindowStart.AddMinutes(40);

    private static long s_id;

    [Fact]
    public async Task SeveralRowsInOneCapture_ReadAsTheirTotal_AndAGroupReadsItsOwnValue()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12594 totals test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenAsync(scratch.ConnectionString);

        foreach (var (time, program, connections, running) in new[]
        {
            (C1, "app_a", 500, 5), (C1, "app_b", 1, 1), (C1, "app_c", 1, 0), (C2, "app_a", 400, 3), (C2, "app_b", 2, 1),
        })
        {
            await InsertAsync(connection, "session_stats", time, ("program_name", program), ("connection_count", connections), ("running_count", running));
        }

        await AssertAsync(connection, "session_stats", "\"measure\":\"session_connection_count\",\"aggregate\":\"avg\"", ("", 452, null));
        await AssertAsync(connection, "session_stats", "\"measure\":\"session_running_count\",\"aggregate\":\"max\"", ("", 6, null));
        await AssertAsync(connection, "session_stats", "\"measure\":\"session_connection_count\",\"aggregate\":\"avg\",\"groupBy\":[\"program_name\"]",
            ("app_a", 450, null), ("app_b", 1.5, null), ("app_c", 1, null));
        await AssertAsync(connection, "session_stats",
            "\"measure\":\"session_connection_count\",\"aggregate\":\"avg\",\"filters\":[{\"dimension\":\"program_name\",\"op\":\"neq\",\"value\":\"app_a\"}]",
            ("", 2, null));

        /* #13897: a time series reply states its bucket, with Auto resolved, so a chart can size a bar. */
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var series = await DarlingWebEndpoints.RunComposedPanelAsync(
            dataSource,
            (JsonObject)JsonNode.Parse("{\"panel\":{\"source\":\"session_stats\",\"measure\":\"session_running_count\",\"aggregate\":\"max\",\"timeBucket\":\"auto\",\"viz\":\"stacked-bar\",\"groupBy\":[\"program_name\"]},\"hours\":72}")!,
            ct, nowUtc: DateTime.SpecifyKind(WindowEnd, DateTimeKind.Utc));
        Assert.True(series.Payload is not null, series.Error);
        Assert.Equal(60, series.Payload!["bucket_minutes"]!.GetValue<int>());

        foreach (var (database, file, used, free) in new[] { ("db1", "f1", 60m, 1000m), ("db1", "f2", 30m, 1000m), ("db2", "f3", 5m, 500m) })
        {
            await InsertAsync(connection, "database_size_stats", C1, ("database_name", database), ("file_name", file), ("used_size_mb", used), ("volume_free_mb", free));
        }

        /* The overlay is not a total: two files on one volume do not have twice its free space. */
        await AssertAsync(connection, "database_size_stats", "\"measure\":\"dbsize_used_mb\",\"aggregate\":\"max\",\"groupBy\":[\"database_name\"]",
            ("db1", 90, null), ("db2", 5, null));
        await AssertAsync(connection, "database_size_stats",
            "\"measure\":\"dbsize_used_mb\",\"aggregate\":\"max\",\"overlay\":{\"measure\":\"dbsize_volume_free_mb\",\"aggregate\":\"min\"}", ("", 95, 500));

        /* Semaphore 1 is the small-query semaphore, which the panels leave out (#7676). */
        foreach (var (pool, semaphore, granted, used, waiters, timeouts) in new[]
        {
            (1, (short)0, 100m, 50m, 2, 1L), (2, (short)0, 300m, 30m, 3, 4L), (2, (short)1, 9999m, 9999m, 99, 99L),
        })
        {
            await InsertAsync(connection, "memory_grant_stats", C1, ("pool_id", pool), ("resource_semaphore_id", semaphore), ("granted_memory_mb", granted),
                ("used_memory_mb", used), ("waiter_count", waiters), ("timeout_error_count_delta", timeouts), ("sample_interval_seconds", 60));
        }

        await AssertAsync(connection, "memory_grant_stats",
            "\"measure\":\"grant_granted_mb\",\"aggregate\":\"avg\",\"overlay\":{\"measure\":\"grant_used_pct\"}", ("", 400, 20));
        await AssertAsync(connection, "memory_grant_stats", "\"measure\":\"grant_waiters\",\"aggregate\":\"max\"", ("", 5, null));
        await AssertAsync(connection, "memory_grant_stats", "\"measure\":\"grant_timeouts\",\"aggregate\":\"max\"", ("", 5, null));

        /* A restart stores a 0 delta with a 0 interval. It is no measurement, so it does not lower the average. */
        await InsertAsync(connection, "memory_grant_stats", C2, ("pool_id", 1), ("resource_semaphore_id", (short)0), ("timeout_error_count_delta", 0L),
            ("sample_interval_seconds", 0));
        await AssertAsync(connection, "memory_grant_stats", "\"measure\":\"grant_timeouts\",\"aggregate\":\"avg\"", ("", 5, null));

        await InsertAsync(connection, "plan_cache_stats", C1, ("cacheobjtype", "Compiled Plan"), ("objtype", "Adhoc"), ("total_size_mb", 5));
        await InsertAsync(connection, "plan_cache_stats", C1, ("cacheobjtype", "Compiled Plan"), ("objtype", "Proc"), ("total_size_mb", 2));
        await AssertAsync(connection, "plan_cache_stats", "\"measure\":\"plan_cache_size_mb\",\"aggregate\":\"avg\"", ("", 7, null));
        await AssertAsync(connection, "plan_cache_stats", "\"measure\":\"plan_cache_size_mb\",\"aggregate\":\"avg\",\"groupBy\":[\"objtype\"]",
            ("Adhoc", 5, null), ("Proc", 2, null));

        await InsertAsync(connection, "memory_clerks", C1, ("clerk_type", "clerk_a"), ("memory_mb", 100m));
        await InsertAsync(connection, "memory_clerks", C1, ("clerk_type", "clerk_b"), ("memory_mb", 50m));
        await AssertAsync(connection, "memory_clerks", "\"measure\":\"clerk_memory_mb\",\"aggregate\":\"avg\"", ("", 150, null));
        await AssertAsync(connection, "memory_clerks", "\"measure\":\"clerk_memory_mb\",\"aggregate\":\"avg\",\"groupBy\":[\"clerk_type\"]",
            ("clerk_a", 100, null), ("clerk_b", 50, null));
    }

    /// <summary>#13860: the availability group health check waits as long as the server runs, so its wait would hide every real one.</summary>
    [Fact]
    public async Task CurrentWaitDuration_LeavesOutTheHealthChecksWait()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #13860 current waits test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenAsync(scratch.ConnectionString);

        foreach (var (waitType, duration) in new[]
        {
            ("PREEMPTIVE_SP_SERVER_DIAGNOSTICS", 900_000_000L), ("SP_SERVER_DIAGNOSTICS_SLEEP", 800_000_000L), ("LCK_M_X", 5000L), ("WRITELOG", 20L),
        })
        {
            await InsertAsync(connection, "waiting_tasks", C1, ("session_id", 77), ("wait_type", waitType), ("wait_duration_ms", duration));
        }

        await AssertAsync(connection, "waiting_tasks", "\"measure\":\"waiting_task_duration_ms\",\"aggregate\":\"max\"", ("", 5000, null));
        await AssertAsync(connection, "waiting_tasks", "\"measure\":\"waiting_task_duration_ms\",\"aggregate\":\"max\",\"groupBy\":[\"wait_type\"]",
            ("LCK_M_X", 5000, null), ("WRITELOG", 20, null));
    }

    [Fact]
    public async Task AStoredMinusOne_IsNoData_OrZeroOnASlotThatHoldsNothing()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12594 not-measured test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenAsync(scratch.ConnectionString);

        await InsertAsync(connection, "pg_replication_slot_stats", C1, ("slot_name", "slot_none"), ("safe_wal_size_bytes", -1L), ("retained_wal_bytes", -1L), ("xmin_age", -1L));
        await InsertAsync(connection, "pg_replication_slot_stats", C1, ("slot_name", "slot_real"), ("safe_wal_size_bytes", 500L), ("retained_wal_bytes", 0L), ("xmin_age", 40L));
        const string Safe = "\"measure\":\"pg_slot_safe_wal_size_bytes\",\"aggregate\":\"min\",\"unit\":\"bytes\"";

        await AssertAsync(connection, "pg_replication_slot_stats",
            Safe + ",\"filters\":[{\"dimension\":\"slot_name\",\"op\":\"eq\",\"value\":\"slot_none\"}]", ("", null, null));
        await AssertAsync(connection, "pg_replication_slot_stats", Safe, ("", 500, null));
        await AssertAsync(connection, "pg_replication_slot_stats", Safe + ",\"groupBy\":[\"slot_name\"]", ("slot_none", null, null), ("slot_real", 500, null));
        await AssertAsync(connection, "pg_replication_slot_stats", "\"measure\":\"pg_slot_xmin_age\",\"aggregate\":\"max\",\"groupBy\":[\"slot_name\"]",
            ("slot_none", 0, null), ("slot_real", 40, null));
        await AssertAsync(connection, "pg_replication_slot_stats",
            "\"measure\":\"pg_slot_retained_wal_bytes\",\"aggregate\":\"max\",\"unit\":\"bytes\",\"groupBy\":[\"slot_name\"]",
            ("slot_none", null, null), ("slot_real", 0, null));

        await InsertAsync(connection, "pg_session_states", C1, ("xact_duration_ms", -1L), ("xmin_age", -1L));
        await InsertAsync(connection, "pg_session_states", C1, ("xact_duration_ms", 60000L), ("xmin_age", 7L));
        await AssertAsync(connection, "pg_session_states", "\"measure\":\"pg_sess_xact_duration_ms\",\"aggregate\":\"avg\"", ("", 60000, null));
        await AssertAsync(connection, "pg_session_states", "\"measure\":\"pg_sess_xmin_age\",\"aggregate\":\"min\"", ("", 7, null));
    }

    /// <summary>A slot that has reserved no WAL holds nothing back, which is a measured 0 and not the -1 that means "not measured".</summary>
    [Fact]
    public async Task ASlotThatReservedNoWal_IsCollectedAsZeroRetained()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12594 slot test.");
        var ct = TestContext.Current.CancellationToken;

        /* Slots belong to the whole server. A temporary one goes away with this connection, so it is not pooled. */
        await using var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(baseCs) { Pooling = false }.ConnectionString);
        await connection.OpenAsync(ct);
        var slotName = "pm_12594_" + Guid.NewGuid().ToString("N");
        await using (var create = new NpgsqlCommand("SELECT pg_create_physical_replication_slot($1::name, false, true)", connection))
        {
            create.Parameters.AddWithValue(slotName);
            await create.ExecuteNonQueryAsync(ct);
        }

        await using var command = new NpgsqlCommand(PgReplicationSlotsCollector.BuildQueryText(connection.PostgreSqlVersion.Major), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        long? retained = null;
        while (await reader.ReadAsync(ct))
        {
            if (reader.GetString(reader.GetOrdinal("slot_name")) == slotName)
            {
                retained = reader.GetInt64(reader.GetOrdinal("retained_wal_bytes"));
            }
        }

        Assert.Equal(0L, retained);
    }

    [Fact]
    public async Task AGroupedTableWithNoTopN_ReturnsEveryGroupHighestFirst_AndATopNIsStillObeyed()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12833 table test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenAsync(scratch.ConnectionString);

        foreach (var (clerk, mb) in new[] { ("clerk_a", 50m), ("clerk_b", 300m), ("clerk_c", 100m) })
        {
            await InsertAsync(connection, "memory_clerks", C1, ("clerk_type", clerk), ("memory_mb", mb));
        }

        Assert.Equal(new[] { "clerk_b=300", "clerk_c=100", "clerk_a=50" }, await TableAsync(connection, ",\"groupBy\":[\"clerk_type\"]"));
        Assert.Equal(new[] { "clerk_b=300", "clerk_c=100" }, await TableAsync(connection, ",\"groupBy\":[\"clerk_type\"],\"topN\":2"));
        Assert.Equal(new[] { "450" }, await TableAsync(connection, string.Empty));
    }

    [Fact]
    public async Task AGroupedTableCutAtTheDefaultLimit_CarriesANotice_AndAFullOneDoesNot()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #12833 notice test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenAsync(scratch.ConnectionString);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* A row before the window keeps the data-start notice out of the answer. */
        await InsertAsync(connection, "memory_clerks", WindowStart.AddHours(-1), ("clerk_type", "earlier"), ("memory_mb", 1m));
        await using (var seed = new NpgsqlCommand(
            "INSERT INTO collect.memory_clerks (collection_id, collection_time, server_id, server_name, clerk_type, memory_mb) " +
            "SELECT 1000000 + g, $1, $2, $3, 'clerk_' || g, g FROM generate_series(1, $4) AS g", connection))
        {
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, C1);
            seed.Parameters.AddWithValue(ServerId);
            seed.Parameters.AddWithValue(ServerName);
            seed.Parameters.AddWithValue(ComposeLimits.MaxTopN + 1);
            await seed.ExecuteNonQueryAsync(ct);
        }

        var cut = await RunTableAsync(dataSource);
        Assert.Equal(ComposeLimits.MaxTopN, cut["rows"]!.AsArray().Count);
        Assert.NotNull(cut["notice"]);

        await using (var delete = new NpgsqlCommand("DELETE FROM collect.memory_clerks WHERE clerk_type = 'clerk_1'", connection))
        {
            await delete.ExecuteNonQueryAsync(ct);
        }

        var full = await RunTableAsync(dataSource);
        Assert.Equal(ComposeLimits.MaxTopN, full["rows"]!.AsArray().Count);
        Assert.Null(full["notice"]);
    }

    private static async Task<JsonObject> RunTableAsync(NpgsqlDataSource dataSource)
    {
        var body = (JsonObject)JsonNode.Parse(
            "{\"panel\":{\"source\":\"memory_clerks\",\"measure\":\"clerk_memory_mb\",\"aggregate\":\"avg\",\"viz\":\"table\",\"groupBy\":[\"clerk_type\"]},\"hours\":1}")!;
        var outcome = await DarlingWebEndpoints.RunComposedPanelAsync(
            dataSource, body, TestContext.Current.CancellationToken, nowUtc: DateTime.SpecifyKind(WindowEnd, DateTimeKind.Utc));
        Assert.True(outcome.Payload is not null, outcome.Error);
        return outcome.Payload!;
    }

    private static async Task<List<string>> TableAsync(NpgsqlConnection connection, string shape)
    {
        var ct = TestContext.Current.CancellationToken;
        var json = "{\"source\":\"memory_clerks\",\"measure\":\"clerk_memory_mb\",\"aggregate\":\"avg\",\"viz\":\"table\"" + shape + "}";
        var (plan, parseError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(json)!, Array.Empty<string>());
        Assert.True(parseError is null, parseError);

        var context = new ComposeRunContext(null, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.None, WindowEnd, RollupCoverage.Unknown);
        var (compiled, compileError) = ComposeCompiler.Compile(plan!, context);
        Assert.True(compileError is null, compileError);

        await using var command = new NpgsqlCommand(compiled!.Sql, connection);
        foreach (var parameter in compiled.Parameters)
        {
            command.Parameters.Add(parameter);
        }

        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var value = Convert.ToDouble(reader["value"], CultureInfo.InvariantCulture).ToString(CultureInfo.InvariantCulture);
            rows.Add(reader.FieldCount > 1 ? reader["clerk_type"] + "=" + value : value);
        }

        return rows;
    }

    private static async Task<NpgsqlConnection> OpenAsync(string connectionString)
    {
        var ct = TestContext.Current.CancellationToken;
        var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        return connection;
    }

    private static async Task InsertAsync(NpgsqlConnection connection, string table, DateTime time, params (string Column, object Value)[] values)
    {
        var columns = string.Join(", ", values.Select(v => v.Column));
        var placeholders = string.Join(", ", values.Select((_, i) => "$" + (i + 5).ToString(CultureInfo.InvariantCulture)));
        await using var command = new NpgsqlCommand(
            $"INSERT INTO collect.{table} (collection_id, collection_time, server_id, server_name, {columns}) VALUES ($1, $2, $3, $4, {placeholders})",
            connection);
        command.Parameters.AddWithValue(++s_id);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, time);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        foreach (var (_, value) in values)
        {
            command.Parameters.AddWithValue(value);
        }

        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>Runs a one-bucket panel and checks one row per expected group ("" for an ungrouped panel).</summary>
    private static async Task AssertAsync(
        NpgsqlConnection connection, string source, string body, params (string Group, double? Value, double? Overlay)[] expected)
    {
        var ct = TestContext.Current.CancellationToken;
        var json = "{\"source\":\"" + source + "\"," + body + ",\"timeBucket\":\"hour\",\"viz\":\"line\"}";
        var (plan, parseError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(json)!, Array.Empty<string>());
        Assert.True(parseError is null, parseError);

        var context = new ComposeRunContext(null, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.None, WindowEnd, RollupCoverage.Unknown);
        var (compiled, compileError) = ComposeCompiler.Compile(plan!, context);
        Assert.True(compileError is null, compileError);

        var actual = new Dictionary<string, (double? Value, double? Overlay)>(StringComparer.Ordinal);
        await using var command = new NpgsqlCommand(compiled!.Sql, connection);
        foreach (var parameter in compiled.Parameters)
        {
            command.Parameters.Add(parameter);
        }

        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var group = string.Empty;
            double? value = null;
            double? overlay = null;
            for (var i = 0; i < reader.FieldCount; i++)
            {
                var name = reader.GetName(i);
                if (name == "bucket" || reader.IsDBNull(i))
                {
                    continue;
                }

                if (name == "value")
                {
                    value = Convert.ToDouble(reader.GetValue(i), CultureInfo.InvariantCulture);
                }
                else if (name == "value2")
                {
                    overlay = Convert.ToDouble(reader.GetValue(i), CultureInfo.InvariantCulture);
                }
                else
                {
                    group = reader.GetString(i);
                }
            }

            actual.Add(group, (value, overlay));
        }

        Assert.Equal(expected.Length, actual.Count);
        foreach (var (group, value, overlay) in expected)
        {
            Assert.True(actual.TryGetValue(group, out var got), $"{body}: no row for '{group}'");
            Assert.True(Same(got.Value, value), $"{body}: '{group}' value = {got.Value?.ToString(CultureInfo.InvariantCulture) ?? "null"}");
            Assert.True(Same(got.Overlay, overlay), $"{body}: '{group}' value2 = {got.Overlay?.ToString(CultureInfo.InvariantCulture) ?? "null"}");
        }
    }

    private static bool Same(double? actual, double? expected) =>
        actual is null || expected is null ? actual is null && expected is null : Math.Abs(actual.Value - expected.Value) < 0.0001;
}
