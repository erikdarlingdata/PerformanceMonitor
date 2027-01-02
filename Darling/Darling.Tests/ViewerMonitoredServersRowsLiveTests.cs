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

/// <summary>Which server each registry read and write of the viewer reaches.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ViewerMonitoredServersRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 11, 13, 12, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task AWrite_ChangesTheNamedServerOnly()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await ExecAsync(connection, $"INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ({ServerId}, 'named', 'named'), ({OtherServerId}, 'other', 'other')", ct);

        async Task<string[]> Registry()
        {
            await using var command = new NpgsqlCommand("SELECT name || ' ' || is_enabled || ' ' || array_to_string(excluded_databases, ',') FROM config.config_monitored_servers ORDER BY server_id", connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var rows = new System.Collections.Generic.List<string>();
            while (await reader.ReadAsync(ct))
            {
                rows.Add(reader.GetString(0));
            }

            return rows.ToArray();
        }

        Assert.Equal(["named true ", "other true "], await Registry());

        await viewer.SetMonitoredServerEnabledAsync(ServerId, false, ct);
        Assert.Equal(["named false ", "other true "], await Registry());

        await viewer.SetMonitoredServerEnabledAsync(ServerId, true, ct);
        await viewer.SetMonitoredServerExcludedDatabasesAsync(ServerId, ["a", "b"], ct);
        Assert.Equal(["named true a,b", "other true "], await Registry());

        await viewer.DeleteMonitoredServerAsync(ServerId, ct);
        Assert.Equal(["other true "], await Registry());
    }

    [Fact]
    public async Task BothServerLists_CarryEachServersEngine()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await StoreRowSeed.InsertAsync(connection, "servers", ServerId, "a-postgres", Start, ct, ("display_name", "a-postgres"), ("is_enabled", true), ("engine_kind", "postgres"));
        await StoreRowSeed.InsertAsync(connection, "servers", OtherServerId, "b-azure", Start, ct, ("display_name", "b-azure"), ("is_enabled", true), ("engine_kind", "sqlserver"), ("sql_engine_edition", 5));

        (int, string?, int)[] expected = [(ServerId, "postgres", 0), (OtherServerId, "sqlserver", 5)];
        Assert.Equal(expected, (await viewer.GetServersAsync(ct)).Select(s => (s.ServerId, s.EngineKind, s.EngineEdition)));

        await ExecAsync(connection, $"INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ({ServerId}, 'a', 'a'), ({OtherServerId}, 'b', 'b')", ct);
        /* The managed list is read only from a store the service has seeded. */
        await ExecAsync(connection, "INSERT INTO config.config_service (id) VALUES (1) ON CONFLICT DO NOTHING", ct);
        Assert.NotNull(await viewer.GetConfigManagedServersAsync(ct));
        Assert.Equal(expected, (await viewer.GetManagedServersAsync(ct)).Select(s => (s.ServerId, s.EngineKind, s.EngineEdition)));
    }

    [Fact]
    public async Task TheUtcOffset_AndACommandsResult_BelongToTheOneAskedFor()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        foreach (var (server, minute, offset) in new (int, int, int?)[] { (ServerId, 10, 120), (ServerId, 0, 60), (ServerId, 20, null), (OtherServerId, 30, 330) })
        {
            await StoreRowSeed.InsertAsync(connection, "server_properties", server, "pm14673-" + server, Start.AddMinutes(minute), ct, ("utc_offset_minutes", offset));
        }

        Assert.Equal(120, await viewer.GetServerUtcOffsetMinutesAsync(ServerId, ct));
        Assert.Null(await viewer.GetServerUtcOffsetMinutesAsync(1, ct));

        await ExecAsync(connection, """
            INSERT INTO config.config_command (command_id, command_type, status, result_status, result_json) OVERRIDING SYSTEM VALUE
            VALUES (101, 'test', 'done', 'ok', '"first"'), (102, 'test', 'failed', 'error', '"second"'), (103, 'test', 'pending', NULL, NULL)
            """, ct);

        Assert.Equal(new CommandResult("failed", "error", "\"second\""), await viewer.ReadCommandResultAsync(102, ct));
        Assert.Equal(new CommandResult("pending", null, null), await viewer.ReadCommandResultAsync(103, ct));
        Assert.Null(await viewer.ReadCommandResultAsync(104, ct));
    }

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live viewer reads.");
        return await ScratchPostgres.CreateAsync(connectionString!, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
