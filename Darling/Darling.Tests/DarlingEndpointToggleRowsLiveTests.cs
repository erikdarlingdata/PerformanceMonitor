/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>Each endpoint toggle changes its own flag and the audit columns of the service row, and answers with its own endpoint's port.</summary>
/* #1776 own-store: every test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class DarlingEndpointToggleRowsLiveTests
{
    [Fact]
    public async Task EachToggle_ChangesOnlyItsOwnFlag_AndReturnsItsOwnPort()
    {
        await RunAsync(async (connection, ct) =>
        {
            foreach (var (sql, column, value, port) in new[]
            {
                (DarlingCliCommands.EnableMcpStoreSql, "mcp_enabled", true, 6001),
                (DarlingCliCommands.DisableMcpStoreSql, "mcp_enabled", false, 6001),
                (DarlingCliCommands.EnableWebStoreSql, "web_enabled", true, 6002),
                (DarlingCliCommands.DisableWebStoreSql, "web_enabled", false, 6002),
            })
            {
                /* Both flags start at the opposite value, so a toggle that also sets the other one shows. */
                await ExecAsync(connection, $"UPDATE config.config_service SET mcp_enabled = {!value}, web_enabled = {!value}, updated_by = 'seed', updated_at = '2026-07-18 10:00:00'", ct);
                var expected = await RowAsync(connection, ct);

                Assert.Equal(port, Convert.ToInt32(await ScalarAsync(connection, sql, ct)));

                var actual = await RowAsync(connection, ct);
                Assert.NotEqual(expected["updated_at"]!.ToJsonString(), actual["updated_at"]!.ToJsonString());
                expected["updated_at"] = actual["updated_at"]!.DeepClone();
                expected["updated_by"] = "cli";
                expected[column] = value;
                expected["config_version"] = expected["config_version"]!.GetValue<long>() + 1;
                Assert.Equal(expected.ToJsonString(), actual.ToJsonString());
            }
        });
    }

    [Fact]
    public async Task TheFirewallRead_PairsEachFlagWithItsPort_AndWritesNothing()
    {
        await RunAsync(async (connection, ct) =>
        {
            await ExecAsync(connection, "UPDATE config.config_service SET mcp_enabled = TRUE, web_enabled = FALSE", ct);

            /* PostgreSQL refuses a write in a read-only transaction. */
            await ExecAsync(connection, "BEGIN READ ONLY", ct);
            await using (var command = new NpgsqlCommand(DarlingCliCommands.ReadEndpointTogglesSql, connection))
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                Assert.True(await reader.ReadAsync(ct));
                Assert.Equal((true, 6001, false, 6002), (reader.GetBoolean(0), reader.GetInt32(1), reader.GetBoolean(2), reader.GetInt32(3)));
                Assert.False(await reader.ReadAsync(ct));
            }
            await ExecAsync(connection, "COMMIT", ct);
        });
    }

    private static async Task<JsonObject> RowAsync(NpgsqlConnection connection, CancellationToken ct) =>
        JsonNode.Parse((string)(await ScalarAsync(connection, "SELECT to_jsonb(c)::text FROM config.config_service AS c", ct))!)!.AsObject();

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task RunAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live endpoint toggles.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await ExecAsync(connection, "INSERT INTO config.config_service (id) VALUES (1) ON CONFLICT (id) DO NOTHING", ct);
        await ExecAsync(connection, "UPDATE config.config_service SET mcp_port = 6001, web_port = 6002", ct);
        await body(connection, ct);
    }
}
