/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11044: get_server_config_changes with no capture stored. Every logged server_config run a TIMEOUT means nothing was read from
/// the server, so the answer is unavailable, not an empty all-clear. One SUCCESS run among them puts it back to empty: the collector
/// ran and stored nothing.
/// </summary>
[Collection("live-postgres")]
public sealed class ServerConfigChangesFailedRunsLiveTests
{
    private const string ServerName = "darling-mcp-confighist-failedruns";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ServerConfig_WithNoCaptureAndOnlyTimedOutRuns_IsUnavailable_AndOneSuccessMakesItEmpty_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live config-tools test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var now = DateTime.UtcNow;
        var end = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
        var bodySucceeded = false;
        try
        {
            await DeleteAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(end.AddDays(-2)));
            /* Three server_config runs, every one a TIMEOUT, and a recent run of another collector, so the server is collecting now (not offline). */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT 900001000 + row_number() OVER (), $1, $2, 'server_config', t, 30000, 'TIMEOUT', 0
FROM generate_series($3::timestamp, $4::timestamp, interval '1 hour') AS t",
                ServerId, ServerName, DarlingMcpTestData.Naive(end.AddHours(-3)), DarlingMcpTestData.Naive(end.AddHours(-1)));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES (900001100, $1, $2, 'wait_stats', $3, 12, 'SUCCESS', 0)",
                ServerId, ServerName, DarlingMcpTestData.Naive(end.AddMinutes(-1)));

            var asOf = WebDataStartNote.FormatWindowEnd(end);
            var timedOut = JsonDocument.Parse(await DarlingMcpConfigHistoryTools.GetServerConfigChanges(postgres, ServerName, 24, asOf)).RootElement;
            Assert.Equal("unavailable", timedOut.GetProperty("status").GetString());
            Assert.Contains("Every server_config run in the retained collection log", timedOut.GetProperty("message").GetString(), StringComparison.Ordinal);

            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE collection_log SET status = 'SUCCESS' WHERE server_id = $1 AND collector_name = 'server_config' AND collection_time = $2",
                ServerId, DarlingMcpTestData.Naive(end.AddHours(-3)));

            var oneSucceeded = JsonDocument.Parse(await DarlingMcpConfigHistoryTools.GetServerConfigChanges(postgres, ServerName, 24, asOf)).RootElement;
            Assert.Equal("empty", oneSucceeded.GetProperty("status").GetString());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteAsync);
        }
    }

    private static async Task DeleteAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var table in new[] { "server_config", "collection_log", "servers" })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM {table} WHERE server_id = $1", ServerId);
        }
    }
}
