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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this fact mints its own scratch database through ScratchPostgres, because it replaces a view that every reader shares,
   so it is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #14235: a failed lost-events read costs neither the rows nor the empty status of an answer, and an empty answer is no plain all-clear.
/// Lite twin: <c>McpRingBufferLossToolTests.AFailedLossRead_KeepsTheRows_AndIsNoAllClear</c>.
/// </summary>
public sealed class DarlingMcpLossReadFailedLiveTests
{
    private const string ServerName = "darling-mcp-loss-read-failed";

    /// <summary>Makes a note read through <c>v_collection_log</c> a division by zero in a statement that names the loss label, so only the lost-events read fails.</summary>
    internal static async Task BreakNotesAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"""
            DO $$
            BEGIN
                EXECUTE (
                    SELECT 'CREATE OR REPLACE VIEW collect.v_collection_log AS SELECT '
                        || string_agg(CASE WHEN column_name = 'error_message' THEN 'CASE WHEN current_query() LIKE ''%{RingBufferLossNote.EvictedLabel}%'' THEN (1 / (length(status) * 0))::text ELSE error_message END AS error_message' ELSE quote_ident(column_name) END, ', ' ORDER BY ordinal_position)
                        || ' FROM collect.collection_log'
                    FROM information_schema.columns
                    WHERE table_schema = 'collect'
                    AND   table_name = 'v_collection_log');
            END
            $$;
            """, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task AFailedLossRead_KeepsTheRows_AndIsNoAllClear()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live failed lost-events read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var end = DateTime.SpecifyKind(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow), DateTimeKind.Utc);
        var serverId = ServerIdHelper.GetDeterministicHashCode(ServerName);
        await WindowFloorLiveHarness.SeedServerAsync(connection, ServerName, end.AddDays(-30), "wait_stats", null, 30, end, ["deadlocks", "blocked_process_reports", "long_query_completions"], ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml, database_name)
VALUES ($1,$2,$3,$4,$2,'process1','select 1','<deadlock/>','testdb')",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddHours(-2)), serverId, ServerName);
        foreach (var collector in new[] { DeadlocksCollector.Instance.Name, BlockedProcessReportCollector.Instance.Name, LongQueryCompletionsCollector.Instance.Name })
        {
            await WindowFloorLiveHarness.SeedRunAsync(connection, ServerName, collector, "SUCCESS", end.AddHours(-3), ct);
            await WindowFloorLiveHarness.SeedRunAsync(connection, ServerName, collector, "SUCCESS", end.AddMinutes(-2), ct);
        }

        var asOf = WebDataStartNote.FormatWindowEnd(end);
        async Task<JsonElement> BlockingAsync() => Parse(await DarlingMcpBlockingTools.GetBlocking(postgres, ServerName, 24, 15, as_of: asOf));
        async Task<JsonElement> LongQueriesAsync() => Parse(await DarlingMcpLongQueryTools.GetLongQueryCompletions(postgres, ServerName, 24, 15, asOf, include_monitor: true));
        var plain = await BlockingAsync();
        var plainLong = await LongQueriesAsync();
        await BreakNotesAsync(connection, ct);

        var rows = Parse(await DarlingMcpBlockingTools.GetDeadlocks(postgres, ServerName, 24, 15, as_of: asOf));
        Assert.True(rows.TryGetProperty("deadlocks_returned", out var returned), rows.GetRawText());
        Assert.Equal(1, returned.GetInt32());
        Assert.True(rows.GetProperty("ring_buffer_loss").GetProperty("read_failed").GetBoolean());

        foreach (var (before, after) in new[] { (plain, await BlockingAsync()), (plainLong, await LongQueriesAsync()) })
        {
            Assert.Equal("empty", before.GetProperty("status").GetString());
            Assert.Equal("empty", after.GetProperty("status").GetString());
            Assert.NotEqual(before.GetProperty("message").GetString(), after.GetProperty("message").GetString());
            Assert.True(after.GetProperty("hints").GetProperty("ring_buffer_loss").GetProperty("read_failed").GetBoolean());
        }
    }

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement.Clone();
}
