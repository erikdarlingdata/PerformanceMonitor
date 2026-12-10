/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11243: <c>get_memory_trend</c> over a week and <c>get_database_scoped_config</c> over a server with many databases answered past the
/// 32,768-byte response budget with no <c>budget_truncated</c> and no <c>budget_note</c>. The MCP tools now keep whole points (the newest) or
/// whole databases (name order, the last ones left off) and say so, and the web mirror (no budget) keeps everything its page draws.
/// </summary>
[Collection("live-postgres")]
public sealed class MemoryTrendAndScopedConfigResponseBudgetLiveTests
{
    private const int MemoryServerId = -112431;
    private const string MemoryServerName = "memory-trend-response-budget";
    private const int ConfigServerId = -112432;
    private const string ConfigServerName = "scoped-config-response-budget";
    private const int WeekOfHours = 168;
    private const int DatabaseCount = 120;

    private static readonly string[] Settings =
        ["MAXDOP", "LEGACY_CARDINALITY_ESTIMATION", "PARAMETER_SNIFFING", "QUERY_OPTIMIZER_HOTFIXES", "OPTIMIZE_FOR_AD_HOC_WORKLOADS", "LAST_QUERY_PLAN_STATS"];

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task MemoryTrend_AWeekOfHourlyPoints_IsHeldToTheBudget_KeepingTheNewest_AndTheWebMirrorKeepsEveryPoint()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live memory trend budget test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, MemoryServerId, MemoryServerName, ct);

            /* One sample an hour, ending at the top of the previous hour, read at a 60-minute width so each lands in its own point. */
            var end = DateTime.UtcNow.AddHours(-1);
            end = new DateTime(end.Year, end.Month, end.Day, end.Hour, 0, 0, DateTimeKind.Utc);
            var asOf = end.AddHours(1).ToString("o");
            for (var i = 0; i < WeekOfHours - 2; i++)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO memory_stats
    (collection_id, collection_time, server_id, server_name,
     total_server_memory_mb, target_server_memory_mb, buffer_pool_mb, plan_cache_mb)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddHours(-i)), MemoryServerId, MemoryServerName,
                    40000m + i, 49152m, 35000m, 5000m);
            }

            /* The premise: with no byte budget (the web mirror's form) the week is one reply past the budget. */
            var whole = await DarlingMcpTrendTools.GetMemoryTrend(
                postgres, MemoryServerName, WeekOfHours, asOf, 60, TrendBudget.Mcp(TrendBuckets.MemoryMaxPoints), ct);
            Assert.True(Encoding.UTF8.GetByteCount(whole) > McpResponseBudget.DefaultBytes, "the seeded week must not fit the budget unbudgeted");
            var wholeDoc = JsonDocument.Parse(whole).RootElement;
            Assert.Equal(WeekOfHours - 2, wholeDoc.GetProperty("trend").GetArrayLength());
            Assert.False(wholeDoc.TryGetProperty("budget_truncated", out _));

            var reply = await DarlingMcpTrendTools.GetMemoryTrend(postgres, MemoryServerName, WeekOfHours, asOf, 60, ct);
            Assert.True(Encoding.UTF8.GetByteCount(reply) <= McpResponseBudget.DefaultBytes);

            var root = JsonDocument.Parse(reply).RootElement;
            var kept = root.GetProperty("trend").GetArrayLength();
            Assert.InRange(kept, 1, WeekOfHours - 3);
            Assert.True(root.GetProperty("budget_truncated").GetBoolean());
            var note = root.GetProperty("budget_note").GetString()!;
            Assert.Contains($"only {kept} fit", note, StringComparison.Ordinal);
            Assert.Contains("as_of", note, StringComparison.Ordinal);
            Assert.True(
                note.Contains("bucket_minutes", StringComparison.Ordinal) || note.Contains("hours_back", StringComparison.Ordinal),
                "the note names the argument that narrows the read: " + note);

            var small = JsonDocument.Parse(await DarlingMcpTrendTools.GetMemoryTrend(postgres, MemoryServerName, 6, asOf, 60, ct)).RootElement;
            Assert.False(small.TryGetProperty("budget_truncated", out var smallCut) && smallCut.ValueKind == JsonValueKind.True);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task ScopedConfig_ManyDatabases_IsHeldToTheBudget_KeepingWholeDatabasesInNameOrder_AndTheWebFormKeepsEveryDatabase()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live scoped config budget test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ConfigServerId, ConfigServerName, ct);

            var at = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-5);
            for (var d = 0; d < DatabaseCount; d++)
            {
                foreach (var setting in Settings)
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO database_scoped_config (config_id, capture_time, server_id, server_name, database_name, configuration_name, value, value_for_secondary)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                        CollectionIdGenerator.Next(), at, ConfigServerId, ConfigServerName, $"Tenant{d:D4}", setting, "0", "PRIMARY");
                }
            }

            /* The premise: the web route's form (no byte budget) answers every database, which is past the budget. */
            var whole = await DarlingMcpConfigHistoryTools.GetDatabaseScopedConfig(postgres, ConfigServerName, DatabaseFilter.All, ct);
            Assert.True(Encoding.UTF8.GetByteCount(whole) > McpResponseBudget.DefaultBytes, "the seeded databases must not fit the budget unbudgeted");
            var wholeDoc = JsonDocument.Parse(whole).RootElement;
            Assert.Equal(DatabaseCount, wholeDoc.GetProperty("databases").GetArrayLength());
            Assert.False(wholeDoc.TryGetProperty("budget_truncated", out _));

            var reply = await DarlingMcpConfigHistoryTools.GetDatabaseScopedConfig(postgres, ConfigServerName, cancellationToken: ct);
            Assert.True(Encoding.UTF8.GetByteCount(reply) <= McpResponseBudget.DefaultBytes);

            var root = JsonDocument.Parse(reply).RootElement;
            var databases = root.GetProperty("databases");
            var kept = databases.GetArrayLength();
            Assert.InRange(kept, 1, DatabaseCount - 1);
            Assert.Equal(kept, root.GetProperty("database_count").GetInt32());
            Assert.True(root.GetProperty("budget_truncated").GetBoolean());
            var note = root.GetProperty("budget_note").GetString()!;
            Assert.Contains($"only {kept} fit", note, StringComparison.Ordinal);
            Assert.Contains("database_name", note, StringComparison.Ordinal);

            /* Whole databases, in name order from the first: every kept database still holds all its settings, and the first one left off is named. */
            Assert.Equal("Tenant0000", databases[0].GetProperty("database_name").GetString());
            Assert.Equal(Settings.Length, databases[kept - 1].GetProperty("settings").GetArrayLength());
            Assert.Contains($"Tenant{kept:D4}", note, StringComparison.Ordinal);

            var one = JsonDocument.Parse(await DarlingMcpConfigHistoryTools.GetDatabaseScopedConfig(
                postgres, ConfigServerName, "Tenant0005", ct)).RootElement;
            Assert.Equal(1, one.GetProperty("databases").GetArrayLength());
            Assert.False(one.TryGetProperty("budget_truncated", out var oneCut) && oneCut.ValueKind == JsonValueKind.True);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var serverId in new[] { MemoryServerId, ConfigServerId })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", serverId);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM memory_stats WHERE server_id = $1", serverId);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM database_scoped_config WHERE server_id = $1", serverId);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", serverId);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", serverId);
        }
    }
}
