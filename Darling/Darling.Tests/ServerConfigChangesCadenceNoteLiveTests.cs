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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11045: a server with one server_config capture answers empty, and the answer says how captures are stored on each schedule:
/// hourly by default, and every successful run on a daily or slower one. A frequency of 2,880 minutes stores one capture every two
/// days, so "once a day" overstates it.
///
/// <para>#11135: <c>ServerConfigChangeGate.ShouldWriteAsync</c> stores every run of an on-load-only schedule (frequency 0
/// with no run time) too, so the empty answer and both served descriptions define a daily or slower schedule in the same words,
/// with that case named.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class ServerConfigChangesCadenceNoteLiveTests
{
    /// <summary>The definition of a daily or slower schedule, as every place that gives it words it.</summary>
    private const string DailyOrSlowerSchedule = "daily or slower schedule (a run time, a frequency of a day or more, or on-load only)";

    private const string ServerName = "darling-mcp-confighist-cadence";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ServerConfig_WithOneCapture_SaysADailyOrSlowerScheduleStoresEveryRun_AgainstDevPostgres()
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
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(end.AddDays(-3)));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES (900002001, $1, $2, 'server_config', $3, 12, 'SUCCESS', 1), (900002002, $1, $2, 'wait_stats', $4, 12, 'SUCCESS', 0)",
                ServerId, ServerName, DarlingMcpTestData.Naive(end.AddHours(-2)), DarlingMcpTestData.Naive(end.AddMinutes(-1)));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO server_config (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddHours(-2)), ServerId, ServerName, "max degree of parallelism", 8L, 8L, true, true);

            var root = JsonDocument.Parse(await DarlingMcpConfigHistoryTools.GetServerConfigChanges(postgres, ServerName, 24, WebDataStartNote.FormatWindowEnd(end))).RootElement;

            Assert.Equal("empty", root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString()!;
            Assert.StartsWith("Only one server configuration capture is stored", message, StringComparison.Ordinal);
            Assert.Contains("checks the configuration hourly by default", message, StringComparison.Ordinal);
            Assert.Contains("A " + DailyOrSlowerSchedule + " stores every successful run.", message, StringComparison.Ordinal);
            Assert.DoesNotContain("once a day", message, StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, DeleteAsync);
        }
    }

    /// <summary>#11135: the description each tool serves in tools/list defines a daily or slower schedule with the on-load-only case.</summary>
    [Theory]
    [InlineData("get_server_config_changes")]
    [InlineData("get_server_config")]
    public void ServedDescription_DefinesADailyOrSlowerScheduleWithTheOnLoadOnlyCase(string toolName)
    {
        var served = McpToolsListBudgetTests.Measure().Tools.Single(t => string.Equals(t.Name, toolName, StringComparison.Ordinal)).Served;

        Assert.Contains(DailyOrSlowerSchedule, served, StringComparison.Ordinal);
    }

    private static async Task DeleteAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var table in new[] { "server_config", "collection_log", "servers" })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM {table} WHERE server_id = $1", ServerId);
        }
    }
}
