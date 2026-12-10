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
/// #10350: <c>get_active_queries</c> projects already-collected <c>tempdb_current_mb</c>,
/// <c>tran_log_used_mb</c>, and <c>tran_start_time</c> (de-skewed via <c>ServerClock</c>), omits them when
/// zero/null to stay within the 32 KB response budget, and never subtracts an offset in SQL (#4793).
/// </summary>
public sealed class ActiveQueriesTempDbLogColumnsTests
{
    [Fact]
    public void ActiveQueriesSql_SelectsTempDbAndLogColumns_WithoutSqlOffset()
    {
        var sql = DarlingSessionReader.ActiveQueriesSql;
        Assert.Contains("tempdb_current_mb", sql, StringComparison.Ordinal);
        Assert.Contains("tran_log_used_mb", sql, StringComparison.Ordinal);
        Assert.Contains("tran_start_time", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("utc_offset_minutes", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void TempDbPeakLogHolderSql_EnforcesNothingGateAndRankingOrder()
    {
        var sql = DarlingDataReader.TempDbPeakLogHolderSql;
        Assert.Contains("FROM v_tempdb_stats", sql, StringComparison.Ordinal);
        Assert.Contains("log_used_percent >= 50", sql, StringComparison.Ordinal);
        Assert.Contains("<> 'NOTHING'", sql, StringComparison.Ordinal);
        Assert.Contains("COALESCE(log_used_percent, -1) DESC", sql, StringComparison.Ordinal);
        Assert.Contains("COALESCE(holder_log_bytes_used, -1) DESC", sql, StringComparison.Ordinal);
        Assert.Contains("LIMIT 1", sql, StringComparison.Ordinal);
    }
}

/// <summary>Live PostgreSQL verification of #10350's tempdb/log columns in <c>get_active_queries</c>.</summary>
[Collection("live-postgres")]
public sealed class ActiveQueriesTempDbLogColumnsLiveTests
{
    private const string ServerName = "darling-mcp-active-queries-tempdb-log-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TempDbAndLogColumns_AreProjectedWhenPresent_OmittedWhenZeroOrNull_AndStayUnderBudget()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live active-queries tempdb/log columns test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var t = DarlingMcpTestData.Naive(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2));

            /* Server is UTC-4 (-240 minutes): tran_start_time stored as server-local must come back as naive UTC (+4h). */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, utc_offset_minutes) VALUES ($1, $2, $3, $4, -240)",
                CollectionIdGenerator.Next(), t, ServerId, ServerName);

            var localTranStart = new DateTime(t.Year, t.Month, t.Day, t.Hour, t.Minute, t.Second, DateTimeKind.Unspecified).AddHours(-4).AddMinutes(-3);
            var expectedUtcTranStart = DateTime.SpecifyKind(localTranStart.AddHours(4), DateTimeKind.Unspecified).ToString("o");

            const string insert = @"INSERT INTO query_snapshots (
    collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status,
    blocking_session_id, cpu_time_ms, total_elapsed_time_ms, request_id,
    tempdb_current_mb, tran_log_used_mb, tran_start_time)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,0,$9,$10,0,$11,$12,$13)";

            await DarlingMcpTestData.ExecAsync(connection, ct, insert,
                CollectionIdGenerator.Next(), t, ServerId, ServerName, 81, "Db", "INSERT INTO #stage SELECT * FROM dbo.Big", "running",
                1200L, 4500L, 256.5, 42.25, localTranStart);
            await DarlingMcpTestData.ExecAsync(connection, ct, insert,
                CollectionIdGenerator.Next(), t, ServerId, ServerName, 82, "Db", "SELECT 1", "running",
                100L, 200L, 0.0, 0.0, null);

            var json = await DarlingMcpSessionTools.GetActiveQueries(postgres, ServerName, cancellationToken: ct);
            Assert.True(Encoding.UTF8.GetByteCount(json) < McpResponseBudget.DefaultBytes, "get_active_queries reply must stay under 32 KB budget.");

            using var doc = JsonDocument.Parse(json);
            var rows = doc.RootElement.GetProperty("queries");
            Assert.Equal(2, rows.GetArrayLength());

            var heavy = rows[0];
            Assert.Equal(81, heavy.GetProperty("session_id").GetInt32());
            Assert.Equal(256.5, heavy.GetProperty("tempdb_current_mb").GetDouble(), precision: 2);
            Assert.Equal(42.25, heavy.GetProperty("tran_log_used_mb").GetDouble(), precision: 2);
            Assert.Equal(expectedUtcTranStart, heavy.GetProperty("tran_start_time").GetString());

            var quiet = rows[1];
            Assert.Equal(82, quiet.GetProperty("session_id").GetInt32());
            Assert.False(quiet.TryGetProperty("tempdb_current_mb", out _));
            Assert.False(quiet.TryGetProperty("tran_log_used_mb", out _));
            Assert.False(quiet.TryGetProperty("tran_start_time", out _));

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
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM query_snapshots WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM server_properties WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
    }
}
