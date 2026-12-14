/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10350, Lite's parity half: <c>get_active_queries</c> projects <c>tempdb_current_mb</c>,
/// <c>tran_log_used_mb</c>, and <c>tran_start_time</c> (de-skewed via <c>ServerClock</c>), omits them when
/// zero/null, and stays under the 32 KB response budget.
/// </summary>
public sealed class ActiveQueriesTempDbLogColumnsTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "ActiveTempDbLogSrv";
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _dataService;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;

    public ActiveQueriesTempDbLogColumnsTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _dataService = new LocalDataService(_duckDb);
        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-active-tempdb-log-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, DisplayName = ServerName, IsEnabled = true };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    [Fact]
    public void TempDbPeakLogHolderSql_EnforcesNothingGateAndRankingOrder()
    {
        var sql = LocalDataService.TempDbPeakLogHolderSql;
        Assert.Contains("FROM v_tempdb_stats", sql, StringComparison.Ordinal);
        Assert.Contains("log_used_percent >= 50", sql, StringComparison.Ordinal);
        Assert.Contains("<> 'NOTHING'", sql, StringComparison.Ordinal);
        Assert.Contains("COALESCE(log_used_percent, -1) DESC", sql, StringComparison.Ordinal);
        Assert.Contains("COALESCE(holder_log_bytes_used, -1) DESC", sql, StringComparison.Ordinal);
        Assert.Contains("LIMIT 1", sql, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TempDbAndLogColumns_AreProjectedWhenPresent_OmittedWhenZeroOrNull_AndStayUnderBudget()
    {
        var now = DateTime.UtcNow;
        var t = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc).AddMinutes(-2);
        var stamp = DateTime.SpecifyKind(t, DateTimeKind.Unspecified);

        /* Server is UTC-4 (-240 minutes): tran_start_time stored as server-local must come back as UTC (+4h), printed with the Z. */
        var localTranStart = stamp.AddHours(-4).AddMinutes(-3);
        var expectedUtcTranStart = DateTime.SpecifyKind(localTranStart.AddHours(4), DateTimeKind.Utc).ToString("o");

        using (var conn = _duckDb.CreateConnection())
        {
            await conn.OpenAsync();

            using (var propCmd = conn.CreateCommand())
            {
                propCmd.CommandText = "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, utc_offset_minutes) VALUES (1, $1, $2, $3, 'Enterprise Edition', '16.0.1000.6', 'RTM', 3, -240)";
                propCmd.Parameters.Add(new DuckDBParameter { Value = stamp });
                propCmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
                propCmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
                await propCmd.ExecuteNonQueryAsync();
            }

            async Task InsertQueryAsync(long id, int sessionId, string text, long cpuMs, double? tempdbMb, double? logMb, DateTime? tranStart)
            {
                using var cmd = conn.CreateCommand();
                cmd.CommandText = @"INSERT INTO query_snapshots (
    collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status,
    blocking_session_id, cpu_time_ms, total_elapsed_time_ms, request_id,
    tempdb_current_mb, tran_log_used_mb, tran_start_time)
VALUES ($1, $2, $3, $4, $5, 'TestDb', $6, 'running', 0, $7, 4500, 0, $8, $9, $10)";
                cmd.Parameters.Add(new DuckDBParameter { Value = id });
                cmd.Parameters.Add(new DuckDBParameter { Value = stamp });
                cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
                cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
                cmd.Parameters.Add(new DuckDBParameter { Value = sessionId });
                cmd.Parameters.Add(new DuckDBParameter { Value = text });
                cmd.Parameters.Add(new DuckDBParameter { Value = cpuMs });
                cmd.Parameters.Add(new DuckDBParameter { Value = (object?)tempdbMb ?? DBNull.Value });
                cmd.Parameters.Add(new DuckDBParameter { Value = (object?)logMb ?? DBNull.Value });
                cmd.Parameters.Add(new DuckDBParameter { Value = (object?)tranStart ?? DBNull.Value });
                await cmd.ExecuteNonQueryAsync();
            }

            await InsertQueryAsync(101, 81, "INSERT INTO #stage SELECT * FROM dbo.Big", 1200L, 256.5, 42.25, localTranStart);
            await InsertQueryAsync(102, 82, "SELECT 1", 100L, 0.0, 0.0, null);
        }

        var json = await McpSessionTools.GetActiveQueries(_dataService, _serverManager, ServerName);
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
    }
}
