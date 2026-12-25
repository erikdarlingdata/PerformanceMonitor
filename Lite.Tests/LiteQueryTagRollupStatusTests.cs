/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// The roll-up's top-level status rule (#5992, the twin of #5983): "unavailable" only when every section is, else "empty" when the
/// served sections are empty, else data. A section whose table is missing is unavailable, never a tool error. Own class so the table
/// this drops is not shared with another test's database.
/// </summary>
public sealed class LiteQueryTagRollupStatusTests : IDisposable
{
    private const string ServerName = "StatusServer";

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _service;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;

    public LiteQueryTagRollupStatusTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "QueryTagRollupStatus_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "status.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        _service = new LocalDataService(_duckDb);
        _serverManager = new ServerManager(_tempDir);
        var server = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        /* #8083: the tool reads no section on a store that defines no tag, so the fixture defines one. It maps nothing, so every row stays untagged. */
        _service.CreateQueryTagAsync("fixture", null).GetAwaiter().GetResult();
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private async Task ExecAsync(string sql, params object[] values)
    {
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        foreach (var v in values)
        {
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = v });
        }

        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>The deadlock source gone: the views and indexes over the table, then the table.</summary>
    private async Task DropDeadlocksAsync()
    {
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        var drops = new System.Collections.Generic.List<string>();
        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT 'DROP VIEW IF EXISTS ' || view_name FROM duckdb_views() WHERE NOT internal AND sql ILIKE '%deadlocks%' "
                + "UNION ALL SELECT 'DROP INDEX IF EXISTS ' || index_name FROM duckdb_indexes() WHERE table_name = 'deadlocks'";
            using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
            while (await reader.ReadAsync(TestContext.Current.CancellationToken))
            {
                drops.Add(reader.GetString(0));
            }
        }

        drops.Add("DROP TABLE IF EXISTS deadlocks");
        foreach (var drop in drops)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = drop;
            await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }
    }

    [Fact]
    public async Task OneSectionUnavailable_OthersWithData_IsDataWithAMessageNamingTheUnavailableSection()
    {
        await ExecAsync(
            "INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes) VALUES ($1, $2, $3, 'x', 'db1', '0x00000000000000AA', 1, 5000, 5000, 10, 1)",
            1L, DateTime.UtcNow.AddMinutes(-30), _serverId);
        await DropDeadlocksAsync();

        var json = await McpQueryTagUsageTools.GetResourceUseByTag(_service, _serverManager, ServerName, 24);
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;

        Assert.False(root.TryGetProperty("status", out _), "a mixed answer with data carries no top-level status");
        Assert.Contains("deadlocks is unavailable", root.GetProperty("message").GetString(), StringComparison.Ordinal);
        var sections = root.GetProperty("sections").EnumerateArray().ToDictionary(e => e.GetProperty("section").GetString()!);
        Assert.Equal("unavailable", sections["deadlocks"].GetProperty("status").GetString());
        Assert.NotEqual("unavailable", sections["plan_cache"].GetProperty("status").GetString());
    }

    /// <summary>#12948: "no resource use" needs every section's collector to have watched the range.</summary>
    [Theory]
    [InlineData(null, "SUCCESS", 0, "all_clear", null)]
    [InlineData("deadlocks", "SUCCESS", 35, "partly_watched", " was watched, and nothing was found in it.")]
    [InlineData("query_stats", "ERROR", 0, "every_run_failed", "The query_stats collector ran 12 times in this range and no run succeeded")]
    /* Blocking has two sources, so one of them failing leaves the range watched. */
    [InlineData("blocked_process_report", "ERROR", 0, "all_clear", null)]
    public async Task EmptyRollup_SaysHowMuchOfTheRangeWasWatched(string? odd, string oddStatus, int oddNewest, string state, string? sentence)
    {
        var now = DateTime.UtcNow;
        var id = 1L;
        foreach (var collector in new[] { "query_stats", "query_store", "procedure_stats", "blocked_process_report", "dmv_blocking_snapshot", "deadlocks" })
        {
            for (var minutes = 59; minutes >= (collector == odd ? oddNewest : 0); minutes -= 5)
            {
                await ExecAsync(
                    "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected) VALUES ($1, $2, 'x', $3, $4, $5, 0)",
                    id++, _serverId, collector, now.AddMinutes(-minutes), collector == odd ? oddStatus : "SUCCESS");
            }
        }

        using var doc = JsonDocument.Parse(await McpQueryTagUsageTools.GetResourceUseByTag(_service, _serverManager, ServerName, 1));
        var root = doc.RootElement;

        Assert.Equal(state is "all_clear" or "partly_watched" ? "empty" : "unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.StartsWith("No resource use was collected in the window on this server.", message, StringComparison.Ordinal);
        Assert.Equal(state, root.GetProperty("hints").GetProperty("window_state").GetString());
        var deadlocks = root.GetProperty("sections").EnumerateArray().Single(s => s.GetProperty("section").GetString() == "deadlocks");
        Assert.Equal(odd == "deadlocks", deadlocks.TryGetProperty("window_state", out _));
        Assert.StartsWith(odd == "deadlocks" ? "Only " : "No deadlock graphs in the window.", deadlocks.GetProperty("message").GetString(), StringComparison.Ordinal);
        if (sentence is null)
        {
            Assert.Equal("No resource use was collected in the window on this server.", message);
        }
        else
        {
            Assert.Contains(sentence, message, StringComparison.Ordinal);
        }
    }

    /// <summary>#12948: good runs of every section's collector over the last day, so an empty answer is an all-clear.</summary>
    private Task WatchedAsync() => ExecAsync("""
        INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected)
        SELECT 700000 + row_number() OVER (), $1, 'x', c.name, $2 - to_minutes(CAST(m.range AS BIGINT)), 'SUCCESS', 0
        FROM (VALUES ('query_stats'), ('query_store'), ('procedure_stats'), ('blocked_process_report'), ('dmv_blocking_snapshot'), ('deadlocks')) AS c (name), range(0, 1445, 5) AS m
        """, _serverId, DateTime.UtcNow);

    [Fact]
    public async Task OneSectionUnavailable_OthersEmpty_IsEmptyAndStillCarriesTheSections()
    {
        await WatchedAsync();
        await DropDeadlocksAsync();

        var json = await McpQueryTagUsageTools.GetResourceUseByTag(_service, _serverManager, ServerName, 24);
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;

        Assert.Equal("empty", root.GetProperty("status").GetString());
        Assert.Equal(6, root.GetProperty("sections").GetArrayLength());
        Assert.Contains("deadlocks is unavailable", root.GetProperty("message").GetString(), StringComparison.Ordinal);
    }
}
