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
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #7725: Lite's get_top_queries_by_cpu and get_query_store_regressions rank the databases the server still lists first, then
/// fill what the limit leaves from the databases it dropped (ranked the same way), and mark each of those rows
/// <c>database_dropped</c>; get_top_procedures_by_cpu does the same and its envelope names only the databases with no row.
/// Own class, own database: GoneDb was in an earlier database_states snapshot and is absent from the newest.
/// </summary>
public sealed class LiteDroppedDatabaseMcpToolTests : IDisposable
{
    private const string ServerName = "DroppedToolServer";

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _service;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private readonly DateTime _now = DateTime.UtcNow;
    private long _nextId = 1;

    public LiteDroppedDatabaseMcpToolTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "DroppedMcpTool_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "tool.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        _service = new LocalDataService(_duckDb);
        _serverManager = new ServerManager(_tempDir);
        var connection = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverManager.AddServer(connection);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(connection));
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

    private DateTime Ago(int minutes) => _now.AddMinutes(-minutes);

    /// <summary>An earlier snapshot names GoneDb and LiveDb; the newest names LiveDb only, so GoneDb was dropped in between.</summary>
    private async Task SeedDropAsync()
    {
        foreach (var (age, database) in new[] { (180, "GoneDb"), (180, "LiveDb"), (10, "LiveDb") })
        {
            await ExecAsync(
                "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) VALUES ($1, $2, $3, 'x', $4, 5, 'ONLINE', false)",
                _nextId++, Ago(age), _serverId, database);
        }
    }

    private Task ProcedureAsync(string database, string objectName, long cpuUs) => ExecAsync(
        "INSERT INTO procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time) VALUES ($1, $2, $3, 'x', $4, 'dbo', $5, 'SQL_STORED_PROCEDURE', $2, 10, $6, $6)",
        _nextId++, Ago(60), _serverId, database, objectName, cpuUs);

    private Task QueryAsync(string database, string hash, long cpuUs) => ExecAsync(
        "INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes) VALUES ($1, $2, $3, 'x', $4, $5, $2, 1, $6, $6, 10, 1)",
        _nextId++, Ago(60), _serverId, database, hash, cpuUs);

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static string[] Databases(JsonElement root, string rows) =>
        root.GetProperty(rows).EnumerateArray().Select(r => r.GetProperty("database_name").GetString()!).ToArray();

    private static bool[] Marks(JsonElement root, string rows) =>
        root.GetProperty(rows).EnumerateArray().Select(r => r.TryGetProperty("database_dropped", out var flag) && flag.GetBoolean()).ToArray();

    private static string[] LeftOut(JsonElement root) =>
        root.TryGetProperty("databases_left_out", out var named) && named.ValueKind == JsonValueKind.Array
            ? named.EnumerateArray().Select(n => n.GetString()!).ToArray()
            : Array.Empty<string>();

    [Fact]
    public async Task TopProcedures_FillFromTheDroppedDatabase_AfterTheListedOnes_AndMarkIt()
    {
        await SeedDropAsync();
        await ProcedureAsync("GoneDb", "usp_Gone", 900_000);
        await ProcedureAsync("LiveDb", "usp_Live", 100_000);

        var all = Parse(await McpQueryTools.GetTopProceduresByCpu(_service, _serverManager, ServerName, 24, 10));
        Assert.Equal(new[] { "LiveDb", "GoneDb" }, Databases(all, "procedures"));
        Assert.Equal(new[] { false, true }, Marks(all, "procedures"));
        Assert.Empty(LeftOut(all));

        var one = Parse(await McpQueryTools.GetTopProceduresByCpu(_service, _serverManager, ServerName, 24, 1));
        Assert.Equal(new[] { "LiveDb" }, Databases(one, "procedures"));
        Assert.Equal(new[] { "GoneDb" }, LeftOut(one));
    }

    /* #12909: a later page counts the rows of the pages before it, so it does not name a database they showed. */
    [Fact]
    public async Task TopProcedures_ALaterPage_DoesNotNameADroppedDatabaseAnEarlierPageShowed()
    {
        await SeedDropAsync();
        await ExecAsync(
            "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) VALUES ($1, $2, $3, 'x', 'OldDb', 6, 'ONLINE', false)",
            _nextId++, Ago(180), _serverId);
        await ProcedureAsync("LiveDb", "usp_Live", 100_000);
        await ProcedureAsync("GoneDb", "usp_Gone", 900_000);
        await ProcedureAsync("OldDb", "usp_Old", 500_000);

        var second = Parse(await McpQueryTools.GetTopProceduresByCpu(_service, _serverManager, ServerName, 24, 1, offset: 1));
        Assert.Equal(new[] { "GoneDb" }, Databases(second, "procedures"));
        Assert.Equal(new[] { "OldDb" }, LeftOut(second));

        var last = Parse(await McpQueryTools.GetTopProceduresByCpu(_service, _serverManager, ServerName, 24, 1, offset: 2));
        Assert.Equal(new[] { "OldDb" }, Databases(last, "procedures"));
        Assert.Empty(LeftOut(last));
    }

    /* #12909: offset and top share one limit, so a cut page never names a page the tool refuses. */
    [Fact]
    public async Task TopProcedures_RefuseAPageThatEndsPastTheLimit()
    {
        var past = Parse(await McpQueryTools.GetTopProceduresByCpu(_service, _serverManager, ServerName, 24, 1, offset: McpHelpers.MaxTop));
        Assert.Equal("offset", past.GetProperty("hints").GetProperty("parameter").GetString());

        var atTheLimit = Parse(await McpQueryTools.GetTopProceduresByCpu(_service, _serverManager, ServerName, 24, 1, offset: McpHelpers.MaxTop - 1));
        Assert.False(atTheLimit.TryGetProperty("hints", out var hints) && hints.ValueKind == JsonValueKind.Object && hints.TryGetProperty("parameter", out _));
    }

    /* truncated says the window held more procedures than top, as Darling's twin writes it; the dropped databases' fill counts. */
    [Fact]
    public async Task TopProcedures_SayTruncated_WhenTheWindowHeldMoreThanTop_CountingTheDroppedFill()
    {
        await SeedDropAsync();
        await ProcedureAsync("LiveDb", "usp_A", 300_000);
        await ProcedureAsync("LiveDb", "usp_B", 200_000);
        await ProcedureAsync("GoneDb", "usp_Gone", 900_000);

        static bool Truncated(JsonElement root)
        {
            Assert.True(root.TryGetProperty("truncated", out var truncated), "the page names whether top left procedures out");
            return truncated.GetBoolean();
        }

        var whole = Parse(await McpQueryTools.GetTopProceduresByCpu(_service, _serverManager, ServerName, 24, 3));
        Assert.Equal(new[] { "LiveDb", "LiveDb", "GoneDb" }, Databases(whole, "procedures"));
        Assert.False(Truncated(whole));

        /* The listed databases hold two; the third, the one past top, is the dropped database's. */
        var two = Parse(await McpQueryTools.GetTopProceduresByCpu(_service, _serverManager, ServerName, 24, 2));
        Assert.Equal(new[] { "LiveDb", "LiveDb" }, Databases(two, "procedures"));
        Assert.Equal(new[] { "GoneDb" }, LeftOut(two));
        Assert.True(Truncated(two));

        var one = Parse(await McpQueryTools.GetTopProceduresByCpu(_service, _serverManager, ServerName, 24, 1));
        Assert.Equal(new[] { "LiveDb" }, Databases(one, "procedures"));
        Assert.True(Truncated(one));
    }

    [Fact]
    public async Task TopQueries_RankTheListedDatabaseFirst_ThenTheDroppedOne_Marked()
    {
        await SeedDropAsync();
        await QueryAsync("GoneDb", "0xGONE", 900_000);
        await QueryAsync("LiveDb", "0xLIVE", 100_000);

        /* GoneDb is the heavier database and used to rank first, unmarked. */
        var all = Parse(await McpQueryTools.GetTopQueriesByCpu(_service, _serverManager, ServerName, 24, 10));
        Assert.Equal(new[] { "LiveDb", "GoneDb" }, Databases(all, "queries"));
        Assert.Equal(new[] { false, true }, Marks(all, "queries"));
        Assert.Empty(LeftOut(all));

        var one = Parse(await McpQueryTools.GetTopQueriesByCpu(_service, _serverManager, ServerName, 24, 1));
        Assert.Equal(new[] { "LiveDb" }, Databases(one, "queries"));
        Assert.Equal(new[] { false }, Marks(one, "queries"));
        Assert.Equal(new[] { "GoneDb" }, LeftOut(one));   /* #7725: the limit left GoneDb without a row, so the reply names it */

        /* A named database is read as asked and is not marked. */
        var named = Parse(await McpQueryTools.GetTopQueriesByCpu(_service, _serverManager, ServerName, 24, 10, "GoneDb"));
        Assert.Equal(new[] { "GoneDb" }, Databases(named, "queries"));
        Assert.Equal(new[] { false }, Marks(named, "queries"));
    }
}
