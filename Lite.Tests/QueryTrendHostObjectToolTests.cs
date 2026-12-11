/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11325: Lite's <c>get_query_trend</c> ties a hash to the host object it belongs to. It does not count the hashes the store
/// holds for that host object: no index bounds that count. Dynamic SQL with per-value literals splits one statement across many hashes,
/// so one hash's trend is a small share of the procedure's cost. Run through the real tool over a real DuckDB.
/// </summary>
public sealed class QueryTrendHostObjectToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "QueryTrendHostSrv";
    private const string Database = "AppDb";
    private const string Proc = "dbo.GetInventory";

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private DuckDBConnection? _seedConn;
    private long _nextId = 930000;

    public QueryTrendHostObjectToolTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-querytrendhost-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        var server = new ServerConnection
        {
            Id = Guid.NewGuid().ToString(),
            ServerName = ServerName,
            IsEnabled = true,
        };
        _serverManager.AddServer(server);

        _serverId = RemoteCollectorService.GetDeterministicHashCode(
            RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    [Fact]
    public async Task AHashOfAHostObject_NamesTheHostObject_AndAnAdHocHashIsAnsweredAsBefore()
    {
        var service = new LocalDataService(_duckDb);
        var asOf = new DateTime(2026, 11, 5, 12, 0, 0, DateTimeKind.Utc);
        var at = asOf.AddHours(-1);

        /* One procedure's statement split across four literal variants, a second procedure with one hash, and an ad-hoc hash. */
        await SeedAsync(at.AddMinutes(1), "0xFRAG1", Proc);
        await SeedAsync(at.AddMinutes(2), "0xFRAG2", Proc);
        await SeedAsync(at.AddMinutes(3), "0xFRAG3", Proc);
        await SeedAsync(at.AddMinutes(4), "0xFRAG4", Proc);
        await SeedAsync(at.AddMinutes(5), "0xOTHER1", "dbo.SomethingElse");
        await SeedAsync(at.AddMinutes(6), "0xADHOC1", null);
        /* The same hash text in another database, under a host object of its own and newer than this database's row, must not
           change the answer for this database. */
        await SeedAsync(at.AddMinutes(7), "0xFRAG2", Proc, database: "OtherDb");
        await SeedAsync(at.AddMinutes(8), "0xFRAG2", "dbo.NotTheSameProc", database: "OtherDb");

        var frag = JsonDocument.Parse(await McpQueryTools.GetQueryTrend(
            service, _serverManager, "0xFRAG2", Database, ServerName, 24, asOf.ToString("o"))).RootElement;
        Assert.False(frag.TryGetProperty("status", out _), frag.GetRawText());
        Assert.Equal(Proc, frag.GetProperty("host_object").GetString());
        Assert.False(frag.TryGetProperty("host_object_distinct_query_hashes", out _), frag.GetRawText());
        Assert.Contains("get_top_procedures_by_cpu", frag.GetProperty("host_object_note").GetString()!, StringComparison.Ordinal);
        Assert.Equal(1, frag.GetProperty("data_points").GetInt32());

        var other = JsonDocument.Parse(await McpQueryTools.GetQueryTrend(
            service, _serverManager, "0xOTHER1", Database, ServerName, 24, asOf.ToString("o"))).RootElement;
        Assert.Equal("dbo.SomethingElse", other.GetProperty("host_object").GetString());

        /* An ad-hoc hash has no host object: none of the host_object keys, as before. */
        var adHoc = JsonDocument.Parse(await McpQueryTools.GetQueryTrend(
            service, _serverManager, "0xADHOC1", Database, ServerName, 24, asOf.ToString("o"))).RootElement;
        Assert.Equal(1, adHoc.GetProperty("data_points").GetInt32());
        Assert.False(adHoc.TryGetProperty("host_object", out _), adHoc.GetRawText());
        Assert.False(adHoc.TryGetProperty("host_object_distinct_query_hashes", out _), adHoc.GetRawText());
        Assert.False(adHoc.TryGetProperty("host_object_note", out _), adHoc.GetRawText());
    }

    private async Task SeedAsync(DateTime atUtc, string hash, string? hostObject, string database = Database)
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_hash, sql_handle, query_plan_hash, last_execution_time, delta_execution_count,
     delta_worker_time, delta_elapsed_time, min_dop, max_dop, query_text, host_object_name)
VALUES ($1, $2, $3, $4, $5, $6, '0xSQLH', '0xPLAN', $2, 5, 5000, 10000, 1, 1, 'SELECT * FROM Orders', $7)";
        void P(object? v) => cmd.Parameters.Add(new DuckDBParameter { Value = v ?? DBNull.Value });
        P(_nextId++);
        P(DateTime.SpecifyKind(atUtc, DateTimeKind.Unspecified));
        P(_serverId);
        P(ServerName);
        P(database);
        P(hash);
        P(hostObject);
        await cmd.ExecuteNonQueryAsync();
    }
}
