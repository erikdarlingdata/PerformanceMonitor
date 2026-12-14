/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// The get_active_queries page read orders rows by capture time, then CPU, then <c>session_id, request_id</c>, as Darling's twin does. Rows tied
/// on capture time and CPU come back in one order whatever order they were stored in, so the page cap cuts the same rows on every read.
/// </summary>
public sealed class ActiveQueriesTieBreakTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "TestServer";
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _dataService;
    private readonly int _serverId;
    private long _nextId = -1;
    private DuckDBConnection? _seedConn;

    public ActiveQueriesTieBreakTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _dataService = new LocalDataService(_duckDb);
        var server = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose() => _seedConn?.Dispose();

    private const int Busiest = 99;
    private const int OlderCapture = 50;

    /* The newest capture holds six rows tied on CPU, stored in descending (session_id, request_id) order so a read that kept storage order would
       return them backwards, one row with more CPU than the tie, and an older capture holds a row with more CPU than anything in the newest. */
    private async Task SeedAsync()
    {
        var now = DateTime.UtcNow;
        var at = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc).AddMinutes(-5);
        await InsertAsync(at, 73, requestId: 0, cpuMs: 10);
        await InsertAsync(at, 72, requestId: 0, cpuMs: 10);
        await InsertAsync(at, 71, requestId: 1, cpuMs: 10);
        await InsertAsync(at, 71, requestId: 0, cpuMs: 10);
        await InsertAsync(at, 70, requestId: 2, cpuMs: 10);
        await InsertAsync(at, 70, requestId: 0, cpuMs: 10);
        await InsertAsync(at, Busiest, requestId: 0, cpuMs: 500);
        await InsertAsync(at.AddMinutes(-1), OlderCapture, requestId: 0, cpuMs: 9000);
    }

    private Task InsertAsync(DateTime at, int session, int requestId, long cpuMs) => ExecAsync(@"
INSERT INTO query_snapshots
    (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status,
     blocking_session_id, wait_type, cpu_time_ms, total_elapsed_time_ms, program_name, request_id)
VALUES ($1, $2, $3, $4, $5, 'TestDb', 'SELECT 1', 'running', 0, NULL, $6, 300, 'Orders.Api', $7)",
        _nextId--, DateTime.SpecifyKind(at, DateTimeKind.Unspecified), _serverId, ServerName, session, cpuMs, requestId);

    [Fact]
    public async Task RowsTiedOnCaptureTimeAndCpu_ComeBackInSessionThenRequestOrder()
    {
        await SeedAsync();

        var (page, population) = await _dataService.GetActiveQueriesPageAsync(_serverId, 1, 100);

        Assert.Equal(8L, population);
        Assert.Equal(
            new[] { (Busiest, 0), (70, 0), (70, 2), (71, 0), (71, 1), (72, 0), (73, 0), (OlderCapture, 0) },
            page.Select(r => (r.SessionId, r.RequestId)).ToArray());
    }

    [Fact]
    public async Task ThePageCap_CutsTheTiedRowsInSessionThenRequestOrder()
    {
        await SeedAsync();

        var (page, population) = await _dataService.GetActiveQueriesPageAsync(_serverId, 1, 4);

        Assert.Equal(8L, population);
        Assert.Equal(
            new[] { (Busiest, 0), (70, 0), (70, 2), (71, 0) },
            page.Select(r => (r.SessionId, r.RequestId)).ToArray());
    }

    private async Task ExecAsync(string sql, params object?[] values)
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = sql;
        foreach (var v in values)
            cmd.Parameters.Add(new DuckDBParameter { Value = v ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }
}
