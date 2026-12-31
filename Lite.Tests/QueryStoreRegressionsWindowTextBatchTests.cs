/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11659: Lite's Query Store regressions read takes the text of a row whose latest snapshot carries none from the window's other
/// snapshots. It used to do that with one statement per such row (and per day of the window). It is one read for all of them, and
/// each row gets the text the per-row read gave: the newest UTC day with a text wins, the greatest text of that day, and an empty
/// text is a text.
/// </summary>
public sealed class QueryStoreRegressionsWindowTextBatchTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "WindowTextBatchSrv";
    private const string DbA = "AppDbA";
    private const string DbB = "AppDbB";

    /* The window is (23:00 on the 9th, 01:00 on the 10th]: two UTC days, so "the newest day that has a text" has something to decide. */
    private static readonly DateTime AsOf = new(2026, 3, 10, 1, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Start = AsOf.AddHours(-2);
    private static readonly DateTime OlderDay = new(2026, 3, 9, 23, 30, 0, DateTimeKind.Unspecified);
    private static readonly DateTime NewerDay = new(2026, 3, 10, 0, 30, 0, DateTimeKind.Unspecified);

    private readonly DuckDbInitializer _duckDb;
    private readonly int _serverId;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;
    private long _nextInterval = 1;

    public QueryStoreRegressionsWindowTextBatchTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose() => _seedConn?.Dispose();

    /// <summary>Rows from two databases whose latest snapshot has no text, one of them sharing a query_id with a row of the other database.
    /// Each gets the text the per-row read gives: the newest day's greatest text, even where an older day holds a greater one, an empty
    /// text on the newest day, and an older day's text when the newer has none.</summary>
    [Fact]
    public async Task RowsWithoutLatestText_GetTheTextThePerRowReadGave()
    {
        await SeedRegressedQueryAsync(DbA, 1, (OlderDay, "zzz older day"), (NewerDay, "aaa newer day"));
        await SeedRegressedQueryAsync(DbB, 1, (NewerDay, "dbB text"));
        await SeedRegressedQueryAsync(DbA, 2, (OlderDay, "older than an empty text"), (NewerDay, ""));
        await SeedRegressedQueryAsync(DbB, 3);
        await SeedRegressedQueryAsync(DbA, 4, (OlderDay, "only on the older day"));
        await SeedRegressedQueryAsync(DbB, 5, (NewerDay, "bbb"), (NewerDay.AddMinutes(5), "ccc"));
        await SeedRegressedQueryAsync(DbA, 6, latestText: "latest row has its own text");

        var service = new LocalDataService(_duckDb);
        var rows = await service.GetQueryStoreRegressionsAsync(_serverId, hoursBack: 2, maxRows: 50, asOfUtc: AsOf);

        var texts = rows.ToDictionary(r => (r.DatabaseName, r.QueryId), r => r.QueryTextSample);
        Assert.Equal(7, texts.Count);
        Assert.Equal("aaa newer day", texts[(DbA, 1)]);
        Assert.Equal("dbB text", texts[(DbB, 1)]);
        Assert.Equal("", texts[(DbA, 2)]);
        Assert.Equal("", texts[(DbB, 3)]);
        Assert.Equal("only on the older day", texts[(DbA, 4)]);
        Assert.Equal("ccc", texts[(DbB, 5)]);
        Assert.Equal("latest row has its own text", texts[(DbA, 6)]);

        /* The per-row read is the oracle for every row that needed the fallback. */
        using var connection = await service.OpenConnectionAsync();
        foreach (var row in rows.Where(r => r.QueryId != 6))
        {
            var perRow = await LocalDataService.ReadQueryStoreWindowTextAsync(connection, _serverId, row.DatabaseName, row.QueryId, Start, AsOf);
            Assert.Equal(perRow ?? "", row.QueryTextSample);
        }
    }

    /// <summary>The read issues the same number of statements for one row that needs the window text as for six, so the fallback is not one
    /// statement per row.</summary>
    [Fact]
    public async Task TheTextFallback_IssuesTheSameNumberOfStatements_HoweverManyRowsNeedIt()
    {
        await SeedRegressedQueryAsync(DbA, 1, (OlderDay, "older"), (NewerDay, "newer"));
        var service = new LocalDataService(_duckDb);
        var one = await CountStatementsAsync(service);

        await SeedRegressedQueryAsync(DbB, 1, (OlderDay, "older"));
        await SeedRegressedQueryAsync(DbA, 2, (OlderDay, "older"));
        await SeedRegressedQueryAsync(DbB, 3);
        await SeedRegressedQueryAsync(DbA, 4, (OlderDay, "older"));
        await SeedRegressedQueryAsync(DbB, 5, (OlderDay, "older"));
        var six = await CountStatementsAsync(service);

        Assert.True(one > 0);
        Assert.Equal(one, six);
    }

    /// <summary>#14177: the newest row of a reused query_id has no text. The window text comes from the rows of its own hash, not from the
    /// other statement's, whose text is newer and greater. Timed-out runs list the row without a baseline.</summary>
    [Fact]
    public async Task TheTextFallback_OfAReusedQueryId_TakesTheTextOfTheNewestRowsHash()
    {
        await SeedAsync(DbA, 8, OlderDay, 150, 10_000, "own text", "0xNEW", "Aborted");
        await SeedAsync(DbA, 8, NewerDay, 150, 10_000, "zzz other statement", "0xOLD", "Aborted");
        await SeedAsync(DbA, 8, AsOf.AddMinutes(-10), 150, 10_000, null, "0xNEW", "Aborted");

        var rows = await new LocalDataService(_duckDb).GetQueryStoreRegressionsAsync(_serverId, hoursBack: 2, maxRows: 50, asOfUtc: AsOf);

        Assert.Equal("own text", Assert.Single(rows).QueryTextSample);
    }

    private async Task<int> CountStatementsAsync(LocalDataService service)
    {
        var commands = 0;
        service.CommandCreated = () => commands++;
        try
        {
            await service.GetQueryStoreRegressionsAsync(_serverId, hoursBack: 2, maxRows: 50, asOfUtc: AsOf);
        }
        finally
        {
            service.CommandCreated = null;
        }

        return commands;
    }

    /// <summary>A query that regressed (a cheap baseline three days back, a dear recent window) whose newest snapshot, 10 minutes before
    /// the window end, carries <paramref name="latestText"/> (none by default), with one more snapshot per entry of <paramref name="texts"/>.</summary>
    private async Task SeedRegressedQueryAsync(string database, long queryId, params (DateTime At, string Text)[] texts)
        => await SeedRegressedQueryAsync(database, queryId, null, texts);

    private async Task SeedRegressedQueryAsync(string database, long queryId, string? latestText, params (DateTime At, string Text)[] texts)
    {
        await SeedAsync(database, queryId, Start.AddDays(-3), 100, 1000, "baseline");
        foreach (var (at, text) in texts)
        {
            await SeedAsync(database, queryId, at, 150, 10_000, text);
        }

        await SeedAsync(database, queryId, AsOf.AddMinutes(-10), 150, 10_000, latestText);
    }

    private async Task SeedAsync(string database, long queryId, DateTime collectionTime, long executions, long avgCpuUs, string? text,
        string? queryHash = null, string executionType = "Regular")
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads,
     runtime_stats_interval_id, query_text, last_execution_time, query_hash)
VALUES ($1, $2, $3, $4, $5, $6, 9, $12, $7, $8, $8, 100, $9, $10, $2, $11)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = database });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryId });
        cmd.Parameters.Add(new DuckDBParameter { Value = executions });
        cmd.Parameters.Add(new DuckDBParameter { Value = avgCpuUs });
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextInterval++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)text ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)queryHash ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = executionType });
        await cmd.ExecuteNonQueryAsync();
    }
}
