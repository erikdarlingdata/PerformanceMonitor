/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11909: Query Store can reuse a <c>query_id</c> after a reset, so one (database, query) can carry two texts in the window. The view
/// usage statement read (<see cref="LocalDataService.ObjectUsageStatementsSql"/>) decides on each (database, query)'s NEWEST text in the
/// window and reports that text, where the per-row read counted only the rows whose own text named the database. These tests pin that
/// choice: a group is kept or dropped by its newest text, the older rows' executions still count once kept, and the text returned is the newer.
/// </summary>
public sealed class ObjectUsageStatementsNewestTextTests : IDisposable
{
    private const int Server = 7;
    private const string Plain = "SELECT 1";
    private const string Mentions = "SELECT * FROM sales.dbo.OrdersView";

    private static readonly DateTime Start = new(2026, 9, 1, 0, 0, 0, DateTimeKind.Unspecified);

    private readonly string _tempDir;
    private readonly string _dbPath;
    private long _nextId = 1;

    public ObjectUsageStatementsNewestTextTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
    }

    public void Dispose()
    {
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* Best-effort cleanup */ }
    }

    private static DateTime Day(int day, int hour = 0) => Start.AddDays(day).AddHours(hour);

    /// <summary>One row, collected in order: the collection_id rises with every call, as it does in the store.</summary>
    private async Task RowAsync(DuckDBConnection connection, CancellationToken ct, DateTime collected, string database, long queryId, long intervalId, long executions, string text, DateTime? intervalStart = null)
    {
        using var command = connection.CreateCommand();
        command.CommandText =
            @"INSERT INTO query_store_stats
              (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name,
               execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text)
              VALUES ($1,$2,$3,'s',$4,$5,1,'Regular','Adhoc',$6,$2,$7,$9,$9,$8)";
        foreach (var value in new object[] { _nextId++, collected, Server, database, queryId, executions, intervalId, text, intervalStart ?? collected })
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Seeds the hot table, then reads the statement as the view usage read does: (database, executions, text).</summary>
    private async Task<List<(string Database, long Executions, string? Text)>> ReadAsync(Func<DuckDBConnection, CancellationToken, Task> seed)
    {
        var ct = TestContext.Current.CancellationToken;
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        using (var seeding = new DuckDBConnection($"Data Source={_dbPath}"))
        {
            await seeding.OpenAsync(ct);
            await seed(seeding, ct);
        }

        await initializer.CreateArchiveViewsAsync();
        using var connection = new DuckDBConnection($"Data Source={_dbPath}");
        await connection.OpenAsync(ct);
        using var command = connection.CreateCommand();
        command.CommandText = LocalDataService.ObjectUsageStatementsSql;
        command.Parameters.Add(new DuckDBParameter { Value = Server });
        command.Parameters.Add(new DuckDBParameter { Value = "Sales" });
        command.Parameters.Add(new DuckDBParameter { Value = Day(0) });
        var rows = new List<(string, long, string?)>();
        using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetString(0), reader.GetInt64(1), reader.IsDBNull(3) ? null : reader.GetString(3)));
        }

        return rows;
    }

    [Fact]
    public async Task AnotherDatabasesGroup_WhoseNewestTextNamesTheDatabase_IsKeptWithTheNewerTextAndEveryRowsExecutions()
    {
        var rows = await ReadAsync(async (c, ct) =>
        {
            /* Interval 200 is snapshotted twice (the newer snapshot's 5 replaces the 3), interval 201 comes after the reset with the new text. */
            await RowAsync(c, ct, Day(10), "Archive", 20, 200, 3, Plain);
            await RowAsync(c, ct, Day(10, 6), "Archive", 20, 200, 5, Plain, Day(10));
            await RowAsync(c, ct, Day(11), "Archive", 20, 201, 7, Mentions);
        });

        var row = Assert.Single(rows);
        Assert.Equal("Archive", row.Database);
        Assert.Equal(Mentions, row.Text);
        Assert.Equal(12L, row.Executions);
    }

    [Fact]
    public async Task AnotherDatabasesGroup_WhoseNewestTextDoesNotNameTheDatabase_IsDroppedWhateverItsOlderTextSaid()
    {
        var rows = await ReadAsync(async (c, ct) =>
        {
            await RowAsync(c, ct, Day(10), "Archive", 21, 210, 3, Mentions);
            await RowAsync(c, ct, Day(11), "Archive", 21, 211, 7, Plain);
        });

        Assert.Empty(rows);
    }

    [Fact]
    public async Task TheDatabasesOwnGroupWithTwoTexts_ReportsTheNewerTextAndSumsBothRows()
    {
        var rows = await ReadAsync(async (c, ct) =>
        {
            await RowAsync(c, ct, Day(10), "Sales", 22, 220, 3, "SELECT * FROM dbo.Old");
            await RowAsync(c, ct, Day(11), "Sales", 22, 221, 7, "SELECT * FROM dbo.New");
        });

        var row = Assert.Single(rows);
        Assert.Equal("Sales", row.Database);
        Assert.Equal("SELECT * FROM dbo.New", row.Text);
        Assert.Equal(10L, row.Executions);
    }
}
