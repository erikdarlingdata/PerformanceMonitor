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
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10095: the high-impact read's sample text is the one of the hash's busiest row in the window's newest 24 hours, the rule Darling's lookup
/// follows. A hash with no row that has text in that span takes the newest row before it that has one. For a window of 24 hours or less the
/// span is the window. The settings: window longer than the span (96 hours) or not (24), and a hash with text in the span, with none in it
/// (no row at all, or a row without text) or, in the short window, with its busiest row early in it.
/// </summary>
public sealed class FinOpsHighImpactSampleSpanTests : IClassFixture<SharedDuckDbFixture>
{
    private readonly DuckDbInitializer _duckDb;

    public FinOpsHighImpactSampleSpanTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    private const int ServerId = -100951;
    private const string ServerName = "lite-finops-high-impact-sample-span";

    private async Task SeedAsync()
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        var now = DateTime.UtcNow;
        var id = -100_951_000L;

        /* The busiest row of the whole window is 60 hours old. The span holds a quieter row with its own text. */
        await Plant(connection, id--, now.AddHours(-60), "0xSPAN", "busiest of the window", 100, 900_000L);
        await Plant(connection, id--, now.AddHours(-3), "0xSPAN", "busiest of the span", 5, 900_000L);

        /* No row in the span. The newest row has the smaller count: the pick is the newest, not the busiest. */
        await Plant(connection, id--, now.AddHours(-70), "0xOUT", "older and busier", 9, 700_000L);
        await Plant(connection, id--, now.AddHours(-50), "0xOUT", "newer", 1, 700_000L);

        /* A row in the span without text. The text comes from the newest row before the span that has one. */
        await Plant(connection, id--, now.AddHours(-60), "0xBARE", "before the span", 8, 500_000L);
        await Plant(connection, id--, now.AddHours(-2), "0xBARE", null, 4, 500_000L);

        /* A hash that ran in the last 20 hours only: both of its rows are in the span, and the busiest one is the older. */
        await Plant(connection, id--, now.AddHours(-20), "0xSHORT", "busiest of the span", 100, 300_000L);
        await Plant(connection, id--, now.AddHours(-3), "0xSHORT", "newest of the span", 5, 300_000L);
    }

    private static async Task Plant(DuckDBConnection connection, long id, DateTime at, string hash, string? text, long exec, long cpuUs)
    {
        using var command = connection.CreateCommand();
        command.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text, creation_time,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, max_grant_kb)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)";
        foreach (var value in new object[] { id, at, ServerId, ServerName, "Db1", hash, (object?)text ?? DBNull.Value, at.AddDays(-1), exec, cpuUs, cpuUs, 100L, 10L, 1_024L })
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        await command.ExecuteNonQueryAsync();
    }

    /// <summary>A window longer than the span: the pick is made inside the newest 24 hours, and a hash with no text there reads the newest earlier row that has one.</summary>
    [Fact]
    public async Task GetHighImpactQueriesAsync_WindowLongerThanTheSpan_PicksTheSampleInTheNewest24Hours()
    {
        await SeedAsync();

        var rows = await new LocalDataService(_duckDb).GetHighImpactQueriesAsync(ServerId, 96);
        string Text(string hash) => rows.Single(r => r.QueryHash == hash).FullQueryText;

        Assert.Equal(4, rows.Count);
        Assert.True(Text("0xSPAN") == "busiest of the span",
            $"0xSPAN has a row with text in the newest 24 hours and its sample text reads '{Text("0xSPAN")}', not 'busiest of the span'");
        Assert.True(Text("0xOUT") == "newer",
            $"0xOUT has no row in the newest 24 hours and its sample text reads '{Text("0xOUT")}', not the newest row's 'newer'");
        Assert.True(Text("0xBARE") == "before the span",
            $"0xBARE has a row without text in the newest 24 hours and its sample text reads '{Text("0xBARE")}', not 'before the span'");
        Assert.Equal("busiest of the span", Text("0xSHORT"));
    }

    /// <summary>A window of 24 hours: the span is the window, so the pick is the busiest row of the window, as the whole-window pick is.</summary>
    [Fact]
    public async Task GetHighImpactQueriesAsync_WindowOfTheSpan_PicksTheBusiestRowOfTheWindow()
    {
        await SeedAsync();

        var rows = await new LocalDataService(_duckDb).GetHighImpactQueriesAsync(ServerId, 24);
        string Text(string hash) => rows.Single(r => r.QueryHash == hash).FullQueryText;

        Assert.Equal(new[] { "0xBARE", "0xSHORT", "0xSPAN" }, rows.Select(r => r.QueryHash).OrderBy(h => h, StringComparer.Ordinal).ToArray());
        Assert.Equal("busiest of the span", Text("0xSPAN"));
        Assert.Equal("busiest of the span", Text("0xSHORT"));
        Assert.Equal("", Text("0xBARE"));
    }
}
