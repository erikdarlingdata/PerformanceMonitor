/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11264: a heatmap cell's top query is one row, picked the same way on every read. The cell's hash and text come from the same row, and a tie of
/// the execution count (many queries run once in a 5-minute step) goes to the greater hash, a NULL hash being the greatest, as the Viewer's read does.
/// The old read took the hash and the text with two separate <c>ARG_MAX</c> calls on the count alone, so a tie gave the row that was stored first.
/// </summary>
[Collection("server-time-helper")]
public sealed class QueryHeatmapTopQueryTests : IDisposable
{
    private const int ServerId = 11264;
    private const string ServerName = "TopQueryServer";
    private static readonly DateTime End = new(2026, 6, 1, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Cell = End.AddMinutes(-60);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly PendingSeedSession _seed;
    private long _nextId = 1;
    private bool _initialised;

    public QueryHeatmapTopQueryTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "HeatmapTopQuery_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _seed = new PendingSeedSession(_duckDb);
    }

    public void Dispose()
    {
        _seed.Dispose();
        _duckDb.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    /// <summary>One sample row of <paramref name="count"/> executions at <paramref name="microsEach"/> microseconds each (2 ms unless asked, the 1-10ms bucket).</summary>
    private async Task InsertAsync(int serverId, DateTime time, string? hash, long count, string text, long microsEach = 2000)
    {
        if (!_initialised)
        {
            await _duckDb.InitializeFromTemplateAsync();
            _initialised = true;
        }

        var connection = await _seed.ConnectionAsync();
        using var readLock = _duckDb.AcquireReadLock();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, last_execution_time,
     delta_execution_count, delta_worker_time, delta_elapsed_time, query_text)
VALUES ($1, $2, $3, $4, 'Alpha', $5, $6, $7, $8, $9, $9, $10)";
        var id = _nextId++;
        cmd.Parameters.Add(new DuckDBParameter { Value = id });
        cmd.Parameters.Add(new DuckDBParameter { Value = time });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)hash ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = "0xSH" + id });
        cmd.Parameters.Add(new DuckDBParameter { Value = time.AddDays(-30) });
        cmd.Parameters.Add(new DuckDBParameter { Value = count });
        cmd.Parameters.Add(new DuckDBParameter { Value = count * microsEach });
        cmd.Parameters.Add(new DuckDBParameter { Value = text });
        await cmd.ExecuteNonQueryAsync();
    }

    private static string TextOf(string hash) => "SELECT " + hash + " " + new string('x', 200);

    private async Task SeedTieAsync(int serverId, IEnumerable<string> hashesInStoreOrder)
    {
        foreach (var hash in hashesInStoreOrder)
            await InsertAsync(serverId, Cell.AddMinutes(1), hash, 3, TextOf(hash));
    }

    private async Task<HeatmapCell> TheOnlyCellAsync(int serverId)
    {
        _seed.Flush();
        var service = new LocalDataService(_duckDb);
        var result = await service.GetQueryHeatmapAsync(serverId, HeatmapMetric.Duration, 3, End.AddHours(-3), End, null);
        var cells = result.CellDetails.Cast<HeatmapCell?>().Where(c => c != null).Select(c => c!).ToList();
        return Assert.Single(cells);
    }

    /// <summary>
    /// Three queries tied on three executions: the greater hash wins, with its own text (cut to 120 characters), and a second read gives the same
    /// answer. The old read gave the row stored first.
    /// </summary>
    [Fact]
    public async Task ATiedCell_ShowsTheGreaterHashWithItsOwnText_OnEveryRead()
    {
        await SeedTieAsync(ServerId, new[] { "0xA1", "0xB2", "0xC3" });

        var first = await TheOnlyCellAsync(ServerId);
        var second = await TheOnlyCellAsync(ServerId);

        Assert.Equal(3, first.Count);
        Assert.Equal("0xC3", first.TopQueryHash);
        Assert.Equal(TextOf("0xC3")[..120], first.TopQueryText);
        Assert.Equal((first.TopQueryHash, first.TopQueryText), (second.TopQueryHash, second.TopQueryText));
    }

    /// <summary>The pick does not depend on which row was stored first: the same rows stored in the other order answer the same hash and text.</summary>
    [Fact]
    public async Task ATiedCell_GivesTheSamePick_WhateverTheStorageOrder()
    {
        await SeedTieAsync(ServerId, new[] { "0xA1", "0xB2", "0xC3" });
        await SeedTieAsync(ServerId + 1, new[] { "0xC3", "0xB2", "0xA1" });

        var forward = await TheOnlyCellAsync(ServerId);
        var backward = await TheOnlyCellAsync(ServerId + 1);

        Assert.Equal(forward.TopQueryHash, backward.TopQueryHash);
        Assert.Equal(forward.TopQueryText, backward.TopQueryText);
        Assert.Equal("0xC3", backward.TopQueryHash);
    }

    /// <summary>The MCP read (the whole text, cut in C#) picks a tied cell's top query the same way, and its hash and text are one row's.</summary>
    [Fact]
    public async Task TheMcpRead_PicksATiedCellsTopQuery_AsOneRow()
    {
        await SeedTieAsync(ServerId, new[] { "0xA1", "0xB2", "0xC3" });
        _seed.Flush();

        var rows = await new LocalDataService(_duckDb).GetQueryHeatmapCellsAsync(ServerId, HeatmapMetric.Duration, 3, asOfUtc: End, previewLength: 80);

        var row = Assert.Single(rows);
        Assert.Equal("0xC3", row.TopQueryHash);
        Assert.Equal(TextOf("0xC3")[..80], row.TopQueryText);
    }

    /// <summary>More executions beat a greater hash, and the text is the winning row's.</summary>
    [Fact]
    public async Task TheMostExecutedQuery_BeatsAGreaterHash()
    {
        await InsertAsync(ServerId, Cell.AddMinutes(1), "0xZZ", 2, TextOf("0xZZ"));
        await InsertAsync(ServerId, Cell.AddMinutes(1), "0xAA", 5, TextOf("0xAA"));

        var cell = await TheOnlyCellAsync(ServerId);

        Assert.Equal("0xAA", cell.TopQueryHash);
        Assert.Equal(TextOf("0xAA")[..120], cell.TopQueryText);
    }

    /// <summary>
    /// A NULL hash is one query in the count and the greatest hash in a tie, as in the Viewer's read: the cell shows no hash and that row's text, and
    /// the read neither throws nor drops the cell.
    /// </summary>
    [Fact]
    public async Task ATiedCell_WithANullHash_ShowsTheNullHashRowsText()
    {
        await InsertAsync(ServerId, Cell.AddMinutes(1), "0xA1", 2, "named statement");
        await InsertAsync(ServerId, Cell.AddMinutes(1), null, 2, "statement without a hash");

        var cell = await TheOnlyCellAsync(ServerId);

        Assert.Equal(2, cell.Count);
        Assert.Equal("", cell.TopQueryHash);
        Assert.Equal("statement without a hash", cell.TopQueryText);
    }

    /// <summary>
    /// The most executed row has no hash: the cell shows no hash and that row's own text. The old read took the hash from the best row that had
    /// one and the text from the best row, so the two came from different rows.
    /// </summary>
    [Fact]
    public async Task ANullHashOnTheMostExecutedRow_ShowsThatRowsText_NotAnotherQuerysHash()
    {
        await InsertAsync(ServerId, Cell.AddMinutes(1), "0xA1", 2, "named statement");
        await InsertAsync(ServerId, Cell.AddMinutes(1), null, 7, "statement without a hash");

        var cell = await TheOnlyCellAsync(ServerId);

        Assert.Equal(2, cell.Count);
        Assert.Equal("", cell.TopQueryHash);
        Assert.Equal("statement without a hash", cell.TopQueryText);
    }

    /// <summary>The statement the tab used before #11264, verbatim apart from the table name, as the oracle for cells that hold no tie.</summary>
    private const string OldStatement = @"
WITH per_query AS (
    SELECT
        time_bucket(INTERVAL '5 minutes', collection_time) AS time_bin,
        (delta_elapsed_time / 1000.0) / NULLIF(delta_execution_count, 0) AS metric_value,
        query_hash,
        LEFT(query_text, 120) AS query_preview,
        delta_execution_count
    FROM query_stats
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   delta_execution_count > 0
    AND   (delta_elapsed_time / 1000.0) / NULLIF(delta_execution_count, 0) IS NOT NULL
)
SELECT
    time_bin,
    CASE
        WHEN metric_value < 1 THEN 0
        WHEN metric_value < 10 THEN 1
        WHEN metric_value < 100 THEN 2
        WHEN metric_value < 1000 THEN 3
        WHEN metric_value < 10000 THEN 4
        WHEN metric_value < 100000 THEN 5
        ELSE 6
    END AS bucket_index,
    COUNT(DISTINCT COALESCE(query_hash, '')) AS query_count,
    ARG_MAX(query_hash, delta_execution_count) AS top_query_hash,
    ARG_MAX(query_preview, delta_execution_count) AS top_query_text
FROM per_query
GROUP BY time_bin, bucket_index
ORDER BY time_bin, bucket_index";

    /// <summary>
    /// Cells with no tie (every query in a step has its own execution count, the least executed of a cell has no hash, and some texts run past the preview width):
    /// every cell's count, bucket, top hash and top text match the old statement's.
    /// </summary>
    [Fact]
    public async Task CellsWithNoTie_MatchTheOldStatement()
    {
        var from = End.AddHours(-3);
        for (var step = 0; step < 36; step++)
        {
            for (var k = 0; k < 9; k++)
            {
                /* Execution counts 1 + k are all different in a step, and the per-execution time 2 * 10^(k mod 4) ms spreads the rows over four buckets. */
                var hash = k == 0 ? null : "0xHM" + k.ToString("D3");
                var count = 1 + k;
                var text = k % 2 == 0 ? TextOf(hash ?? "none") : "short text " + k;
                await InsertAsync(ServerId, from.AddMinutes(step * 5 + 1), hash, count, text, 2000 * (long)Math.Pow(10, k % 4));
            }
        }

        _seed.Flush();
        var service = new LocalDataService(_duckDb);
        var result = await service.GetQueryHeatmapAsync(ServerId, HeatmapMetric.Duration, 3, from, End, null);

        var old = new List<(DateTime Bin, int Bucket, long Count, string Hash, string Text)>();
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = OldStatement;
            cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = from });
            cmd.Parameters.Add(new DuckDBParameter { Value = End });
            using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
            while (await reader.ReadAsync(TestContext.Current.CancellationToken))
            {
                old.Add((reader.GetDateTime(0), Convert.ToInt32(reader.GetValue(1)), Convert.ToInt64(reader.GetValue(2)),
                    reader.IsDBNull(3) ? "" : reader.GetString(3), reader.IsDBNull(4) ? "" : reader.GetString(4)));
            }
        }

        Assert.NotEmpty(old);
        var column = result.TimeBuckets.Select((t, i) => (t, i)).ToDictionary(p => p.t, p => p.i);
        var nowCells = result.CellDetails.Cast<HeatmapCell?>().Where(c => c != null).Select(c => c!).ToList();
        Assert.Equal(old.Count, nowCells.Count);
        foreach (var o in old)
        {
            var cell = result.CellDetails[o.Bucket, column[o.Bin]];
            Assert.NotNull(cell);
            Assert.Equal(o.Count, cell.Count);
            Assert.Equal(o.Count, (long)result.Intensities[o.Bucket, column[o.Bin]]);
            Assert.Equal(o.Hash, cell.TopQueryHash);
            Assert.Equal(o.Text, cell.TopQueryText);
        }
    }
}
