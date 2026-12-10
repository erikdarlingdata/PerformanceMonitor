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
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using ReaderSql = PerformanceMonitor.Darling.Service.Mcp.DarlingQueryHeatmapReader;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch databases through ScratchPostgres and never touches another test's rows. */

/// <summary>
/// #9993: the Viewer's heat map read groups the window by hash and has no window function. The statement that numbers the rows of
/// each cell (<see cref="RowNumberSql"/>, kept here whole) is the oracle: over one seed the two must return the same cells, for every
/// metric and with and without a database filter. The MCP reader's raw statement is the same two aggregates (it binds the bin width and the cap and
/// orders its cells newest first), so it runs over the same seed as a second witness, which is what holds the two hand-copied statements to one answer.
/// A tie on the execution count is decided by the hash bytes, so the two aggregate statements answer one row whatever their plans.
/// </summary>
public sealed class ViewerQueryHeatmapOracleLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live #9993 heat map oracle tests.";
    private const int ServerId = -999301;
    private const string ServerName = "a9993-heatmap";

    /// <summary>The window start: a whole hour, so the 5-minute bins fall on its minutes 0, 5, 10 and so on.</summary>
    private static readonly DateTime T0 = new(2026, 1, 5, 6, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateTime End = T0.AddMinutes(60);

    private static readonly HeatmapMetric[] AllMetrics =
    {
        HeatmapMetric.Duration, HeatmapMetric.Cpu, HeatmapMetric.LogicalReads, HeatmapMetric.LogicalWrites, HeatmapMetric.ExecutionCount,
    };

    private sealed record Cell(DateTime TimeBin, int BucketIndex, long Count, string? Hash, string? Text);

    /// <summary>
    /// One <c>query_stats</c> row. <paramref name="Exec"/> is <c>delta_execution_count</c>, and the four per-execution figures set the
    /// deltas the metrics divide by it: milliseconds of elapsed time (null leaves <c>delta_elapsed_time</c> NULL), milliseconds of CPU,
    /// reads and writes.
    /// </summary>
    private sealed record Row(
        int Minute, string? Database, string? Hash, long? Exec, double? DurationMs, double CpuMs, long Reads, long Writes,
        string? Text = null, byte[]? Digest = null);

    private static byte[] DigestOf(string name) => SHA256.HashData(Encoding.UTF8.GetBytes($"#9993 oracle {name}"));

    private static readonly byte[] DimDigest = DigestOf("dim");
    private static readonly byte[] DimLongDigest = DigestOf("dim long");
    private static readonly byte[] OrphanDigest = DigestOf("orphan");

    private const string DimText = "SELECT dim_text FROM t";

    /// <summary>300 characters, so the 120-character preview is a cut.</summary>
    private static readonly string DimLongText = "SELECT dim_long /* " + new string('d', 280) + " */";

    /// <summary>Longer than the preview, in two-byte characters, so a cut counted in bytes shows as a different text.</summary>
    private static readonly string LongInlineText = "SELECT '" + new string('é', 200) + "'";

    /// <summary>
    /// No two rows share a <c>delta_execution_count</c>, so no cell has a tie for its most-executed row under any metric and the two
    /// statements must agree on every column. The rows cover, by bin:
    /// <list type="bullet">
    /// <item>minute 0 and 60: the window bounds. The start is exclusive and the end inclusive, and each row would lead its cell.</item>
    /// <item>bin 0: two hashes in one cell, one of them over two rows with different texts, and that hash again in another bucket.</item>
    /// <item>bin 5: a NULL hash over two rows beside a named hash, the NULL row with no text leading.</item>
    /// <item>bin 10: counts on both sides of a byte boundary (255 and 256, and the same around 2^32), which order by number.</item>
    /// <item>bin 15: three databases, one of them NULL, for the database filter.</item>
    /// <item>bin 20: rows a metric drops: a zero and a NULL execution count, and a NULL elapsed time (Duration only).</item>
    /// <item>bin 25: a long inline text, a long dimension text, and a digest with no dimension row.</item>
    /// </list>
    /// </summary>
    private static readonly Row[] NoTieRows =
    {
        new(0, "Alpha", "0xEDGE0", 900, 50, 50, 50, 50, Text: "SELECT at_the_start"),
        new(60, "Alpha", "0xEDGE1", 61, 50, 5, 5000, 0, Text: "SELECT at_the_end"),
        new(61, "Alpha", "0xAFTER", 999, 50, 5, 5000, 0, Text: "SELECT after_the_end"),

        new(1, "Alpha", "0xAAA", 11, 50, 0.5, 5, 0, Text: "SELECT a FROM one"),
        new(2, "Alpha", "0xAAA", 12, 50, 5, 50, 0, Text: "SELECT a FROM two"),
        new(2, "Alpha", "0xBBB", 13, 50, 5, 5, 500, Digest: DimDigest),
        new(3, "Alpha", "0xAAA", 14, 5000, 500, 5, 0, Text: "SELECT a FROM three"),

        new(6, "Alpha", null, 21, 2, 2, 20, 2, Text: "SELECT null_hash"),
        new(7, "Alpha", null, 22, 2, 2, 20, 2),
        new(7, "Alpha", "0xCCC", 20, 2, 2, 20, 2, Text: "SELECT c"),

        new(11, "Alpha", "0xLOW255", 255, 0.5, 0.5, 0, 0, Text: "SELECT low_255"),
        new(11, "Alpha", "0xHIGH256", 256, 0.5, 0.5, 0, 0, Text: "SELECT high_256"),
        new(12, "Alpha", "0xBIG1", 4294967295, 0.5, 0.5, 0, 0, Text: "SELECT big_1"),
        new(12, "Alpha", "0xBIG2", 4294967296, 0.5, 0.5, 0, 0, Text: "SELECT big_2"),

        new(16, "Alpha", "0xALPHA", 30, 50, 50, 50, 50, Text: "SELECT alpha"),
        new(16, "Beta", "0xBETA", 31, 50, 50, 50, 50, Text: "SELECT beta"),
        new(17, null, "0xNODB", 32, 50, 50, 50, 50, Text: "SELECT no_database"),

        new(21, "Alpha", "0xNORM", 40, 50, 0.5, 5, 5, Text: "SELECT norm"),
        new(21, "Alpha", "0xNOELAPSED", 41, null, 2, 5, 5, Text: "SELECT no_elapsed"),
        new(22, "Alpha", "0xZERO", 0, 50, 50, 50, 50, Text: "SELECT zero"),
        new(22, "Alpha", "0xNULLEXEC", null, 50, 50, 50, 50, Text: "SELECT null_exec"),

        new(26, "Alpha", "0xLONG", 51, 50, 50, 50, 50, Text: LongInlineText),
        new(26, "Alpha", "0xORPHAN", 52, 5000, 5000, 5000, 5000, Digest: OrphanDigest),
        new(27, "Alpha", "0xDIMLONG", 53, 0.5, 0.5, 0, 0, Digest: DimLongDigest),
    };

    private static string OracleMetricExpr(HeatmapMetric metric) => metric switch
    {
        HeatmapMetric.Duration => "(delta_elapsed_time / 1000.0) / NULLIF(delta_execution_count, 0)",
        HeatmapMetric.Cpu => "(delta_worker_time / 1000.0) / NULLIF(delta_execution_count, 0)",
        HeatmapMetric.LogicalReads => "CAST(delta_logical_reads AS DOUBLE PRECISION) / NULLIF(delta_execution_count, 0)",
        HeatmapMetric.LogicalWrites => "CAST(delta_logical_writes AS DOUBLE PRECISION) / NULLIF(delta_execution_count, 0)",
        HeatmapMetric.ExecutionCount => "CAST(delta_execution_count AS DOUBLE PRECISION)",
        _ => throw new ArgumentOutOfRangeException(nameof(metric)),
    };

    /// <summary>
    /// The oracle: the heat map read that numbers the rows of each hash and of each cell. A cell's count is the first rows of its
    /// hashes (a NULL hash one group, #7881) and its top row is the first row by <c>delta_execution_count</c>. $1 server_id, $2 window
    /// start (exclusive), $3 window end (inclusive), $4 database filter (text[] or NULL).
    /// </summary>
    private static string RowNumberSql(HeatmapMetric metric)
    {
        var metricExpr = OracleMetricExpr(metric);
        return $"""
            WITH base AS (
                SELECT
                    date_bin(INTERVAL '5 minutes', collection_time, TIMESTAMP '1970-01-01 00:00:00') AS time_bin,
                    {metricExpr} AS metric_value,
                    query_hash,
                    query_text,
                    query_text_digest,
                    delta_execution_count
                FROM query_stats
                WHERE server_id = $1
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   ($4::text[] IS NULL OR database_name = ANY($4))
                AND   delta_execution_count > 0
                AND   {metricExpr} IS NOT NULL
            ),
            binned AS (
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
                    query_hash,
                    query_text,
                    query_text_digest,
                    delta_execution_count
                FROM base
            ),
            hashed AS (
                SELECT
                    time_bin,
                    bucket_index,
                    query_hash,
                    query_text,
                    query_text_digest,
                    delta_execution_count,
                    ROW_NUMBER() OVER (PARTITION BY time_bin, bucket_index, query_hash ORDER BY delta_execution_count DESC) AS hash_rn
                FROM binned
            ),
            ranked AS (
                SELECT
                    time_bin,
                    bucket_index,
                    query_hash,
                    query_text,
                    query_text_digest,
                    SUM(CASE WHEN hash_rn = 1 THEN 1 ELSE 0 END) OVER (PARTITION BY time_bin, bucket_index) AS query_count,
                    ROW_NUMBER() OVER (PARTITION BY time_bin, bucket_index ORDER BY delta_execution_count DESC) AS rn
                FROM hashed
            )
            SELECT
                time_bin,
                bucket_index,
                query_count,
                query_hash AS top_query_hash,
                LEFT(COALESCE(query_text, (SELECT d.query_text FROM query_text_dim d WHERE d.digest = ranked.query_text_digest)), 120) AS top_query_text
            FROM ranked
            WHERE rn = 1
            ORDER BY time_bin, bucket_index
            """;
    }

    private sealed record Store(ScratchPostgres Scratch, NpgsqlConnection Connection);

    private static async Task RunAsync(Func<Store, CancellationToken, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO query_text_dim (digest, query_text, last_seen) VALUES ($1, $2, $5), ($3, $4, $5)",
            DimDigest, DimText, DimLongDigest, DimLongText, T0);
        await body(new Store(scratch, connection), ct);
    }

    private static async Task SeedAsync(NpgsqlConnection connection, IEnumerable<Row> rows, CancellationToken ct)
    {
        foreach (var row in rows)
        {
            long? Total(double? perExecution, double scale) =>
                row.Exec is long exec && perExecution is double value ? (long)Math.Round(exec * value * scale) : null;

            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash,
     sample_interval_seconds, delta_execution_count, delta_worker_time, delta_elapsed_time,
     delta_logical_reads, delta_logical_writes, query_text, query_text_digest)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8::bigint, $9::bigint, $10::bigint, $11::bigint, $12::bigint, $13, $14::bytea)",
                CollectionIdGenerator.Next(), T0.AddMinutes(row.Minute), ServerId, ServerName, row.Database, row.Hash, 60,
                row.Exec, Total(row.CpuMs, 1000), Total(row.DurationMs, 1000), Total(row.Reads, 1), Total(row.Writes, 1), row.Text, row.Digest);
        }
    }

    private static NpgsqlParameter DatabasesParameter(string[]? databases) =>
        new() { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)databases ?? DBNull.Value };

    /// <summary>Runs a heat map statement over the seeded window and returns its cells in (bin, bucket) order, NULLs kept as NULL.
    /// <paramref name="readerTail"/> binds the MCP reader's bin width and cap, and cuts its whole text to the chart's preview.</summary>
    private static async Task<List<Cell>> CellsAsync(NpgsqlConnection connection, string sql, string[]? databases, bool readerTail, CancellationToken ct)
    {
        var cells = new List<Cell>();
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = T0 });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = End });
        command.Parameters.Add(DatabasesParameter(databases));
        if (readerTail)
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 5 });
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 100_000 });
        }

        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var text = reader.IsDBNull(4) ? null : reader.GetString(4);
            if (readerTail && text is { Length: > 120 })
            {
                text = text[..120];
            }

            cells.Add(new Cell(reader.GetDateTime(0), reader.GetInt32(1), reader.GetInt64(2), reader.IsDBNull(3) ? null : reader.GetString(3), text));
        }

        return cells.OrderBy(c => c.TimeBin).ThenBy(c => c.BucketIndex).ToList();
    }

    private static Cell Single(List<Cell> cells, int binMinute, int bucket) =>
        Assert.Single(cells, c => c.TimeBin == T0.AddMinutes(binMinute) && c.BucketIndex == bucket);

    public static TheoryData<HeatmapMetric, bool> MetricsAndFilters()
    {
        var data = new TheoryData<HeatmapMetric, bool>();
        foreach (var metric in AllMetrics)
        {
            data.Add(metric, false);
            data.Add(metric, true);
        }

        return data;
    }

    /// <summary>
    /// The aggregated statement, the row-number oracle and the MCP reader's copy return the same cells: bin, bucket, distinct query
    /// count, and the most-executed row's hash and preview. With the filter, only the rows of the named database take part.
    /// </summary>
    [Theory]
    [MemberData(nameof(MetricsAndFilters))]
    public Task TheAggregatedRead_ReturnsTheRowNumberReadsCells(HeatmapMetric metric, bool filtered) => RunAsync(async (store, ct) =>
    {
        await SeedAsync(store.Connection, NoTieRows, ct);
        var databases = filtered ? new[] { "Alpha" } : null;

        var oracle = await CellsAsync(store.Connection, RowNumberSql(metric), databases, readerTail: false, ct);
        var aggregated = await CellsAsync(store.Connection, ViewerDataService.BuildQueryHeatmapSql(metric), databases, readerTail: false, ct);
        var reader = await CellsAsync(store.Connection,
            ReaderSql.BuildQueryHeatmapSql((PerformanceMonitor.Darling.Service.Mcp.HeatmapMetric)(int)metric), databases, readerTail: true, ct);

        /* The seed spreads over the window under every metric, so an equal answer is not two empty ones. */
        Assert.True(oracle.Count >= 8, $"the oracle answered {oracle.Count} cells");
        Assert.True(oracle.Select(c => c.TimeBin).Distinct().Count() >= 7, "the oracle answered fewer than seven bins");
        Assert.Equal(oracle, aggregated);
        Assert.Equal(oracle, reader);

        /* The bounds, which hold under every metric: the row on the start is outside the window, so the first bin's cells never
           carry it, and the row on the end is the last bin's only row. */
        Assert.DoesNotContain(aggregated, c => c.Hash is "0xEDGE0" or "0xAFTER" or "0xZERO" or "0xNULLEXEC");
        var last = Assert.Single(aggregated, c => c.TimeBin == End);
        Assert.Equal(new Cell(End, last.BucketIndex, 1, "0xEDGE1", "SELECT at_the_end"), last);
        if (filtered)
        {
            Assert.DoesNotContain(aggregated, c => c.Hash is "0xBETA" or "0xNODB");
        }
    });

    /// <summary>
    /// The Duration cells of the seed, by hand, so the three statements agreeing is not three statements sharing one wrong answer.
    /// </summary>
    [Fact]
    public Task TheAggregatedRead_AnswersTheSeededDurationCells() => RunAsync(async (store, ct) =>
    {
        await SeedAsync(store.Connection, NoTieRows, ct);

        var cells = await CellsAsync(store.Connection, ViewerDataService.BuildQueryHeatmapSql(HeatmapMetric.Duration), null, readerTail: false, ct);

        /* Two hashes, three rows: 0xBBB ran most, and its text is the dimension's. 0xAAA is in a second bucket of the same bin. */
        Assert.Equal(new Cell(T0, 2, 2, "0xBBB", DimText), Single(cells, 0, 2));
        Assert.Equal(new Cell(T0, 4, 1, "0xAAA", "SELECT a FROM three"), Single(cells, 0, 4));
        /* The NULL hash is one query over its two rows, and its row with no text ran most. */
        Assert.Equal(new Cell(T0.AddMinutes(5), 1, 2, null, null), Single(cells, 5, 1));
        /* 4294967296 executions lead 4294967295, and 256 leads 255. */
        Assert.Equal(new Cell(T0.AddMinutes(10), 0, 4, "0xBIG2", "SELECT big_2"), Single(cells, 10, 0));
        Assert.Equal(new Cell(T0.AddMinutes(15), 2, 3, "0xNODB", "SELECT no_database"), Single(cells, 15, 2));
        /* The zero and NULL execution counts and the NULL elapsed time are not in the cell. */
        Assert.Equal(new Cell(T0.AddMinutes(20), 2, 1, "0xNORM", "SELECT norm"), Single(cells, 20, 2));
        /* Previews are 120 characters, of the inline text and of the dimension's. A digest with no dimension row has no text. */
        Assert.Equal(new Cell(T0.AddMinutes(25), 2, 1, "0xLONG", LongInlineText[..120]), Single(cells, 25, 2));
        Assert.Equal(new Cell(T0.AddMinutes(25), 0, 1, "0xDIMLONG", DimLongText[..120]), Single(cells, 25, 0));
        Assert.Equal(new Cell(T0.AddMinutes(25), 4, 1, "0xORPHAN", null), Single(cells, 25, 4));
        Assert.Equal(new Cell(End, 2, 1, "0xEDGE1", "SELECT at_the_end"), Single(cells, 60, 2));
        Assert.Equal(10, cells.Count);

        var alpha = await CellsAsync(store.Connection, ViewerDataService.BuildQueryHeatmapSql(HeatmapMetric.Duration), new[] { "Alpha" }, readerTail: false, ct);
        Assert.Equal(new Cell(T0.AddMinutes(15), 2, 1, "0xALPHA", "SELECT alpha"), Single(alpha, 15, 2));
        Assert.Equal(10, alpha.Count);
    });

    /// <summary>
    /// The grid the chart draws, through the Viewer's own read, holds the oracle's cells for every metric: a NULL hash or text is an
    /// empty string in a cell, and a (bucket, bin) the oracle does not answer has no cell.
    /// </summary>
    [Fact]
    public Task TheViewerGrid_HoldsTheRowNumberReadsCells_ForEveryMetric() => RunAsync(async (store, ct) =>
    {
        await SeedAsync(store.Connection, NoTieRows, ct);
        await using var viewer = new ViewerDataService(store.Scratch.ConnectionString);

        foreach (var metric in AllMetrics)
        {
            var oracle = await CellsAsync(store.Connection, RowNumberSql(metric), null, readerTail: false, ct);
            var grid = await viewer.GetQueryHeatmapAsync(ServerId, metric, T0, End, cancellationToken: ct);

            Assert.Equal(oracle.Select(c => c.TimeBin).Distinct().ToArray(), grid.TimeBuckets);
            var drawn = new List<Cell>();
            for (var column = 0; column < grid.TimeBuckets.Length; column++)
            {
                for (var bucket = 0; bucket < grid.CellDetails.GetLength(0); bucket++)
                {
                    if (grid.CellDetails[bucket, column] is { } cell)
                    {
                        Assert.Equal((double)cell.Count, grid.Intensities[bucket, column]);
                        drawn.Add(new Cell(cell.TimeBucket, bucket, cell.Count, cell.TopQueryHash, cell.TopQueryText));
                    }
                }
            }

            Assert.Equal(oracle.Select(c => c with { Hash = c.Hash ?? "", Text = c.Text ?? "" }).ToList(), drawn);
        }
    });

    /// <summary>
    /// A tie for the most-executed row: PostgreSQL does not order the row-number oracle's tie, so the oracle may answer any tied row, with the hash and
    /// the text of that one row and the same count. The aggregated statement and the reader's raw statement decide the tie by the hash bytes (the array's
    /// second element), so each answers the largest tied hash and that row's own text, whatever its plan.
    /// </summary>
    [Theory]
    [InlineData(HeatmapMetric.Duration)]
    [InlineData(HeatmapMetric.Cpu)]
    [InlineData(HeatmapMetric.LogicalReads)]
    [InlineData(HeatmapMetric.LogicalWrites)]
    [InlineData(HeatmapMetric.ExecutionCount)]
    public Task ATie_AnswersOneOfTheTiedRows_WithThatRowsHashAndText(HeatmapMetric metric) => RunAsync(async (store, ct) =>
    {
        var tiedTextByHash = new Dictionary<string, string>
        {
            ["0xTIEA"] = "SELECT tie_a",
            ["0xTIEB"] = "SELECT tie_b",
            ["0xTIEC"] = DimText,
        };
        await SeedAsync(store.Connection, new Row[]
        {
            new(31, "Alpha", "0xTIEA", 3, 50, 50, 50, 50, Text: "SELECT tie_a"),
            new(31, "Alpha", "0xTIEB", 3, 50, 50, 50, 50, Text: "SELECT tie_b"),
            new(32, "Alpha", "0xTIEC", 3, 50, 50, 50, 50, Digest: DimDigest),
            new(32, "Alpha", "0xTIEA", 2, 50, 50, 50, 50, Text: "SELECT tie_a_lower"),
            new(33, "Alpha", "0xLOWER", 1, 50, 50, 50, 50, Text: "SELECT lower"),
        }, ct);

        var statements = new (string Name, string Sql, bool ReaderTail)[]
        {
            ("oracle", RowNumberSql(metric), false),
            ("aggregated", ViewerDataService.BuildQueryHeatmapSql(metric), false),
            ("reader", ReaderSql.BuildQueryHeatmapSql((PerformanceMonitor.Darling.Service.Mcp.HeatmapMetric)(int)metric), true),
        };
        foreach (var (name, sql, readerTail) in statements)
        {
            var cell = Assert.Single(await CellsAsync(store.Connection, sql, null, readerTail, ct));
            Assert.Equal(T0.AddMinutes(30), cell.TimeBin);
            Assert.True(cell.Count == 4, $"{name}: {cell.Count} queries in the cell");
            Assert.True(cell.Hash is not null && tiedTextByHash.ContainsKey(cell.Hash), $"{name}: top hash {cell.Hash} is not a tied row's");
            Assert.True(tiedTextByHash[cell.Hash!] == cell.Text, $"{name}: {cell.Hash} came back with the text '{cell.Text}'");
            if (name != "oracle")
            {
                Assert.True(cell.Hash == "0xTIEC", $"{name}: the largest tied hash answers, not {cell.Hash}");
            }
        }
    });
}
