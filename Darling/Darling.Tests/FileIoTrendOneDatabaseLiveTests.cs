/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11222: get_file_io_trend's one-database read of a compressed window read every batch of the server, because file_io_stats compressed
/// by <c>server_id</c> alone and the database filter ran after decompression. The store now compresses by server and database
/// (<see cref="TimescaleSupport.FileIoStatsSegmentBy"/>), and the re-group drain rewrites chunks compressed the old way. Each test builds an
/// old-grouping store (the statements every build before #11222 ran), compresses its older chunks, and reads the plan's own rows.
/// </summary>
// #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another test's rows.
public sealed class FileIoTrendOneDatabaseLiveTests
{
    private const int ServerId = -911_222;
    private const string OneDatabase = "Db05";
    private const string WantedChunkSegmentBy = "server_id,database_name";

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    private static async Task ExecAsync(NpgsqlConnection c, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        foreach (var p in parameters)
        {
            cmd.Parameters.AddWithValue(p is DateTime dt ? Naive(dt) : p);
        }

        cmd.CommandTimeout = 600;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection c, string sql, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        return (T)(await cmd.ExecuteScalarAsync(ct))!;
    }

    /// <summary>A store as every build before #11222 left it: file_io_stats a hypertable compressed by <c>server_id</c> alone, four days of
    /// samples for 40 databases of 2 to 10 files each, the chunks older than a day compressed.</summary>
    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection, DateTime Start, DateTime End)> BuildOldStoreAsync(CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        Assert.SkipUnless(scratch.TimescaleEnabled, "TimescaleDB is not enabled on this cluster.");
        Assert.SkipUnless(
            await ScalarAsync<bool>(c, "SELECT to_regclass('timescaledb_information.chunk_compression_settings') IS NOT NULL", ct),
            "this TimescaleDB has no timescaledb_information.chunk_compression_settings (before 2.14.1).");
        await ExecAsync(c, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
        await ExecAsync(c, "ALTER TABLE file_io_stats SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id')", ct);

        var end = LiveClock.AnchoredEnd();
        await ExecAsync(c, @"
INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type,
    delta_reads, delta_writes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
SELECT 911_222_000_000_000 + s.k * 1000 + f.d * 10 + f.f, $2::timestamp - interval '1 minute' - s.k * interval '5 minutes', $1, 'scale',
       'Db' || lpad(f.d::text, 2, '0'), 'File' || f.f, CASE WHEN f.f = 0 THEN 'LOG' ELSE 'ROWS' END,
       (s.k * 7 + f.d + f.f) % 50 + 1, (s.k * 3 + f.f) % 20, ((s.k * 11 + f.d) % 90) + 1, (s.k + f.f) % 15, 300
FROM generate_series(0, 1151) AS s (k)
CROSS JOIN (SELECT d, g AS f FROM generate_series(0, 39) AS d, LATERAL generate_series(0, 1 + d % 9) AS g) AS f", ct, ServerId, end);
        await ExecAsync(c, "SELECT compress_chunk(ch, if_not_compressed => true) FROM show_chunks('file_io_stats', older_than => $1::timestamp) AS ch", ct, end.AddDays(-1));
        await ExecAsync(c, "ANALYZE file_io_stats", ct);
        return (scratch, c, end.AddDays(-4), end);
    }

    private static PerfmonRegroupDrain NewDrain(string connectionString) =>
        new(async token =>
            {
                var connection = new NpgsqlConnection(connectionString);
                await connection.OpenAsync(token);
                return connection;
            },
            null, 30, TimeSpan.Zero, (_, _) => Task.CompletedTask);

    private static NpgsqlCommand Explain(NpgsqlConnection c, string sql, DateTime start, DateTime end, DatabaseFilter filter, bool trend)
    {
        var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, c);
        DarlingMcpReadParameters.AddWindow(cmd, ServerId, start, end);
        cmd.Parameters.Add(filter.Parameter());
        if (trend)
        {
            DarlingMcpReadParameters.AddInt(cmd, 5);
            DarlingMcpReadParameters.AddInt(cmd, 1440);
        }

        return cmd;
    }

    /// <summary>What a plan read of the compressed chunks: the buffers of the nodes that decompress them (heap and TOAST pages of the
    /// compressed relation) and the rows they decompressed, those kept plus those a filter removed.</summary>
    private readonly record struct CompressedRead(long Blocks, long Rows);

    private static void Walk(JsonElement node, ref long blocks, ref long rows)
    {
        if (node.TryGetProperty("Node Type", out var type) && type.GetString() == "Custom Scan"
            && node.TryGetProperty("Custom Plan Provider", out var provider)
            && provider.GetString() is "ColumnarScan" or "DecompressChunk")
        {
            blocks += (node.TryGetProperty("Shared Hit Blocks", out var hit) ? hit.GetInt64() : 0)
                + (node.TryGetProperty("Shared Read Blocks", out var read) ? read.GetInt64() : 0);
            var loops = node.TryGetProperty("Actual Loops", out var l) ? l.GetInt64() : 1;
            rows += (long)Math.Round(node.GetProperty("Actual Rows").GetDouble() * loops)
                + (node.TryGetProperty("Rows Removed by Filter", out var removed) ? removed.GetInt64() : 0);
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                Walk(child, ref blocks, ref rows);
            }
        }
    }

    private static async Task<CompressedRead> MeasureAsync(NpgsqlConnection c, string sql, DateTime start, DateTime end, DatabaseFilter filter, bool trend, CancellationToken ct)
    {
        await using var cmd = Explain(c, sql, start, end, filter, trend);
        using var doc = JsonDocument.Parse((string)(await cmd.ExecuteScalarAsync(ct))!);
        long blocks = 0, rows = 0;
        Walk(doc.RootElement[0].GetProperty("Plan"), ref blocks, ref rows);
        return new CompressedRead(blocks, rows);
    }

    private static async Task<(long Before, long After)> CompressedBytesAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("SELECT coalesce(sum(before_compression_total_bytes), 0)::bigint, coalesce(sum(after_compression_total_bytes), 0)::bigint FROM chunk_compression_stats('file_io_stats')", c);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        return (reader.GetInt64(0), reader.GetInt64(1));
    }

    private static async Task<List<(string Chunk, bool Compressed, string SegmentBy)>> ChunksAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            @"SELECT format('%I.%I', ch.chunk_schema, ch.chunk_name), ch.is_compressed, coalesce(s.segmentby, '')
              FROM timescaledb_information.chunks AS ch
              LEFT JOIN timescaledb_information.chunk_compression_settings AS s ON s.chunk = to_regclass(format('%I.%I', ch.chunk_schema, ch.chunk_name))
              WHERE ch.hypertable_schema = 'collect' AND ch.hypertable_name = 'file_io_stats'
              ORDER BY ch.range_start DESC", c);
        var chunks = new List<(string, bool, string)>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            chunks.Add((reader.GetString(0), reader.GetBoolean(1), reader.GetString(2)));
        }

        return chunks;
    }

    private static async Task<string> RowFingerprintAsync(NpgsqlConnection c, CancellationToken ct) =>
        await ScalarAsync<string>(c,
            "SELECT count(*) || ':' || sum(delta_reads + delta_writes + delta_stall_read_ms + delta_stall_write_ms) || ':' || count(DISTINCT database_name) FROM file_io_stats", ct);

    /// <summary>
    /// The store converges: once the hypertable carries the new grouping the drain rewrites every compressed chunk compressed by server alone
    /// (rows unchanged), the hypertable's setting reads back as <c>server_id, database_name</c>, a second run does nothing, and the
    /// compressed size stays within a fifth of what it was.
    /// </summary>
    [Fact]
    public async Task AStoreCompressedByServerAlone_ConvergesToServerAndDatabase_KeepsEveryRow_AndASecondRunIsANoOp()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, _, _) = await BuildOldStoreAsync(ct);
        await using var scratchLease = scratch;
        await using var connectionLease = c;

        var before = await ChunksAsync(c, ct);
        var compressedBefore = before.Where(chunk => chunk.Compressed).ToList();
        Assert.True(compressedBefore.Count >= 3, "the plant should leave several compressed chunks, found " + compressedBefore.Count);
        Assert.All(compressedBefore, chunk => Assert.Equal("server_id", chunk.SegmentBy));
        var fingerprint = await RowFingerprintAsync(c, ct);
        var sizeBefore = await CompressedBytesAsync(c, ct);

        /* The same statement the service's hourly pass issues for this table. */
        await ExecAsync(c, TimescaleSupport.EnableCompressionSql(TimescaleSupport.FileIoStatsTable), ct);
        Assert.Equal("server_id, database_name", await ScalarAsync<string>(c,
            @"SELECT string_agg(attname, ', ' ORDER BY segmentby_column_index) FROM timescaledb_information.compression_settings
              WHERE hypertable_schema = 'collect' AND hypertable_name = 'file_io_stats' AND segmentby_column_index IS NOT NULL", ct));

        var first = await NewDrain(scratch.ConnectionString).RunFileIoDetailedAsync(ct);
        Assert.Equal(compressedBefore.Count, first.Done);
        var after = await ChunksAsync(c, ct);
        Assert.All(after.Where(chunk => chunk.Compressed), chunk => Assert.Equal(WantedChunkSegmentBy, chunk.SegmentBy));
        Assert.Equal(compressedBefore.Count, after.Count(chunk => chunk.Compressed));
        Assert.Equal(fingerprint, await RowFingerprintAsync(c, ct));

        var second = await NewDrain(scratch.ConnectionString).RunFileIoDetailedAsync(ct);
        Assert.Equal(0, second.Done);
        Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, second.End);

        var sizeAfter = await CompressedBytesAsync(c, ct);
        Assert.True(sizeAfter.After <= sizeBefore.After * 1.2,
            $"the compressed size grew from {sizeBefore.After} to {sizeAfter.After} bytes, more than a fifth");
    }

    /// <summary>
    /// The one-database read of a compressed window decompresses only that database's rows once the chunks are re-grouped: the plan's rows
    /// (and the blocks of the nodes that decompress) fall to a fraction, the all-databases read does not read more, and the series and the
    /// points both reads return are identical to the ones from before.
    /// </summary>
    [Fact]
    public async Task AOneDatabaseRead_DecompressesOnlyThatDatabasesRows_AfterTheReGroup_WithTheSameSeriesAndPoints()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, start, end) = await BuildOldStoreAsync(ct);
        await using var scratchLease = scratch;
        await using var connectionLease = c;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var one = DatabaseFilter.One(OneDatabase);

        var oneSeriesBefore = await DarlingTrendReader.GetFileIoSeriesAsync(postgres, ServerId, start, end, one, ct);
        var onePointsBefore = await DarlingTrendReader.GetFileIoTrendAsync(postgres, ServerId, start, end, one, 5, 1440, ct);
        var allSeriesBefore = await DarlingTrendReader.GetFileIoSeriesAsync(postgres, ServerId, start, end, DatabaseFilter.All, ct);
        var allPointsBefore = await DarlingTrendReader.GetFileIoTrendAsync(postgres, ServerId, start, end, DatabaseFilter.All, 5, 1440, ct);
        Assert.NotEmpty(oneSeriesBefore);
        Assert.NotEmpty(onePointsBefore);
        var oneBefore = await MeasureAsync(c, DarlingTrendReader.FileIoSeriesSql, start, end, one, false, ct);
        var allBefore = await MeasureAsync(c, DarlingTrendReader.FileIoSeriesSql, start, end, DatabaseFilter.All, false, ct);
        Assert.True(oneBefore.Rows > 0 && oneBefore.Blocks > 0, "the plant should leave compressed chunks in the window");

        await ExecAsync(c, TimescaleSupport.EnableCompressionSql(TimescaleSupport.FileIoStatsTable), ct);
        Assert.True((await NewDrain(scratch.ConnectionString).RunFileIoDetailedAsync(ct)).Done >= 3);
        await ExecAsync(c, "ANALYZE file_io_stats", ct);

        var oneAfter = await MeasureAsync(c, DarlingTrendReader.FileIoSeriesSql, start, end, one, false, ct);
        var allAfter = await MeasureAsync(c, DarlingTrendReader.FileIoSeriesSql, start, end, DatabaseFilter.All, false, ct);
        var oneTrendAfter = await MeasureAsync(c, DarlingTrendReader.FileIoTrendSql, start, end, one, true, ct);
        Assert.True(oneAfter.Rows * 3 <= oneBefore.Rows,
            $"the one-database read decompressed {oneAfter.Rows} rows after the re-group, from {oneBefore.Rows}");
        Assert.True(oneAfter.Blocks * 3 <= oneBefore.Blocks,
            $"the one-database read read {oneAfter.Blocks} blocks of compressed chunks after the re-group, from {oneBefore.Blocks}");
        Assert.True(oneTrendAfter.Rows * 3 <= oneBefore.Rows,
            $"the one-database trend decompressed {oneTrendAfter.Rows} rows after the re-group, from {oneBefore.Rows}");
        Assert.True(allAfter.Rows <= allBefore.Rows, $"the all-databases read decompressed {allAfter.Rows} rows, from {allBefore.Rows}");
        Assert.True(allAfter.Blocks <= allBefore.Blocks * 1.2,
            $"the all-databases read read {allAfter.Blocks} blocks of compressed chunks after the re-group, from {allBefore.Blocks}");

        Assert.Equal(oneSeriesBefore, await DarlingTrendReader.GetFileIoSeriesAsync(postgres, ServerId, start, end, one, ct));
        Assert.Equal(onePointsBefore, await DarlingTrendReader.GetFileIoTrendAsync(postgres, ServerId, start, end, one, 5, 1440, ct));
        Assert.Equal(allSeriesBefore, await DarlingTrendReader.GetFileIoSeriesAsync(postgres, ServerId, start, end, DatabaseFilter.All, ct));
        Assert.Equal(allPointsBefore, await DarlingTrendReader.GetFileIoTrendAsync(postgres, ServerId, start, end, DatabaseFilter.All, 5, 1440, ct));
    }

    /// <summary>TEMPORARY (#11222): the numbers for the PR body.</summary>
    [Fact]
    public async Task Numbers()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c, start, end) = await BuildOldStoreAsync(ct);
        await using var scratchLease = scratch;
        await using var connectionLease = c;
        var one = DatabaseFilter.One(OneDatabase);
        var lines = new List<string>();
        async Task Report(string label)
        {
            foreach (var (name, sql, filter, trend) in new (string, string, DatabaseFilter, bool)[]
            {
                ("series-one", DarlingTrendReader.FileIoSeriesSql, one, false), ("series-all", DarlingTrendReader.FileIoSeriesSql, DatabaseFilter.All, false),
                ("trend-one", DarlingTrendReader.FileIoTrendSql, one, true), ("trend-all", DarlingTrendReader.FileIoTrendSql, DatabaseFilter.All, true),
            })
            {
                var m = await MeasureAsync(c, sql, start, end, filter, trend, ct);
                lines.Add(label + " " + name + " blocks=" + m.Blocks.ToString(CultureInfo.InvariantCulture) + " rows=" + m.Rows.ToString(CultureInfo.InvariantCulture));
            }

            var size = await CompressedBytesAsync(c, ct);
            lines.Add(label + " compressedBytes before=" + size.Before + " after=" + size.After);
        }

        await Report("OLD");
        await ExecAsync(c, TimescaleSupport.EnableCompressionSql(TimescaleSupport.FileIoStatsTable), ct);
        await NewDrain(scratch.ConnectionString).RunFileIoDetailedAsync(ct);
        await ExecAsync(c, "ANALYZE file_io_stats", ct);
        await Report("NEW");
        Assert.Fail("NUMBERS\n" + string.Join("\n[FAIL] ", lines));
    }
}
