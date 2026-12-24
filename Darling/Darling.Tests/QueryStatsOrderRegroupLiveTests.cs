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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11404: query_stats compresses in <c>query_hash, collection_time DESC</c> order, and the re-group drain rewrites the compressed chunks that
/// were compressed in the default order. Each test builds a store as every build before the change left it (query_stats a hypertable
/// compressed by <c>server_id</c> alone, in the default order), compresses its older chunks, and drives the settings and the drain the way the
/// service does.
/// </summary>
// #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another test's rows.
public sealed class QueryStatsOrderRegroupLiveTests
{
    private const int ServerId = -911_404;
    private const long PlentyOfDisk = 1L << 50;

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

    /// <summary>A store as every build before #11404 left it: query_stats a hypertable compressed by <c>server_id</c> in the default order, two and
    /// a half days of samples for 60 statements, the chunks older than a day compressed.</summary>
    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection)> BuildOldStoreAsync(CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        var c = new NpgsqlConnection(scratch.ConnectionString);
        var end = LiveClock.AnchoredEnd();
        try
        {
            await c.OpenAsync(ct);
            await PgMigrations.MigrateAsync(c, ct);
            Assert.SkipUnless(scratch.TimescaleEnabled, "TimescaleDB is not enabled on this cluster.");
            Assert.SkipUnless(
                await ScalarAsync<bool>(c, "SELECT to_regclass('timescaledb_information.hypertable_compression_settings') IS NOT NULL", ct),
                "this TimescaleDB has no timescaledb_information.hypertable_compression_settings (before 2.14.1).");
            await ExecAsync(c, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            await TimescaleSupport.ConvertToHypertablesAsync(c, null, ct);
            await ExecAsync(c, "ALTER TABLE query_stats SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id')", ct);

            await ExecAsync(c, @"
INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, creation_time,
    execution_count, min_worker_time, max_worker_time, min_grant_kb, max_grant_kb, min_spills, max_spills, query_text, query_text_digest, delta_execution_count)
SELECT 911_404_000_000_000 + s.k * 1000 + h.q, $2::timestamp - interval '1 minute' - s.k * interval '5 minutes', $1, 'scale', 'Db01',
       '0xQH' || lpad(h.q::text, 3, '0'), '0xPL' || lpad(h.q::text, 3, '0'), $2::timestamp - interval '5 days',
       100 + s.k, 10, 1000 + h.q, 1, 2, 0, h.q % 3, 'select ' || h.q, decode(lpad(h.q::text, 32, '0'), 'hex'), 5
FROM generate_series(0, 719) AS s (k)
CROSS JOIN generate_series(0, 59) AS h (q)", ct, ServerId, end);
            await ExecAsync(c, "SELECT compress_chunk(ch, if_not_compressed => true) FROM show_chunks('query_stats', older_than => $1::timestamp) AS ch", ct, end.AddDays(-1));
            await ExecAsync(c, "ANALYZE query_stats", ct);
        }
        catch
        {
            /* A skip or a failure after the mint never hands the store to the caller, so the helper drops it (the disposal guard). */
            await c.DisposeAsync();
            await scratch.DisposeAsync();
            throw;
        }

        return (scratch, c);
    }

    private static PerfmonRegroupDrain NewDrain(
        string connectionString, Func<StoreFreeSpace>? freeSpace, CapturingTestLogger? logger = null,
        Func<NpgsqlConnection, Microsoft.Extensions.Logging.ILogger?, int, CancellationToken, Task<TimescaleSupport.PerfmonRegroupRead>>? readCandidates = null) =>
        new(async token =>
            {
                var connection = new NpgsqlConnection(connectionString);
                await connection.OpenAsync(token);
                return connection;
            },
            logger, 30, TimeSpan.Zero, (_, _) => Task.CompletedTask, readQueryStatsCandidates: readCandidates, readStoreFreeSpace: freeSpace);

    /// <summary>A free figure of <paramref name="freeBytes"/>.</summary>
    private static Func<StoreFreeSpace> Free(long freeBytes) => () => StoreFreeSpace.FromBytes(freeBytes);

    /// <summary>The count written before <paramref name="phrase"/> in a run-over summary line.</summary>
    private static int CountBefore(string line, string phrase) =>
        int.Parse(Regex.Match(line, @"(\d+) " + Regex.Escape(phrase)).Groups[1].Value, CultureInfo.InvariantCulture);

    /// <summary>The hypertable's orderby as the settings view spells it: the columns in order, <c> DESC</c> after a descending one.</summary>
    private static Task<string> HypertableOrderByAsync(NpgsqlConnection c, CancellationToken ct) =>
        ScalarAsync<string>(c,
            @"SELECT string_agg(attname || CASE WHEN orderby_asc THEN '' ELSE ' DESC' END, ', ' ORDER BY orderby_column_index)
              FROM timescaledb_information.compression_settings
              WHERE hypertable_schema = 'collect' AND hypertable_name = 'query_stats' AND orderby_column_index IS NOT NULL", ct);

    private static Task<string> HypertableSegmentByAsync(NpgsqlConnection c, CancellationToken ct) =>
        ScalarAsync<string>(c,
            @"SELECT string_agg(attname, ', ' ORDER BY segmentby_column_index)
              FROM timescaledb_information.compression_settings
              WHERE hypertable_schema = 'collect' AND hypertable_name = 'query_stats' AND segmentby_column_index IS NOT NULL", ct);

    /// <summary>Each chunk with whether it is compressed and the orderby its own settings row carries (per-chunk view).</summary>
    private static async Task<List<(string Chunk, bool Compressed, string OrderBy)>> ChunksAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            @"SELECT format('%I.%I', ch.chunk_schema, ch.chunk_name), ch.is_compressed, coalesce(s.orderby, '')
              FROM timescaledb_information.chunks AS ch
              LEFT JOIN timescaledb_information.chunk_compression_settings AS s ON s.chunk = to_regclass(format('%I.%I', ch.chunk_schema, ch.chunk_name))
              WHERE ch.hypertable_schema = 'collect' AND ch.hypertable_name = 'query_stats'
              ORDER BY ch.range_start DESC", c);
        var chunks = new List<(string, bool, string)>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            chunks.Add((reader.GetString(0), reader.GetBoolean(1), reader.GetString(2)));
        }

        return chunks;
    }

    /// <summary>A hash of every row (its text form, in collection_id order): equal before and after a rewrite when no row changed.</summary>
    private static Task<string> RowHashAsync(NpgsqlConnection c, CancellationToken ct) =>
        ScalarAsync<string>(c, "SELECT count(*) || ':' || md5(string_agg(t::text, '|' ORDER BY t.collection_id)) FROM query_stats AS t", ct);

    /// <summary>
    /// A store compressed in the default order converges to <c>query_hash, collection_time DESC</c> with segmentby <c>server_id</c> through the
    /// statement the hourly pass issues, and the convergence read then reports the table converged, which is what makes the next pass issue no ALTER.
    /// </summary>
    [Fact]
    public async Task AStoreInTheDefaultOrder_ConvergesToQueryHashOrder_AndTheNextPassIssuesNoAlter()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c) = await BuildOldStoreAsync(ct);
        await using var scratchLease = scratch;
        await using var connectionLease = c;

        var before = await TimescaleSupport.ReadTablesNeedingCompressionEnableAsync(c, null, ct);
        Assert.NotNull(before);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsTable, before!);

        /* The same statement the service's hourly pass issues for this table. */
        await ExecAsync(c, TimescaleSupport.EnableCompressionSql(TimescaleSupport.QueryStatsTable), ct);
        Assert.Equal("query_hash, collection_time DESC", await HypertableOrderByAsync(c, ct));
        Assert.Equal("server_id", await HypertableSegmentByAsync(c, ct));

        var after = await TimescaleSupport.ReadTablesNeedingCompressionEnableAsync(c, null, ct);
        Assert.NotNull(after);
        Assert.Contains(TimescaleSupport.QueryStatsTable, after!);
    }

    /// <summary>
    /// Once the hypertable carries the new order the drain rewrites every compressed chunk that was compressed in the old one (rows unchanged), a
    /// second run does nothing, and the free figure is over the bar.
    /// </summary>
    [Fact]
    public async Task TheDrain_RecompressesEveryOldOrderChunk_KeepsEveryRow_AndAConvergedStoreHasNoCandidates()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c) = await BuildOldStoreAsync(ct);
        await using var scratchLease = scratch;
        await using var connectionLease = c;

        var before = await ChunksAsync(c, ct);
        var compressedBefore = before.Where(chunk => chunk.Compressed).ToList();
        Assert.NotEmpty(compressedBefore);
        Assert.All(compressedBefore, chunk => Assert.Equal("collection_time DESC", chunk.OrderBy));
        var rows = await RowHashAsync(c, ct);

        /* Before the hypertable carries the order, the gate is closed: a chunk compressed now would get the old order again. */
        var closed = await NewDrain(scratch.ConnectionString, Free(PlentyOfDisk)).RunQueryStatsDetailedAsync(ct);
        Assert.Equal(0, closed.Done);
        Assert.Equal(PerfmonRegroupRunEnd.Blocked, closed.End);

        await ExecAsync(c, TimescaleSupport.EnableCompressionSql(TimescaleSupport.QueryStatsTable), ct);
        var wanted = await ScalarAsync<string>(c,
            "SELECT orderby FROM timescaledb_information.hypertable_compression_settings WHERE hypertable = 'collect.query_stats'::regclass", ct);

        var first = await NewDrain(scratch.ConnectionString, Free(PlentyOfDisk)).RunQueryStatsDetailedAsync(ct);
        Assert.Equal(compressedBefore.Count, first.Done);
        var after = await ChunksAsync(c, ct);
        Assert.Equal(compressedBefore.Count, after.Count(chunk => chunk.Compressed));
        Assert.All(after.Where(chunk => chunk.Compressed), chunk =>
        {
            Assert.Equal(wanted, chunk.OrderBy);
            Assert.StartsWith("query_hash", chunk.OrderBy, StringComparison.Ordinal);
        });
        Assert.Equal(rows, await RowHashAsync(c, ct));

        var second = await NewDrain(scratch.ConnectionString, Free(PlentyOfDisk)).RunQueryStatsDetailedAsync(ct);
        Assert.Equal(0, second.Done);
        Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, second.End);
    }

    /// <summary>
    /// A chunk whose rewrite needs more room than the store volume has free is skipped with one Warning and stays compressed in the old order,
    /// and the skip is no failure (the run ends with every chunk skipped, not at the failure limit). The run's summary counts those skips apart from
    /// the busy and failed ones. A chunk whose uncompressed size the catalog cannot give is skipped too, and is logged at Information once per drain
    /// instance.
    /// </summary>
    [Fact]
    public async Task AFreeFigureUnderTheBar_SkipsTheChunk_LeavesItInTheOldOrder_AndLogsOneWarningPerChunk()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c) = await BuildOldStoreAsync(ct);
        await using var scratchLease = scratch;
        await using var connectionLease = c;
        await ExecAsync(c, TimescaleSupport.EnableCompressionSql(TimescaleSupport.QueryStatsTable), ct);
        var before = (await ChunksAsync(c, ct)).Where(chunk => chunk.Compressed).ToList();
        Assert.NotEmpty(before);

        /* Under the bar for any chunk: the headroom alone is a gibibyte. */
        var logger = new CapturingTestLogger();
        var run = await NewDrain(scratch.ConnectionString, Free(TimescaleSupport.QueryStatsRegroupFreeDiskHeadroomBytes - 1), logger).RunQueryStatsDetailedAsync(ct);

        Assert.Equal(0, run.Done);
        Assert.Equal(PerfmonRegroupRunEnd.AllSkipped, run.End);
        Assert.Equal(before, (await ChunksAsync(c, ct)).Where(chunk => chunk.Compressed).ToList());
        Assert.All(before, chunk => Assert.Equal("collection_time DESC", chunk.OrderBy));
        Assert.Equal(before.Count, logger.CountAtLevel(Microsoft.Extensions.Logging.LogLevel.Warning));
        Assert.Contains(logger.Lines, line => line.StartsWith("Warning:", StringComparison.Ordinal) && line.Contains(before[0].Chunk, StringComparison.Ordinal));

        /* The run's one Information line is its summary: every skip was for the free-disk bar, none for a busy lock or an error. */
        var summary = Assert.Single(logger.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal));
        Assert.Equal(before.Count, CountBefore(summary, "skipped for too little free disk"));
        Assert.Equal(0, CountBefore(summary, "skipped for a busy lock or an error"));

        /* A chunk the catalog has no size for cannot be checked against the bar: it is skipped, counted with the errors, and its Information line is written once. */
        const string unsized = "_timescaledb_internal._hyper_99999_1_chunk";
        var unsizedRead = new TimescaleSupport.PerfmonRegroupRead(
            TimescaleSupport.PerfmonRegroupReadStatus.Candidates,
            new[] { new TimescaleSupport.PerfmonRegroupCandidate(unsized, "server_id", TimescaleSupport.QueryStatsTable) }, null);
        var unsizedLogger = new CapturingTestLogger();
        var unsizedDrain = NewDrain(scratch.ConnectionString, Free(PlentyOfDisk), unsizedLogger, (_, _, _, _) => Task.FromResult(unsizedRead));
        for (var pass = 0; pass < 2; pass++)
        {
            var unsizedRun = await unsizedDrain.RunQueryStatsDetailedAsync(ct);
            Assert.Equal(0, unsizedRun.Done);
            Assert.Equal(PerfmonRegroupRunEnd.AllSkipped, unsizedRun.End);
            Assert.Single(unsizedLogger.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains(unsized, StringComparison.Ordinal));
        }

        var unsizedSummary = unsizedLogger.Lines.Last(line => line.StartsWith("Information:", StringComparison.Ordinal));
        Assert.Equal(0, CountBefore(unsizedSummary, "skipped for too little free disk"));
        Assert.Equal(1, CountBefore(unsizedSummary, "skipped for a busy lock or an error"));
    }

    /// <summary>
    /// A store whose free space is not known yet (the service has not run its first fleet pass) has no query_stats chunk touched and nothing logged at
    /// Information, so the once-per-process line stays for a store whose free space really cannot be read. That store (the delegate answers unreadable, or
    /// there is none) has no chunk touched either, with one Information line saying why per drain instance: a second run on the same instance (the next
    /// hourly pass) logs it at Debug.
    /// </summary>
    [Fact]
    public async Task AFreeFigureThatCannotBeRead_TouchesNoQueryStatsChunk()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c) = await BuildOldStoreAsync(ct);
        await using var scratchLease = scratch;
        await using var connectionLease = c;
        await ExecAsync(c, TimescaleSupport.EnableCompressionSql(TimescaleSupport.QueryStatsTable), ct);
        var before = await ChunksAsync(c, ct);

        var logger = new CapturingTestLogger();
        var reading = StoreFreeSpace.NotYetKnown;
        var drain = NewDrain(scratch.ConnectionString, () => reading, logger);
        var notYetKnown = await drain.RunQueryStatsDetailedAsync(ct);
        Assert.Equal(0, notYetKnown.Done);
        Assert.Equal(PerfmonRegroupRunEnd.Blocked, notYetKnown.End);
        Assert.Equal(0, logger.CountAtLevel(Microsoft.Extensions.Logging.LogLevel.Information));
        Assert.Equal(before, await ChunksAsync(c, ct));

        /* The same instance, once the service knows the volume and cannot read it. */
        reading = StoreFreeSpace.Unreadable;
        var unreadable = await drain.RunQueryStatsDetailedAsync(ct);
        Assert.Equal(0, unreadable.Done);
        Assert.Equal(PerfmonRegroupRunEnd.Blocked, unreadable.End);
        var again = await drain.RunQueryStatsDetailedAsync(ct);
        Assert.Equal(0, again.Done);
        Assert.Equal(PerfmonRegroupRunEnd.Blocked, again.End);
        Assert.Equal(1, logger.CountAtLevel(Microsoft.Extensions.Logging.LogLevel.Information));

        var noDelegate = await NewDrain(scratch.ConnectionString, null).RunQueryStatsDetailedAsync(ct);
        Assert.Equal(0, noDelegate.Done);
        Assert.Equal(PerfmonRegroupRunEnd.Blocked, noDelegate.End);
        Assert.Equal(before, await ChunksAsync(c, ct));
    }
}
