/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch databases through ScratchPostgres and never touches another test's rows. */

/// <summary>
/// #9965: get_query_heatmap keeps the newest cells, so it reads the newest bins first. #10243: the first read is the fewest bins that can answer the cap
/// (a bin holds seven cells at most), a slice that answers too few cells is read again over at least twice the bins, and the whole window is read only when
/// the next slice would span half of it or start inside it. The whole-window read (<c>boundTheRead: false</c>) is the oracle: the two replies must be the same text.
/// </summary>
public sealed class QueryHeatmapNewestBinsLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #9965 heat map tests.";
    private const int ServerId = -996501;
    private const string ServerName = "a9965-heatmap";
    private const int Bin = 5;

    private static DateTime NewEnd()
    {
        /* A whole hour three hours back: in the past for as_of, and aligned to every bin width these tests use. */
        var now = LiveClock.Now();
        var real = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        if (real < now)
        {
            now = real;
        }

        return new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-3);
    }

    private sealed record Store(ScratchPostgres Scratch, NpgsqlConnection Connection);

    private static async Task<Store> CreateStoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
            Assert.SkipWhen(!timescaleEnabled, "The live #9965 heat map tests need TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
            await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            return new Store(scratch, connection);
        }
        catch
        {
            await connection.DisposeAsync();
            await scratch.DisposeAsync();
            throw;
        }
    }

    private static async Task Exec(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// <paramref name="hashes"/> queries in every <paramref name="stepMinutes"/> step of [from, to), one sample a step, one minute into the step. Query k runs 1 + k
    /// times (the most-executed query of a cell is the highest k in it, with no ties) at 2 * 10^(k mod 4) ms an execution, so the queries land in four magnitude
    /// buckets and a step holds four cells.
    /// <para>The rows go in ordered by time, the order a collector writes them in, so a chunk's pages hold them in time order and the newest bins sit on its last
    /// few pages (#9965). Without the ORDER BY the planner chooses which series is the outer loop, and with the query series outside each query's rows fill their own
    /// pages: every row of the newest bins is then on a different page from the row before it, and an index scan counts a page for each row.</para>
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime from, DateTime to, int stepMinutes, int hashes, string database, CancellationToken ct, int textPad = 0)
    {
        await using var command = new NpgsqlCommand(
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, query_text,
                  delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, sample_interval_seconds)
              SELECT $5::bigint + row_number() OVER (ORDER BY x.t, k), x.t + INTERVAL '1 minute', $3, $4, $9,
                     '0xHM' || lpad(k::text, 3, '0'), '0xSH' || lpad(k::text, 3, '0'), 'SELECT ' || k || repeat('x', $10::int),
                     1 + k,
                     (1 + k) * (2 * pow(10, k % 4)::bigint * 1000),
                     (1 + k) * (2 * pow(10, k % 4)::bigint * 1000),
                     100, 1000, 300
              FROM generate_series($1::timestamp, $2::timestamp - ($6::int * INTERVAL '1 minute'), $6::int * INTERVAL '1 minute') AS x(t)
              CROSS JOIN generate_series(0, $7::int - 1) AS k
              ORDER BY x.t, k", connection);
        command.CommandTimeout = 300;
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next() + 1_000_000_000L);
        command.Parameters.AddWithValue(stepMinutes);
        command.Parameters.AddWithValue(hashes);
        command.Parameters.AddWithValue(0);
        command.Parameters.AddWithValue(database);
        command.Parameters.AddWithValue(textPad);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteAfterAsync(NpgsqlConnection connection, DateTime after, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time > $2", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(after, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand(
            $"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.QueryStatsIntervalHourlyView}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static string AsOf(DateTime naive) => DateTime.SpecifyKind(naive, DateTimeKind.Utc).ToString("o");

    private static Task<string> ToolAsync(NpgsqlDataSource pg, DateTime end, int hours, int bin, int limit, DatabaseFilter databases, bool bound, CancellationToken ct)
        => DarlingMcpQueryHeatmapTools.GetQueryHeatmap(pg, ServerName, hours, null, databases, bin, limit, AsOf(end), false, null, bound, ct);

    private static async Task<(DarlingQueryHeatmapReader.HeatmapRead Read, long Pages, long WholePages)> RoutedAsync(
        NpgsqlDataSource pg, RollupCoverage coverage, DateTime start, DateTime end, int bin, int cap, CancellationToken ct)
    {
        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), bin, cap, 80, ct);
        var sql = DarlingQueryHeatmapReader.BuildQueryHeatmapSql(HeatmapMetric.Duration);
        var pages = await PagesAsync(pg, sql, read.ReadFromUtc == start ? start : read.ReadFromUtc.AddTicks(-10), end, bin, cap, ct);
        var wholePages = await PagesAsync(pg, sql, start, end, bin, cap, ct);
        return (read, pages, wholePages);
    }

    private static async Task<long> PagesAsync(NpgsqlDataSource pg, string sql, DateTime start, DateTime end, int bin, int cap, CancellationToken ct)
    {
        await using var command = pg.CreateCommand("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql);
        DarlingMcpReadParameters.AddWindow(command, ServerId, start, end);
        command.Parameters.Add(DatabaseFilter.One(null).Parameter());
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bin });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cap });
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        using var doc = JsonDocument.Parse(json);
        return ExplainBuffers.DataPages(doc.RootElement[0].GetProperty("Plan").Clone());
    }

    private static JsonElement Root(string json)
    {
        Assert.False(McpHelpers.IsErrorEnvelope(json), json);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    private static async Task RunAsync(Func<Store, DateTime, CancellationToken, Task> body, CancellationToken ct)
    {
        var store = await CreateStoreAsync(ct);
        await using var scratch = store.Scratch;
        await using var connection = store.Connection;
        var bodySucceeded = false;
        try
        {
            await body(store, NewEnd(), ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// Every bin filled with four cells: the first slice is 6 bins (a cap of 41 over at most seven cells a bin), the newest of them empty, and holds 20 cells, short of
    /// the cap, so the read widens once to 19 bins (the 6 bins' density, half as many bins again: <see cref="DarlingQueryHeatmapReader.NextSliceBins"/>), which
    /// answers. The statements run over the slices only, and the reply is the whole-window reply.
    /// </summary>
    [Fact]
    public Task EveryBinFilled_ReadsOnlyTheNewestBins_AndTheReplyIsTheWholeWindowReply() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-167), end, Bin, hashes: 8, "Alpha", ct);
        await Exec(store.Connection, "ANALYZE collect.query_stats", ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var start = end.AddHours(-168);

        var routed = await RoutedAsync(pg, coverage, start, end, Bin, cap: 41, ct);
        Assert.Equal(2, routed.Read.Statements);
        Assert.Equal(end.AddMinutes(-90), routed.Read.ReadFromUtc);
        Assert.Equal(41, routed.Read.Rows.Count);
        Assert.True(routed.Pages * 10 < routed.WholePages, $"the slice read {routed.Pages} data pages, the whole window {routed.WholePages}");

        var bounded = await ToolAsync(pg, end, 168, Bin, 40, DatabaseFilter.One(null), bound: true, ct);
        var whole = await ToolAsync(pg, end, 168, Bin, 40, DatabaseFilter.One(null), bound: false, ct);
        Assert.Equal(whole, bounded);
        var reply = Root(bounded);
        Assert.True(reply.GetProperty("truncated").GetBoolean());
        Assert.True(reply.GetProperty("cell_count").GetInt32() > 0);
    }, TestContext.Current.CancellationToken);

    /// <summary>
    /// Empty bins fill the newest of the slice: a slice that found no cell is sized as if it had found one, so the second slice is the 369 bins (a cap of 41 over
    /// a 6-bin slice, half as many bins again), not the whole window, and it holds the cells and answers. The reply is the whole-window reply.
    /// </summary>
    [Fact]
    public Task EmptyBinsInTheSlice_WidenTheSliceByTheCapsWorthOfSlices_WithTheSameReply() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-167), end, Bin, hashes: 8, "Alpha", ct);
        await DeleteAfterAsync(store.Connection, end.AddMinutes(-190), ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var start = end.AddHours(-168);

        var routed = await RoutedAsync(pg, coverage, start, end, Bin, cap: 41, ct);
        Assert.Equal(2, routed.Read.Statements);
        Assert.Equal(end.AddMinutes(-1840), routed.Read.ReadFromUtc);
        Assert.Equal(41, routed.Read.Rows.Count);

        var bounded = await ToolAsync(pg, end, 168, Bin, 40, DatabaseFilter.One(null), bound: true, ct);
        var whole = await ToolAsync(pg, end, 168, Bin, 40, DatabaseFilter.One(null), bound: false, ct);
        Assert.Equal(whole, bounded);
        Assert.True(Root(bounded).GetProperty("cell_count").GetInt32() > 0);
    }, TestContext.Current.CancellationToken);

    /// <summary>A database filter that matches only old bins leaves the first slice empty: the read widens once, to the 369 bins that reach them (two statements), and the filtered reply is the whole-window reply.</summary>
    [Fact]
    public Task ADatabaseFilter_MatchingOnlyOldBins_WidensOnce_WithTheSameReply() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-167), end, Bin, hashes: 8, "Alpha", ct);
        await SeedAsync(store.Connection, end.AddHours(-30), end.AddHours(-20), Bin, hashes: 8, "Beta", ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var beta = DatabaseFilter.One("Beta");

        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, end.AddHours(-168), end, beta, Bin, 41, 80, ct);
        Assert.Equal(2, read.Statements);
        Assert.Equal(41, read.Rows.Count);

        var bounded = await ToolAsync(pg, end, 168, Bin, 40, beta, bound: true, ct);
        var whole = await ToolAsync(pg, end, 168, Bin, 40, beta, bound: false, ct);
        Assert.Equal(whole, bounded);
    }, TestContext.Current.CancellationToken);

    /// <summary>
    /// A database filter whose first slice cannot fill the cap reaches it in two statements. A rare filter (one, two or three cells a bin where another database
    /// holds four) cannot fill a cap of 41 from its first slice of 6 bins, the newest of them empty, which holds 5, 10 or 15 cells: the next slice is the bins that
    /// slice's own density says hold the cap, half as many again (74, 37 and 25 bins), where doubling the slice (6, 12, 24, 48 bins) needs four, three and three
    /// statements. A filter of four cells a bin cannot fill a cap of 71 from its first slice of 11 bins, which holds 40 cells, but twice those bins hold the cap at
    /// that density, so the next slice is the 22 bins that are twice the first, not the 30 that half as many bins again would read. The reply is the whole-window
    /// reply, texts included, and the tool's reply is the whole-window reply.
    /// </summary>
    [Theory]
    [InlineData(1, 41, 74)]
    [InlineData(2, 41, 37)]
    [InlineData(3, 41, 25)]
    [InlineData(4, 71, 22)]
    public Task ADatabaseFilterTheFirstSliceCannotFill_ReachesTheCapInTwoStatements_AndAnswersTheWholeWindowReply(int cellsPerBin, int cap, int widenedBins) => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-167), end, Bin, hashes: 8, "Alpha", ct);
        await SeedAsync(store.Connection, end.AddHours(-167), end, Bin, hashes: cellsPerBin, "Rare", ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var rare = DatabaseFilter.One("Rare");
        var start = end.AddHours(-168);

        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, rare, Bin, cap, 80, ct);
        Assert.Equal(2, read.Statements);
        Assert.Equal(end.AddMinutes(-(widenedBins - 1) * Bin), read.ReadFromUtc);
        Assert.Equal(cap, read.Rows.Count);

        var oracle = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, rare, Bin, cap, 80, boundTheRead: false, ct);
        Assert.Equal(1, oracle.Statements);
        Assert.Equal(oracle.Rows, read.Rows);

        Assert.Equal(
            await ToolAsync(pg, end, 168, Bin, cap - 1, rare, bound: false, ct),
            await ToolAsync(pg, end, 168, Bin, cap - 1, rare, bound: true, ct));
    }, TestContext.Current.CancellationToken);

    /// <summary>
    /// The slice after one that answered too few cells. Where twice its bins hold the cap at its own density, twice the bins (the 6 bins that found 21 cells of a
    /// cap of 41, the 15 bins that found 51 of 101). Where they do not, the bins its density says hold the cap, half as many again (the 6 bins that found 20, the
    /// 15 bins that found 50 or 23), and a slice that found nothing is sized as if it had found one cell, without overflowing.
    /// </summary>
    [Theory]
    [InlineData(6, 24, 41, 12)]
    [InlineData(6, 21, 41, 12)]
    [InlineData(6, 20, 41, 19)]
    [InlineData(6, 6, 41, 62)]
    [InlineData(6, 0, 41, 369)]
    [InlineData(15, 85, 101, 30)]
    [InlineData(15, 52, 101, 30)]
    [InlineData(15, 51, 101, 30)]
    [InlineData(15, 50, 101, 46)]
    [InlineData(15, 23, 101, 99)]
    [InlineData(1073741823, 0, 100000, int.MaxValue)]
    public void TheNextSlice_IsTwiceTheBinsWhereTheyHoldTheCap_ElseSizedByTheDensityOfTheLast(int bins, int cells, int limit, int expected)
        => Assert.Equal(expected, DarlingQueryHeatmapReader.NextSliceBins(bins, cells, limit));

    /// <summary>
    /// A slice that answers fewer cells than the cap is read again over a wider window and its cells are dropped, so it runs no whole-text lookup. Every bin filled
    /// with four cells whose statements run past a preview (200 characters after the start): a cap of 41 reads 6 bins (20 cells, dropped) and then 19 bins (answers),
    /// and the call runs one lookup statement, over the answering slice. The whole-window read runs one lookup too, and the replies are the same.
    /// </summary>
    [Fact]
    public Task ASliceThatIsDropped_RunsNoWholeTextLookup_AndTheDenseCallRunsOne() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-167), end, Bin, hashes: 8, "Alpha", ct, textPad: 200);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var start = end.AddHours(-168);

        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 41, 80, ct);
        Assert.Equal(2, read.Statements);
        Assert.Equal(end.AddMinutes(-90), read.ReadFromUtc);
        Assert.Equal(1, read.Lookups);
        Assert.Equal(41, read.Rows.Count);
        Assert.All(read.Rows, cell => Assert.StartsWith("SELECT ", cell.TopQueryText, StringComparison.Ordinal));

        var oracle = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 41, 80, boundTheRead: false, ct);
        Assert.Equal(1, oracle.Statements);
        Assert.Equal(1, oracle.Lookups);
        Assert.Equal(oracle.Rows, read.Rows);
    }, TestContext.Current.CancellationToken);

    /// <summary>
    /// A window the slices cannot fill is read whole once two slices in a row add no cell. 80 cells sit in the newest 20 bins of a 168-hour window at 5-minute bins (2,017 bins
    /// touched) and the cap is 101, the tool's default: the slices are 15 bins (56 cells), 30 (80 cells), 60 (80) and 120 (80), the last two add no cell, so the window is read
    /// whole as the 5th statement, where the half-window rule alone would read 240, 480 and 960 bins first (8 statements). The reply is the whole-window reply.
    /// </summary>
    [Fact]
    public Task AWindowTheSlicesCannotFill_IsReadWhole_AfterTwoSlicesThatAddNoCell() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddMinutes(-100), end, Bin, hashes: 8, "Alpha", ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var start = end.AddHours(-168);

        var slices = new List<int>();
        var hooks = new DarlingQueryHeatmapReader.HeatmapReadHooks(AfterShortSlice: statements =>
        {
            slices.Add(statements);
            return Task.CompletedTask;
        });
        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 101, 80, boundTheRead: true, hooks, ct);
        Assert.Equal(new[] { 1, 2, 3, 4 }, slices);
        Assert.Equal(5, read.Statements);
        Assert.Equal(start, read.ReadFromUtc);
        Assert.Equal(80, read.Rows.Count);

        var oracle = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 101, 80, boundTheRead: false, ct);
        Assert.Equal(1, oracle.Statements);
        Assert.Equal(oracle.Rows, read.Rows);
        Assert.Equal(
            await ToolAsync(pg, end, 168, Bin, 100, DatabaseFilter.One(null), bound: false, ct),
            await ToolAsync(pg, end, 168, Bin, 100, DatabaseFilter.One(null), bound: true, ct));
    }, TestContext.Current.CancellationToken);

    /// <summary>
    /// A slice that adds a cell does not count against the read. The newest 14 bins hold 56 cells and one more cell sits in each of the next six slices, 100, 200, 400, 800,
    /// 1,600 and 3,200 minutes back: the slices are 15, 30, 60, 120, 240, 480 and 960 bins, each with one cell more than the one before, and the next, 1,920 bins, spans more than
    /// half of the 2,017 bins the window touches, so the window is read whole as the 8th statement. The reply is the whole-window reply.
    /// </summary>
    [Fact]
    public Task AWindowTheSlicesCannotFill_IsReadWhole_OnceTheNextSliceSpansHalfOfIt_WhereEverySliceAddsACell() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddMinutes(-70), end, Bin, hashes: 8, "Alpha", ct);
        foreach (var minutesBack in new[] { 100, 200, 400, 800, 1600, 3200 })
        {
            await SeedAsync(store.Connection, end.AddMinutes(-minutesBack), end.AddMinutes(-minutesBack + Bin), Bin, hashes: 1, "Alpha", ct);
        }

        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var start = end.AddHours(-168);

        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 101, 80, ct);
        Assert.Equal(8, read.Statements);
        Assert.Equal(start, read.ReadFromUtc);
        Assert.Equal(62, read.Rows.Count);

        var oracle = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 101, 80, boundTheRead: false, ct);
        Assert.Equal(1, oracle.Statements);
        Assert.Equal(oracle.Rows, read.Rows);
        Assert.Equal(
            await ToolAsync(pg, end, 168, Bin, 100, DatabaseFilter.One(null), bound: false, ct),
            await ToolAsync(pg, end, 168, Bin, 100, DatabaseFilter.One(null), bound: true, ct));
    }, TestContext.Current.CancellationToken);

    /// <summary>A slice spans half the window when twice its bins reach the bins the window touches: a window of 2,017 bins at 1,009 bins and over, not at 1,008.</summary>
    [Theory]
    [InlineData(1008, false)]
    [InlineData(1009, true)]
    [InlineData(2016, true)]
    [InlineData(1, false)]
    public void ASlice_SpansHalfTheWindow_WhenTwiceItsBinsReachTheBinsTheWindowTouches(int bins, bool expected)
    {
        var end = new DateTime(2026, 11, 27, 13, 0, 0, DateTimeKind.Unspecified);
        Assert.Equal(expected, DarlingQueryHeatmapReader.SliceSpansHalfTheWindow(end.AddHours(-168), end, Bin, bins));
    }

    /// <summary>
    /// A window that holds no more bins than three first slices is read whole, and one bin more is read by slices. A cap of 41 makes the first slice 6 bins, so a window that
    /// touches 18 bins is read whole and one that touches 19 bins is sliced.
    /// </summary>
    [Theory]
    [InlineData(1, false)]
    [InlineData(18, false)]
    [InlineData(19, true)]
    [InlineData(20, true)]
    public void AWindowOfThreeFirstSlices_IsReadWhole_AndOneBinMoreIsSliced(int windowBins, bool sliced)
    {
        var end = new DateTime(2026, 11, 27, 13, 0, 0, DateTimeKind.Unspecified);
        Assert.Equal(6, DarlingQueryHeatmapReader.FirstSliceBins(41));
        Assert.Equal(sliced, DarlingQueryHeatmapReader.SliceBeforeTheWhole(end.AddMinutes(-Bin * (windowBins - 1)), end, Bin, 41));
    }

    /// <summary>
    /// The bounded read is the whole-window read at the bin widths the other tests do not use: 5 minutes (the raw route), 7 minutes (a width that does not divide the
    /// hour, so the bins sit on the epoch origin and not on the hour) and 70 minutes (the hourly rollup route at a width that is not a whole number of hours). The
    /// cap is one the first slice cannot fill, so the read is sliced, and the rows and the tool's reply equal the whole-window read's.
    /// </summary>
    [Theory]
    [InlineData(5, false)]
    [InlineData(7, false)]
    [InlineData(70, true)]
    public Task TheBoundedRead_EqualsTheWholeWindowRead_AtBinWidthsOffTheHour(int bin, bool rollup) => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-60), end.AddHours(1), 5, hashes: 8, "Alpha", ct);
        await RefreshAsync(store.Connection, end.AddHours(-61), end, ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var windowEnd = end.AddMinutes(30);
        var start = windowEnd.AddHours(-48);

        var bounded = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, windowEnd, DatabaseFilter.One(null), bin, 21, 80, ct);
        Assert.Equal(rollup ? DarlingQueryHeatmapReader.SourceHourlyRollup : DarlingQueryHeatmapReader.SourceRaw, bounded.Source);
        Assert.True(bounded.Statements >= 2, $"{bounded.Statements} statements");
        Assert.True(bounded.ReadFromUtc > start);
        Assert.Equal(21, bounded.Rows.Count);

        var oracle = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, windowEnd, DatabaseFilter.One(null), bin, 21, 80, boundTheRead: false, ct);
        Assert.Equal(1, oracle.Statements);
        Assert.Equal(oracle.Rows, bounded.Rows);
        Assert.Equal(
            await ToolAsync(pg, windowEnd, 48, bin, 20, DatabaseFilter.One(null), bound: false, ct),
            await ToolAsync(pg, windowEnd, 48, bin, 20, DatabaseFilter.One(null), bound: true, ct));
    }, TestContext.Current.CancellationToken);

    private static async Task AssertNoOpenTransactionAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var open = new NpgsqlCommand(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND state LIKE 'idle in transaction%'", connection);
        Assert.Equal(0L, (long)(await open.ExecuteScalarAsync(ct))!);
    }

    /// <summary>
    /// A cancel between two slices stops the read: it propagates as an <see cref="OperationCanceledException"/> before the next slice opens a connection, and no
    /// session of the store is left idle in a transaction. The cancel comes from the hook the reader calls after a slice that answered too few cells.
    /// </summary>
    [Fact]
    public Task ACancelBetweenTwoSlices_PropagatesOperationCanceled_AndLeavesNoOpenTransaction() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-167), end, Bin, hashes: 8, "Alpha", ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var slicesRead = 0;
        var hooks = new DarlingQueryHeatmapReader.HeatmapReadHooks(AfterShortSlice: statements =>
        {
            slicesRead = statements;
            cancel.Cancel();
            return Task.CompletedTask;
        });

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, end.AddHours(-168), end, DatabaseFilter.One(null), Bin, 41, 80, boundTheRead: true, hooks, cancel.Token));
        Assert.Equal(1, slicesRead);
        await AssertNoOpenTransactionAsync(store.Connection, ct);
    }, TestContext.Current.CancellationToken);

    /// <summary>
    /// A cancel inside a slice, after the step's plan statement ran on its transaction and before its raw statement runs, stops the read with an
    /// <see cref="OperationCanceledException"/> and leaves no session of the store idle in a transaction. A cap of 500 makes the first slice six hours of bins,
    /// which hold whole hours, so the plan statement is the transaction's first statement; the step is the first slice, so it is the only one the hook sees.
    /// </summary>
    [Fact]
    public Task ACancelInsideASlice_PropagatesOperationCanceled_AndLeavesNoOpenTransaction() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-167), end, Bin, hashes: 8, "Alpha", ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var steps = 0;
        var hooks = new DarlingQueryHeatmapReader.HeatmapReadHooks(AfterPlan: () =>
        {
            steps++;
            cancel.Cancel();
            return Task.CompletedTask;
        });

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, end.AddHours(-168), end, DatabaseFilter.One(null), Bin, 500, 80, boundTheRead: true, hooks, cancel.Token));
        Assert.Equal(1, steps);
        await AssertNoOpenTransactionAsync(store.Connection, ct);
    }, TestContext.Current.CancellationToken);

    /// <summary>
    /// A cancel inside the whole-text lookup, after the step read its cells and before the lookup statement runs, stops the read with an
    /// <see cref="OperationCanceledException"/> and leaves no session of the store idle in a transaction. The statements run past a preview, so the answering slice runs the lookup.
    /// </summary>
    [Fact]
    public Task ACancelInsideTheWholeTextLookup_PropagatesOperationCanceled_AndLeavesNoOpenTransaction() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-167), end, Bin, hashes: 8, "Alpha", ct, textPad: 200);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var lookups = 0;
        var hooks = new DarlingQueryHeatmapReader.HeatmapReadHooks(BeforeLookup: () =>
        {
            lookups++;
            cancel.Cancel();
            return Task.CompletedTask;
        });

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, end.AddHours(-168), end, DatabaseFilter.One(null), Bin, 41, 80, boundTheRead: true, hooks, cancel.Token));
        Assert.Equal(1, lookups);
        await AssertNoOpenTransactionAsync(store.Connection, ct);
    }, TestContext.Current.CancellationToken);

    /// <summary>
    /// Waits until a session of the store waits on a lock held by the backend <paramref name="blockerPid"/>. The wait ends when the condition holds or when the test's
    /// token is cancelled; <see cref="TestWait.UntilAsync(Func{Task{bool}}, string, TimeSpan, CancellationToken)"/> names the wait and sets the ceiling a session that never
    /// waits fails at.
    /// </summary>
    private static Task WaitForSessionBlockedByAsync(NpgsqlConnection connection, int blockerPid, CancellationToken ct) => TestWait.UntilAsync(
        async () =>
        {
            await using var blocked = new NpgsqlCommand(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND $1 = ANY (pg_blocking_pids(pid))", connection);
            blocked.Parameters.Add(new NpgsqlParameter<int> { TypedValue = blockerPid });
            return (long)(await blocked.ExecuteScalarAsync(ct))! > 0;
        },
        "a session of the store waiting on a lock the second connection holds",
        TimeSpan.FromSeconds(30),
        ct);

    /// <summary>
    /// A cancel while the server works on a statement stops the read: a second connection holds an exclusive lock on the raw table, the step's statement waits on it
    /// (pg_stat_activity shows the wait, so the cancel reaches a statement that is running on the server), and the cancel ends the read with an
    /// <see cref="OperationCanceledException"/>. Once the second connection lets go, no session of the store is left idle in a transaction.
    /// </summary>
    [Fact]
    public Task ACancelWhileTheServerWorksOnAStatement_PropagatesOperationCanceled_AndLeavesNoOpenTransaction() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-167), end, Bin, hashes: 8, "Alpha", ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(ct);

        await using var holder = new NpgsqlConnection(store.Scratch.ConnectionString);
        await holder.OpenAsync(ct);
        await using var lockTransaction = await holder.BeginTransactionAsync(ct);
        await using (var lockTable = new NpgsqlCommand("LOCK TABLE collect.query_stats IN ACCESS EXCLUSIVE MODE", holder, lockTransaction))
        {
            await lockTable.ExecuteNonQueryAsync(ct);
        }

        var read = DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, end.AddHours(-168), end, DatabaseFilter.One(null), Bin, 41, 80, cancel.Token);
        try
        {
            await WaitForSessionBlockedByAsync(store.Connection, holder.ProcessID, ct);
            cancel.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read);
        }
        finally
        {
            cancel.Cancel();
            await lockTransaction.RollbackAsync(ct);
        }

        await AssertNoOpenTransactionAsync(store.Connection, ct);
    }, TestContext.Current.CancellationToken);

    /// <summary>The hourly rollup route at 60-minute bins: every bin filled with four cells, a first slice of 3 bins holds 12 cells, and twice those bins hold the cap, so it widens once to 6 bins, and the reply is the whole-window reply.</summary>
    [Fact]
    public Task RollupRoute_EveryBinFilled_WidensOnce_AndTheReplyIsTheWholeWindowReply() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-60), end.AddHours(1), 60, hashes: 8, "Alpha", ct);
        await RefreshAsync(store.Connection, end.AddHours(-61), end, ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var windowEnd = end.AddMinutes(30);

        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, windowEnd.AddHours(-48), windowEnd, DatabaseFilter.One(null), 60, 21, 80, ct);
        Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, read.Source);
        Assert.Equal(2, read.Statements);
        Assert.Equal(end.AddHours(-5), read.ReadFromUtc);

        var bounded = await ToolAsync(pg, windowEnd, 48, 60, 20, DatabaseFilter.One(null), bound: true, ct);
        var whole = await ToolAsync(pg, windowEnd, 48, 60, 20, DatabaseFilter.One(null), bound: false, ct);
        Assert.Equal(whole, bounded);
        var reply = Root(bounded);
        Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, reply.GetProperty("source").GetString());
        Assert.True(reply.GetProperty("truncated").GetBoolean());
    }, TestContext.Current.CancellationToken);

    /// <summary>The rollup route with empty hours in the slice: a first slice of 3 bins that found no cell is followed by a slice that would start before the window (95 bins over a window of 48), so the window is read whole (two statements), and the reply is the whole-window reply.</summary>
    [Fact]
    public Task RollupRoute_EmptyBinsInTheSlice_ReadTheWindowWhole_WithTheSameReply() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-60), end.AddHours(1), 60, hashes: 8, "Alpha", ct);
        await DeleteAfterAsync(store.Connection, end.AddHours(-19), ct);
        await RefreshAsync(store.Connection, end.AddHours(-61), end, ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var windowEnd = end.AddMinutes(30);

        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, windowEnd.AddHours(-48), windowEnd, DatabaseFilter.One(null), 60, 21, 80, ct);
        Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, read.Source);
        Assert.Equal(2, read.Statements);
        Assert.Equal(windowEnd.AddHours(-48), read.ReadFromUtc);

        var bounded = await ToolAsync(pg, windowEnd, 48, 60, 20, DatabaseFilter.One(null), bound: true, ct);
        var whole = await ToolAsync(pg, windowEnd, 48, 60, 20, DatabaseFilter.One(null), bound: false, ct);
        Assert.Equal(whole, bounded);
        Assert.True(Root(bounded).GetProperty("cell_count").GetInt32() > 0);
    }, TestContext.Current.CancellationToken);

    /// <summary>
    /// The loops of the scans on the statement's text probes in the EXPLAIN ANALYZE of the rollup statement over (<paramref name="start"/>, <paramref name="end"/>]: the
    /// probes read <c>query_stats</c> under the alias <c>q</c> (<c>q_1</c>, <c>q_2</c> on its chunks), the other arms read it under its own name. A probe that is
    /// never executed has 0 loops.
    /// </summary>
    private static async Task<long> ProbeLoopsAsync(
        NpgsqlDataSource pg, string sql, DateTime hourlyFrom, DateTime hourlyTo, DateTime start, DateTime end, int bin, int cap, CancellationToken ct)
    {
        await using var command = pg.CreateCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + sql);
        DarlingMcpReadParameters.AddWindow(command, ServerId, start, end);
        command.Parameters.Add(DatabaseFilter.One(null).Parameter());
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bin });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cap });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = hourlyFrom, NpgsqlDbType = NpgsqlDbType.Timestamp });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = hourlyTo, NpgsqlDbType = NpgsqlDbType.Timestamp });
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        using var doc = JsonDocument.Parse(json);
        return ProbeLoops(doc.RootElement[0].GetProperty("Plan"));
    }

    private static long ProbeLoops(JsonElement node)
    {
        var loops = 0L;
        if (node.TryGetProperty("Alias", out var alias) && node.TryGetProperty("Actual Loops", out var own))
        {
            var name = alias.GetString() ?? "";
            if (name == "q" || (name.StartsWith("q_", StringComparison.Ordinal) && int.TryParse(name.AsSpan(2), out _)))
            {
                loops += own.GetInt64();
            }
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                loops += ProbeLoops(child);
            }
        }

        return loops;
    }

    /// <summary>
    /// The rollup route's text probes. A slice that answers fewer cells than the cap is read again over a wider window, so its statement runs no probe; a slice that answers
    /// the cap runs them; the read that is never read again runs them whatever it answers. The window holds about 190 cells (hourly bins of four), so a cap of 500 is
    /// not reached and a cap of 21 is.
    /// </summary>
    [Fact]
    public Task ARollupSliceThatAnswersFewerCellsThanTheCap_RunsNoTextProbe() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-60), end.AddHours(1), 60, hashes: 8, "Alpha", ct);
        await RefreshAsync(store.Connection, end.AddHours(-61), end, ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var windowEnd = end.AddMinutes(30);
        var start = windowEnd.AddHours(-48);
        var plan = DarlingQueryHeatmapReader.PlanRollup(coverage, HeatmapMetric.Duration, 60, start, windowEnd);
        Assert.NotNull(plan);
        var slice = DarlingQueryHeatmapReader.BuildQueryHeatmapRollupSql(HeatmapMetric.Duration, plan!.HourlyRelation, shortAnswerReadsNoText: true);
        var lastRead = DarlingQueryHeatmapReader.BuildQueryHeatmapRollupSql(HeatmapMetric.Duration, plan.HourlyRelation);

        Assert.Equal(0, await ProbeLoopsAsync(pg, slice, plan.FromUtc, plan.ToUtc, start, windowEnd, 60, 500, ct));
        Assert.True(await ProbeLoopsAsync(pg, slice, plan.FromUtc, plan.ToUtc, start, windowEnd, 60, 21, ct) >= 21);
        Assert.True(await ProbeLoopsAsync(pg, lastRead, plan.FromUtc, plan.ToUtc, start, windowEnd, 60, 500, ct) > 0);
    }, TestContext.Current.CancellationToken);

    /// <summary>
    /// The routed read passes the short-answer gate to the rollup slices it reads again, which a test of the statement alone cannot tell. Every bin filled with four cells
    /// at 60-minute bins and a cap of 21: the first slice (3 bins, 12 cells) answers fewer cells than the cap and none of its cells comes back with a text, so it probed no
    /// text; the second slice (6 bins) answers the cap and every one of its cells comes back with a text. The reply is the whole-window reply.
    /// </summary>
    [Fact]
    public Task TheRoutedRollupRead_ASliceThatAnswersFewerCellsThanTheCap_ProbesNoText_AndTheAnsweringSliceProbesEveryCell() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-60), end.AddHours(1), 60, hashes: 8, "Alpha", ct);
        await RefreshAsync(store.Connection, end.AddHours(-61), end, ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var windowEnd = end.AddMinutes(30);
        var start = windowEnd.AddHours(-48);

        var steps = new List<(int, int)>();
        var hooks = new DarlingQueryHeatmapReader.HeatmapReadHooks(AfterRollupStep: (cells, withText) =>
        {
            steps.Add((cells, withText));
            return Task.CompletedTask;
        });
        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, windowEnd, DatabaseFilter.One(null), 60, 21, 80, boundTheRead: true, hooks, ct);
        Assert.Equal(DarlingQueryHeatmapReader.SourceHourlyRollup, read.Source);
        Assert.Equal(2, read.Statements);
        Assert.Equal(new[] { (12, 0), (21, 21) }, steps.ToArray());

        var oracle = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, windowEnd, DatabaseFilter.One(null), 60, 21, 80, boundTheRead: false, ct);
        Assert.Equal(1, oracle.Statements);
        Assert.Equal(oracle.Rows, read.Rows);
    }, TestContext.Current.CancellationToken);

    /// <summary>
    /// A slice that adds a cell resets the count of slices in a row that add none. 56 cells sit in the newest 14 bins of a 168-hour window at 5-minute bins and single cells
    /// sit 100, 450 and 1,500 minutes back, so the slices at a cap of 101 (15, 30, 60, 120, 240, 480 and 960 bins) answer 56, 57, 57, 58, 58, 59 and 59 cells: no slice follows
    /// two that added none, and the window is read whole as the 8th statement, once the next slice would span half of it. A count that never reset would reach two at the
    /// 5th slice and read the window whole as the 6th statement. The reply is the whole-window reply.
    /// </summary>
    [Fact]
    public Task AWindowTheSlicesCannotFill_KeepsSlicing_WhenASliceThatAddsACellFollowsOneThatAddedNone() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddMinutes(-70), end, Bin, hashes: 8, "Alpha", ct);
        foreach (var minutesBack in new[] { 100, 450, 1500 })
        {
            await SeedAsync(store.Connection, end.AddMinutes(-minutesBack), end.AddMinutes(-minutesBack + Bin), Bin, hashes: 1, "Alpha", ct);
        }

        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var start = end.AddHours(-168);

        var slices = new List<int>();
        var hooks = new DarlingQueryHeatmapReader.HeatmapReadHooks(AfterShortSlice: statements =>
        {
            slices.Add(statements);
            return Task.CompletedTask;
        });
        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 101, 80, boundTheRead: true, hooks, ct);
        Assert.Equal(new[] { 1, 2, 3, 4, 5, 6, 7 }, slices);
        Assert.Equal(8, read.Statements);
        Assert.Equal(start, read.ReadFromUtc);
        Assert.Equal(59, read.Rows.Count);

        var oracle = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 101, 80, boundTheRead: false, ct);
        Assert.Equal(1, oracle.Statements);
        Assert.Equal(oracle.Rows, read.Rows);
    }, TestContext.Current.CancellationToken);

    /// <summary>
    /// Two slices in a row that add no cell end the slicing. 56 cells sit in the newest 14 bins of a 168-hour window at 5-minute bins and a single cell sits 450 minutes
    /// back, which the first three slices (15, 30 and 60 bins) at a cap of 101 do not reach: they answer 56, 56 and 56 cells, so the third follows one that added none, and the
    /// window is read whole as the 4th statement and answers the older cell too. A count of three slices in a row would read the 120-bin slice that finds the older cell
    /// and go on to the 8th statement, and a count of one would stop after the 2nd slice. The reply is the whole-window reply.
    /// </summary>
    [Fact]
    public Task AWindowTheSlicesCannotFill_IsReadWhole_AfterTwoSlicesInARowThatAddNoCell() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddMinutes(-70), end, Bin, hashes: 8, "Alpha", ct);
        await SeedAsync(store.Connection, end.AddMinutes(-450), end.AddMinutes(-450 + Bin), Bin, hashes: 1, "Alpha", ct);

        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var start = end.AddHours(-168);

        var slices = new List<int>();
        var hooks = new DarlingQueryHeatmapReader.HeatmapReadHooks(AfterShortSlice: statements =>
        {
            slices.Add(statements);
            return Task.CompletedTask;
        });
        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 101, 80, boundTheRead: true, hooks, ct);
        Assert.Equal(new[] { 1, 2, 3 }, slices);
        Assert.Equal(4, read.Statements);
        Assert.Equal(start, read.ReadFromUtc);
        Assert.Equal(57, read.Rows.Count);

        var oracle = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 101, 80, boundTheRead: false, ct);
        Assert.Equal(1, oracle.Statements);
        Assert.Equal(oracle.Rows, read.Rows);
    }, TestContext.Current.CancellationToken);

    /// <summary>Five bins of four cells (20 cells). A cap of exactly 20 is not truncated, a cap of 19 is, with the partial oldest column dropped, and each reply is the whole-window reply.</summary>
    [Fact]
    public Task TheCapEdge_ExactlyLimitCells_IsNotTruncated_AndOneMoreIs() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddMinutes(-25), end, Bin, hashes: 4, "Alpha", ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;

        foreach (var limit in new[] { 20, 19, 21 })
        {
            var bounded = await ToolAsync(pg, end, 168, Bin, limit, DatabaseFilter.One(null), bound: true, ct);
            var whole = await ToolAsync(pg, end, 168, Bin, limit, DatabaseFilter.One(null), bound: false, ct);
            Assert.Equal(whole, bounded);
        }

        var exact = Root(await ToolAsync(pg, end, 168, Bin, 20, DatabaseFilter.One(null), bound: true, ct));
        Assert.False(exact.GetProperty("truncated").GetBoolean());
        Assert.Equal(20, exact.GetProperty("cell_count").GetInt32());

        var over = Root(await ToolAsync(pg, end, 168, Bin, 19, DatabaseFilter.One(null), bound: true, ct));
        Assert.True(over.GetProperty("truncated").GetBoolean());
        Assert.Equal(16, over.GetProperty("cell_count").GetInt32());
    }, TestContext.Current.CancellationToken);

    /// <summary>A window that starts inside the newest bins is read whole, in one statement, with no slice.</summary>
    [Fact]
    public Task AWindowStartingInsideTheSlice_IsReadWhole_InOneStatement() => RunAsync(async (store, end, ct) =>
    {
        await SeedAsync(store.Connection, end.AddHours(-3), end, Bin, hashes: 8, "Alpha", ct);
        var pg = NpgsqlDataSource.Create(store.Scratch.ConnectionString);
        await using var _ = pg;
        var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(pg, ct);
        var start = end.AddHours(-2);

        var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
            pg, coverage, ServerId, HeatmapMetric.Duration, start, end, DatabaseFilter.One(null), Bin, 500, 80, ct);
        Assert.Equal(1, read.Statements);
        Assert.Equal(start, read.ReadFromUtc);

        Assert.Equal(
            await ToolAsync(pg, end, 2, Bin, 499, DatabaseFilter.One(null), bound: false, ct),
            await ToolAsync(pg, end, 2, Bin, 499, DatabaseFilter.One(null), bound: true, ct));
    }, TestContext.Current.CancellationToken);

    /// <summary>The slice boundary sits on the bin edge of the epoch origin, for a bin width that does not divide the hour.</summary>
    [Theory]
    [InlineData(5)]
    [InlineData(7)]
    [InlineData(70)]
    [InlineData(1440)]
    public void TheSliceFloor_IsABinEdgeOnTheEpochOrigin(int bin)
    {
        var end = new DateTime(2026, 11, 27, 13, 17, 41, DateTimeKind.Unspecified);
        var start = end.AddDays(-400);
        var floor = DarlingQueryHeatmapReader.NewestBinsFloor(start, end, bin, 30);
        Assert.NotNull(floor);
        var sinceEpoch = (floor!.Value - new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Unspecified)).Ticks;
        Assert.Equal(0, sinceEpoch % TimeSpan.FromMinutes(bin).Ticks);
        Assert.True(floor.Value <= end);
        Assert.Equal(29, (long)Math.Floor((end - floor.Value).TotalMinutes / bin));

        Assert.Null(DarlingQueryHeatmapReader.NewestBinsFloor(end.AddMinutes(-bin * 3), end, bin, 30));
        Assert.Null(DarlingQueryHeatmapReader.NewestBinsFloor(start, end, bin, 0));
    }
}
