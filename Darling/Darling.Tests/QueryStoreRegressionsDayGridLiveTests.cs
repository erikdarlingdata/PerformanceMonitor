/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11220: the regressions read's high live ranges start at the next UTC midnight, and not an interval's length before it, where no
/// interval can straddle a midnight (<see cref="QueryStoreIntervalWide.ResolveEdgeMarginSpanAndGridAsync"/>). The day partition before
/// the midnight is then left out. The start is kept only where the server's own rows show the grid
/// (<see cref="QueryStoreRegressionBaseline.ShowsUtcDayGridAsync"/>: the interval starts of the rows the raised range reads sit a whole number of
/// lengths after UTC midnight). On a store whose intervals sit on the day grid the answer is the answer of the margin's range, and on one whose
/// intervals do not (a row that began before a midnight and ended after it) the margin stays and that row stays in the answer, whether the
/// lengths differ or every length is the one that divides a day but the starts sit at half past the hour.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres (inside SeedAsync) and works entirely inside it. */
public sealed class QueryStoreRegressionsDayGridLiveTests
{
    private const int ServerId = 9606;
    private const string Db = "qsPartial";

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the #11220 live tests.";

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One health capture every six hours from three days before the read's baseline to a day past its end, for each database
    /// named in <paramref name="databases"/> with the length it reports. NULL reports a NULL length. The wide table holds a row for each
    /// database, so a NULL or zero length counts against the trust (a database with no wide rows is ignored).</summary>
    private static async Task SeedHealthAsync(QueryStoreRegressionsRecentPartialDayLiveTests.Store s, (string Database, string? Length)[] databases, CancellationToken ct)
    {
        await ExecAsync(s.Connection, $"DELETE FROM collect.query_store_health WHERE server_id = {ServerId}", ct);
        await ExecAsync(s.Connection, $"DELETE FROM collect.query_store_interval_wide WHERE server_id = {ServerId}", ct);
        foreach (var (database, length) in databases)
        {
            await ExecAsync(s.Connection, $@"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
SELECT 1000 * ascii(substr('{database}', 1, 1)) + row_number() OVER (), c.c, {ServerId}, 'qspartial', '{database}', {length ?? "NULL"}
FROM generate_series(TIMESTAMP '{s.BaselineStart.AddDays(-3):yyyy-MM-dd HH:mm}', TIMESTAMP '{s.Now.AddDays(1):yyyy-MM-dd HH:mm}', interval '6 hours') AS c(c);
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 query_hash, query_plan_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes,
 avg_physical_io_reads, avg_rowcount, runtime_stats_interval_id, interval_start_time_utc)
VALUES (TIMESTAMP '{s.Start:yyyy-MM-dd HH:mm:ss}', {ServerId}, '{database}', 1, 1, 'Regular', TIMESTAMP '{s.Start.AddHours(-2):yyyy-MM-dd HH:mm:ss}',
        TIMESTAMP '{s.Start.AddHours(-1):yyyy-MM-dd HH:mm:ss}', 'qh', 'ph', 1, 1, 1, 0, 0, 0, 0, 1, date_trunc('hour', TIMESTAMP '{s.Start.AddHours(-2):yyyy-MM-dd HH:mm:ss}'));", ct);
        }
    }

    /// <summary>One wide row per interval slot of <paramref name="intervalMinutes"/> from ten days before day 0 to the store's now, the slots
    /// starting <paramref name="offsetMinutes"/> past the hour boundary. The row's interval start is its slot, or NULL when
    /// <paramref name="nullStart"/> (a row from before the column existed). These are the rows the raised ranges' grid check reads.</summary>
    private static async Task SeedWideSlotsAsync(QueryStoreRegressionsRecentPartialDayLiveTests.Store s, int intervalMinutes, int offsetMinutes, bool nullStart, CancellationToken ct)
    {
        await ExecAsync(s.Connection, $@"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 query_hash, query_plan_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes,
 avg_physical_io_reads, avg_rowcount, runtime_stats_interval_id, interval_start_time_utc)
SELECT LEAST(g.slot + make_interval(mins => {intervalMinutes}), TIMESTAMP '{s.Now:yyyy-MM-dd HH:mm:ss}'), {ServerId}, '{Db}', 7, 7, 'Regular',
       g.slot + interval '1 minute', g.slot + make_interval(mins => {intervalMinutes - 1}), 'qh', 'ph', 1, 1, 1, 0, 0, 0, 0, 1000 + g.n,
       {(nullStart ? "CAST(NULL AS timestamp)" : "g.slot")}
FROM generate_series(TIMESTAMP '{s.Day0.AddDays(-10).AddMinutes(offsetMinutes):yyyy-MM-dd HH:mm:ss}', TIMESTAMP '{s.Now:yyyy-MM-dd HH:mm:ss}',
                     make_interval(mins => {intervalMinutes})) WITH ORDINALITY AS g(slot, n);", ct);
    }

    private static async Task<(TimeSpan EdgeMargin, TimeSpan LongestSpan, bool OnUtcDayGrid)> ResolveGridAsync(QueryStoreRegressionsRecentPartialDayLiveTests.Store s, CancellationToken ct) =>
        await QueryStoreIntervalWide.ResolveEdgeMarginSpanAndGridAsync(s.Connection, ServerId, s.BaselineStart, s.Now, 60, ct);

    /// <summary>The flag is true only for one length that divides a day, reported by every database over the whole trust range. A second
    /// length (two databases, or one that changed inside the range), a length of a day, a NULL length for a database with rows, and no
    /// capture at all each leave it false, and the longest span is the one the margin reads were already given.</summary>
    [Fact]
    public async Task TheDayGridFlag_IsTrueForOneLengthThroughout_AndFalseWhenALengthDiffersOrIsUnknown()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var s = await QueryStoreRegressionsRecentPartialDayLiveTests.SeedAsync(15 * 60, 60, ct);

        await SeedHealthAsync(s, [(Db, "60"), ("other", "60")], ct);
        var oneLength = await ResolveGridAsync(s, ct);
        Assert.True(oneLength.OnUtcDayGrid);
        Assert.Equal(TimeSpan.FromMinutes(60), oneLength.LongestSpan);

        await SeedHealthAsync(s, [(Db, "60"), ("other", "30")], ct);
        var twoLengths = await ResolveGridAsync(s, ct);
        Assert.False(twoLengths.OnUtcDayGrid);
        Assert.Equal(TimeSpan.FromMinutes(60), twoLengths.LongestSpan);

        /* One database whose length changed inside the range: 60 until the window start, 30 after it. */
        await SeedHealthAsync(s, [(Db, "60")], ct);
        await ExecAsync(s.Connection, $"UPDATE collect.query_store_health SET interval_length_minutes = 30 WHERE server_id = {ServerId} AND capture_time >= TIMESTAMP '{s.Start:yyyy-MM-dd HH:mm:ss}'", ct);
        Assert.False((await ResolveGridAsync(s, ct)).OnUtcDayGrid);

        await SeedHealthAsync(s, [(Db, "1440")], ct);
        var oneDay = await ResolveGridAsync(s, ct);
        Assert.False(oneDay.OnUtcDayGrid);
        Assert.Equal(QueryStoreIntervalWide.IntervalSpanMargin, oneDay.LongestSpan);

        /* A NULL length beside a 60-minute database, the NULL one holding wide rows: the length is unknown, so the margin is the full one. */
        await SeedHealthAsync(s, [(Db, "60"), ("other", null)], ct);
        var unknown = await ResolveGridAsync(s, ct);
        Assert.False(unknown.OnUtcDayGrid);
        Assert.Equal(QueryStoreIntervalWide.PurgeEdgeMargin, unknown.EdgeMargin);

        await SeedHealthAsync(s, [], ct);
        Assert.False((await ResolveGridAsync(s, ct)).OnUtcDayGrid);
    }

    /// <summary>On a store whose 60-minute intervals start on the hour, the high ranges start at the midnight and the answer is the
    /// answer of the margin's ranges, row for row: nothing the partition before the midnight held could be an answer row.</summary>
    [Fact]
    public async Task OnTheDayGrid_TheHighRangesStartAtTheMidnight_AndTheAnswerIsTheMarginsAnswer()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var s = await QueryStoreRegressionsRecentPartialDayLiveTests.SeedAsync(15 * 60, 60, ct);
        await SeedHealthAsync(s, [(Db, "60")], ct);
        await SeedWideSlotsAsync(s, 60, 0, nullStart: false, ct);
        var grid = await ResolveGridAsync(s, ct);
        Assert.True(grid.OnUtcDayGrid);

        var resolved = await QueryStoreRegressionsRecentPartialDayLiveTests.ResolveAsync(s, ct);
        Assert.True(resolved.RegularFromLatest);
        Assert.True(resolved.RecentDays.Length > 0);
        var shows = await QueryStoreRegressionBaseline.ShowsUtcDayGridAsync(s.Connection, null, ServerId, resolved, s.Margin, grid.LongestSpan, grid.OnUtcDayGrid, 60, ct);
        Assert.True(shows);
        var withMargin = QueryStoreRegressionBaseline.WithMeasuredHighStart(resolved, s.Margin);
        var onGrid = QueryStoreRegressionBaseline.WithMeasuredHighStart(resolved, s.Margin, shows);

        Assert.Equal(resolved.HighStart.AddDays(1), onGrid.HighStart);
        Assert.True(onGrid.HighStart > withMargin.HighStart);
        Assert.True(onGrid.RecentHighStart >= withMargin.RecentHighStart);

        var margin = await QueryStoreRegressionsRecentPartialDayLiveTests.RowsAsync(s, resolved, ct);
        var midnight = await QueryStoreRegressionsRecentPartialDayLiveTests.RowsAsync(s, resolved, ct, onUtcDayGrid: shows);
        Assert.NotEmpty(margin);
        Assert.Equal(margin, midnight);
    }

    /// <summary>A store whose 60-minute intervals start at half past (each one that spans a midnight began before it and ended after it)
    /// and reports 60 and 30 minutes: the flag is false, the ranges keep the margin, and the answer holds the row of the spanning
    /// interval. Forcing the midnight start on the same store loses that row's cost from the baseline, so the answers differ.</summary>
    [Fact]
    public async Task OffTheDayGrid_TheMarginStays_AndTheRowOfAnIntervalSpanningAMidnightIsInTheAnswer()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var s = await QueryStoreRegressionsRecentPartialDayLiveTests.SeedAsync(15 * 60, 60, ct, slotOffsetMinutes: 30);
        await SeedHealthAsync(s, [(Db, "60"), ("other", "30")], ct);
        var grid = await ResolveGridAsync(s, ct);
        Assert.False(grid.OnUtcDayGrid);

        var resolved = await QueryStoreRegressionsRecentPartialDayLiveTests.ResolveAsync(s, ct);
        Assert.True(resolved.RegularFromLatest);
        var product = QueryStoreRegressionBaseline.WithMeasuredHighStart(resolved, s.Margin, grid.OnUtcDayGrid);
        Assert.Equal(QueryStoreRegressionBaseline.WithMeasuredHighStart(resolved, s.Margin).HighStart, product.HighStart);
        Assert.True(product.HighStart < resolved.HighStart.AddDays(1));

        var kept = await QueryStoreRegressionsRecentPartialDayLiveTests.RowsAsync(s, resolved, ct, onUtcDayGrid: grid.OnUtcDayGrid);
        var forced = await QueryStoreRegressionsRecentPartialDayLiveTests.RowsAsync(s, resolved, ct, onUtcDayGrid: true);
        Assert.NotEmpty(kept);
        Assert.NotEqual(kept, forced);

        /* The kept answer is the answer of a read with no raised start at all (the plan with no run day reads the whole baseline live). */
        var allLive = QueryStoreRegressionBaseline.AllLive(s.Start) with { RegularFromLatest = true };
        var live = await QueryStoreRegressionsRecentPartialDayLiveTests.RowsAsync(s, allLive, ct);
        Assert.Equal(live, kept);
    }

    /// <summary>One length that divides a day, reported by the only database, so the length test passes, but the interval starts sit at
    /// half past the hour (a server whose clock is not on a whole hour from UTC): the rows show the grid is not the UTC one, so the margin
    /// stays and the row of the interval that began before a midnight and ended after it is in the answer. Forcing the midnight start on the
    /// same store loses that row's cost from the baseline, so the answers differ.</summary>
    [Fact]
    public async Task OnAHalfPastTheHourGrid_WithOneLengthThatDividesADay_TheMarginStays_AndTheRowOfAnIntervalSpanningAMidnightIsInTheAnswer()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var s = await QueryStoreRegressionsRecentPartialDayLiveTests.SeedAsync(15 * 60, 60, ct, slotOffsetMinutes: 30);
        await SeedHealthAsync(s, [(Db, "60")], ct);
        await SeedWideSlotsAsync(s, 60, 30, nullStart: false, ct);
        var grid = await ResolveGridAsync(s, ct);
        Assert.True(grid.OnUtcDayGrid);

        var resolved = await QueryStoreRegressionsRecentPartialDayLiveTests.ResolveAsync(s, ct);
        Assert.True(resolved.RegularFromLatest);
        var shows = await QueryStoreRegressionBaseline.ShowsUtcDayGridAsync(s.Connection, null, ServerId, resolved, s.Margin, grid.LongestSpan, grid.OnUtcDayGrid, 60, ct);
        Assert.False(shows);
        var product = QueryStoreRegressionBaseline.WithMeasuredHighStart(resolved, s.Margin, shows);
        Assert.True(product.HighStart < resolved.HighStart.AddDays(1));

        var kept = await QueryStoreRegressionsRecentPartialDayLiveTests.RowsAsync(s, resolved, ct, onUtcDayGrid: shows);
        var forced = await QueryStoreRegressionsRecentPartialDayLiveTests.RowsAsync(s, resolved, ct, onUtcDayGrid: true);
        Assert.NotEmpty(kept);
        Assert.NotEqual(kept, forced);

        var allLive = QueryStoreRegressionBaseline.AllLive(s.Start) with { RegularFromLatest = true };
        var live = await QueryStoreRegressionsRecentPartialDayLiveTests.RowsAsync(s, allLive, ct);
        Assert.Equal(live, kept);
    }

    /// <summary>The grid is not shown from rows that cannot show it: a row from before the interval start column existed (NULL), a store
    /// with no wide row, and a length test that already failed.</summary>
    [Fact]
    public async Task TheGridCheck_IsFalseForANullIntervalStart_AndWhenTheLengthTestFailed()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var s = await QueryStoreRegressionsRecentPartialDayLiveTests.SeedAsync(15 * 60, 60, ct);
        await SeedHealthAsync(s, [(Db, "60")], ct);
        var grid = await ResolveGridAsync(s, ct);
        Assert.True(grid.OnUtcDayGrid);
        var resolved = await QueryStoreRegressionsRecentPartialDayLiveTests.ResolveAsync(s, ct);

        /* No wide row at all. */
        await ExecAsync(s.Connection, $"DELETE FROM collect.query_store_interval_wide WHERE server_id = {ServerId}", ct);
        Assert.False(await QueryStoreRegressionBaseline.ShowsUtcDayGridAsync(s.Connection, null, ServerId, resolved, s.Margin, grid.LongestSpan, grid.OnUtcDayGrid, 60, ct));

        await SeedWideSlotsAsync(s, 60, 0, nullStart: true, ct);
        Assert.False(await QueryStoreRegressionBaseline.ShowsUtcDayGridAsync(s.Connection, null, ServerId, resolved, s.Margin, grid.LongestSpan, grid.OnUtcDayGrid, 60, ct));

        /* Good rows show the grid, and a failed length test answers false without reading them. */
        await SeedHealthAsync(s, [(Db, "60")], ct);
        await SeedWideSlotsAsync(s, 60, 0, nullStart: false, ct);
        Assert.True(await QueryStoreRegressionBaseline.ShowsUtcDayGridAsync(s.Connection, null, ServerId, resolved, s.Margin, grid.LongestSpan, true, 60, ct));
        Assert.False(await QueryStoreRegressionBaseline.ShowsUtcDayGridAsync(s.Connection, null, ServerId, resolved, s.Margin, grid.LongestSpan, false, 60, ct));
    }
}
