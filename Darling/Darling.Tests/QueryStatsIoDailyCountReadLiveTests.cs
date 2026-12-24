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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints a scratch database, because it materializes continuous aggregates. */

/// <summary>
/// #11247: the Daily Summary hourly tier reads a closed day's unique-query count from <c>collect.query_stats_io_daily_cnt</c> when the io daily is the daily
/// the held days come from. The oracle is the statement as it was: <see cref="DevStatement"/> swaps the new held-daily CTEs, count arm and hourly pairs for the
/// text the statement carried before (a literal below) and leaves every other character of the routed statement alone. The two return the same rows before the
/// writer has stored anything and after, and a count the read takes from the table is the one place they may differ.
/// </summary>
public sealed class QueryStatsIoDailyCountReadLiveTests
{
    private const int ServerA = QueryStatsIoDailyCountLiveTests.ServerOne;
    private const int ServerB = QueryStatsIoDailyCountLiveTests.ServerTwo;
    private const string Sales = "Sales";
    private const string Orders = "Orders";

    /// <summary>The held-daily CTEs of the statement as it was, for the plain io daily over the io hourly.</summary>
    private const string DevCtes = """
        queries_daily_pairs AS (
            SELECT DISTINCT bucket AS d, query_hash
            FROM collect.query_stats_io_daily
            WHERE server_id = $1 AND bucket >= $2 AND bucket <= $3 - INTERVAL '1 day'
        ),
        queries_daily_days AS (
            SELECT DISTINCT d FROM queries_daily_pairs
        ),

        """;

    /// <summary>The pairs the count aggregated in the statement as it was: the daily's pairs and the io hourly's for the days the daily lacks.</summary>
    private const string DevPairs = """
        SELECT d, query_hash FROM queries_daily_pairs
                UNION ALL
                SELECT r.d, r.query_hash
                FROM (
                    SELECT g.d
                    FROM generate_series(date_trunc('day', $2::timestamp), $3::timestamp - INTERVAL '1 microsecond', INTERVAL '1 day') AS g(d)
                    WHERE NOT EXISTS (SELECT 1 FROM queries_daily_days AS k WHERE k.d = g.d)
                    OFFSET 0
                ) AS p
                CROSS JOIN LATERAL (
                    SELECT DISTINCT p.d AS d, h.query_hash
                    FROM collect.query_stats_io_hourly AS h
                    WHERE h.server_id = $1 AND h.bucket >= GREATEST(p.d, $2) AND h.bucket < LEAST(p.d + INTERVAL '1 day', $3)
                ) AS r
        """;

    /// <summary>
    /// The new statement and the statement as it was agree on every window, before the writer has stored a count and after it has: NULL hashes, a day of only
    /// NULL hashes, two days with the same count, days 5, 6 and 7 back, an older day with no stored row, one hash in two databases, a second server, an empty
    /// window, a one-day window and windows that cut a day. A day whose hourly rows hold more hashes than its io daily is counted from the io daily by both.
    /// </summary>
    [Fact]
    public Task TheNewStatement_ReturnsTheRowsTheOldStatementReturns_BeforeAndAfterTheWriterStoresTheCounts() =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await SeedAsync(connection, today, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (newSql, oldSql) = await StatementsAsync(source, today.AddDays(-12), ct);

            var windows = new (DateTime Start, DateTime End)[]
            {
                (today.AddDays(-12), today.AddDays(1)),
                (today.AddDays(-7), today.AddDays(-4)),
                (today.AddDays(-9), today.AddDays(-8)),
                (today.AddDays(-12), today.AddDays(-12)),
                (today.AddDays(-10).AddHours(6).AddMinutes(30).AddTicks(10), today.AddDays(-2).AddHours(5).AddTicks(1234560)),
            };

            foreach (var (start, end) in windows)
            {
                await AssertSameAsync(connection, oldSql, newSql, start, end, ct);
            }

            Assert.Empty(await QueryStatsIoDailyCountLiveTests.ReadStoredAsync(connection, ct));
            var pass = await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.False(pass.Skipped, pass.Detail);
            Assert.NotEmpty(await QueryStatsIoDailyCountLiveTests.ReadStoredAsync(connection, ct));

            /* An older day with no stored row: the writer's row is gone, the day reads live. */
            await Execute(connection, $"DELETE FROM collect.query_stats_io_daily_cnt WHERE server_id = {ServerA} AND bucket = {Ts(today.AddDays(-8))}", ct);

            foreach (var (start, end) in windows)
            {
                await AssertSameAsync(connection, oldSql, newSql, start, end, ct);
            }

            var rows = await AssertSameAsync(connection, oldSql, newSql, windows[0].Start, windows[0].End, ct);
            Assert.Equal(13, rows);
            Assert.Equal(1, await AssertSameAsync(connection, oldSql, newSql, windows[2].Start, windows[2].End, ct));
        });

    /// <summary>
    /// A closed day with a stored row reads the stored count (a count one off is seen by the comparison with the old statement), a day at or after the boundary
    /// reads live whatever a row there says, and an older day without a row reads live. The io hourly's extra hashes on a stored day do not change its count.
    /// </summary>
    [Fact]
    public Task TheRead_TakesTheStoredCountOfAClosedDay_AndCountsTheNewestDaysAndAnUncountedOldDayLive() =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await SeedAsync(connection, today, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (newSql, oldSql) = await StatementsAsync(source, today.AddDays(-12), ct);
            var start = today.AddDays(-12);
            var end = today.AddDays(1);

            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Equal(await UniqueQueriesAsync(connection, oldSql, start, end, ct), await UniqueQueriesAsync(connection, newSql, start, end, ct));

            /* A stored count off by one is the read's count and is not the live one: the comparison with the old statement names it. */
            await Execute(connection, $"UPDATE collect.query_stats_io_daily_cnt SET unique_hashes = unique_hashes + 1 WHERE server_id = {ServerA} AND bucket = {Ts(today.AddDays(-12))}", ct);
            var (difference, _) = await StoreQueryDifferential.CompareAsync(connection, oldSql, newSql, await DailySummaryRunBinder.ValuesAsync(connection, ServerA, start, end, cancellationToken: ct), cancellationToken: ct);
            Assert.NotNull(difference);

            /* A row at or after the boundary is not read: day 6 back is the boundary day, day 5 back is newer. A day older than the boundary with a new
               hash in its io daily and no stored row reads the live count. */
            await Execute(connection, $"INSERT INTO collect.query_stats_io_daily_cnt (server_id, bucket, unique_hashes) VALUES ({ServerA}, {Ts(today.AddDays(-6))}, 66), ({ServerA}, {Ts(today.AddDays(-5))}, 55)", ct);
            await Execute(connection, $"DELETE FROM collect.query_stats_io_daily_cnt WHERE server_id = {ServerA} AND bucket = {Ts(today.AddDays(-8))}", ct);
            await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, ServerA, today.AddDays(-8), "0xH9", Sales, ct);

            var old = await UniqueQueriesAsync(connection, oldSql, start, end, ct);
            var current = await UniqueQueriesAsync(connection, newSql, start, end, ct);
            Assert.Equal(3L, old[today.AddDays(-12)]);
            Assert.Equal(4L, current[today.AddDays(-12)]);
            Assert.Equal(4L, current[today.AddDays(-7)]);
            Assert.Equal(1L, current[today.AddDays(-6)]);
            Assert.Equal(2L, current[today.AddDays(-5)]);
            Assert.Equal(3L, current[today.AddDays(-8)]);
            Assert.Equal(3L, current[today.AddDays(-11)]);
            foreach (var day in current.Keys.Where(d => d != today.AddDays(-12)))
            {
                Assert.Equal(old[day], current[day]);
            }
        });

    /// <summary>
    /// A closed day changed through the product's repair path is read live: the repair deletes the day's stored count, so the read returns the day's new count
    /// and not the one stored before the repair.
    /// </summary>
    [Fact]
    public Task AClosedDayChangedThroughTheRepairPath_IsReadWithItsNewCount_NotTheStaleStoredOne() =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await SeedAsync(connection, today, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (newSql, oldSql) = await StatementsAsync(source, today.AddDays(-12), ct);
            var day = today.AddDays(-9);
            var start = today.AddDays(-12);
            var end = today.AddDays(1);

            await QueryStatsIoDailyCountLiveTests.RepairAsync(connection, day, ct);
            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Contains(await QueryStatsIoDailyCountLiveTests.ReadStoredAsync(connection, ct), r => r.Server == ServerA && r.Day == day);
            var before = (await UniqueQueriesAsync(connection, newSql, start, end, ct))[day];

            await QueryStatsIoDailyCountLiveTests.SeedIoHourlyAsync(connection, ServerA, day.AddHours(3), "0xH3", ct);
            await QueryStatsIoDailyCountLiveTests.SeedIoHourlyAsync(connection, ServerA, day.AddHours(3), "0xH4", ct);
            await QueryStatsIoDailyCountLiveTests.RepairAsync(connection, day, ct);

            Assert.DoesNotContain(await QueryStatsIoDailyCountLiveTests.ReadStoredAsync(connection, ct), r => r.Server == ServerA && r.Day == day);
            var after = (await UniqueQueriesAsync(connection, newSql, start, end, ct))[day];
            Assert.Equal(before + 2, after);
            Assert.Equal((await UniqueQueriesAsync(connection, oldSql, start, end, ct))[day], after);
            await AssertSameAsync(connection, oldSql, newSql, start, end, ct);
        });

    /// <summary>
    /// The Azure master scoped statement narrows the blocking and deadlock counts and leaves the unique-query count server-wide, so it reads the stored count as
    /// the unscoped one does: it returns the old scoped statement's rows with a non-empty separately monitored list, and a stored count off by one shows in it.
    /// </summary>
    [Fact]
    public Task TheAzureMasterScopedStatement_ReturnsTheOldScopedRows_WithTheServerWideCount() =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await SeedAsync(connection, today, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (newSql, oldSql) = await StatementsAsync(source, today.AddDays(-12), ct);
            var scopedNew = DailySummaryAzureMasterScope.Scope(newSql);
            var scopedOld = DailySummaryAzureMasterScope.Scope(oldSql);
            var start = today.AddDays(-12);
            var end = today.AddDays(1);

            var scopedValues = await DailySummaryRunBinder.ValuesAsync(connection, ServerA, start, end, new[] { Orders }, ct);
            void Bind(NpgsqlCommand command)
            {
                foreach (var value in scopedValues)
                {
                    command.Parameters.Add(new NpgsqlParameter { Value = value });
                }
            }

            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.Equal(13, await StoreQueryDifferential.AssertSameRowsAsync(connection, scopedOld, Bind, scopedNew, Bind, cancellationToken: ct));

            await Execute(connection, $"UPDATE collect.query_stats_io_daily_cnt SET unique_hashes = unique_hashes + 1 WHERE server_id = {ServerA} AND bucket = {Ts(today.AddDays(-12))}", ct);
            var oldRows = await UniqueQueriesAsync(connection, scopedOld, start, end, ct, Orders);
            var newRows = await UniqueQueriesAsync(connection, scopedNew, start, end, ct, Orders);
            Assert.Equal(oldRows[today.AddDays(-12)] + 1, newRows[today.AddDays(-12)]);
        });

    /// <summary>
    /// The routed statement for an hourly window from <paramref name="start"/> and the same statement with the held-daily CTEs, the count arm and the hourly
    /// pairs of the statement as it was. The two share every other character, so a difference in rows is a difference in the held-daily read.
    /// </summary>
    private static async Task<(string NewSql, string OldSql)> StatementsAsync(NpgsqlDataSource source, DateTime start, CancellationToken ct)
    {
        var coverage = await TimescaleSupport.DetectRollupCoverageAsync(source, await TimescaleSupport.DetectRollupsAsync(source, ct), ct);
        var newSql = DailySummarySql.RangeSqlFor(RetentionTier.Hourly, coverage, start);
        Assert.True(newSql.Contains("queries_daily_cnt AS (", StringComparison.Ordinal),
            "the hourly tier over the io hourly must count its closed days from the plain io daily's stored counts. The statement read:\n" + newSql);
        return (newSql, DevStatement(newSql));
    }

    private static string DevStatement(string newSql)
    {
        var ctesAt = newSql.IndexOf("/* #11247: the days' unique-query counts.", StringComparison.Ordinal);
        var ctesEnd = newSql.IndexOf("queries_ceiling AS (", ctesAt, StringComparison.Ordinal);
        Assert.True(ctesAt >= 0 && ctesEnd > ctesAt, "the held-daily CTEs were not found");
        var swapped = newSql[..ctesAt] + DevCtes + newSql[ctesEnd..];

        var armAt = swapped.IndexOf("SELECT d, c FROM queries_daily_cnt", StringComparison.Ordinal);
        Assert.True(armAt >= 0, "the stored count arm was not found");
        var unionAt = swapped.LastIndexOf("UNION ALL", armAt, StringComparison.Ordinal);
        swapped = swapped[..unionAt] + swapped[(armAt + "SELECT d, c FROM queries_daily_cnt".Length)..];

        var pairsAt = swapped.IndexOf("SELECT r.d, r.query_hash", StringComparison.Ordinal);
        var pairsEnd = swapped.IndexOf(") AS r", pairsAt, StringComparison.Ordinal) + ") AS r".Length;
        Assert.True(pairsAt >= 0 && pairsEnd > pairsAt, "the hourly pairs were not found");

        /* #11784: the range read of the days above the newest held day follows the lateral. The old pairs read those days per day, so it goes too. */
        const string rangeEnd = "GROUP BY date_trunc('day', h.bucket), h.query_hash";
        var rangeAt = swapped.IndexOf(rangeEnd, pairsEnd, StringComparison.Ordinal);
        if (rangeAt >= 0)
        {
            pairsEnd = rangeAt + rangeEnd.Length;
        }

        return swapped[..pairsAt] + DevPairs + swapped[pairsEnd..];
    }

    private static async Task<int> AssertSameAsync(NpgsqlConnection connection, string oldSql, string newSql, DateTime start, DateTime end, CancellationToken ct) =>
        await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, await DailySummaryRunBinder.ValuesAsync(connection, ServerA, start, end, cancellationToken: ct), cancellationToken: ct);

    /// <summary>Each returned day's unique-query count (column 3 of the statement), keyed by day. <paramref name="scope"/> binds the scoped statement's list.</summary>
    private static async Task<Dictionary<DateTime, long>> UniqueQueriesAsync(
        NpgsqlConnection connection, string sql, DateTime start, DateTime end, CancellationToken ct, string? scope = null)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var value in await DailySummaryRunBinder.ValuesAsync(connection, ServerA, start, end, scope is null ? null : new[] { scope }, ct))
        {
            command.Parameters.Add(new NpgsqlParameter { Value = value });
        }

        var counts = new Dictionary<DateTime, long>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            counts[reader.GetDateTime(0)] = reader.IsDBNull(3) ? -1L : Convert.ToInt64(reader.GetValue(3), System.Globalization.CultureInfo.InvariantCulture);
        }

        return counts;
    }

    /// <summary>
    /// Thirteen days (12 back to today) over the four query rollups, so the io views serve the whole window, and the cases the read has to keep: days 12 and 11
    /// back count the same, 10 back holds only NULL hashes, 9 back a NULL hash and one more, 8 back one hash in two databases, 4 back has no io daily row
    /// (its io hourly rows count), 11 back has more hashes in the io hourly than in the io daily, and a second server counts differently on the same days.
    /// </summary>
    internal static async Task SeedAsync(NpgsqlConnection connection, DateTime today, CancellationToken ct)
    {
        for (var back = 12; back >= 0; back--)
        {
            var day = today.AddDays(-back);
            await QueryStatsIoDailyCountLiveTests.SeedMaterializationAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, ServerA, day.AddHours(1), "0xH1", Sales, ct);
            if (back > 0)
            {
                /* The interval daily ends at the io daily's last day, so the io daily is the daily the held days come from (RollupCoverage.IoDailyFor). */
                await QueryStatsIoDailyCountLiveTests.SeedMaterializationAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, ServerA, day, "0xH1", Sales, ct);
            }

            await QueryStatsIoDailyCountLiveTests.SeedIoHourlyAsync(connection, ServerA, day.AddHours(1), "0xH1", ct);
        }

        var perDay = new (int Back, string?[] Hashes)[]
        {
            (12, new[] { "0xH1", "0xH2", "0xH3" }),
            (11, new[] { "0xH1", "0xH2", "0xH3" }),
            (10, new string?[] { null }),
            (9, new string?[] { "0xH1", null }),
            (7, new[] { "0xH1", "0xH2", "0xH3", "0xH4" }),
            (6, new[] { "0xH1" }),
            (5, new[] { "0xH1", "0xH2" }),
            (3, new[] { "0xH1" }),
            (2, new[] { "0xH1", "0xH2", "0xH3" }),
            (1, new[] { "0xH1" }),
        };
        foreach (var (back, hashes) in perDay)
        {
            foreach (var hash in hashes)
            {
                await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, ServerA, today.AddDays(-back), hash, Sales, ct);
            }
        }

        await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, ServerA, today.AddDays(-8), "0xH1", Sales, ct);
        await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, ServerA, today.AddDays(-8), "0xH1", Orders, ct);
        await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, ServerA, today.AddDays(-8), "0xH2", Sales, ct);

        foreach (var extra in new[] { "0xH6", "0xH7", "0xH8" })
        {
            await QueryStatsIoDailyCountLiveTests.SeedIoHourlyAsync(connection, ServerA, today.AddDays(-11).AddHours(2), extra, ct);
        }

        await QueryStatsIoDailyCountLiveTests.SeedIoHourlyAsync(connection, ServerA, today.AddDays(-4).AddHours(2), "0xH5", ct);

        await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, ServerB, today.AddDays(-12), "0xH1", Sales, ct);
        foreach (var hash in new[] { "0xH1", "0xH2", "0xH3", "0xH4", "0xH5" })
        {
            await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, ServerB, today.AddDays(-8), hash, Sales, ct);
        }
    }

    private static string Ts(DateTime value) => $"TIMESTAMP '{value:yyyy-MM-dd HH:mm:ss}'";

    private static async Task Execute(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
