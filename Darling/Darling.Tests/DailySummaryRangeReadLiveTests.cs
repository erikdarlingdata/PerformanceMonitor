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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints a scratch database, because it materializes continuous aggregates. */

/// <summary>
/// #11482: the Daily Summary range statement binds its raw tail floor (<c>$9</c>) and its stored-count read boundary (<c>$10</c>) and reads the raw query
/// pairs in one grouped pass. The oracle is the statement as it was: <see cref="DevStatement"/> swaps the grouped pass for the three-pass text it replaced (a
/// literal below) in the self-contained text <see cref="DailySummarySql.RangeSqlFor(RetentionTier, RollupCoverage, DateTime)"/> returns, which reads the floor and
/// the boundary inside the statement. The bound statement is <see cref="DailySummarySql.RangeReadFor"/>'s text with the two values read first and bound.
/// </summary>
public sealed class DailySummaryRangeReadLiveTests
{
    private const int ServerA = QueryStatsIoDailyCountLiveTests.ServerOne;
    private const int ServerB = QueryStatsIoDailyCountLiveTests.ServerTwo;

    private const string Having = "HAVING NOT (query_hash IS NOT NULL AND bool_and(sample_interval_seconds IS NOT DISTINCT FROM 0))";

    private static long _collectionId = 861482000L;

    /// <summary>
    /// A day with a NULL hash (credited and restart rows), a hash with a restart row and a credited row, a hash with only restart rows, a hash with a NULL interval,
    /// and a hash with a NULL interval and a restart row, all raw rows of the open day above the rollup's ceiling. The bound statement counts the credited hashes and
    /// returns the old statement's rows for every window, before the writer stores a count and after.
    /// </summary>
    [Fact]
    public Task TheBoundStatement_ReturnsTheDevRows_OnNullHashesNullIntervalsAndRestartRows_BeforeAndAfterTheCountsAreStored() =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await SeedAsync(connection, today, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (newSql, oldSql, read) = await StatementsAsync(source, today.AddDays(-12), ct);

            foreach (var (start, end) in Windows(today))
            {
                await AssertSameAsync(connection, oldSql, newSql, read, ServerA, start, end, ct);
            }

            /* The open day's raw hashes: RA (a restart row and a credited row), RC (NULL interval), RD (NULL interval and a restart row) are credited, RB (restart
               rows only) is not, and the NULL hash adds nothing. The rollup holds one hash that day, so the larger count is the raw one. */
            var counts = await CountsAsync(connection, newSql, read, ServerA, today.AddDays(-12), today.AddDays(1), ct);
            Assert.Equal(3L, counts[today]);

            Assert.Empty(await QueryStatsIoDailyCountLiveTests.ReadStoredAsync(connection, ct));
            var pass = await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            Assert.False(pass.Skipped, pass.Detail);
            Assert.NotEmpty(await QueryStatsIoDailyCountLiveTests.ReadStoredAsync(connection, ct));

            foreach (var (start, end) in Windows(today))
            {
                await AssertSameAsync(connection, oldSql, newSql, read, ServerA, start, end, ct);
            }

            Assert.Equal(counts[today], (await CountsAsync(connection, newSql, read, ServerA, today.AddDays(-12), today.AddDays(1), ct))[today]);
        });

    /// <summary>
    /// The raw floor is the day after the newest hourly bucket's hour, read in the statement's transaction and bound: a raw row on that day at the day's first
    /// minutes counts (a floor an hour late misses it), and a raw row on the day before the floor is not read. The first read of the floor is the day itself.
    /// </summary>
    [Fact]
    public Task TheRawFloor_InsideTheWindow_IsTheDayTheRollupDoesNotHoldWhole_AndTheRowsBelowItAreNotRead() =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await SeedAsync(connection, today, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (newSql, oldSql, read) = await StatementsAsync(source, today.AddDays(-12), ct);

            var bounds = await read.ReadBoundsAsync(connection, null, newSql, ServerA, today.AddDays(-12), today.AddDays(1), ct);
            Assert.Equal(today, bounds.RawFloor);
            Assert.Equal(await ScalarAsync(connection, "SELECT " + QueryStatsIoDailyCount.ReadBoundarySql(), ct), bounds.ReadBoundary);

            /* RE has one credited raw row on the day before the floor: the rollup holds that day, so raw is not read for it. RA to RD sit in the floor day's first
               hour, so a floor one hour late would drop all of them and leave the rollup's one hash. */
            var counts = await CountsAsync(connection, newSql, read, ServerA, today.AddDays(-12), today.AddDays(1), ct);
            Assert.Equal(3L, counts[today]);
            Assert.Equal(1L, counts[today.AddDays(-1)]);

            await AssertSameAsync(connection, oldSql, newSql, read, ServerA, today.AddDays(-12), today.AddDays(1), ct);
            await AssertSameAsync(connection, oldSql, newSql, read, ServerA, today.AddDays(-1), today.AddDays(1), ct);
        });

    /// <summary>
    /// A server the hourly rollup holds nothing for has no floor (NULL), so the raw tail reads from the window start: the bound statement returns the old
    /// statement's rows, counts the credited raw hashes on the days the rollup does not hold, and leaves out the hash with restart rows only.
    /// </summary>
    [Fact]
    public Task AServerTheHourlyRollupHoldsNothingFor_ReadsRawFromTheWindowStart_AsTheStatementDid() =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await SeedAsync(connection, today, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (newSql, oldSql, read) = await StatementsAsync(source, today.AddDays(-12), ct);

            var bounds = await read.ReadBoundsAsync(connection, null, newSql, ServerB, today.AddDays(-12), today.AddDays(1), ct);
            Assert.Null(bounds.RawFloor);
            Assert.NotNull(bounds.ReadBoundary);

            foreach (var (start, end) in Windows(today))
            {
                await AssertSameAsync(connection, oldSql, newSql, read, ServerB, start, end, ct);
            }

            var counts = await CountsAsync(connection, newSql, read, ServerB, today.AddDays(-12), today.AddDays(1), ct);
            Assert.Equal(2L, counts[today.AddDays(-12)]);
            Assert.Equal(1L, counts[today.AddDays(-5)]);
        });

    /// <summary>
    /// A day whose only rows have <c>sample_interval_seconds = 0</c> for a hash is not counted for that hash, and the same hash with a credited row the next
    /// day is counted on that day only: the grouped pass keys each (day, hash) pair alone.
    /// </summary>
    [Fact]
    public Task AHashWhoseOnlyRowsOnADayAreRestartRows_IsNotCountedThatDay_AndIsCountedOnTheDayItIsCredited() =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await SeedAsync(connection, today, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (newSql, oldSql, read) = await StatementsAsync(source, today.AddDays(-12), ct);

            /* ServerB reads raw from the window start. RW restarts on day -3 only, and is credited on day -2. */
            await InsertAsync(connection, ServerB, today.AddDays(-3).AddHours(5), "RW", 0, ct);
            await InsertAsync(connection, ServerB, today.AddDays(-2).AddHours(5), "RW", 120, ct);

            var counts = await CountsAsync(connection, newSql, read, ServerB, today.AddDays(-12), today.AddDays(1), ct);
            Assert.False(counts.ContainsKey(today.AddDays(-3)), "a day whose only raw row is a restart row has no unique query");
            Assert.Equal(1L, counts[today.AddDays(-2)]);
            await AssertSameAsync(connection, oldSql, newSql, read, ServerB, today.AddDays(-12), today.AddDays(1), ct);
        });

    /// <summary>
    /// The statement names <c>$9</c> and <c>$10</c> only where its route carries them, and a caller binds what the text names: the raw tier's text names neither
    /// and binds nothing, a text that names <c>$9</c> binds one, and a text that names <c>$10</c> binds both so the parameters stay numbered.
    /// </summary>
    [Fact]
    public void TheBinder_BindsOnlyTheParametersTheStatementNames()
    {
        Assert.False(DailySummaryRangeRead.Binds(DailySummarySql.RangeSql));
        var bounds = new DailySummaryRangeBounds(new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Unspecified), new DateTime(2026, 12, 7, 0, 0, 0, DateTimeKind.Unspecified));

        var none = new NpgsqlCommand();
        DailySummaryRangeRead.Bind(none.Parameters, DailySummarySql.RangeSql, bounds);
        Assert.Empty(none.Parameters);

        var floorOnly = new NpgsqlCommand();
        DailySummaryRangeRead.Bind(floorOnly.Parameters, "SELECT COALESCE($9::timestamp, $2)", bounds);
        Assert.Single(floorOnly.Parameters);
        Assert.Equal(bounds.RawFloor, floorOnly.Parameters[0].Value);

        var both = new NpgsqlCommand();
        DailySummaryRangeRead.Bind(both.Parameters, "SELECT $10::timestamp", bounds);
        Assert.Equal(2, both.Parameters.Count);
        Assert.Equal(bounds.ReadBoundary, both.Parameters[1].Value);

        var unset = new NpgsqlCommand();
        DailySummaryRangeRead.Bind(unset.Parameters, "SELECT COALESCE($9::timestamp, $2), $10::timestamp", default);
        Assert.Equal(2, unset.Parameters.Count);
        Assert.Equal(DBNull.Value, unset.Parameters[0].Value);
    }

    private static (DateTime Start, DateTime End)[] Windows(DateTime today) =>
    [
        (today.AddDays(-12), today.AddDays(1)),
        (today.AddDays(-7), today.AddDays(-4)),
        (today.AddDays(-1), today.AddDays(1)),
        (today, today.AddDays(1)),
        (today.AddDays(-12), today.AddDays(-12)),
    ];

    /// <summary>
    /// The bound statement and the dev statement for an hourly window from <paramref name="start"/>: the dev text is the self-contained text with the
    /// three-pass raw read in place of the grouped one.
    /// </summary>
    private static async Task<(string NewSql, string OldSql, DailySummaryRangeRead Read)> StatementsAsync(NpgsqlDataSource source, DateTime start, CancellationToken ct)
    {
        var coverage = await TimescaleSupport.DetectRollupCoverageAsync(source, await TimescaleSupport.DetectRollupsAsync(source, ct), ct);
        var read = DailySummarySql.RangeReadFor(RetentionTier.Hourly, coverage, start);
        var self = DailySummarySql.RangeSqlFor(RetentionTier.Hourly, coverage, start);
        Assert.True(read.Sql.Contains("$9::timestamp", StringComparison.Ordinal) && read.Sql.Contains("$10::timestamp", StringComparison.Ordinal),
            "the hourly tier over the io hourly and the plain io daily binds its raw floor and its stored-count boundary. The statement read:\n" + read.Sql);
        Assert.False(self.Contains("$9", StringComparison.Ordinal) || self.Contains("$10", StringComparison.Ordinal), "the self-contained text reads both inside the statement");
        Assert.NotNull(read.BoundsSql);
        return (read.Sql, DevStatement(self), read);
    }

    /// <summary>The statement as it was: the three reads of the raw tail (the distinct pairs, the distinct restart pairs and one credited-row probe per restart pair).</summary>
    private static string DevStatement(string self)
    {
        const string GroupBy = "GROUP BY date_trunc('day', collection_time), query_hash";
        var groupAt = self.IndexOf(GroupBy, StringComparison.Ordinal);
        Assert.True(groupAt > 0, "the grouped raw pass was not found");
        var startAt = self.LastIndexOf("SELECT date_trunc('day', collection_time) AS d, query_hash", groupAt, StringComparison.Ordinal);
        Assert.True(startAt >= 0, "the grouped raw pass's start was not found");
        var whereAt = self.IndexOf("WHERE ", startAt, StringComparison.Ordinal) + "WHERE ".Length;
        var predicate = self[whereAt..groupAt].Trim();
        Assert.Contains("server_id = $1", predicate);

        /* The pass ends after its GROUP BY, or after the HAVING that follows it: the swap finds the end the same way with or without one. */
        var endAt = groupAt + GroupBy.Length;
        var rest = self[endAt..];
        var trimmed = rest.TrimStart();
        if (trimmed.StartsWith(Having, StringComparison.Ordinal))
        {
            endAt += rest.Length - trimmed.Length + Having.Length;
        }

        return self[..startAt] + ThreePass(predicate) + self[endAt..];
    }

    private static string ThreePass(string predicate) => $"""
        SELECT p.d, p.query_hash
                FROM (
                    SELECT DISTINCT date_trunc('day', collection_time) AS d, query_hash
                    FROM collect.query_stats
                    WHERE {predicate}
                ) AS p
                LEFT JOIN (
                    SELECT r0.d, r0.query_hash
                    FROM (
                        SELECT DISTINCT date_trunc('day', collection_time) AS d, query_hash
                        FROM collect.query_stats
                        WHERE {predicate}
                          AND sample_interval_seconds = 0
                    ) AS r0
                    LEFT JOIN LATERAL (
                        SELECT 1 AS credited
                        FROM collect.query_stats AS k
                        WHERE k.server_id = $1 AND k.query_hash = r0.query_hash
                          AND k.collection_time >= r0.d AND k.collection_time < r0.d + INTERVAL '1 day'
                          AND {predicate}
                          AND k.sample_interval_seconds IS DISTINCT FROM 0
                        LIMIT 1
                    ) AS c ON TRUE
                    WHERE c.credited IS NULL
                ) AS ro ON ro.d = p.d AND ro.query_hash = p.query_hash
                WHERE ro.d IS NULL
        """;

    private static async Task<int> AssertSameAsync(
        NpgsqlConnection connection, string oldSql, string newSql, DailySummaryRangeRead read, int server, DateTime start, DateTime end, CancellationToken ct)
    {
        var values = await DailySummaryRunBinder.ValuesAsync(connection, server, start, end, cancellationToken: ct);
        var bounds = await read.ReadBoundsAsync(connection, null, newSql, server, start, end, ct);
        return await StoreQueryDifferential.AssertSameRowsAsync(
            connection,
            oldSql, command => AddValues(command, values),
            newSql, command =>
            {
                AddValues(command, values);
                DailySummaryRangeRead.Bind(command.Parameters, newSql, bounds);
            },
            cancellationToken: ct);
    }

    /// <summary>Each returned day's unique-query count (column 3 of the statement) of the bound statement, keyed by day.</summary>
    private static async Task<Dictionary<DateTime, long>> CountsAsync(
        NpgsqlConnection connection, string newSql, DailySummaryRangeRead read, int server, DateTime start, DateTime end, CancellationToken ct)
    {
        var values = await DailySummaryRunBinder.ValuesAsync(connection, server, start, end, cancellationToken: ct);
        var bounds = await read.ReadBoundsAsync(connection, null, newSql, server, start, end, ct);
        await using var command = new NpgsqlCommand(newSql, connection);
        AddValues(command, values);
        DailySummaryRangeRead.Bind(command.Parameters, newSql, bounds);

        var counts = new Dictionary<DateTime, long>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            if (!reader.IsDBNull(3))
            {
                counts[reader.GetDateTime(0)] = Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture);
            }
        }

        return counts;
    }

    private static void AddValues(NpgsqlCommand command, object?[] values)
    {
        foreach (var value in values)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = value ?? DBNull.Value });
        }
    }

    /// <summary>
    /// The rollups and counts of <see cref="QueryStatsIoDailyCountReadLiveTests.SeedAsync"/>, which reach today for the server ServerA, and raw rows. ServerA's raw
    /// rows sit in the first hour of today (the floor day), plus one credited row the day before it. ServerB has no hourly rollup row, so its raw rows are read from
    /// the window start: two credited hashes and one restart-only hash on day 12 back, one credited hash on day 5 back.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime today, CancellationToken ct)
    {
        await QueryStatsIoDailyCountReadLiveTests.SeedAsync(connection, today, ct);

        await InsertAsync(connection, ServerA, today.AddMinutes(10), "RA", 0, ct);
        await InsertAsync(connection, ServerA, today.AddMinutes(20), "RA", 120, ct);
        await InsertAsync(connection, ServerA, today.AddMinutes(30), "RB", 0, ct);
        await InsertAsync(connection, ServerA, today.AddMinutes(35), "RB", 0, ct);
        await InsertAsync(connection, ServerA, today.AddMinutes(40), "RC", null, ct);
        await InsertAsync(connection, ServerA, today.AddMinutes(45), "RD", null, ct);
        await InsertAsync(connection, ServerA, today.AddMinutes(50), "RD", 0, ct);
        await InsertAsync(connection, ServerA, today.AddMinutes(15), null, 120, ct);
        await InsertAsync(connection, ServerA, today.AddMinutes(16), null, 0, ct);
        await InsertAsync(connection, ServerA, today.AddDays(-1).AddMinutes(30), "RE", 120, ct);

        await InsertAsync(connection, ServerB, today.AddDays(-12).AddHours(2), "RX1", 120, ct);
        await InsertAsync(connection, ServerB, today.AddDays(-12).AddHours(3), "RX2", null, ct);
        await InsertAsync(connection, ServerB, today.AddDays(-12).AddHours(4), "RY", 0, ct);
        await InsertAsync(connection, ServerB, today.AddDays(-5).AddHours(6), "RZ", 120, ct);
    }

    private static async Task InsertAsync(NpgsqlConnection connection, int server, DateTime at, string? hash, int? interval, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand("""
            INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                                             delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
            VALUES ($1, $2, $3, 'range-read-server', 'db', $4, '0x01', 1, 1, 1, $5)
            """, connection);
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, Value = Interlocked.Increment(ref _collectionId) });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(at, DateTimeKind.Unspecified) });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = server });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)hash ?? DBNull.Value });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = (object?)interval ?? DBNull.Value });
        Assert.Equal(1, await insert.ExecuteNonQueryAsync(ct));
    }

    private static async Task<DateTime> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (DateTime)(await command.ExecuteScalarAsync(ct))!;
    }
}
