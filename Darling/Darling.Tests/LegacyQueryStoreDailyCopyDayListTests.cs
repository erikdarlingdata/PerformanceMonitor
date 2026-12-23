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
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.LegacyQueryStoreHourlyFreezeTests;

namespace Darling.Tests;

/// <summary>#12962: the list of days the corrected daily copy still has to move, and what it reads to find them.</summary>
/* #1776 own-store: every live test here works inside its own ScratchPostgres database. */
public sealed class LegacyQueryStoreDailyCopyDayListTests
{
    /// <summary>Days, order, total and limit, with gaps on both sides, and the edges of the range, in three session time zones. The
    /// missing days 34 and 35 span a daylight saving change in the second one.</summary>
    [Fact]
    public Task TheDayList_HoldsTheLegacyDaysInTheRange_NewestFirst_InEveryTimeZone()
        => RunLiveAsync("copy day list", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var corrected = await MaterializationAsync(connection, CorrectedDaily, ct);
            await DeleteDaysAsync(connection, await MaterializationAsync(connection, LegacyDaily, ct), [20, 21], ct);
            await DeleteDaysAsync(connection, corrected, [20, 25, 30, 31, 34, 35], ct);

            foreach (var zone in new[] { "UTC", "America/New_York", "Asia/Kolkata" })
            {
                await ExecuteAsync(connection, $"SET TIME ZONE '{zone}'", ct);

                /* Day 20 is missing from both sides, so it is not a day to copy. */
                await AssertDaysAsync(D0.AddDays(12), D0.AddDays(130), true, 100, [35, 34, 31, 30, 25], 5);
                await AssertDaysAsync(D0.AddDays(12), D0.AddDays(130), true, 2, [35, 34], 5);
                await AssertDaysAsync(D0.AddDays(18), D0.AddDays(28), false, 100, [27, 26, 25, 24, 23, 22, 19, 18], 8);
                await AssertDaysAsync(D0.AddDays(18), D0.AddDays(28), false, 3, [27, 26, 25], 8);

                /* A day at the start is in, a day at the end is out. */
                await AssertDaysAsync(D0.AddDays(25), D0.AddDays(31), true, 100, [30, 25], 2);
                await AssertDaysAsync(D0.AddDays(25), D0.AddDays(27), false, 100, [26, 25], 2);

                /* Bounds inside a day: the start's own day begins before it, the end's own day begins inside the range. */
                await AssertDaysAsync(D0.AddDays(25).AddHours(1), D0.AddDays(30).AddHours(1), true, 100, [30], 1);
                await AssertDaysAsync(D0.AddDays(25).AddHours(1), D0.AddDays(27).AddHours(1), false, 100, [27, 26], 2);

                await AssertDaysAsync(D0.AddDays(40), D0.AddDays(60), true, 100, [], 0);
            }

            async Task AssertDaysAsync(DateTime from, DateTime to, bool onlyMissing, int limit, int[] days, int total)
            {
                var (found, count) = await ReadListAsync(connection, corrected, from, to, onlyMissing, limit, ct);
                Assert.Equal(days, found);
                Assert.Equal(total, count);
            }
        });

    /// <summary>A day the corrected daily holds only in part (one of its six servers) counts as present: the slice cursor and the owed
    /// days finish such a day, not this list.</summary>
    [Fact]
    public Task APartlyCopiedDay_CountsAsPresent()
        => RunLiveAsync("copy day list, partial day", async (connection, ct) =>
        {
            await SeedServersBelowFloorAsync(connection, ct);
            var corrected = await MaterializationAsync(connection, CorrectedDaily, ct);
            await KeepOneServerAsync(connection, corrected, 12, ct);
            await DeleteDaysAsync(connection, corrected, [40], ct);

            await AssertListAsync(50, true, [40, 11, 10]);
            await AssertListAsync(14, false, [13, 12, 11, 10]);

            async Task AssertListAsync(int to, bool onlyMissing, int[] days)
            {
                var (found, total) = await ReadListAsync(connection, corrected, D0.AddDays(10), D0.AddDays(to), onlyMissing, 100, ct);
                Assert.Equal(days, found);
                Assert.Equal(days.Length, total);
            }
        });

    /// <summary>With 3,001 rows a day in the corrected daily, over several chunks, the read of the missing days takes at most one row for
    /// each day asked about, with every chunk that ends by day 110 compressed and with none. An uncompressed chunk counts the rows a scan
    /// reads and throws away for a missing day too.</summary>
    [Fact]
    public Task TheMissingDays_ReadAtMostOneCorrectedRowADay()
        => RunLiveAsync("copy day list plan", async (connection, ct) =>
        {
            await SeedDeeperLegacyAsync(connection, ct);
            var corrected = await MaterializationAsync(connection, CorrectedDaily, ct);
            await ExecuteAsync(connection, $@"
INSERT INTO {corrected}
SELECT (jsonb_populate_record(m, jsonb_build_object('query_hash', '0x' || lpad(to_hex(n), 16, '0')))).*
FROM {corrected} AS m
CROSS JOIN generate_series(1, 3000) AS n
WHERE m.bucket >= '{D0.AddDays(13):yyyy-MM-dd}'::timestamp", ct);
            await DeleteDaysAsync(connection, corrected, [30, 50, 70, 125], ct);
            await ExecuteAsync(connection, $"ANALYZE {corrected}", ct);

            var chunks = new HashSet<string>(StringComparer.Ordinal);
            await using (var names = new NpgsqlCommand($"SELECT relname::text FROM pg_class WHERE oid IN (SELECT show_chunks('{corrected}'::regclass))", connection))
            {
                await using var reader = await names.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    chunks.Add(reader.GetString(0));
                }
            }

            Assert.True(chunks.Count > 4, $"The corrected daily needs several chunks, it has {chunks.Count}.");
            await AssertRowsAsync(withRemoved: true);

            await ExecuteAsync(connection, TimescaleSupport.EnableAggregateCompressionSql(CorrectedDaily), ct);
            await ExecuteAsync(connection, $"SELECT compress_chunk(c) FROM (SELECT c FROM show_chunks('{corrected}'::regclass, older_than => '{D0.AddDays(110):yyyy-MM-dd}'::timestamp) AS c) AS old", ct);
            await ExecuteAsync(connection, $"ANALYZE {corrected}", ct);
            await AssertRowsAsync(withRemoved: false);

            async Task AssertRowsAsync(bool withRemoved)
            {
                await using var explain = DayList(
                    connection, "EXPLAIN (ANALYZE, FORMAT JSON) ", corrected, D0.AddDays(13), D0.AddDays(130), onlyMissing: true, limit: 1);
                var json = Convert.ToString(await explain.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!;
                using var plan = JsonDocument.Parse(json);
                var rows = RowsScanned(plan.RootElement[0].GetProperty("Plan"), chunks, withRemoved);
                Assert.True(rows is > 0 and <= 117, $"117 days took {rows} rows of the corrected daily (removed rows counted: {withRemoved}): {json}");
            }
        });

    /// <summary>The rows the scans of <paramref name="chunks"/> returned, over all loops, and with <paramref name="withRemoved"/> the rows
    /// their filters removed too.</summary>
    internal static double RowsScanned(JsonElement node, HashSet<string> chunks, bool withRemoved)
    {
        var rows = 0.0;
        if (node.TryGetProperty("Relation Name", out var name) && chunks.Contains(name.GetString()!))
        {
            var removed = withRemoved && node.TryGetProperty("Rows Removed by Filter", out var filtered) ? filtered.GetDouble() : 0;
            rows = (node.GetProperty("Actual Rows").GetDouble() + removed) * node.GetProperty("Actual Loops").GetDouble();
        }

        return node.TryGetProperty("Plans", out var children)
            ? rows + children.EnumerateArray().Sum(child => RowsScanned(child, chunks, withRemoved))
            : rows;
    }

    private static async Task<(List<int> Days, int Total)> ReadListAsync(
        NpgsqlConnection connection, string corrected, DateTime from, DateTime to, bool onlyMissing, int limit, CancellationToken ct)
    {
        await using var read = DayList(connection, string.Empty, corrected, from, to, onlyMissing, limit);
        await using var reader = await read.ExecuteReaderAsync(ct);
        var days = new List<int>();
        var total = 0;
        while (await reader.ReadAsync(ct))
        {
            var day = reader.GetDateTime(0);
            Assert.Equal(TimeSpan.Zero, day.TimeOfDay);
            days.Add((day - D0).Days);
            total = reader.GetInt32(1);
        }

        return (days, total);
    }

    private static async Task KeepOneServerAsync(NpgsqlConnection connection, string corrected, int day, CancellationToken ct)
    {
        await using var delete = new NpgsqlCommand($"DELETE FROM {corrected} WHERE bucket = $1 AND server_id <> $2", connection);
        delete.Parameters.AddWithValue(D0.AddDays(day));
        delete.Parameters.AddWithValue(ServerId);
        Assert.Equal(5, await delete.ExecuteNonQueryAsync(ct));
    }

    private static NpgsqlCommand DayList(
        NpgsqlConnection connection, string prefix, string materialization, DateTime from, DateTime to, bool onlyMissing, int limit)
    {
        var command = new NpgsqlCommand(prefix + TimescaleSupport.QueryStoreDailyCopyDaysSql(materialization, onlyMissing), connection);
        command.Parameters.AddWithValue(from);
        command.Parameters.AddWithValue(to);
        command.Parameters.AddWithValue(limit);
        return command;
    }

    private static async Task DeleteDaysAsync(NpgsqlConnection connection, string materialization, int[] days, CancellationToken ct)
    {
        await using var delete = new NpgsqlCommand($"DELETE FROM {materialization} WHERE bucket = ANY($1)", connection);
        delete.Parameters.AddWithValue(days.Select(d => D0.AddDays(d)).ToArray());
        Assert.True(await delete.ExecuteNonQueryAsync(ct) >= days.Length);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        /* The set-up fills and compresses hundreds of thousands of rows, which can pass the default 30 seconds on a busy machine. */
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 180 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
