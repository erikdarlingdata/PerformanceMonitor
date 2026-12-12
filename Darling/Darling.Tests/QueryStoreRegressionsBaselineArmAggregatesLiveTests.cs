/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11220: the regressions statement's recent and baseline arms sum per plan before their UNION. The rows must stay the rows
/// of the statement before that change, which <see cref="QueryStoreRegressionsOldStatement"/> holds as text. The store is
/// <see cref="QueryStoreRegressionsRecentPartialDayLiveTests.SeedAsync"/>'s (daily totals, a partial recent day, several
/// intervals per key) plus rows for what the change could get wrong: a key whose text differs row to row so that MAX picks one
/// of them, NULL texts beside text, a key whose text lives only in <c>query_store_text</c>, one whose stored text differs from its
/// inline text, and per-row products (average times execution count) above 2^63, which only a numeric product survives.
/// Each of the four forms of the interval table read is compared on a 30 row page and on every row. The raw fallback, which reads
/// <c>query_store_stats</c> and no interval table, is compared the same way over the same rows copied there (plus older snapshots of
/// some intervals, which its dedupe must drop), with and without the daily totals.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres (inside SeedAsync) and works entirely inside it. */
public sealed class QueryStoreRegressionsBaselineArmAggregatesLiveTests
{
    private const int ServerId = 9606;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the #11220 live tests.";

    /// <summary>The seed's four forms of the statement: the plan resolved with its recent days, the same plan without them, the
    /// recent window all live on latest, and everything live on the wide table.</summary>
    private static List<(string Name, QueryStoreRegressionBaseline.Plan Plan)> Forms(QueryStoreRegressionsRecentPartialDayLiveTests.Store s, QueryStoreRegressionBaseline.Plan resolved) =>
    [
        ("recent days from the daily totals", resolved),
        ("latest with daily totals", resolved with { RecentDays = [] }),
        ("latest, all live", QueryStoreRegressionBaseline.AllLive(s.Start) with { RegularFromLatest = true }),
        ("wide, all live", QueryStoreRegressionBaseline.AllLive(s.Start)),
    ];

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Text that differs row to row, text beside NULL, a stored text with no inline text, a stored text that differs from the
    /// inline one, and products above 2^63.</summary>
    private static async Task SeedExtrasAsync(QueryStoreRegressionsRecentPartialDayLiveTests.Store s, CancellationToken ct)
    {
        /* Queries 3 and 11 and the two partial day queries: a text per interval, so MAX picks the greatest of seven. Query 3 also has NULL rows among them. */
        await ExecAsync(s.Connection, $@"
UPDATE collect.query_store_interval_latest
SET query_text = 'SELECT ' || query_id || ' variant ' || (runtime_stats_interval_id % 7)
WHERE server_id = {ServerId} AND query_id IN (3, 11, 9001, 9004);
UPDATE collect.query_store_interval_latest
SET query_text = NULL
WHERE server_id = {ServerId} AND query_id = 3 AND runtime_stats_interval_id % 3 = 0;", ct);

        /* Query 2 has no inline text at all and one in the text table. Query 8 has an inline text and a different stored one. */
        await ExecAsync(s.Connection, $@"
INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen)
VALUES ({ServerId}, 'qsPartial', 2, 'SELECT 2 /* stored only */', now()),
       ({ServerId}, 'qsPartial', 8, 'SELECT 8 /* stored, not the inline one */', now());", ct);

        /* Every row's average times its execution count passes 2^63 (9.2e18) on its own. Query 6 does it on its recent side only,
           so its rise is a cost row that sums such products. Query 16 does it on both sides. */
        await ExecAsync(s.Connection, $@"
UPDATE collect.query_store_interval_latest
SET avg_cpu_time_us = 9000000000000000000, avg_duration_us = 9000000000000000000
WHERE server_id = {ServerId} AND (query_id = 16 OR (query_id = 6 AND last_execution_time >= TIMESTAMP '{s.Start:yyyy-MM-dd HH:mm:ss}'));", ct);

        await s.RebuildAsync(ct);

        /* The wide form reads the wide table: it holds the same intervals, Regular, as the latest rows it is copied from. */
        await ExecAsync(s.Connection, $@"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 query_text, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, runtime_stats_interval_id)
SELECT collection_time, server_id, database_name, query_id, plan_id, 'Regular', first_execution_time, last_execution_time,
       query_text, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, runtime_stats_interval_id
FROM collect.query_store_interval_latest
WHERE server_id = {ServerId};", ct);
        await ExecAsync(s.Connection, "ANALYZE collect.query_store_interval_latest", ct);
        await ExecAsync(s.Connection, "ANALYZE collect.query_store_interval_wide", ct);
    }

    /// <summary>The statement the read runs for <paramref name="plan"/>, bound the way the read binds it, from the old text or the product's.
    /// The old text keeps the edge margin on every floor and on the high starts, as it was. The product's takes the longest interval as the
    /// live arms' floor and high start, as the reads do (#11220, <see cref="QueryStoreRegressionBaseline.LiveFloorFor"/>), or
    /// <paramref name="floorOverride"/>.</summary>
    private static (string Sql, Action<NpgsqlCommand> Bind) Statement(
        QueryStoreRegressionsRecentPartialDayLiveTests.Store s, QueryStoreRegressionBaseline.Plan plan, bool old, int limit, TimeSpan? floorOverride = null)
    {
        var floor = floorOverride ?? QueryStoreRegressionBaseline.LiveFloorFor(TimeSpan.FromMinutes(s.IntervalMinutes));
        var raised = QueryStoreRegressionBaseline.WithMeasuredHighStart(plan, old ? s.Margin : floor);
        var sql = old
            ? QueryStoreRegressionBaseline.Bind(
                QueryStoreRegressionsOldStatement.Statement(raised.BuiltDayCount > 0, raised.RegularFromLatest, QueryStoreRegressionBaseline.ReadsRecentDays(raised)),
                "$6", "$7", "$8", "$9", "$5", "$10", "$11", "$12", "$13", "$14", "$15", "$16", "$17")
            : DarlingQueryStoreRegressionReader.TableSqlFor(raised);
        if (s.Margin < QueryStoreIntervalWide.PurgeEdgeMargin)
        {
            sql = QueryStoreIntervalWide.WithEdgeMargin(sql, QueryStoreIntervalWide.EdgeMarginSqlFor(s.Margin));
        }

        if (!old)
        {
            sql = QueryStoreRegressionBaseline.WithLiveFloor(sql, floor);
        }

        return (sql, command => DarlingQueryStoreRegressionReader.AddParameters(
            command, ServerId, s.Start, s.Now, DatabaseFilter.All, limit, s.BaselineStart, raised));
    }

    [Theory]
    [InlineData(30, 60)]
    [InlineData(15 * 60, 60)]
    public async Task EveryForm_ReturnsTheRowsOfTheStatementBeforeTheArmsSummed(int minutesIntoDay0, int intervalMinutes)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var s = await QueryStoreRegressionsRecentPartialDayLiveTests.SeedAsync(minutesIntoDay0, intervalMinutes, ct);
        await SeedExtrasAsync(s, ct);
        var resolved = await QueryStoreRegressionsRecentPartialDayLiveTests.ResolveAsync(s, ct);
        await AssertEveryFormAsync(s, resolved, ct);
    }

    /// <summary>
    /// #11220: the live arms floor <c>first_execution_time</c> at the longest interval below an edge, not at the edge margin, and the
    /// rows must not change. The seeds put an interval across each edge for lengths and offsets that do not line up with the day: a
    /// 60-minute length whose boundaries sit at 30 and at 2 minutes past the hour (offsets that are not whole hours), and a 100-minute
    /// length, which does not divide a day, so a different phase crosses each midnight. The 2-minute offset puts an interval whose last
    /// execution is exactly at the edge, the farthest from its first, across both the window start (15:00) and midnight.
    /// </summary>
    [Theory]
    [InlineData(30, 60, 30)]
    [InlineData(15 * 60, 60, 2)]
    [InlineData(15 * 60, 100, 17)]
    public async Task EveryForm_ReturnsTheSameRowsAtTheLongestIntervalFloor_WhereIntervalsCrossAnEdge(int minutesIntoDay0, int intervalMinutes, int slotOffsetMinutes)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var s = await QueryStoreRegressionsRecentPartialDayLiveTests.SeedAsync(minutesIntoDay0, intervalMinutes, ct, slotOffsetMinutes: slotOffsetMinutes);
        await SeedExtrasAsync(s, ct);
        var resolved = await QueryStoreRegressionsRecentPartialDayLiveTests.ResolveAsync(s, ct);

        /* The seed proves nothing unless an interval crosses an edge the statement reads at: the window start and a midnight of the baseline. */
        var windowEdge = await CrossingAsync(s, s.Start, ct);
        var midnightEdge = await CrossingAsync(s, s.PartialDay, ct);
        Assert.True(windowEdge + midnightEdge > 0, "no interval crosses the window start or the partial day's midnight: the seed proves nothing");
        await AssertEveryFormAsync(s, resolved, ct);
    }

    /// <summary>The seeded intervals whose first execution is before <paramref name="edge"/> and whose last is at or after it.</summary>
    private static async Task<long> CrossingAsync(QueryStoreRegressionsRecentPartialDayLiveTests.Store s, DateTime edge, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"SELECT count(*) FROM collect.query_store_interval_latest WHERE server_id = {ServerId} AND first_execution_time < $1 AND last_execution_time >= $1", s.Connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = edge });
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// #11220: the floor is the tightest one that loses no row, and the differential sees a floor that is too tight. The seed's interval
    /// of 60 minutes with boundaries at 2 minutes past the hour has a first execution one minute into its slot and a last two minutes before
    /// its end, so it holds both 57 minutes apart and its last execution lands exactly on the window start and on a midnight. A floor of
    /// 57 minutes reads it, and a floor of 56 drops it from the baseline or the recent side, so the rows differ from the old statement's.
    /// </summary>
    [Fact]
    public async Task ATooNarrowFloor_DropsTheRowOfAnIntervalThatEndsAtTheEdge()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var s = await QueryStoreRegressionsRecentPartialDayLiveTests.SeedAsync(15 * 60, 60, ct, slotOffsetMinutes: 2);
        await SeedExtrasAsync(s, ct);
        var resolved = await QueryStoreRegressionsRecentPartialDayLiveTests.ResolveAsync(s, ct);
        foreach (var (name, plan) in Forms(s, resolved))
        {
            var (oldSql, bindOld) = Statement(s, plan, old: true, 5000);
            var (exactSql, bindExact) = Statement(s, plan, old: false, 5000, TimeSpan.FromMinutes(57));
            Assert.True(await StoreQueryDifferential.AssertSameRowsAsync(s.Connection, oldSql, bindOld, exactSql, bindExact, cancellationToken: ct) > 0, $"the {name} form returned no row");
            var (tightSql, bindTight) = Statement(s, plan, old: false, 5000, TimeSpan.FromMinutes(56));
            await Assert.ThrowsAnyAsync<Xunit.Sdk.XunitException>(
                () => StoreQueryDifferential.AssertSameRowsAsync(s.Connection, oldSql, bindOld, tightSql, bindTight, cancellationToken: ct));
        }
    }

    private static async Task AssertEveryFormAsync(
        QueryStoreRegressionsRecentPartialDayLiveTests.Store s, QueryStoreRegressionBaseline.Plan resolved, CancellationToken ct)
    {
        foreach (var (name, plan) in Forms(s, resolved))
        {
            foreach (var limit in new[] { 30, 5000 })
            {
                var (oldSql, bindOld) = Statement(s, plan, old: true, limit);
                var (newSql, bindNew) = Statement(s, plan, old: false, limit);
                try
                {
                    var rows = await StoreQueryDifferential.AssertSameRowsAsync(s.Connection, oldSql, bindOld, newSql, bindNew, cancellationToken: ct);
                    Assert.True(rows > 0, $"the {name} form returned no row at limit {limit}: the seed proves nothing");
                }
                catch (Exception e)
                {
                    throw new InvalidOperationException($"the {name} form at limit {limit}: {e.Message}", e);
                }
            }

            /* The seed reaches what the change could get wrong: the sample of the product's own statement is the text table's where it
               has one, else the greatest inline text of the key's recent rows, and a key whose products pass 2^63 is in the answer. */
            var (sql, bind) = Statement(s, plan, old: false, 5000);
            await using var command = new NpgsqlCommand(sql, s.Connection) { CommandTimeout = 300 };
            bind(command);
            var texts = new Dictionary<long, string?>();
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                var queryId = reader.GetOrdinal("query_id");
                var sample = reader.GetOrdinal("query_text_sample");
                while (await reader.ReadAsync(ct))
                {
                    texts[reader.GetInt64(queryId)] = reader.IsDBNull(sample) ? null : reader.GetString(sample);
                }
            }

            Assert.True(texts.ContainsKey(6), $"the {name} form has no row for the query whose per-row products pass 2^63");
            Assert.Equal("SELECT 2 /* stored only */", texts[2]);
            Assert.Equal("SELECT 8 /* stored, not the inline one */", texts[8]);
            Assert.StartsWith("SELECT 3 variant ", texts[3], StringComparison.Ordinal);
        }
    }

    /// <summary>The seed's rows again in <c>query_store_stats</c>, which the raw fallback reads: every interval's snapshot, and for
    /// queries 3 and 11 an older snapshot of each interval with fewer executions and a text that sorts last, which the dedupe must
    /// drop (a dedupe that kept it would change both the counts and the text).</summary>
    private static async Task SeedRawAsync(QueryStoreRegressionsRecentPartialDayLiveTests.Store s, CancellationToken ct)
    {
        const string columns = @"
(collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
 last_execution_time, query_text, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, replica_role, runtime_stats_interval_id)";
        await ExecAsync(s.Connection, $@"
INSERT INTO collect.query_store_stats {columns}
SELECT row_number() OVER (ORDER BY l.query_id, l.plan_id, l.runtime_stats_interval_id), l.collection_time, l.server_id, 'qspartial',
       l.database_name, l.query_id, l.plan_id, 'Regular', l.first_execution_time, l.last_execution_time, l.query_text, l.query_hash,
       l.execution_count, l.avg_duration_us, l.avg_cpu_time_us, l.replica_role, l.runtime_stats_interval_id
FROM collect.query_store_interval_latest AS l
WHERE l.server_id = {ServerId};

INSERT INTO collect.query_store_stats {columns}
SELECT 100000000 + row_number() OVER (ORDER BY l.query_id, l.plan_id, l.runtime_stats_interval_id), l.collection_time - interval '10 minutes', l.server_id,
       'qspartial', l.database_name, l.query_id, l.plan_id, 'Regular', l.first_execution_time, l.last_execution_time,
       'ZZZ stale snapshot', l.query_hash, 1, l.avg_duration_us / 2, l.avg_cpu_time_us / 2, l.replica_role, l.runtime_stats_interval_id
FROM collect.query_store_interval_latest AS l
WHERE l.server_id = {ServerId} AND l.query_id IN (3, 11);", ct);
        await ExecAsync(s.Connection, "ANALYZE collect.query_store_stats", ct);
    }

    /// <summary>The raw fallback's statement for <paramref name="plan"/>, from the old text or the product's.</summary>
    private static (string Sql, Action<NpgsqlCommand> Bind) RawStatement(
        QueryStoreRegressionsRecentPartialDayLiveTests.Store s, QueryStoreRegressionBaseline.Plan plan, bool old, int limit)
    {
        var daily = plan.BuiltDayCount > 0;
        var sql = old
            ? QueryStoreRegressionBaseline.Bind(
                QueryStoreRegressionsOldStatement.RawStatement(daily),
                "$6", "$7", "$8", "$9", "$5", "$10", "$11", "$12", "$13", "$14", "$15", "$16", "$17")
            : DarlingQueryStoreRegressionReader.BuildSql(wide: false, useDailyTotals: daily);
        return (sql, command => DarlingQueryStoreRegressionReader.AddParameters(
            command, ServerId, s.Start, s.Now, DatabaseFilter.All, limit, s.BaselineStart, plan));
    }

    [Theory]
    [InlineData(30, 60)]
    [InlineData(15 * 60, 60)]
    public async Task RawFallback_ReturnsTheRowsOfTheStatementBeforeTheArmsSummed(int minutesIntoDay0, int intervalMinutes)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var s = await QueryStoreRegressionsRecentPartialDayLiveTests.SeedAsync(minutesIntoDay0, intervalMinutes, ct);
        await SeedExtrasAsync(s, ct);
        await SeedRawAsync(s, ct);
        var resolved = await QueryStoreRegressionsRecentPartialDayLiveTests.ResolveAsync(s, ct);

        /* The raw statement names neither the recent days nor the interval tables: its plan has no recent days. */
        var forms = new List<(string Name, QueryStoreRegressionBaseline.Plan Plan)>
        {
            ("raw with daily totals", resolved with { RecentDays = [] }),
            ("raw, all live", QueryStoreRegressionBaseline.AllLive(s.Start)),
        };
        foreach (var (name, plan) in forms)
        {
            foreach (var limit in new[] { 30, 5000 })
            {
                var (oldSql, bindOld) = RawStatement(s, plan, old: true, limit);
                var (newSql, bindNew) = RawStatement(s, plan, old: false, limit);
                try
                {
                    var rows = await StoreQueryDifferential.AssertSameRowsAsync(s.Connection, oldSql, bindOld, newSql, bindNew, cancellationToken: ct);
                    Assert.True(rows > 0, $"the {name} form returned no row at limit {limit}: the seed proves nothing");
                }
                catch (Exception e)
                {
                    throw new InvalidOperationException($"the {name} form at limit {limit}: {e.Message}", e);
                }
            }

            var (sql, bind) = RawStatement(s, plan, old: false, 5000);
            await using var command = new NpgsqlCommand(sql, s.Connection) { CommandTimeout = 300 };
            bind(command);
            var texts = new Dictionary<long, string?>();
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                var queryId = reader.GetOrdinal("query_id");
                var sample = reader.GetOrdinal("query_text_sample");
                while (await reader.ReadAsync(ct))
                {
                    texts[reader.GetInt64(queryId)] = reader.IsDBNull(sample) ? null : reader.GetString(sample);
                }
            }

            Assert.True(texts.ContainsKey(6), $"the {name} form has no row for the query whose per-row products pass 2^63");
            Assert.Equal("SELECT 2 /* stored only */", texts[2]);
            Assert.Equal("SELECT 8 /* stored, not the inline one */", texts[8]);
            Assert.StartsWith("SELECT 3 variant ", texts[3], StringComparison.Ordinal);
        }
    }
}
