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
/// #13117: <c>collect.query_store_trend_hourly</c>, built by the compose stamp's hourly pass and tracked by <c>trend_built_seq</c> on its ledger.
/// Behaviour on a scratch store seeded by <see cref="ComposeStampLiveSupport"/>.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test works entirely inside its own ScratchPostgres database. */
public sealed class QueryStoreTrendHourlyLiveTests
{
    private static string At(DateTime h) => ComposeStampLiveSupport.At(h);

    private static Task InsertIntervalRowAsync(NpgsqlConnection connection, DateTime collectionTime, string database, long queryId, DateTime? intervalStart, int executions, int averageUs, CancellationToken ct) =>
        ComposeStampLiveSupport.ExecAsync(connection, $@"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 query_hash, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc, interval_end_time_utc)
VALUES (TIMESTAMP '{At(collectionTime)}', 1, '{database}', {queryId}, {queryId}, 'Regular', TIMESTAMP '{At(collectionTime.AddMinutes(-5))}', TIMESTAMP '{At(collectionTime)}',
        'hT{queryId}', {executions}, {averageUs}, {9_500_000 + queryId},
        {(intervalStart is { } s ? $"TIMESTAMP '{At(s)}'" : "NULL")}, {(intervalStart is { } e ? $"TIMESTAMP '{At(e.AddHours(1))}'" : "NULL")})", ct);

    /* The totals of the wide table's built hours per (hour, server, database), minus the trend table's: both directions must be empty. */
    private static Task<long> DifferenceAsync(NpgsqlConnection connection, CancellationToken ct) => ComposeStampLiveSupport.CountAsync(connection, @"
WITH expected AS
(
    SELECT date_trunc('hour', w.collection_time) AS hour, w.server_id, w.database_name, count(*)::numeric AS n,
           sum(w.execution_count)::numeric AS ec, sum(w.avg_duration_us::numeric * w.execution_count) AS dur, max(w.collection_time) AS newest
    FROM collect.query_store_interval_wide AS w
    WHERE date_trunc('hour', w.collection_time) IN (SELECT hour FROM collect.query_store_compose_stamp_hours)
    GROUP BY 1, w.server_id, w.database_name
),
actual AS
(
    SELECT hour, server_id, database_name, sum(wide_rows) AS n, sum(ec_sum) AS ec, sum(dur_wsum) AS dur, max(last_collection_time) AS newest
    FROM collect.query_store_trend_hourly
    GROUP BY hour, server_id, database_name
)
SELECT (SELECT count(*) FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) AS a)
     + (SELECT count(*) FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) AS b)", ct);

    private static Task<string> StalePairsAsync(NpgsqlConnection connection, CancellationToken ct) => ComposeStampLiveSupport.TextAsync(connection, @"
SELECT coalesce(string_agg(server_id || ':' || to_char(hour, 'YYYY-MM-DD HH24'), ',' ORDER BY hour, server_id), '')
FROM collect.query_store_compose_stamp_built
WHERE trend_built_seq IS DISTINCT FROM late_seq", ct);

    private static string Pair(int server, DateTime hour) => $"{server}:{hour:yyyy-MM-dd HH}";

    /* Every other ledger column and every row version of the five sibling hourly tables. */
    private static Task<string> SiblingsAsync(NpgsqlConnection connection, CancellationToken ct) => ComposeStampLiveSupport.TextAsync(connection, @"
SELECT (SELECT md5(string_agg((to_jsonb(b) - 'trend_built_seq')::text, ',' ORDER BY hour, server_id)) FROM collect.query_store_compose_stamp_built AS b)
    || '|' || (SELECT md5(string_agg(xmin::text || ctid::text, ',' ORDER BY ctid)) FROM collect.query_store_compose_stamp)
    || '|' || (SELECT md5(string_agg(xmin::text || ctid::text, ',' ORDER BY ctid)) FROM collect.query_store_compose_fleet)
    || '|' || (SELECT md5(string_agg(xmin::text || ctid::text, ',' ORDER BY ctid)) FROM collect.query_store_hash_hourly)
    || '|' || (SELECT md5(string_agg(xmin::text || ctid::text, ',' ORDER BY ctid)) FROM collect.query_store_top_hourly)
    || '|' || (SELECT md5(string_agg(xmin::text || ctid::text, ',' ORDER BY ctid)) FROM collect.query_store_comparison_hourly)", ct);

    [Fact]
    public async Task ABuiltHourHoldsTheIntervalTablesTotals_ForAnIntervalCollectedInTwoHoursAndTwoDatabases_AndKeepsRowsWithNoStartApart()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct, build: false);
        var clock = ComposeStampLiveSupport.ClockWithin(hourNow);
        var bodySucceeded = false;
        try
        {
            var start = hourNow.AddHours(-20);
            await InsertIntervalRowAsync(connection, start.AddMinutes(41), "dbA", 1, start, 5, 1000, ct);
            await InsertIntervalRowAsync(connection, start.AddMinutes(51), "dbA", 2, start, 2, 100, ct);
            await InsertIntervalRowAsync(connection, start.AddMinutes(66), "dbA", 3, start, 7, 2000, ct);
            await InsertIntervalRowAsync(connection, start.AddMinutes(71), "dbB", 1, start, 3, 500, ct);
            await InsertIntervalRowAsync(connection, start.AddMinutes(72), "dbB", 4, null, 11, 10, ct);
            await ComposeStampLiveSupport.BuildAllAsync(source, ct, clock);

            Assert.Equal("0:dbA:7:5200:51,1:dbA:7:14000:66,1:dbB:3:1500:71", await ComposeStampLiveSupport.TextAsync(connection, $@"
SELECT string_agg(concat_ws(':', extract(hour FROM hour - interval_start_time_utc), database_name, ec_sum, dur_wsum, extract(epoch FROM last_collection_time - interval_start_time_utc)::integer / 60), ',' ORDER BY hour, database_name)
FROM collect.query_store_trend_hourly
WHERE interval_start_time_utc = TIMESTAMP '{At(start)}' AND interval_end_time_utc = TIMESTAMP '{At(start.AddHours(1))}' AND database_name IN ('dbA', 'dbB')", ct));
            Assert.Equal($"{At(start.AddHours(1))}:11:110", await ComposeStampLiveSupport.TextAsync(connection, @"
SELECT string_agg(to_char(hour, 'YYYY-MM-DD HH24:MI:SS.US') || ':' || ec_sum || ':' || dur_wsum, ',') FROM collect.query_store_trend_hourly WHERE interval_start_time_utc IS NULL", ct));
            Assert.Equal(0, await DifferenceAsync(connection, ct));
            Assert.Equal(string.Empty, await StalePairsAsync(connection, ct));
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task ALateWriteAndARowThatLeavesAnHour_RebuildThosePairsOnly()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var clock = ComposeStampLiveSupport.ClockWithin(hourNow);
        var bodySucceeded = false;
        try
        {
            var lateHour = hourNow.AddHours(-10);
            var leftHour = hourNow.AddHours(-15);
            await InsertIntervalRowAsync(connection, lateHour.AddMinutes(41), "dbA", 1, lateHour, 5, 1000, ct);
            await ComposeStampLiveSupport.ExecAsync(connection, $@"
UPDATE collect.query_store_interval_wide SET collection_time = TIMESTAMP '{At(ComposeStampLiveSupport.InOpenHour(hourNow))}'
WHERE ctid = (SELECT ctid FROM collect.query_store_interval_wide WHERE server_id = 2 AND collection_time >= TIMESTAMP '{At(leftHour)}'
                AND collection_time < TIMESTAMP '{At(leftHour.AddHours(1))}' ORDER BY collection_time, query_id, plan_id LIMIT 1)
  AND server_id = 2 AND collection_time >= TIMESTAMP '{At(leftHour)}' AND collection_time < TIMESTAMP '{At(leftHour.AddHours(1))}'", ct);
            Assert.Equal(Pair(2, leftHour) + "," + Pair(1, lateHour), await StalePairsAsync(connection, ct));

            var others = $@"
SELECT md5(string_agg(xmin::text || ctid::text, ',' ORDER BY ctid)) FROM collect.query_store_trend_hourly
WHERE NOT (hour = TIMESTAMP '{At(lateHour)}' AND server_id = 1) AND NOT (hour = TIMESTAMP '{At(leftHour)}' AND server_id = 2)";
            var before = await ComposeStampLiveSupport.TextAsync(connection, others, ct);
            Assert.Equal(0, (await ComposeStampLiveSupport.TickAtAsync(source, clock, ct)).Failed);
            Assert.Equal(string.Empty, await StalePairsAsync(connection, ct));
            Assert.Equal(0, await DifferenceAsync(connection, ct));
            Assert.Equal(before, await ComposeStampLiveSupport.TextAsync(connection, others, ct));
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task HoursBuiltBeforeTheRung_AndAnHourAnOlderBuildRewrote_FillTheTrendTableAlone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var clock = ComposeStampLiveSupport.ClockWithin(hourNow);
        var bodySucceeded = false;
        try
        {
            await ComposeStampLiveSupport.ExecAsync(connection, "UPDATE collect.query_store_compose_stamp_built SET trend_built_seq = NULL; DELETE FROM collect.query_store_trend_hourly", ct);
            var siblings = await SiblingsAsync(connection, ct);
            Assert.Equal(ComposeStampLiveSupport.BuiltHours, await ComposeStampLiveSupport.BuildAllAsync(source, ct, clock));
            Assert.Equal(siblings, await SiblingsAsync(connection, ct));
            Assert.Equal(string.Empty, await StalePairsAsync(connection, ct));
            Assert.Equal(0, await DifferenceAsync(connection, ct));

            /* An older build rewrites a pair after a late write: it levels every sequence it knows and leaves trend_built_seq behind. */
            var hour = hourNow.AddHours(-12);
            await InsertIntervalRowAsync(connection, hour.AddMinutes(41), "dbA", 1, hour, 5, 1000, ct);
            await ComposeStampLiveSupport.ExecAsync(connection, @"
UPDATE collect.query_store_compose_stamp_built
SET built_seq = late_seq, hash_built_seq = late_seq, fleet_built_seq = late_seq, top_built_seq = late_seq, top_start_built_seq = late_seq, cmp_built_seq = late_seq", ct);
            Assert.Equal(Pair(1, hour), await StalePairsAsync(connection, ct));
            siblings = await SiblingsAsync(connection, ct);
            Assert.Equal(1, await ComposeStampLiveSupport.BuildAllAsync(source, ct, clock));
            Assert.Equal(siblings, await SiblingsAsync(connection, ct));
            Assert.Equal(string.Empty, await StalePairsAsync(connection, ct));
            Assert.Equal(0, await DifferenceAsync(connection, ct));
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task AFailedTrendInsert_LeavesTheHourBuiltForTheOtherTables_AndTheTrendAloneIsRetried()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var clock = ComposeStampLiveSupport.ClockWithin(hourNow);
        var bodySucceeded = false;
        try
        {
            var hour = hourNow.AddHours(-8);
            await InsertIntervalRowAsync(connection, hour.AddMinutes(41), "dbA", 1, hour, 5, 1000, ct);
            await ComposeStampLiveSupport.ExecAsync(connection, @"
CREATE FUNCTION collect.fail_13117() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN RAISE EXCEPTION 'planted'; END $f$;
CREATE TRIGGER trg_fail_13117 BEFORE INSERT ON collect.query_store_trend_hourly FOR EACH ROW EXECUTE FUNCTION collect.fail_13117();", ct);
            Assert.Equal(0, (await ComposeStampLiveSupport.TickAtAsync(source, clock, ct)).Failed);
            Assert.Equal(1, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_hash_hourly WHERE query_hash = 'hT1'", ct));
            Assert.Equal(Pair(1, hour), await StalePairsAsync(connection, ct));

            await ComposeStampLiveSupport.ExecAsync(connection, "DROP TRIGGER trg_fail_13117 ON collect.query_store_trend_hourly", ct);
            var siblings = await SiblingsAsync(connection, ct);
            Assert.Equal(1, await ComposeStampLiveSupport.BuildAllAsync(source, ct, clock));
            Assert.Equal(siblings, await SiblingsAsync(connection, ct));
            Assert.Equal(string.Empty, await StalePairsAsync(connection, ct));
            Assert.Equal(0, await DifferenceAsync(connection, ct));
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task TheCleanupRemovesTrendRowsBelowTheFloor_AndKeepsTheRest()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var clock = ComposeStampLiveSupport.ClockWithin(hourNow);
        var bodySucceeded = false;
        try
        {
            var floor = QueryStoreComposeStamp.FloorHour(clock, ComposeStampLiveSupport.RetentionDays);
            await ComposeStampLiveSupport.ExecAsync(connection, $@"
INSERT INTO collect.query_store_trend_hourly (hour, server_id, last_collection_time, wide_rows)
SELECT h, 1, h, 1 FROM unnest(ARRAY[TIMESTAMP '{At(floor.AddHours(-5))}', TIMESTAMP '{At(floor.AddHours(-1))}', TIMESTAMP '{At(floor)}']) AS h", ct);
            var kept = await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) - 2 FROM collect.query_store_trend_hourly", ct);
            Assert.Equal(0, (await ComposeStampLiveSupport.TickAtAsync(source, clock, ct)).Failed);
            Assert.Equal(kept, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_trend_hourly", ct));
            Assert.Equal(At(floor), await ComposeStampLiveSupport.TextAsync(connection, "SELECT to_char(min(hour), 'YYYY-MM-DD HH24:MI:SS.US') FROM collect.query_store_trend_hourly", ct));
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }
}
