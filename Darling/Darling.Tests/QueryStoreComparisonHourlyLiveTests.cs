/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11493: the per-id hourly rollup of the Query Store wide table, <c>collect.query_store_comparison_hourly</c> (V361), built by the compose stamp's
/// hourly pass and tracked by <c>cmp_built_seq</c> on the ledger. Behaviour on a scratch store seeded by <see cref="ComposeStampLiveSupport"/>.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres and works entirely inside it, so it never touches the shared database and cannot race the
   live collection. */
public sealed class QueryStoreComparisonHourlyLiveTests
{
    private static string At(DateTime h) => ComposeStampLiveSupport.At(h);

    private static Task InsertCmpRowAsync(NpgsqlConnection connection, int serverId, DateTime collectionTime, string firstExecution, long queryId, int plan, string executionCount, string queryText, long interval, CancellationToken ct) =>
        ComposeStampLiveSupport.ExecAsync(connection, $@"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, max_duration_us, max_cpu_time_us, replica_role, runtime_stats_interval_id, query_text)
VALUES (TIMESTAMP '{At(collectionTime)}', {serverId}, 'dbC', {queryId}, {queryId * 10 + plan}, 'Regular', {firstExecution}, TIMESTAMP '{At(collectionTime)}',
        NULL, 'hC{queryId}', {executionCount}, {1000 * plan}, {500 / plan}, {30 / plan}, 2000, 900, NULL, {interval}, {queryText})", ct);

    /* The hour's wide rows grouped as the build groups them (rows with a positive count, first execution inside the margin), minus the table's rows: both directions must be empty. */
    private static Task<long> DifferenceAsync(NpgsqlConnection connection, CancellationToken ct) => ComposeStampLiveSupport.CountAsync(connection, $@"
WITH expected AS
(
    SELECT date_trunc('hour', w.collection_time) AS hour, w.server_id, w.database_name, w.query_hash, w.query_id,
           sum(w.execution_count)::bigint AS exec_count,
           sum(w.execution_count * w.avg_duration_us::double precision) AS duration_weight,
           sum(w.execution_count * w.avg_cpu_time_us::double precision) AS cpu_weight,
           sum(w.execution_count * w.avg_logical_io_reads::double precision) AS reads_weight,
           max(w.query_text) AS inline_text
    FROM collect.query_store_interval_wide AS w
    WHERE date_trunc('hour', w.collection_time) IN (SELECT hour FROM collect.query_store_compose_stamp_hours)
      AND w.execution_count > 0
      AND w.first_execution_time >= date_trunc('hour', w.collection_time) - {QueryStoreIntervalWide.PurgeEdgeMarginSql}
    GROUP BY 1, w.server_id, w.database_name, w.query_hash, w.query_id
),
actual AS
(
    SELECT hour, server_id, database_name, query_hash, query_id, exec_count, duration_weight, cpu_weight, reads_weight, inline_text
    FROM collect.query_store_comparison_hourly
)
SELECT (SELECT count(*) FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) AS a)
     + (SELECT count(*) FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) AS b)", ct);

    /* The pairs whose comparison sequence trails late_seq, as server:hour, so a test names exactly the pairs it expects. */
    private static Task<string> CmpStalePairsAsync(NpgsqlConnection connection, CancellationToken ct) => ComposeStampLiveSupport.TextAsync(connection, @"
SELECT coalesce(string_agg(server_id || ':' || to_char(hour, 'YYYY-MM-DD HH24'), ',' ORDER BY hour, server_id), '')
FROM collect.query_store_compose_stamp_built
WHERE cmp_built_seq IS DISTINCT FROM late_seq", ct);

    private static string Pair(int server, DateTime hour) => $"{server}:{hour:yyyy-MM-dd HH}";

    /* Every column of the ledger and every row version of the four sibling hourly tables except the comparison table, so a comparison-only build is shown to write none of them. */
    private static Task<string> SiblingsAsync(NpgsqlConnection connection, CancellationToken ct) => ComposeStampLiveSupport.TextAsync(connection, @"
SELECT coalesce((SELECT string_agg(concat_ws('/', server_id, hour, late_seq, built_seq, hash_built_seq, fleet_built_seq, top_built_seq, top_start_built_seq, built_at, source_rows, stamp_rows), ',' ORDER BY hour, server_id) FROM collect.query_store_compose_stamp_built), 'none')
    || '|' || coalesce((SELECT string_agg(xmin::text, ',' ORDER BY ctid) FROM collect.query_store_compose_stamp), 'none')
    || '|' || coalesce((SELECT string_agg(xmin::text, ',' ORDER BY ctid) FROM collect.query_store_compose_fleet), 'none')
    || '|' || coalesce((SELECT string_agg(xmin::text, ',' ORDER BY ctid) FROM collect.query_store_hash_hourly), 'none')
    || '|' || coalesce((SELECT string_agg(xmin::text, ',' ORDER BY ctid) FROM collect.query_store_top_hourly), 'none')", ct);

    [Fact]
    public async Task AFullBuildOfAnHourWritesTheGroupByOfItsWideRows_WithPositiveCountsOnly_AndTheLedgerCarriesTheFirstExecutionRange()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct, build: false);
        var bodySucceeded = false;
        try
        {
            var hour = hourNow.AddHours(-20);
            /* Two plans of one query on one server group together, and the same query on another server stays apart. A zero count, a NULL count and a first execution
               older than the margin leave no row. */
            await InsertCmpRowAsync(connection, 1, hour.AddMinutes(10), $"TIMESTAMP '{At(hour.AddMinutes(7))}'", 9101, 1, "5", "'select a'", 9_100_001, ct);
            await InsertCmpRowAsync(connection, 1, hour.AddMinutes(20), $"TIMESTAMP '{At(hour.AddMinutes(17))}'", 9101, 2, "6", "'select b'", 9_100_002, ct);
            await InsertCmpRowAsync(connection, 2, hour.AddMinutes(20), $"TIMESTAMP '{At(hour.AddMinutes(17))}'", 9101, 1, "4", "NULL", 9_100_003, ct);
            await InsertCmpRowAsync(connection, 1, hour.AddMinutes(30), $"TIMESTAMP '{At(hour.AddMinutes(27))}'", 9102, 1, "0", "'zero'", 9_100_004, ct);
            await InsertCmpRowAsync(connection, 1, hour.AddMinutes(35), $"TIMESTAMP '{At(hour.AddMinutes(32))}'", 9103, 1, "NULL", "'null'", 9_100_005, ct);
            await InsertCmpRowAsync(connection, 1, hour.AddMinutes(40), $"TIMESTAMP '{At(hour)}' - {QueryStoreIntervalWide.PurgeEdgeMarginSql} - interval '1 hour'", 9104, 1, "3", "'old'", 9_100_006, ct);
            Assert.Equal(ComposeStampLiveSupport.BuiltHours, await ComposeStampLiveSupport.BuildAllAsync(source, ct, ComposeStampLiveSupport.ClockWithin(hourNow)));

            /* The table is not empty (a build that wrote nothing would pass an equality of two empty sets), and it equals the grouping in both directions. */
            Assert.True(await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_hourly", ct) > 100);
            Assert.Equal(0, await DifferenceAsync(connection, ct));
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_hourly WHERE exec_count <= 0", ct));
            Assert.Equal(1, await ComposeStampLiveSupport.CountAsync(connection, $@"
SELECT count(*) FROM collect.query_store_comparison_hourly
WHERE hour = TIMESTAMP '{At(hour)}' AND server_id = 1 AND query_id = 9101 AND exec_count = 11 AND duration_weight = 17000 AND cpu_weight = 4000 AND reads_weight = 240 AND inline_text = 'select b'", ct));
            Assert.Equal(1, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_hourly WHERE hour = TIMESTAMP '{At(hour)}' AND server_id = 2 AND query_id = 9101 AND exec_count = 4 AND inline_text IS NULL", ct));
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_hourly WHERE query_id IN (9102, 9103, 9104)", ct));

            /* Every pair of a built hour is level for the comparison table, and its first-execution range is the range of the rows it rolled. */
            Assert.Equal(string.Empty, await CmpStalePairsAsync(connection, ct));
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, $@"
SELECT count(*)
FROM collect.query_store_compose_stamp_built AS b
LEFT JOIN
(
    SELECT date_trunc('hour', w.collection_time) AS hour, w.server_id, min(w.first_execution_time) AS fe_min, max(w.first_execution_time) AS fe_max
    FROM collect.query_store_interval_wide AS w
    WHERE w.execution_count > 0 AND w.first_execution_time >= date_trunc('hour', w.collection_time) - {QueryStoreIntervalWide.PurgeEdgeMarginSql}
    GROUP BY 1, 2
) AS e ON e.hour = b.hour AND e.server_id = b.server_id
WHERE b.cmp_fe_min IS DISTINCT FROM e.fe_min OR b.cmp_fe_max IS DISTINCT FROM e.fe_max", ct));
            Assert.True(await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE cmp_fe_min IS NOT NULL AND cmp_fe_min <= cmp_fe_max", ct) > 0);
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task ALateInsertAndAnUpdateThatMovesARowOutOfABuiltHour_LeaveCmpBuiltSeqBehindLateSeqForExactlyThoseServerHourPairs_AndTheNextTickRebuildsThem()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            Assert.Equal(string.Empty, await CmpStalePairsAsync(connection, ct));

            /* A late insert into a built hour of server 1. */
            var replayHour = hourNow.AddHours(-8);
            await ComposeStampLiveSupport.InsertRowAsync(connection, 1, replayHour.AddMinutes(55), 9_200_001, ct);
            Assert.Equal(Pair(1, replayHour), await CmpStalePairsAsync(connection, ct));
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_hourly WHERE query_hash = 'hashX'", ct));

            /* An update that moves a row of server 2 out of its built hour (into the current hour, the open interval's refresh): the OLD hour is the stale one. */
            var moveHour = hourNow.AddHours(-15);
            await ComposeStampLiveSupport.ExecAsync(connection, $@"
UPDATE collect.query_store_interval_wide SET collection_time = TIMESTAMP '{At(ComposeStampLiveSupport.InOpenHour(hourNow))}'
WHERE ctid = (SELECT ctid FROM collect.query_store_interval_wide WHERE server_id = 2 AND collection_time >= TIMESTAMP '{At(moveHour)}'
                AND collection_time < TIMESTAMP '{At(moveHour.AddHours(1))}' ORDER BY collection_time, query_id, plan_id LIMIT 1)", ct);
            Assert.Equal(Pair(2, moveHour) + "," + Pair(1, replayHour), await CmpStalePairsAsync(connection, ct));

            /* The ordinary tick rebuilds both pairs, and the table equals the grouping again, with the late row in it. */
            var tick = await ComposeStampLiveSupport.TickAtAsync(source, ComposeStampLiveSupport.ClockWithin(hourNow), ct);
            Assert.Equal(0, tick.Failed);
            Assert.Equal(string.Empty, await CmpStalePairsAsync(connection, ct));
            Assert.Equal(1, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_hourly WHERE hour = TIMESTAMP '{At(replayHour)}' AND server_id = 1 AND query_hash = 'hashX'", ct));
            Assert.Equal(0, await DifferenceAsync(connection, ct));
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task HoursBuiltBeforeTheRung_PlanAsComparisonOnlyNewestFirst_AndTheComparisonOnlyBuildWritesNoOtherRollupRowOrSequence()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            /* The shape of a store the rung just reached: every pair built, the comparison table empty and its ledger columns NULL. */
            await ComposeStampLiveSupport.ExecAsync(connection, "UPDATE collect.query_store_compose_stamp_built SET cmp_built_seq = NULL, cmp_fe_min = NULL, cmp_fe_max = NULL; DELETE FROM collect.query_store_comparison_hourly", ct);
            var clock = ComposeStampLiveSupport.ClockWithin(hourNow);
            var plan = await QueryStoreComposeStamp.PlanAsync(connection, clock, ComposeStampLiveSupport.RetentionDays, ct, clock);
            var all = plan.Builds.Concat(plan.ExtraBacklog ?? Array.Empty<QueryStoreComposeStamp.Build>()).ToList();
            Assert.All(all, b => Assert.True(b.CmpOnly && b.Stale && b.Backlog && !b.FleetOnly));
            Assert.Equal(QueryStoreComposeStamp.MaxBuildsPerTick, plan.Builds.Count);
            Assert.Equal(ComposeStampLiveSupport.ExtraBacklogHours, plan.ExtraBacklog!.Count);
            Assert.Equal(all.OrderByDescending(b => b.Hour).Select(b => b.Hour), all.Select(b => b.Hour));

            /* One hour on its own: its comparison rows and its pairs fill, and nothing else the ledger or the sibling tables hold changes. */
            var siblings = await SiblingsAsync(connection, ct);
            var hour = hourNow.AddHours(-10);
            Assert.NotNull(await QueryStoreComposeStamp.BuildCmpHourAsync(connection, hour, ct));
            Assert.Equal(siblings, await SiblingsAsync(connection, ct));
            Assert.True(await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_hourly WHERE hour = TIMESTAMP '{At(hour)}'", ct) > 0);
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_hourly WHERE hour <> TIMESTAMP '{At(hour)}'", ct));
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE hour = TIMESTAMP '{At(hour)}' AND cmp_built_seq IS DISTINCT FROM late_seq", ct));

            /* The ticks backfill every other hour, and the table then equals the wide table's grouping. */
            Assert.True(await ComposeStampLiveSupport.BuildAllAsync(source, ct, clock) > 0);
            Assert.Equal(siblings, await SiblingsAsync(connection, ct));
            Assert.Equal(string.Empty, await CmpStalePairsAsync(connection, ct));
            Assert.Equal(0, await DifferenceAsync(connection, ct));
            Assert.True(await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_hourly", ct) > 0);
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task TheCleanupRemovesComparisonRowsBelowTheFloor_IncludingTheRowsOfAnHourWithNoHoursRow_AndKeepsTheRest()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var clock = ComposeStampLiveSupport.ClockWithin(hourNow);
            var floor = QueryStoreComposeStamp.FloorHour(clock, ComposeStampLiveSupport.RetentionDays);
            await ComposeStampLiveSupport.ExecAsync(connection, $@"
INSERT INTO collect.query_store_comparison_hourly (hour, server_id, exec_count) VALUES
(TIMESTAMP '{At(floor.AddHours(-5))}', 1, 1), (TIMESTAMP '{At(floor.AddHours(-1))}', 1, 1), (TIMESTAMP '{At(floor)}', 1, 1)", ct);
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_compose_stamp_hours WHERE hour < TIMESTAMP '{At(floor)}'", ct));
            var kept = await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_hourly WHERE hour >= TIMESTAMP '{At(floor)}'", ct);
            var tick = await ComposeStampLiveSupport.TickAtAsync(source, clock, ct);
            Assert.Equal(0, tick.Failed);
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_hourly WHERE hour < TIMESTAMP '{At(floor)}'", ct));
            Assert.Equal(kept, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_hourly WHERE hour >= TIMESTAMP '{At(floor)}'", ct));
            Assert.Equal(1, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_hourly WHERE hour = TIMESTAMP '{At(floor)}' AND exec_count = 1 AND query_id IS NULL", ct));
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    /* The ledger upsert as a build that predates V361 wrote it: no comparison columns, so they keep whatever the pair had. */
    private const string PreV361UpsertBuiltSql = @"
INSERT INTO collect.query_store_compose_stamp_built AS b (server_id, hour, late_seq, built_seq, hash_built_seq, fleet_built_seq, top_built_seq, top_start_built_seq, built_at, source_rows, stamp_rows)
SELECT x.server_id, $1, 0, COALESCE(l.late_seq, 0), COALESCE(l.late_seq, 0), COALESCE(l.late_seq, 0), CASE WHEN $5 THEN COALESCE(l.late_seq, 0) END,
       CASE WHEN $5 THEN COALESCE(l.late_seq, 0) END, $2, COALESCE(r.source_rows, 0), COALESCE(r.stamp_rows, 0)
FROM
(
    SELECT u.server_id FROM unnest($3::integer[]) AS u (server_id)
    UNION
    SELECT s.server_id
    FROM collect.query_store_compose_stamp AS s
    WHERE $6::boolean
      AND s.collection_time >= $1
      AND s.collection_time < $1 + interval '1 hour'
) AS x
LEFT JOIN unnest($3::integer[], $4::bigint[]) AS l (server_id, late_seq) ON l.server_id = x.server_id
LEFT JOIN
(
    SELECT s.server_id, sum(s.wide_rows) AS source_rows, count(*) AS stamp_rows
    FROM collect.query_store_compose_stamp AS s
    WHERE s.collection_time >= $1
      AND s.collection_time < $1 + interval '1 hour'
      AND ($6::boolean OR s.server_id = ANY($3::integer[]))
    GROUP BY s.server_id
) AS r ON r.server_id = x.server_id
ON CONFLICT (server_id, hour) DO UPDATE
SET built_seq = EXCLUDED.built_seq,
    hash_built_seq = EXCLUDED.hash_built_seq,
    fleet_built_seq = EXCLUDED.fleet_built_seq,
    top_built_seq = EXCLUDED.top_built_seq,
    top_start_built_seq = EXCLUDED.top_start_built_seq,
    built_at = EXCLUDED.built_at,
    source_rows = EXCLUDED.source_rows,
    stamp_rows = EXCLUDED.stamp_rows;";

    [Fact]
    public async Task AnOldBuildsLedgerUpsert_LeavesThePairStaleForTheComparisonTable_AndTheComparisonOnlyPassRebuildsIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var hour = hourNow.AddHours(-12);
            await ComposeStampLiveSupport.InsertRowAsync(connection, 1, hour.AddMinutes(55), 9_300_001, ct);
            var lateSeq = await ComposeStampLiveSupport.CountAsync(connection, $"SELECT late_seq FROM collect.query_store_compose_stamp_built WHERE server_id = 1 AND hour = TIMESTAMP '{At(hour)}'", ct);
            Assert.Equal(1, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE server_id = 1 AND hour = TIMESTAMP '{At(hour)}' AND built_seq < late_seq", ct));

            /* The old build rebuilt the pair and recorded it as built for every table it knows. */
            await using (var upsert = new NpgsqlCommand(PreV361UpsertBuiltSql, connection))
            {
                upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(hour, DateTimeKind.Unspecified) });
                upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(hourNow, DateTimeKind.Unspecified) });
                upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = new[] { 1 } });
                upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = new[] { lateSeq } });
                upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = true });
                upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = false });
                await upsert.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE built_seq IS DISTINCT FROM late_seq OR hash_built_seq IS DISTINCT FROM late_seq OR fleet_built_seq IS DISTINCT FROM late_seq OR top_built_seq IS DISTINCT FROM late_seq OR top_start_built_seq IS DISTINCT FROM late_seq", ct));
            Assert.Equal(Pair(1, hour), await CmpStalePairsAsync(connection, ct));

            /* Only the comparison table differs, so the plan offers the hour as a comparison-only build, and the build brings in the late row. */
            var clock = ComposeStampLiveSupport.ClockWithin(hourNow);
            var plan = await QueryStoreComposeStamp.PlanAsync(connection, clock, ComposeStampLiveSupport.RetentionDays, ct, clock);
            var planned = plan.Builds.Concat(plan.ExtraBacklog ?? Array.Empty<QueryStoreComposeStamp.Build>()).Single();
            Assert.True(planned.CmpOnly && planned.Hour == hour);
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_hourly WHERE query_hash = 'hashX'", ct));
            Assert.Equal(1, (await ComposeStampLiveSupport.TickAtAsync(source, clock, ct)).Built);
            Assert.Equal(string.Empty, await CmpStalePairsAsync(connection, ct));
            Assert.Equal(1, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_hourly WHERE hour = TIMESTAMP '{At(hour)}' AND server_id = 1 AND query_hash = 'hashX'", ct));
            Assert.Equal(0, await DifferenceAsync(connection, ct));
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public async Task AFailingComparisonInsert_DoesNotFailTheHour_TheOtherTablesPairsAreBuilt_TheComparisonPairStaysUnset_AndTheComparisonOnlyPassFillsItLater()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct);
        var bodySucceeded = false;
        try
        {
            var hour = hourNow.AddHours(-12);
            var stamp = $"SELECT count(*) FROM collect.query_store_compose_stamp WHERE collection_time >= TIMESTAMP '{At(hour)}' AND collection_time < TIMESTAMP '{At(hour.AddHours(1))}'";
            var rows = await ComposeStampLiveSupport.CountAsync(connection, stamp, ct);
            var cmpRows = await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_hourly WHERE hour = TIMESTAMP '{At(hour)}'", ct);
            Assert.True(cmpRows > 0);
            await ComposeStampLiveSupport.ExecAsync(connection, @"
CREATE OR REPLACE FUNCTION collect.fail_11493() RETURNS trigger LANGUAGE plpgsql AS $f$
BEGIN
    RAISE EXCEPTION 'planted comparison insert failure 11493';
END
$f$;
CREATE TRIGGER trg_fail_11493 BEFORE INSERT ON collect.query_store_comparison_hourly FOR EACH ROW EXECUTE FUNCTION collect.fail_11493();", ct);

            /* A late write makes the pair stale for every table, so the tick runs the full build, whose comparison insert fails inside its savepoint. */
            await ComposeStampLiveSupport.InsertRowAsync(connection, 1, hour.AddMinutes(55), 9_400_001, ct);
            var tick = await ComposeStampLiveSupport.TickAtAsync(source, ComposeStampLiveSupport.ClockWithin(hourNow), ct);
            Assert.Equal(0, tick.Failed);
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_compose_stamp_failures WHERE hour = TIMESTAMP '{At(hour)}'", ct));
            Assert.Equal(rows + 1, await ComposeStampLiveSupport.CountAsync(connection, stamp, ct));

            /* Every other table's pairs are built, the comparison pair of server 1 is unset, and no other pair is stale for it. */
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE built_seq IS DISTINCT FROM late_seq OR hash_built_seq IS DISTINCT FROM late_seq OR fleet_built_seq IS DISTINCT FROM late_seq OR top_built_seq IS DISTINCT FROM late_seq OR top_start_built_seq IS DISTINCT FROM late_seq", ct));
            Assert.Equal(Pair(1, hour), await CmpStalePairsAsync(connection, ct));
            Assert.Equal(1, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE hour = TIMESTAMP '{At(hour)}' AND server_id = 1 AND cmp_built_seq IS NULL AND cmp_fe_min IS NULL AND cmp_fe_max IS NULL", ct));
            /* The savepoint took the failed delete and insert back: the hour still holds its old comparison rows, without the late row. */
            Assert.Equal(cmpRows, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_hourly WHERE hour = TIMESTAMP '{At(hour)}'", ct));
            Assert.Equal(0, await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_hourly WHERE query_hash = 'hashX'", ct));

            /* Once the failure is gone the comparison-only pass fills the hour. */
            await ComposeStampLiveSupport.ExecAsync(connection, "DROP TRIGGER trg_fail_11493 ON collect.query_store_comparison_hourly", ct);
            Assert.True(await ComposeStampLiveSupport.BuildAllAsync(source, ct, ComposeStampLiveSupport.ClockWithin(hourNow)) > 0);
            Assert.Equal(string.Empty, await CmpStalePairsAsync(connection, ct));
            Assert.Equal(1, await ComposeStampLiveSupport.CountAsync(connection, $"SELECT count(*) FROM collect.query_store_comparison_hourly WHERE hour = TIMESTAMP '{At(hour)}' AND server_id = 1 AND query_hash = 'hashX'", ct));
            Assert.Equal(0, await DifferenceAsync(connection, ct));
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }
}
