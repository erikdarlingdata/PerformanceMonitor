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
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10111: the Query Store slicer's read through the closed-day rollup returns the buckets and values of the one-floor statement
/// (<see cref="OneFloorSql"/>: each interval-table arm with the 26 hour floor and the 25 hour upper slack, the distinct-query count over
/// (bucket, query_id) pairs). The store is <see cref="QueryStoreClosedDayRollupLiveTests"/>'s, with every seeded day built, plus four rows
/// that sit on the arms' own bounds: a row whose interval starts on the midnight after the last served day and whose first execution is
/// in the served day before it, a row with no interval start collected two hours after that midnight and first executed twenty hours
/// before it, and the same two shapes at a window start inside a day. Each window is read with
/// <see cref="QueryStoreBackgroundIndexes.WideNullStartFirstExec"/> not built and again with it built.
/// </summary>
[Collection(ViewerLoggerStaticsCollection.Name)]
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres and works entirely inside it. */
public sealed class QueryStoreSlicerRollupOracleLiveTests
{
    private const int ServerId = QueryStoreClosedDayRollupLiveTests.ServerId;

    private static readonly DateTime DataEnd = QueryStoreClosedDayRollupLiveTests.DataEnd;

    /// <summary>The midnight after the last day the rollup serves for a window that ends five hours into the next day.</summary>
    private static readonly DateTime EdgeMidnight = DataEnd.AddDays(-3);

    /// <summary>A window start inside a day: the interval table serves from here to the next midnight.</summary>
    private static readonly DateTime LeadStart = DataEnd.AddDays(-30).AddHours(13);

    /// <summary>CPU of the four bound rows in milliseconds, each far above a seeded bucket's total, so a bucket that holds one says so.</summary>
    private const double EdgeWithStartCpuMs = 7_000_000, EdgeNullStartCpuMs = 9_000_000, LeadWithStartCpuMs = 11_000_000, LeadNullStartCpuMs = 13_000_000;

    private const string OneFloorSql = """
        WITH binned AS NOT MATERIALIZED (
            SELECT
                query_id,
                date_bin(CAST($5 AS integer) * INTERVAL '1 minute', COALESCE(interval_start_time_utc, collection_time), TIMESTAMP '2000-01-01 00:00:00') AS bucket,
                CAST(avg_cpu_time_us AS double precision) * execution_count AS cpu,
                CAST(avg_duration_us AS double precision) * execution_count AS dur,
                CAST(avg_logical_io_reads AS double precision) * execution_count AS reads,
                CAST(avg_logical_io_writes AS double precision) * execution_count AS writes,
                CAST(avg_physical_io_reads AS double precision) * execution_count AS preads
            FROM collect.query_store_interval_wide
            WHERE server_id = $1
            AND   COALESCE(interval_start_time_utc, collection_time) >= $2
            AND   COALESCE(interval_start_time_utc, collection_time) < $6::timestamp
            AND   first_execution_time >= $2 - interval '1560 minutes'
            AND   first_execution_time <= $6::timestamp + interval '1500 minutes'
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            UNION ALL
            SELECT
                query_id,
                date_bin(CAST($5 AS integer) * INTERVAL '1 minute', COALESCE(interval_start_time_utc, collection_time), TIMESTAMP '2000-01-01 00:00:00') AS bucket,
                CAST(avg_cpu_time_us AS double precision) * execution_count AS cpu,
                CAST(avg_duration_us AS double precision) * execution_count AS dur,
                CAST(avg_logical_io_reads AS double precision) * execution_count AS reads,
                CAST(avg_logical_io_writes AS double precision) * execution_count AS writes,
                CAST(avg_physical_io_reads AS double precision) * execution_count AS preads
            FROM collect.query_store_interval_wide
            WHERE server_id = $1
            AND   COALESCE(interval_start_time_utc, collection_time) >= $7::timestamp
            AND   COALESCE(interval_start_time_utc, collection_time) < $3
            AND   first_execution_time >= $7::timestamp - interval '1560 minutes'
            AND   first_execution_time <= $3 + interval '1500 minutes'
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            UNION ALL
            SELECT
                query_id,
                date_bin(CAST($5 AS integer) * INTERVAL '1 minute', hour_utc, TIMESTAMP '2000-01-01 00:00:00') AS bucket,
                cpu_wsum AS cpu,
                duration_wsum AS dur,
                logical_reads_wsum AS reads,
                logical_writes_wsum AS writes,
                physical_reads_wsum AS preads
            FROM collect.query_store_slicer_hourly
            WHERE server_id = $1
            AND   hour_utc >= $6::timestamp
            AND   hour_utc < $7::timestamp
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
        ),
        sums AS (
            /* #8549: the bucket totals are added straight off the binned rows. They used to be summed per (bucket, query_id) first, which made
               the sort or hash carry all five sums on a 2.5-million-group step: on a field store that was a sort of 2.77 million wide rows
               (about 196 MB of temp files) and then two more aggregate steps. Only the distinct-query count needs the pairs. */
            SELECT
                bucket,
                SUM(cpu) AS cpu,
                SUM(dur) AS dur,
                SUM(reads) AS reads,
                SUM(writes) AS writes,
                SUM(preads) AS preads
            FROM binned
            GROUP BY bucket
        ),
        counts AS (
            /* One narrow row per (bucket, query_id): the grouping carries two columns and no sums. A NULL query_id is never counted, as
               COUNT(DISTINCT) skips it, but its work is still in sums above. */
            SELECT
                bucket,
                COUNT(*) AS query_count
            FROM
            (
                SELECT bucket, query_id
                FROM binned
                WHERE query_id IS NOT NULL
                GROUP BY bucket, query_id
            ) AS pairs
            GROUP BY bucket
        ),
        parts AS (
            /* One row per bucket from each side, stacked and added up below. Joining the two aggregates instead made the planner sort the
               2.7 million wide rows by bucket to feed a merge join (#8549). */
            SELECT bucket, CAST(NULL AS bigint) AS query_count, cpu, dur, reads, writes, preads
            FROM sums
            UNION ALL
            SELECT bucket, query_count, NULL, NULL, NULL, NULL, NULL
            FROM counts
        )
        SELECT
            bucket,
            CAST(COALESCE(SUM(query_count), 0) AS bigint) AS query_count,
            COALESCE(SUM(cpu), 0) / 1000.0 AS total_cpu_ms,
            COALESCE(SUM(dur), 0) / 1000.0 AS total_duration_ms,
            COALESCE(SUM(reads), 0) AS total_reads,
            COALESCE(SUM(writes), 0) AS total_writes,
            COALESCE(SUM(preads), 0) AS total_physical_reads
        FROM parts
        GROUP BY bucket
        ORDER BY bucket
        """;

    /// <summary>The four rows on the arms' bounds. @edge is <see cref="EdgeMidnight"/>, @lead is <see cref="LeadStart"/>.</summary>
    private const string BoundRowsSql = @"
INSERT INTO collect.query_store_interval_wide
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_hash, execution_count, avg_duration_us, min_duration_us, max_duration_us, avg_cpu_time_us, min_cpu_time_us, max_cpu_time_us,
     avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads, avg_rowcount, plan_type, is_forced_plan, compatibility_level,
     query_plan_hash, replica_role, runtime_stats_interval_id, interval_start_time_utc)
SELECT r.collected, @server_id, 'rollA', r.query_id, r.query_id, 'Regular', r.first_execution, r.collected,
       '0xBOUND' || r.query_id, 1, r.cpu_us * 2, 10, r.cpu_us * 3, r.cpu_us, 5, r.cpu_us * 2,
       100, 10, 5, 1, 'Compiled Plan', false, 160,
       '0xBOUNDP' || r.query_id, NULL, 900000 + r.query_id, r.interval_start
FROM (VALUES
    (9001, CAST(@edge AS timestamp) + interval '70 minutes', CAST(@edge AS timestamp) - interval '30 minutes', CAST(@edge AS timestamp), CAST(7000000000 AS bigint)),
    (9002, CAST(@edge AS timestamp) + interval '2 hours', CAST(@edge AS timestamp) - interval '20 hours', CAST(NULL AS timestamp), CAST(9000000000 AS bigint)),
    (9003, CAST(@lead AS timestamp) + interval '70 minutes', CAST(@lead AS timestamp) - interval '30 minutes', CAST(@lead AS timestamp), CAST(11000000000 AS bigint)),
    (9004, CAST(@lead AS timestamp) + interval '1 hour', CAST(@lead AS timestamp) - interval '20 hours', CAST(NULL AS timestamp), CAST(13000000000 AS bigint))
) AS r(query_id, collected, first_execution, interval_start, cpu_us);";

    /// <summary>An hour inside every window's served run that holds one query id in both databases.</summary>
    private static readonly DateTime TwinHour = EdgeMidnight.AddDays(-2).AddHours(6);

    /// <summary>#10111: query 9005 in rollA and in rollB in the hour @twin, so the hour's distinct query count takes it once where a
    /// count of the rollup's (database, query) rows would take it twice.</summary>
    private const string TwinRowsSql = @"
INSERT INTO collect.query_store_interval_wide
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_hash, execution_count, avg_duration_us, min_duration_us, max_duration_us, avg_cpu_time_us, min_cpu_time_us, max_cpu_time_us,
     avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads, avg_rowcount, plan_type, is_forced_plan, compatibility_level,
     query_plan_hash, replica_role, runtime_stats_interval_id, interval_start_time_utc)
SELECT CAST(@twin AS timestamp) + interval '70 minutes', @server_id, r.database_name, 9005, 9005, 'Regular',
       CAST(@twin AS timestamp) + interval '10 minutes', CAST(@twin AS timestamp) + interval '70 minutes',
       '0xTWIN', 1, 2000, 10, 3000, 1000, 5, 2000,
       100, 10, 5, 1, 'Compiled Plan', false, 160,
       '0xTWINP', NULL, r.interval_id, CAST(@twin AS timestamp)
FROM (VALUES ('rollA', 900005), ('rollB', 900006)) AS r(database_name, interval_id);";

    /// <summary>One line per bucket, every value to six places, so a wrong count, bucket or total shows as a different line.</summary>
    private static List<string> Lines(List<TimeSliceBucket> buckets) => buckets
        .Select(b => string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"{b.BucketTime:O}|{b.SessionCount}|{b.TotalCpu:F6}|{b.TotalElapsed:F6}|{b.TotalReads:F6}|{b.TotalWrites:F6}|{b.TotalPhysicalReads:F6}"))
        .ToList();

    private static async Task<List<TimeSliceBucket>> RunAsync(
        NpgsqlConnection connection, string sql, DateTime start, DateTime readStart, DateTime end, string[]? databases, QueryStoreClosedDayRollup.ServedDays served, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        AddParameters(command, start, readStart, end, databases, served);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await ViewerDataService.ReadSlicerBucketsAsync(reader, ct);
    }

    private static void AddParameters(NpgsqlCommand command, DateTime start, DateTime readStart, DateTime end, string[]? databases, QueryStoreClosedDayRollup.ServedDays served)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(readStart, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)databases ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = SlicerBuckets.MinutesFor(start, end) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(served.Start, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(served.End, DateTimeKind.Unspecified) });
    }

    [Fact]
    public async Task TheRollupRead_ReturnsTheOneFloorStatementsBucketsAndValues_WithTheNullStartIndexNotBuiltAndBuilt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(QueryStoreClosedDayRollupLiveTests.BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #10111 Query Store slicer oracle live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await QueryStoreClosedDayRollupLiveTests.SeedAsync(ct);
        Assert.Equal(4, await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, BoundRowsSql, ct,
            ("server_id", ServerId), ("edge", EdgeMidnight), ("lead", LeadStart)));
        Assert.Equal(2, await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, TwinRowsSql, ct, ("server_id", ServerId), ("twin", TwinHour)));
        var tick = await QueryStoreClosedDayRollupLiveTests.TickAsync(store, QueryStoreClosedDayRollupLiveTests.KeepEverything, ct);
        Assert.True(tick.Built >= 38, $"the tick built {tick.Built} day(s), all 38 seeded days are closed");

        var none = Array.Empty<(DateTime Bucket, double CpuMs)>();
        var trailing = new (DateTime Bucket, double CpuMs)[] { (EdgeMidnight, EdgeWithStartCpuMs), (EdgeMidnight.AddHours(2), EdgeNullStartCpuMs) };
        var both = new (DateTime Bucket, double CpuMs)[] { (EdgeMidnight, EdgeWithStartCpuMs), (EdgeMidnight.AddHours(2), EdgeNullStartCpuMs), (LeadStart, LeadWithStartCpuMs), (LeadStart.AddHours(1), LeadNullStartCpuMs) };
        (string Label, DateTime Start, DateTime End, string[]? Databases, (DateTime Bucket, double CpuMs)[] BoundRows)[] windows =
        [
            ("30 days ending inside a day", DataEnd.AddDays(-30), EdgeMidnight.AddHours(5), null, trailing),
            ("starts and ends inside a day", LeadStart, EdgeMidnight.AddHours(5), null,
                both),
            ("starts and ends inside a day, one database", LeadStart, EdgeMidnight.AddHours(5), new[] { "rollA" },
                both),
            ("starts and ends inside a day, the other database", LeadStart, EdgeMidnight.AddHours(5), new[] { "rollB" }, none),
            ("30 days to the end of the data", DataEnd.AddDays(-30), DataEnd, null, none),
            ("starts inside an hour and ends inside a day", LeadStart.AddMinutes(30), EdgeMidnight.AddHours(5), null, none),
        ];
        Assert.True(windows.Count(w => SlicerBuckets.MinutesFor(w.Start, w.End) == 60) >= 3, "fewer than three windows bin at 60 minutes, so the hour-bin statement is barely compared");

        await using var direct = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(store.Scratch.ConnectionString) { SearchPath = "collect,public" }.ConnectionString);
        await direct.OpenAsync(ct);
        foreach (var indexBuilt in new[] { false, true })
        {
            if (indexBuilt)
            {
                await QueryStoreBackgroundIndexesLiveTests.EnsureAllAsync(store.Connection, ct);
                await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, "ANALYZE collect.query_store_interval_wide", ct);
            }

            Assert.Equal(indexBuilt, await QueryStoreBackgroundIndexes.IsBuiltAsync(store.Connection, null, QueryStoreBackgroundIndexes.WideNullStartFirstExec, 30, ct));
            foreach (var (label, start, end, databases, boundRows) in windows)
            {
                var stage = $"{label}, index built {indexBuilt}";
                var read = await store.Viewer.GetQueryStoreSlicerWithReachAsync(ServerId, start, end, databases, ct);
                Assert.True(read.Plan is { UseTable: true, Source.RollupDays.Count: > 0 }, $"{stage}: the read took no day from the rollup, so the comparison would prove nothing");
                var readStart = read.Plan!.Value.ReadStart;
                var served = await QueryStoreClosedDayRollup.ResolveServedDaysAsync(store.Connection, null, ServerId, readStart, end, 30, ct);
                Assert.True(served is not null, $"{stage}: no served run for the one-floor statement");
                var expected = await RunAsync(store.Connection, OneFloorSql, start, readStart, end, databases, served!.Value, ct);
                Assert.True(expected.Count > 0, $"{stage}: the one-floor statement returned no points");
                foreach (var (bucket, cpuMs) in boundRows)
                {
                    Assert.Contains(expected, b => b.BucketTime == bucket && b.TotalCpu >= cpuMs);
                }

                Assert.Equal(Lines(expected), Lines(read.Buckets));

                /* The split statement at the span a server with one hour intervals gets (an upper slack of two hours), on the Viewer's
                   search path: the same points, whichever statement the Viewer picked above. */
                var oneHour = await RunAsync(direct, ViewerDataService.QueryStoreSlicerRollupSplitSql(TimeSpan.FromHours(1)), start, readStart, end, databases, served.Value, ct);
                Assert.Equal(Lines(expected), Lines(oneHour));

                /* #10111: at a 60 minute bin, the hour-bin form of the one-floor and the split statement, over the run as resolved and
                   over a run that starts on the window's own first day at its first whole hour (the Viewer's partial first day): the
                   same points, and the rollup is scanned once where the stacked statement scans it twice. */
                if (SlicerBuckets.MinutesFor(start, end) != 60)
                {
                    continue;
                }

                var partial = await QueryStoreClosedDayRollup.ResolveServedDaysWithReasonAsync(store.Connection, null, ServerId, readStart, end, 30, ct, includePartialFirstDay: true);
                var runs = new List<QueryStoreClosedDayRollup.ServedDays> { served.Value };
                if (partial.Served is { } partialRun && partialRun.Start == readStart.Date && readStart > partialRun.Start)
                {
                    runs.Add(partialRun with { Start = readStart.Date.AddHours(Math.Ceiling(readStart.TimeOfDay.TotalHours)) });
                }

                foreach (var run in runs)
                {
                    var runExpected = await RunAsync(direct, RollupOneFloorSql, start, readStart, end, databases, run, ct);
                    Assert.Equal(Lines(expected), Lines(runExpected));
                    foreach (var (form, stacked) in new[] { ("one-floor", RollupOneFloorSql), ("split", ViewerDataService.QueryStoreSlicerRollupSplitSql(TimeSpan.FromHours(1))) })
                    {
                        Assert.Equal(2, await CountScansAsync(direct, stacked, "query_store_slicer_hourly", start, readStart, end, databases, run, ct));
                        foreach (var (shape, hourBin) in new[] { ("distinct", ViewerDataService.QueryStoreSlicerHourBinSql(stacked)), ("grouped", ViewerDataService.QueryStoreSlicerHourBinGroupedSql(stacked)) })
                        {
                            Assert.True(Lines(expected).SequenceEqual(Lines(await RunAsync(direct, hourBin, start, readStart, end, databases, run, ct))),
                                $"{stage}, {form} {shape} hour-bin statement, run from {run.Start:O}: the points differ from the one-floor statement's");
                            Assert.Equal(1, await CountScansAsync(direct, hourBin, "query_store_slicer_hourly", start, readStart, end, databases, run, ct));
                        }
                    }
                }
            }
        }
    }

    private static string RollupOneFloorSql => ViewerDataService.QueryStoreSlicerRollupSql;

    /// <summary>The plan nodes of <paramref name="sql"/> that scan <paramref name="relation"/>, counted from EXPLAIN (FORMAT JSON) node
    /// names, so a statement that reads a relation once where another reads it twice shows as 1 against 2. Nothing is timed.</summary>
    private static async Task<int> CountScansAsync(
        NpgsqlConnection connection, string sql, string relation, DateTime start, DateTime readStart, DateTime end, string[]? databases, QueryStoreClosedDayRollup.ServedDays served, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("EXPLAIN (FORMAT JSON) " + sql, connection);
        AddParameters(command, start, readStart, end, databases, served);
        var json = Convert.ToString(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture)!;
        using var plan = System.Text.Json.JsonDocument.Parse(json);
        static int Count(System.Text.Json.JsonElement node, string relation) =>
            (node.TryGetProperty("Relation Name", out var name) && name.GetString() == relation ? 1 : 0)
            + (node.TryGetProperty("Plans", out var children) ? children.EnumerateArray().Sum(child => Count(child, relation)) : 0);
        return Count(plan.RootElement[0].GetProperty("Plan"), relation);
    }

    [Fact]
    public void TheSplitStatement_BoundsTheArmsWithAnIntervalStartByTheSpan_AndKeepsTheOneFloorArmsBoundsForTheRest()
    {
        var oneHour = ViewerDataService.QueryStoreSlicerRollupSplitSql(TimeSpan.FromHours(1));
        var oneDay = ViewerDataService.QueryStoreSlicerRollupSplitSql(TimeSpan.FromDays(1));
        foreach (var (sql, upperSlack) in new[] { (oneHour, "interval '120 minutes'"), (oneDay, "interval '1500 minutes'") })
        {
            /* The arms with an interval start: an hour below the arm's start, the span plus an hour above its end. */
            Assert.Contains("first_execution_time >= $2 - interval '60 minutes'", sql, StringComparison.Ordinal);
            Assert.Contains("first_execution_time >= $7::timestamp - interval '60 minutes'", sql, StringComparison.Ordinal);
            Assert.Contains("first_execution_time <= $6::timestamp + " + upperSlack, sql, StringComparison.Ordinal);
            Assert.Contains("first_execution_time <= $3 + " + upperSlack, sql, StringComparison.Ordinal);
            /* The arms without one keep the 26 hour floor and the 25 hour upper slack. */
            Assert.Contains("first_execution_time >= $2 - interval '1560 minutes'", sql, StringComparison.Ordinal);
            Assert.Contains("first_execution_time >= $7::timestamp - interval '1560 minutes'", sql, StringComparison.Ordinal);
            Assert.Contains("first_execution_time <= $6::timestamp + interval '1500 minutes'", sql, StringComparison.Ordinal);
            Assert.Contains("first_execution_time <= $3 + interval '1500 minutes'", sql, StringComparison.Ordinal);
            /* The rollup arm and the tail are the one-floor statement's. */
            var oneFloor = ViewerDataService.QueryStoreSlicerRollupSql;
            Assert.EndsWith(oneFloor[oneFloor.IndexOf("FROM query_store_slicer_hourly", StringComparison.Ordinal)..], sql, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void TheSlicerRead_SendsTheHourBinForm_AtASixtyMinuteBinWithAServedRun_AndTheStackedStatementUnchangedOtherwise()
    {
        var span = TimeSpan.FromHours(2);
        var oneFloor = ViewerDataService.QueryStoreSlicerRollupSql;
        var split = ViewerDataService.QueryStoreSlicerRollupSplitSql(span);
        Assert.Equal(ViewerDataService.QueryStoreSlicerHourBinSql(oneFloor), ViewerDataService.SlicerRollupStatementFor(60, served: true, splitBuilt: false, span));
        Assert.Equal(ViewerDataService.QueryStoreSlicerHourBinSql(split), ViewerDataService.SlicerRollupStatementFor(60, served: true, splitBuilt: true, span));
        foreach (var minutes in new[] { 1, 120, 180, 1440 })
        {
            Assert.Equal(oneFloor, ViewerDataService.SlicerRollupStatementFor(minutes, served: true, splitBuilt: false, span));
            Assert.Equal(split, ViewerDataService.SlicerRollupStatementFor(minutes, served: true, splitBuilt: true, span));
        }

        foreach (var minutes in new[] { 1, 60, 120 })
        {
            Assert.Equal(ViewerDataService.QueryStoreSlicerTableSql, ViewerDataService.SlicerRollupStatementFor(minutes, served: false, splitBuilt: false, span));
            Assert.Equal(ViewerDataService.QueryStoreSlicerTableSql, ViewerDataService.SlicerRollupStatementFor(minutes, served: false, splitBuilt: true, span));
        }
    }

    [Fact]
    public void TheHourBinTransform_FindsEachAnchorOnceInBothStackedStatements_AndNamesAMissingOne()
    {
        var table = ViewerDataService.QueryStoreSlicerTableSql;
        Assert.Equal(1, Occurrences(table, ViewerDataService.SlicerSumsAnchor));
        Assert.Equal(1, Occurrences(table, ViewerDataService.SlicerPartsAnchor));
        foreach (var (form, stacked, arms) in new[]
        {
            ("one-floor", ViewerDataService.QueryStoreSlicerRollupSql, 2),
            ("split", ViewerDataService.QueryStoreSlicerRollupSplitSql(TimeSpan.FromHours(1)), 4),
        })
        {
            foreach (var hourBin in new[] { ViewerDataService.QueryStoreSlicerHourBinSql(stacked), ViewerDataService.QueryStoreSlicerHourBinGroupedSql(stacked) })
            {
                /* Every interval-table arm is kept, and the rollup is read once, in hourly. */
                Assert.Equal(arms, Occurrences(hourBin, "FROM query_store_interval_wide"));
                Assert.Equal(1, Occurrences(hourBin, ViewerDataService.SlicerHourlyFromAnchor));
            }

            Assert.True(1 == Occurrences(stacked, ViewerDataService.SlicerHourlyFromAnchor), $"{form}: the rollup arm's anchor is not found once");
            Assert.Equal(arms, Occurrences(stacked, "FROM query_store_interval_wide"));
            var lastIntervalArm = stacked.LastIndexOf("FROM query_store_interval_wide", StringComparison.Ordinal);
            var rollupArm = stacked.IndexOf(ViewerDataService.SlicerHourlyFromAnchor, StringComparison.Ordinal);
            Assert.True(1 == Occurrences(stacked[lastIntervalArm..rollupArm], ViewerDataService.SlicerArmSeparatorAnchor), $"{form}: the arm separator is not found once between the last interval-table arm and the rollup arm");
        }

        var lost = Assert.Throws<InvalidOperationException>(() => ViewerDataService.QueryStoreSlicerHourBinSql(
            ViewerDataService.QueryStoreSlicerRollupSql.Replace(ViewerDataService.SlicerHourlyFromAnchor, "FROM query_store_slicer_daily", StringComparison.Ordinal)));
        Assert.Contains(ViewerDataService.SlicerHourlyFromAnchor, lost.Message, StringComparison.Ordinal);
    }

    private static int Occurrences(string text, string value)
    {
        var count = 0;
        for (var at = text.IndexOf(value, StringComparison.Ordinal); at >= 0; at = text.IndexOf(value, at + value.Length, StringComparison.Ordinal))
        {
            count++;
        }

        return count;
    }
}
