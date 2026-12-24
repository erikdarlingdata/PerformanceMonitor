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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11061: the unfiltered 60 minute Query Store slicer reads a served run from <c>collect.query_store_slicer_hour_rollup</c>, one row per
/// hour, and returns the buckets the per-query statement (<see cref="ViewerDataService.QueryStoreSlicerRollupSql"/> over
/// <c>query_store_slicer_hourly</c>) returns. A filtered read keeps the per-query rows, a day whose per-hour stamp is not its build's is read
/// from the per-query rows and filled by the next tick, the build writes the per-hour rows in its own transaction, the tick vacuums the
/// tables it rebuilt only while its budget has time left, and a day whose fill fails is left out of the fills for its backoff. The store is <see cref="QueryStoreClosedDayRollupLiveTests"/>'s, with one query id in both databases in one hour so the
/// distinct query count across databases differs from a count of the (database, query) rows.
/// </summary>
[Collection(ViewerLoggerStaticsCollection.Name)]
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres and works entirely inside it. */
public sealed class QueryStoreSlicerHourRollupLiveTests
{
    private const int ServerId = QueryStoreClosedDayRollupLiveTests.ServerId;

    private static readonly DateTime DataEnd = QueryStoreClosedDayRollupLiveTests.DataEnd;

    /// <summary>An hour inside every window's served run that holds query 9105 in both databases.</summary>
    private static readonly DateTime TwinHour = DataEnd.AddDays(-5).AddHours(6);

    /// <summary>The 60 minute windows: label, start, end. Each starts or ends where the run and the interval-table arms meet.</summary>
    private static readonly (string Label, DateTime Start, DateTime End)[] Windows =
    [
        ("30 days to the end of the data", DataEnd.AddDays(-30), DataEnd),
        ("30 days ending inside a day", DataEnd.AddDays(-30), DataEnd.AddDays(-3).AddHours(5)),
        ("starts and ends inside a day", DataEnd.AddDays(-30).AddHours(13), DataEnd.AddDays(-3).AddHours(5)),
    ];

    private const string TwinRowsSql = @"
INSERT INTO collect.query_store_interval_wide
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_hash, execution_count, avg_duration_us, min_duration_us, max_duration_us, avg_cpu_time_us, min_cpu_time_us, max_cpu_time_us,
     avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads, avg_rowcount, plan_type, is_forced_plan, compatibility_level,
     query_plan_hash, replica_role, runtime_stats_interval_id, interval_start_time_utc)
SELECT CAST(@twin AS timestamp) + interval '70 minutes', @server_id, r.database_name, 9105, 9105, 'Regular',
       CAST(@twin AS timestamp) + interval '10 minutes', CAST(@twin AS timestamp) + interval '70 minutes',
       '0xTWIN11061', 1, 2000, 10, 3000, 1000, 5, 2000,
       100, 10, 5, 1, 'Compiled Plan', false, 160,
       '0xTWINP11061', NULL, r.interval_id, CAST(@twin AS timestamp)
FROM (VALUES ('rollA', 910005), ('rollB', 910006)) AS r(database_name, interval_id);";

    private static List<string> Lines(List<TimeSliceBucket> buckets) => buckets
        .Select(b => string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"{b.BucketTime:O}|{b.SessionCount}|{b.TotalCpu:F6}|{b.TotalElapsed:F6}|{b.TotalReads:F6}|{b.TotalWrites:F6}|{b.TotalPhysicalReads:F6}"))
        .ToList();

    private static async Task<QueryStoreClosedDayRollupLiveTests.Store> SeedAndTickAsync(CancellationToken ct, Func<QueryStoreClosedDayRollupLiveTests.Store, Task>? beforeTick = null)
    {
        var store = await QueryStoreClosedDayRollupLiveTests.SeedAsync(ct);
        Assert.Equal(2, await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, TwinRowsSql, ct, ("server_id", ServerId), ("twin", TwinHour)));
        if (beforeTick is not null)
        {
            await beforeTick(store);
        }

        var tick = await QueryStoreClosedDayRollupLiveTests.TickAsync(store, QueryStoreClosedDayRollupLiveTests.KeepEverything, ct);
        Assert.True(tick.Built >= 38, $"the tick built {tick.Built} day(s), all 38 seeded days are closed");
        return store;
    }

    /// <summary>The Viewer's slicer read of <paramref name="start"/> to <paramref name="end"/>, and the per-query statement over the run
    /// the Viewer's read start resolves to, which reads <c>query_store_slicer_hourly</c> and never the per-hour table.</summary>
    private static async Task<(List<string> Read, List<string> PerQuery)> ReadBothAsync(
        QueryStoreClosedDayRollupLiveTests.Store store, NpgsqlConnection direct, DateTime start, DateTime end, string[]? databases, string stage, CancellationToken ct)
    {
        Assert.Equal(60, SlicerBuckets.MinutesFor(start, end));
        var read = await store.Viewer.GetQueryStoreSlicerWithReachAsync(ServerId, start, end, databases, ct);
        Assert.True(read.Plan is { UseTable: true, Source.RollupDays.Count: > 0 }, $"{stage}: the read took no day from the rollups, so the comparison would prove nothing");
        var readStart = read.Plan!.Value.ReadStart;
        var served = await QueryStoreClosedDayRollup.ResolveServedDaysAsync(store.Connection, null, ServerId, readStart, end, 30, ct);
        Assert.True(served is not null, $"{stage}: no served run for the per-query statement");

        await using var command = new NpgsqlCommand(ViewerDataService.QueryStoreSlicerRollupSql, direct);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(readStart, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)databases ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 60 });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(served!.Value.Start, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(served.Value.End, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(ct);
        var perQuery = Lines(await ViewerDataService.ReadSlicerBucketsAsync(reader, ct));
        Assert.True(perQuery.Count > 0, $"{stage}: the per-query statement returned no points");
        return (Lines(read.Buckets), perQuery);
    }

    private static async Task<NpgsqlConnection> DirectAsync(QueryStoreClosedDayRollupLiveTests.Store store, CancellationToken ct)
    {
        var direct = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(store.Scratch.ConnectionString) { SearchPath = "collect,public" }.ConnectionString);
        await direct.OpenAsync(ct);
        return direct;
    }

    [Fact]
    public async Task TheUnfilteredRead_FromThePerHourRows_ReturnsThePerQueryBuckets_AndAFilteredReadKeepsThePerQueryRows()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(QueryStoreClosedDayRollupLiveTests.BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11061 slicer per-hour live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAndTickAsync(ct);
        await using var direct = await DirectAsync(store, ct);
        Assert.True(await QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(store.Connection, "SELECT COUNT(*) FROM collect.query_store_slicer_hour_rollup WHERE server_id = @server_id", ct, ("server_id", ServerId)) > 0,
            "the tick wrote no per-hour row");

        var expected = new Dictionary<string, List<string>>();
        foreach (var (label, start, end) in Windows)
        {
            foreach (var databases in new[] { null, new[] { "rollA" }, new[] { "rollB" } })
            {
                var stage = $"{label}, filter {(databases is null ? "none" : databases[0])}";
                var (read, perQuery) = await ReadBothAsync(store, direct, start, end, databases, stage, ct);
                Assert.True(perQuery.SequenceEqual(read), $"{stage}: the slicer's buckets differ from the per-query statement's");
                expected[stage] = perQuery;
            }
        }

        /* The per-hour rows are what answer the unfiltered read: a change to them alone shows there, and not in a filtered read. */
        await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, "UPDATE collect.query_store_slicer_hour_rollup SET query_count = query_count + 1000 WHERE server_id = @server_id", ct, ("server_id", ServerId));
        foreach (var (label, start, end) in Windows)
        {
            var unfiltered = await store.Viewer.GetQueryStoreSlicerDataAsync(ServerId, start, end, null, ct);
            Assert.False(expected[$"{label}, filter none"].SequenceEqual(Lines(unfiltered)), $"{label}: the unfiltered read did not take the per-hour rows");
            foreach (var database in new[] { "rollA", "rollB" })
            {
                var filtered = await store.Viewer.GetQueryStoreSlicerDataAsync(ServerId, start, end, new[] { database }, ct);
                Assert.True(expected[$"{label}, filter {database}"].SequenceEqual(Lines(filtered)), $"{label}, filter {database}: the filtered read took the per-hour rows");
            }
        }
    }

    /// <summary>The raw rows of the twin hour: query 9105 in both databases.</summary>
    private const string TwinRawRowsSql = @"
INSERT INTO collect.query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
     execution_count, avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads,
     replica_role, runtime_stats_interval_id, interval_start_time_utc)
SELECT r.id, CAST(@twin AS timestamp) + interval '70 minutes', @server_id, 'qs-12644', r.database_name, 9105, 9105, 'Regular',
       CAST(@twin AS timestamp) + interval '10 minutes', 1, 3000, 2000, 100, 10, 5, NULL, r.id, CAST(@twin AS timestamp)
FROM (VALUES ('rollA', 12644001::bigint), ('rollB', 12644002::bigint)) AS r(database_name, id);";

    /// <summary>#12644: query_id starts at 1 in each database, so the same id in two databases is two queries on every slicer route.</summary>
    [Fact]
    public async Task TheSameQueryIdInTwoDatabases_CountsAsTwoQueries_OnEverySlicerRoute()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(QueryStoreClosedDayRollupLiveTests.BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #12644 slicer count live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAndTickAsync(ct);
        await using var direct = await DirectAsync(store, ct);
        Assert.Equal(2, await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, TwinRawRowsSql, ct, ("server_id", ServerId), ("twin", TwinHour)));

        var (_, start, end) = Windows[0];
        long Twin(List<TimeSliceBucket> buckets) => Assert.Single(buckets, b => b.BucketTime == TwinHour).SessionCount;

        var perHour = Twin(await store.Viewer.GetQueryStoreSlicerDataAsync(ServerId, start, end, null, ct));
        var perQuery = Twin(await store.Viewer.GetQueryStoreSlicerDataAsync(ServerId, start, end, new[] { "rollA", "rollB" }, ct));
        var raw = Twin(await store.Viewer.ReadQueryStatsSlicerAsync(ViewerDataService.QueryStoreSlicerSql, ServerId, TwinHour, TwinHour.AddHours(1), null, ct));

        var table = new List<long>();
        foreach (var sql in new[] { ViewerDataService.QueryStoreSlicerTableSql, ViewerDataService.QueryStoreSlicerRollupSql })
        {
            await using var command = new NpgsqlCommand(sql, direct);
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 60 });
            if (sql == ViewerDataService.QueryStoreSlicerRollupSql)
            {
                /* The twin day as the run read from the hourly rows. */
                command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(TwinHour.Date, DateTimeKind.Unspecified) });
                command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(TwinHour.Date.AddDays(1), DateTimeKind.Unspecified) });
            }

            await using var reader = await command.ExecuteReaderAsync(ct);
            table.Add(Twin(await ViewerDataService.ReadSlicerBucketsAsync(reader, ct)));
        }

        Assert.Equal("2,2,2,2,2", string.Join(",", perHour, perQuery, raw, table[0], table[1]));
    }

    [Fact]
    public async Task ADayWhosePerHourRowsAreNotItsBuilds_IsReadFromThePerQueryRows_AndTheNextTickFillsIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(QueryStoreClosedDayRollupLiveTests.BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11061 slicer per-hour live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAndTickAsync(ct);
        await using var direct = await DirectAsync(store, ct);

        /* An older build's rebuild of the twin day: its stamp is not its built_at, and its per-hour rows are not the hourly rows' sums. */
        var day = DateOnly.FromDateTime(TwinHour);
        Assert.Equal(1, await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection,
            "UPDATE collect.query_store_closed_day_built SET slicer_hour_built_at = NULL WHERE server_id = @server_id AND day_utc = @day", ct, ("server_id", ServerId), ("day", day)));
        Assert.True(await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection,
            "UPDATE collect.query_store_slicer_hour_rollup SET query_count = query_count + 1000, cpu_wsum = cpu_wsum + 1000000000 WHERE server_id = @server_id AND hour_utc >= @day AND hour_utc < @day + interval '1 day'", ct,
            ("server_id", ServerId), ("day", day.ToDateTime(TimeOnly.MinValue))) > 0, "the twin day has no per-hour row to change");

        foreach (var (label, start, end) in Windows)
        {
            var (read, perQuery) = await ReadBothAsync(store, direct, start, end, null, label + ", stamp missing", ct);
            Assert.True(perQuery.SequenceEqual(read), $"{label}: a run holding a day without its build's per-hour rows was not read from the per-query rows");
        }

        /* The next tick fills that day from its hourly rows and stamps it; the read takes the per-hour rows again and answers the same. */
        await QueryStoreClosedDayRollupLiveTests.TickAsync(store, QueryStoreClosedDayRollupLiveTests.KeepEverything, ct);
        Assert.Equal(0L, await QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(store.Connection,
            "SELECT COUNT(*) FROM collect.query_store_closed_day_built WHERE server_id = @server_id AND NOT removed AND slicer_hour_built_at IS DISTINCT FROM built_at", ct, ("server_id", ServerId)));
        Assert.Equal(0L, await QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(store.Connection,
            "SELECT COUNT(*) FROM collect.query_store_slicer_hour_rollup WHERE server_id = @server_id AND query_count >= 1000", ct, ("server_id", ServerId)));
        foreach (var (label, start, end) in Windows)
        {
            var (read, perQuery) = await ReadBothAsync(store, direct, start, end, null, label + ", filled", ct);
            Assert.True(perQuery.SequenceEqual(read), $"{label}: after the fill the slicer's buckets differ from the per-query statement's");
        }
    }

    [Fact]
    public async Task AStoreWithNoPerHourRows_ReadsTheRunFromThePerQueryRows()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(QueryStoreClosedDayRollupLiveTests.BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11138 slicer per-hour live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAndTickAsync(ct);
        await using var direct = await DirectAsync(store, ct);

        /* #11138: days built before V351 carry no stamp and have no per-hour rows, so every window reads its run from the per-query rows. */
        Assert.True(await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection,
            "UPDATE collect.query_store_closed_day_built SET slicer_hour_built_at = NULL WHERE server_id = @server_id", ct, ("server_id", ServerId)) >= 38, "fewer stamps cleared than days built");
        Assert.True(await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection,
            "DELETE FROM collect.query_store_slicer_hour_rollup WHERE server_id = @server_id", ct, ("server_id", ServerId)) > 0, "the tick wrote no per-hour row to delete");

        foreach (var (label, start, end) in Windows)
        {
            var (read, perQuery) = await ReadBothAsync(store, direct, start, end, null, label + ", no per-hour rows", ct);
            Assert.True(perQuery.SequenceEqual(read), $"{label}: a run with no per-hour rows was not read from the per-query rows");
        }
    }

    /// <summary>The commands one slicer read of <paramref name="start"/> to <paramref name="end"/> sends to the store, after a warm read of
    /// the same window, so the cached schema version is the same for every counted read.</summary>
    private static async Task<long> CountReadCommandsAsync(
        QueryStoreClosedDayRollupLiveTests.Store store, DateTime start, DateTime end, string[]? databases, CancellationToken ct)
    {
        await store.Viewer.GetQueryStoreSlicerWithReachAsync(ServerId, start, end, databases, ct);
        using var counter = new NpgsqlCommandCounter(store.Scratch.DatabaseName, "");
        var read = await store.Viewer.GetQueryStoreSlicerWithReachAsync(ServerId, start, end, databases, ct);
        Assert.True(read.Plan is { UseTable: true, Source.RollupDays.Count: > 0 }, "the counted read took no day from the rollups, so its count would prove nothing");
        return counter.Count;
    }

    [Fact]
    public async Task TheUnfilteredRead_TakesItsPerHourReadinessFromTheServedDaysRead_SoItSendsNoMoreCommandsThanAFilteredRead()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(QueryStoreClosedDayRollupLiveTests.BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11138 slicer per-hour live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAndTickAsync(ct);
        var (_, start, end) = Windows[0];

        /* The counter sees this database's commands: a control command it must count once. */
        using (var control = new NpgsqlCommandCounter(store.Scratch.DatabaseName, "slicer_readiness_count_control_11138"))
        {
            await QueryStoreClosedDayRollupLiveTests.ScalarAsync<int>(store.Connection, "SELECT 1 AS slicer_readiness_count_control_11138", ct);
            Assert.Equal(1L, control.Count);
        }

        /* #11138: a filtered read never asks whether the per-hour rows are ready. The unfiltered read, stamped (the per-hour arm) or with one
           stamp cleared (the per-query arm), learns it from the served-days statement and sends no command the filtered read does not. */
        var filtered = await CountReadCommandsAsync(store, start, end, new[] { "rollA" }, ct);
        Assert.True(filtered > 0, "the filtered read sent no command the counter saw");
        var stamped = await CountReadCommandsAsync(store, start, end, null, ct);
        Assert.True(stamped == filtered, $"the unfiltered read with every stamp set sent {stamped} command(s), the filtered read {filtered}");

        Assert.Equal(1, await UnstampAsync(store, DateOnly.FromDateTime(TwinHour), ct));
        var unstamped = await CountReadCommandsAsync(store, start, end, null, ct);
        Assert.True(unstamped == filtered, $"the unfiltered read with one stamp cleared sent {unstamped} command(s), the filtered read {filtered}");
    }

    /// <summary>The per-hour rows a day's build writes, against the hour aggregate of its hourly rows, both ways.</summary>
    private const string PerHourMismatchSql = @"
SELECT COUNT(*) FROM
(
    (SELECT hour_utc, query_count, cpu_wsum, duration_wsum, logical_reads_wsum, logical_writes_wsum, physical_reads_wsum
     FROM collect.query_store_slicer_hour_rollup WHERE server_id = @server_id
     EXCEPT
     SELECT hour_utc, COUNT(DISTINCT (database_name, query_id)) FILTER (WHERE query_id IS NOT NULL), SUM(cpu_wsum), SUM(duration_wsum), SUM(logical_reads_wsum), SUM(logical_writes_wsum), SUM(physical_reads_wsum)
     FROM collect.query_store_slicer_hourly WHERE server_id = @server_id GROUP BY hour_utc)
    UNION ALL
    (SELECT hour_utc, COUNT(DISTINCT (database_name, query_id)) FILTER (WHERE query_id IS NOT NULL), SUM(cpu_wsum), SUM(duration_wsum), SUM(logical_reads_wsum), SUM(logical_writes_wsum), SUM(physical_reads_wsum)
     FROM collect.query_store_slicer_hourly WHERE server_id = @server_id GROUP BY hour_utc
     EXCEPT
     SELECT hour_utc, query_count, cpu_wsum, duration_wsum, logical_reads_wsum, logical_writes_wsum, physical_reads_wsum
     FROM collect.query_store_slicer_hour_rollup WHERE server_id = @server_id)
) AS d;";

    [Fact]
    public async Task TheBuild_WritesThePerHourRowsAndVacuums_AndAFailedBuildLeavesTheDaysRowsAsTheyWere()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(QueryStoreClosedDayRollupLiveTests.BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11061 slicer per-hour live test.");
        var ct = TestContext.Current.CancellationToken;
        string[] rebuilt = ["collect.query_store_grid_daily", "collect.query_store_slicer_hourly", "collect.query_store_slicer_hour_rollup"];
        var vacuumsBefore = new Dictionary<string, long>();
        await using var store = await SeedAndTickAsync(ct, async seeded =>
        {
            foreach (var table in rebuilt)
            {
                vacuumsBefore[table] = await VacuumCountAsync(seeded, table, ct);
            }
        });

        Assert.True(await QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(store.Connection, "SELECT COUNT(*) FROM collect.query_store_slicer_hour_rollup WHERE server_id = @server_id", ct, ("server_id", ServerId)) > 0,
            "the tick wrote no per-hour row");
        Assert.Equal(0L, await QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(store.Connection, PerHourMismatchSql, ct, ("server_id", ServerId)));
        Assert.Equal(0L, await QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(store.Connection,
            "SELECT COUNT(*) FROM collect.query_store_closed_day_built WHERE server_id = @server_id AND NOT removed AND slicer_hour_built_at IS DISTINCT FROM built_at", ct, ("server_id", ServerId)));

        /* The tick ran one VACUUM of each table its builds rewrote, after the builds committed. */
        foreach (var table in rebuilt)
        {
            var after = await VacuumCountAsync(store, table, ct);
            Assert.True(after == vacuumsBefore[table] + 1, $"{table}: VACUUM count {vacuumsBefore[table]} before the tick and {after} after it, so the tick did not run one VACUUM of it after its builds");
        }

        /* A build of the twin day that fails at its per-hour insert: the transaction rolls back, and the day's rows and stamp are the last build's. */
        var day = DateOnly.FromDateTime(TwinHour);
        const string DaySnapshotSql = @"
SELECT (SELECT string_agg(hour_utc::text || '|' || query_count || '|' || cpu_wsum, ',' ORDER BY hour_utc) FROM collect.query_store_slicer_hour_rollup
        WHERE server_id = @server_id AND hour_utc >= @start AND hour_utc < @start + interval '1 day')
    || '/' || (SELECT COUNT(*) FROM collect.query_store_slicer_hourly WHERE server_id = @server_id AND hour_utc >= @start AND hour_utc < @start + interval '1 day')
    || '/' || (SELECT built_at::text || '|' || slicer_hour_built_at::text FROM collect.query_store_closed_day_built WHERE server_id = @server_id AND day_utc = @day)";
        (string, object)[] args = [("server_id", ServerId), ("start", day.ToDateTime(TimeOnly.MinValue)), ("day", day)];
        var before = await QueryStoreClosedDayRollupLiveTests.ScalarAsync<string>(store.Connection, DaySnapshotSql, ct, args);
        await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, @"
CREATE FUNCTION collect.fail_hour_rollup_11061() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'test: the per-hour insert fails'; END $$;
CREATE TRIGGER fail_hour_rollup_11061 BEFORE INSERT ON collect.query_store_slicer_hour_rollup FOR EACH ROW EXECUTE FUNCTION collect.fail_hour_rollup_11061();", ct);
        await using (var connection = await store.Postgres.OpenConnectionAsync(ct))
        {
            var failure = await Assert.ThrowsAsync<PostgresException>(() => QueryStoreClosedDayRollup.BuildDayAsync(connection, ServerId, day, QueryStoreClosedDayRollupLiveTests.TickNow, ct));
            Assert.Contains("the per-hour insert fails", failure.MessageText, StringComparison.Ordinal);
        }

        await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, "DROP TRIGGER fail_hour_rollup_11061 ON collect.query_store_slicer_hour_rollup; DROP FUNCTION collect.fail_hour_rollup_11061();", ct);
        Assert.Equal(before, await QueryStoreClosedDayRollupLiveTests.ScalarAsync<string>(store.Connection, DaySnapshotSql, ct, args));
    }

    /// <summary>The tick's elapsed clock: no time gone for its first <paramref name="reads"/> reads, the whole budget gone after. A tick with
    /// no build to start reads it once before its fill plan and once before each fill, so 2 reads let one fill start and leave no time after it.</summary>
    private static Func<TimeSpan> SpentAfter(int reads)
    {
        var count = 0;
        return () => ++count <= reads ? TimeSpan.Zero : QueryStoreClosedDayRollup.MaxTickDuration;
    }

    /// <summary>A tick at <paramref name="now"/> on <paramref name="elapsed"/>, which starts no build (the clock's reads count on that).</summary>
    private static async Task TickOnClockAsync(QueryStoreClosedDayRollupLiveTests.Store store, DateTime now, Func<TimeSpan> elapsed, CancellationToken ct)
    {
        var tick = await QueryStoreClosedDayRollup.RunTickAsync(store.Postgres, now, QueryStoreClosedDayRollupLiveTests.KeepEverything, (int?)null, NullLogger.Instance, elapsed, ct);
        Assert.True(tick is { Built: 0, Failed: 0, Deferred: 0 }, $"the tick at {now:O} built {tick.Built}, failed {tick.Failed} and deferred {tick.Deferred} day(s), so its clock reads are not the ones counted");
    }

    private static Task<int> UnstampAsync(QueryStoreClosedDayRollupLiveTests.Store store, DateOnly day, CancellationToken ct) =>
        QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection,
            "UPDATE collect.query_store_closed_day_built SET slicer_hour_built_at = NULL WHERE server_id = @server_id AND day_utc = @day", ct, ("server_id", ServerId), ("day", day));

    private static Task<long> StaleAsync(QueryStoreClosedDayRollupLiveTests.Store store, DateOnly day, CancellationToken ct) =>
        QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(store.Connection,
            "SELECT COUNT(*) FROM collect.query_store_closed_day_built WHERE server_id = @server_id AND day_utc = @day AND slicer_hour_built_at IS DISTINCT FROM built_at", ct, ("server_id", ServerId), ("day", day));

    [Fact]
    public async Task TheVacuumAfterAFill_RunsOnlyWhileTheTickHasTimeLeft()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(QueryStoreClosedDayRollupLiveTests.BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11061 slicer per-hour live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAndTickAsync(ct);
        var day = DateOnly.FromDateTime(TwinHour);

        const string Table = "collect.query_store_slicer_hour_rollup";

        /* A tick whose budget is spent once its one fill is done: the fill commits and no VACUUM starts, so the table's VACUUM count stays. */
        Assert.Equal(1, await UnstampAsync(store, day, ct));
        var beforeSpent = await VacuumCountAsync(store, Table, ct);
        await TickOnClockAsync(store, QueryStoreClosedDayRollupLiveTests.TickNow, SpentAfter(2), ct);
        Assert.Equal(0L, await StaleAsync(store, day, ct));
        var afterSpent = await VacuumCountAsync(store, Table, ct);
        Assert.True(afterSpent == beforeSpent, $"{Table}: VACUUM count {beforeSpent} before and {afterSpent} after a tick whose budget was spent before its VACUUM, so the VACUUM ran past the budget");

        /* The same fill on a tick with time left: one VACUUM of the table runs after it. */
        Assert.Equal(1, await UnstampAsync(store, day, ct));
        await TickOnClockAsync(store, QueryStoreClosedDayRollupLiveTests.TickNow, () => TimeSpan.Zero, ct);
        Assert.Equal(0L, await StaleAsync(store, day, ct));
        var afterLeft = await VacuumCountAsync(store, Table, ct);
        Assert.True(afterLeft == afterSpent + 1, $"{Table}: VACUUM count {afterSpent} before and {afterLeft} after a tick with time left, so the tick did not run one VACUUM of it after its fill");
    }

    /// <summary>
    /// #11184: how many times a VACUUM statement has run on <paramref name="table"/>. The count is what shows a tick's VACUUM ran: it rises
    /// by one for each VACUUM of the table (autovacuum keeps its own count), whatever a snapshot held elsewhere in the database lets that
    /// VACUUM remove, which the visibility map does not show. Read on its own connection after <c>pg_stat_clear_snapshot()</c>, so no
    /// statistics snapshot cached earlier hides a VACUUM that has returned.
    /// </summary>
    private static async Task<long> VacuumCountAsync(QueryStoreClosedDayRollupLiveTests.Store store, string table, CancellationToken ct)
    {
        await using var connection = await store.Postgres.OpenConnectionAsync(ct);
        await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(connection, "SELECT pg_stat_clear_snapshot()", ct);
        return await QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(connection, "SELECT pg_stat_get_vacuum_count(CAST(@name AS regclass))", ct, ("name", table));
    }

    [Fact]
    public async Task AFillThatFails_IsLeftOutForItsBackoff_SoAnOlderDayFills_AndIsTriedAgainAfterIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(QueryStoreClosedDayRollupLiveTests.BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11061 slicer per-hour live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAndTickAsync(ct);

        /* The two newest days with hourly rows lose their stamps. The newer one, planned first, fails at its per-hour insert. */
        var days = new List<DateOnly>();
        await using (var command = new NpgsqlCommand(
            "SELECT DISTINCT CAST(date_trunc('day', hour_utc) AS date) AS d FROM collect.query_store_slicer_hourly WHERE server_id = @server_id ORDER BY d DESC LIMIT 2", store.Connection))
        {
            command.Parameters.AddWithValue("server_id", ServerId);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                days.Add(reader.GetFieldValue<DateOnly>(0));
            }
        }

        Assert.Equal(2, days.Count);
        var (faulted, older) = (days[0], days[1]);
        Assert.Equal(1, await UnstampAsync(store, faulted, ct));
        Assert.Equal(1, await UnstampAsync(store, older, ct));
        var from = faulted.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);
        await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, $@"
CREATE FUNCTION collect.fail_day_fill_11061() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'test: this day''s per-hour fill fails'; END $$;
CREATE TRIGGER fail_day_fill_11061 BEFORE INSERT ON collect.query_store_slicer_hour_rollup FOR EACH ROW
    WHEN (NEW.hour_utc >= TIMESTAMP '{from}' AND NEW.hour_utc < TIMESTAMP '{from}' + interval '1 day') EXECUTE FUNCTION collect.fail_day_fill_11061();", ct);

        /* Each tick has time for one fill. The first tries the newer day, which fails. */
        var now = QueryStoreClosedDayRollupLiveTests.TickNow;
        await TickOnClockAsync(store, now, SpentAfter(2), ct);
        Assert.Equal(1L, await StaleAsync(store, faulted, ct));
        Assert.Equal(1L, await StaleAsync(store, older, ct));

        /* The next tick, inside the backoff, leaves the failed day out and fills the older one. */
        await TickOnClockAsync(store, now.AddMinutes(1), SpentAfter(2), ct);
        Assert.True(await StaleAsync(store, older, ct) == 0, "the older day was not filled on the tick after the newer day's fill failed, so the failed day took that tick's fill again");
        Assert.Equal(1L, await StaleAsync(store, faulted, ct));

        /* Once the backoff has passed the failed day is planned again, and with the fault gone it fills. That tick has its whole budget:
           an hour later another day closes and is built, and the failed day's built_at shows its fill, not a build, stamped it. */
        await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, "DROP TRIGGER fail_day_fill_11061 ON collect.query_store_slicer_hour_rollup; DROP FUNCTION collect.fail_day_fill_11061();", ct);
        await TickOnClockAsync(store, now.AddMinutes(1), SpentAfter(2), ct);
        Assert.Equal(1L, await StaleAsync(store, faulted, ct));
        const string BuiltAtSql = "SELECT built_at::text FROM collect.query_store_closed_day_built WHERE server_id = @server_id AND day_utc = @day";
        var builtAt = await QueryStoreClosedDayRollupLiveTests.ScalarAsync<string>(store.Connection, BuiltAtSql, ct, ("server_id", ServerId), ("day", faulted));
        var last = await QueryStoreClosedDayRollup.RunTickAsync(store.Postgres, now + QueryStoreClosedDayRollup.SlicerHourFillBackoff, QueryStoreClosedDayRollupLiveTests.KeepEverything, (int?)null, NullLogger.Instance, () => TimeSpan.Zero, ct);
        Assert.Equal(0, last.Failed);
        Assert.Equal(builtAt, await QueryStoreClosedDayRollupLiveTests.ScalarAsync<string>(store.Connection, BuiltAtSql, ct, ("server_id", ServerId), ("day", faulted)));
        Assert.True(await StaleAsync(store, faulted, ct) == 0, "the failed day was not filled once its backoff had passed");
    }
}
