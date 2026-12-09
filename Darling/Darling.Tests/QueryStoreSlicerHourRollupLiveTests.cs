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
/// tables it rebuilt only while its budget has time left, a VACUUM cut off by its command timeout starts no later table, the retention
/// pass deletes per-hour rows before its edge that no built row names (#11147), and a day whose fill fails is left out of the fills for its backoff. The store is <see cref="QueryStoreClosedDayRollupLiveTests"/>'s, with one query id in both databases in one hour so the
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

    private static async Task<QueryStoreClosedDayRollupLiveTests.Store> SeedAndTickAsync(CancellationToken ct)
    {
        var store = await QueryStoreClosedDayRollupLiveTests.SeedAsync(ct);
        Assert.Equal(2, await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, TwinRowsSql, ct, ("server_id", ServerId), ("twin", TwinHour)));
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

    /// <summary>The per-hour rows a day's build writes, against the hour aggregate of its hourly rows, both ways.</summary>
    private const string PerHourMismatchSql = @"
SELECT COUNT(*) FROM
(
    (SELECT hour_utc, query_count, cpu_wsum, duration_wsum, logical_reads_wsum, logical_writes_wsum, physical_reads_wsum
     FROM collect.query_store_slicer_hour_rollup WHERE server_id = @server_id
     EXCEPT
     SELECT hour_utc, COUNT(DISTINCT query_id), SUM(cpu_wsum), SUM(duration_wsum), SUM(logical_reads_wsum), SUM(logical_writes_wsum), SUM(physical_reads_wsum)
     FROM collect.query_store_slicer_hourly WHERE server_id = @server_id GROUP BY hour_utc)
    UNION ALL
    (SELECT hour_utc, COUNT(DISTINCT query_id), SUM(cpu_wsum), SUM(duration_wsum), SUM(logical_reads_wsum), SUM(logical_writes_wsum), SUM(physical_reads_wsum)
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
        await using var store = await SeedAndTickAsync(ct);

        Assert.True(await QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(store.Connection, "SELECT COUNT(*) FROM collect.query_store_slicer_hour_rollup WHERE server_id = @server_id", ct, ("server_id", ServerId)) > 0,
            "the tick wrote no per-hour row");
        Assert.Equal(0L, await QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(store.Connection, PerHourMismatchSql, ct, ("server_id", ServerId)));
        Assert.Equal(0L, await QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(store.Connection,
            "SELECT COUNT(*) FROM collect.query_store_closed_day_built WHERE server_id = @server_id AND NOT removed AND slicer_hour_built_at IS DISTINCT FROM built_at", ct, ("server_id", ServerId)));

        /* The VACUUM after the builds set the visibility map of the tables the builds rewrote: VACUUM is what writes relallvisible. */
        foreach (var table in new[] { "query_store_grid_daily", "query_store_slicer_hourly", "query_store_slicer_hour_rollup" })
        {
            var (pages, allVisible) = await PagesAsync(store.Connection, table, ct);
            Assert.True(pages > 0 && allVisible == pages, $"collect.{table}: {allVisible} of {pages} page(s) all-visible after the tick, so no VACUUM ran after its builds");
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

        /* A tick whose budget is spent once its one fill is done: the fill commits and no VACUUM starts. ANALYZE copies the visibility map's
           count into relallvisible and sets no bit, so the pages the fill rewrote read as not all-visible. */
        Assert.Equal(1, await UnstampAsync(store, day, ct));
        await TickOnClockAsync(store, QueryStoreClosedDayRollupLiveTests.TickNow, SpentAfter(2), ct);
        Assert.Equal(0L, await StaleAsync(store, day, ct));
        await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, "ANALYZE collect.query_store_slicer_hour_rollup", ct);
        var (pages, allVisible) = await PagesAsync(store.Connection, "query_store_slicer_hour_rollup", ct);
        Assert.True(pages > 0 && allVisible < pages, $"collect.query_store_slicer_hour_rollup: {allVisible} of {pages} page(s) all-visible after a tick whose budget was spent before its VACUUM, so the VACUUM ran past the budget");

        /* The same fill on a tick with time left: the VACUUM runs after it. */
        Assert.Equal(1, await UnstampAsync(store, day, ct));
        await TickOnClockAsync(store, QueryStoreClosedDayRollupLiveTests.TickNow, () => TimeSpan.Zero, ct);
        Assert.Equal(0L, await StaleAsync(store, day, ct));
        (pages, allVisible) = await PagesAsync(store.Connection, "query_store_slicer_hour_rollup", ct);
        Assert.True(pages > 0 && allVisible == pages, $"collect.query_store_slicer_hour_rollup: {allVisible} of {pages} page(s) all-visible after a tick with time left, so no VACUUM ran after its fill");
    }

    /// <summary>#11147: a VACUUM that waits on a lock until its command timeout (the time left in the tick) is cut off by that timeout, and no
    /// table after it starts. The lock is held for the whole call, so the timeout is what ends the wait.</summary>
    [Fact]
    public async Task AVacuumCutOffByItsCommandTimeout_DoesNotThrow_AndNoLaterTableStarts()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(QueryStoreClosedDayRollupLiveTests.BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11147 slicer per-hour live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAndTickAsync(ct);
        Assert.Equal("collect.query_store_slicer_hour_rollup", QueryStoreClosedDayRollup.FillVacuumTables.First());
        Assert.Equal("collect.query_store_closed_day_built", QueryStoreClosedDayRollup.FillVacuumTables.Last());

        /* The second table's pages lose their all-visible bits, which only a VACUUM sets again. ANALYZE copies the visibility map's count into
           relallvisible and sets no bit. */
        Assert.True(await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, "UPDATE collect.query_store_closed_day_built SET removed = removed", ct) > 0, "the built table has no row");
        await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, "ANALYZE collect.query_store_closed_day_built", ct);
        var before = await PagesAsync(store.Connection, "query_store_closed_day_built", ct);
        Assert.True(before.Pages > 0 && before.AllVisible < before.Pages, $"collect.query_store_closed_day_built: {before.AllVisible} of {before.Pages} page(s) all-visible after the update, so a VACUUM of it would not show");

        await using var holder = await store.Postgres.OpenConnectionAsync(ct);
        await using var hold = await holder.BeginTransactionAsync(ct);
        try
        {
            /* VACUUM takes SHARE UPDATE EXCLUSIVE, which conflicts with itself: the first table's VACUUM waits here until its timeout. */
            await using (var take = new NpgsqlCommand("LOCK TABLE collect.query_store_slicer_hour_rollup IN SHARE UPDATE EXCLUSIVE MODE", holder, hold))
            {
                await take.ExecuteNonQueryAsync(ct);
            }

            await using var connection = await store.Postgres.OpenConnectionAsync(ct);
            var vacuumed = await QueryStoreClosedDayRollup.VacuumRebuiltTablesAsync(connection, QueryStoreClosedDayRollup.FillVacuumTables, () => TimeSpan.FromSeconds(1), NullLogger.Instance, ct);
            Assert.Equal(0, vacuumed);
        }
        finally
        {
            await hold.RollbackAsync(CancellationToken.None);
        }

        var after = await PagesAsync(store.Connection, "query_store_closed_day_built", ct);
        Assert.True(after == before, $"collect.query_store_closed_day_built: {after.AllVisible} of {after.Pages} page(s) all-visible after the call, {before.AllVisible} of {before.Pages} before it, so its VACUUM ran after the first table's was cut off");
    }

    /// <summary>The per-hour rows of the test servers, one line per row, in key order.</summary>
    private const string HourRowsSql = @"
SELECT COALESCE(string_agg(server_id || '|' || to_char(hour_utc, 'YYYY-MM-DD HH24:MI') || '|' || query_count || '|' || cpu_wsum, ',' ORDER BY server_id, hour_utc), '')
FROM collect.query_store_slicer_hour_rollup
WHERE server_id = ANY(@servers)
  AND hour_utc >= @from";

    /// <summary>#11147: the retention pass deletes the per-hour rows before the edge's first day on a pass that marks no day, for every
    /// server, though no built row names their days (a build without the per-hour table removed those days and pruned their built rows), and
    /// leaves every row at and after the edge as it was.</summary>
    [Fact]
    public async Task TheRetentionPass_DeletesPerHourRowsBeforeTheEdgeWithNoBuiltRow_AndLeavesTheRowsFromTheEdgeOn()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(QueryStoreClosedDayRollupLiveTests.BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11147 slicer per-hour live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(QueryStoreClosedDayRollupLiveTests.BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        /* Retention 10 days at 06:00 on 09-20: the edge's first day is 09-10, so rows to 09-09 23:00 go and 09-10 00:00 stays. Three servers,
           none in the registry, each with every hour of 09-08 to 09-12. */
        var now = new DateTime(2026, 9, 20, 6, 0, 0, DateTimeKind.Utc);
        var edge = new DateTime(2026, 9, 10, 0, 0, 0, DateTimeKind.Unspecified);
        int[] servers = [-9114701, -9114702, -9114703];
        Assert.Equal(3 * 5 * 24, await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(connection, @"
INSERT INTO collect.query_store_slicer_hour_rollup (server_id, hour_utc, query_count, cpu_wsum, duration_wsum, logical_reads_wsum, logical_writes_wsum, physical_reads_wsum)
SELECT s.server_id, g, 1 + s.n * 10 + extract(hour FROM g)::int, 1000.5 * s.n, 2, 3, 4, 5
FROM unnest(@servers) WITH ORDINALITY AS s(server_id, n)
CROSS JOIN generate_series(TIMESTAMP '2026-09-08 00:00', TIMESTAMP '2026-09-12 23:00', interval '1 hour') AS g", ct, ("servers", servers)));
        Assert.Equal(0L, await QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(connection, "SELECT COUNT(*) FROM collect.query_store_closed_day_built", ct));
        var kept = await QueryStoreClosedDayRollupLiveTests.ScalarAsync<string>(connection, HourRowsSql, ct, ("servers", servers), ("from", edge));
        Assert.Equal(3 * 3 * 24, kept.Split(',').Length);

        Assert.Equal(0L, await QueryStoreClosedDayRollup.GcAsync(connection, now, 10, ct));

        Assert.True(await QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(connection,
            "SELECT COUNT(*) FROM collect.query_store_slicer_hour_rollup WHERE server_id = ANY(@servers) AND hour_utc < @edge", ct, ("servers", servers), ("edge", edge)) == 0,
            "per-hour rows before the retention edge with no built row are still there after the retention pass");
        Assert.Equal(kept, await QueryStoreClosedDayRollupLiveTests.ScalarAsync<string>(connection, HourRowsSql, ct, ("servers", servers), ("from", edge)));
        Assert.Equal(3L * 3 * 24, await QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(connection, "SELECT COUNT(*) FROM collect.query_store_slicer_hour_rollup", ct));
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

    private static async Task<(int Pages, int AllVisible)> PagesAsync(NpgsqlConnection connection, string table, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT relpages, relallvisible FROM pg_class WHERE oid = to_regclass(@name)", connection);
        command.Parameters.AddWithValue("name", "collect." + table);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"collect.{table} not found");
        return (reader.GetInt32(0), reader.GetInt32(1));
    }
}
