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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11340: get_query_store_regressions with an <c>as_of</c> before the interval table's applied point read raw for the whole window, so a
/// window deeper than raw's retention lost its baseline. The read now takes the table for every interval whose stored snapshot was
/// collected at or before the end and raw (the newest snapshot at or before the end) only for an interval collected after it. The window
/// holds one interval collected twice (a count of 1 run unit, then 3), with the end between the two snapshots, so the table holds the
/// later one and only raw holds the as-of value.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test here reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres and works entirely inside it. It shares the gap-cache collection with the other regressions
   table tests, because the gate's cadence check reads a process-wide cache. */
[Collection("gap-cache-serial")]
public sealed class QueryStoreRegressionsAsOfSplitLiveTests
{
    private const int ServerId = QueryStoreIntervalWideBelowFloorLiveTests.ServerId;
    private const string Db = "qsAsOf";
    private const string OtherDb = "qsOther";

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The seeded store. Disposing it drops the scratch database (the handle shape the scratch database disposal check reads).</summary>
    private sealed record Store(ScratchPostgres Scratch, NpgsqlConnection Connection, NpgsqlDataSource Postgres, DateTime Start, DateTime BaselineStart, DateTime End, DateTime AsOf) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await Postgres.DisposeAsync();
            await Connection.DisposeAsync();
            await Scratch.DisposeAsync();
        }
    }

    /* #11340: <paramref name="lateFirstSnapshotAfter"/> (negative) collects the hour-10 interval's first snapshot, its as-of value, that long
       BEFORE its first_execution_time (the monitored clock ahead of the service's, or a later database of the cycle read after the stamp), and
       puts the as-of end 5 minutes after that snapshot, so the interval's first execution is after the end by the same distance less 5 minutes. */
    private static async Task<Store> SeedAsync(string baseCs, CancellationToken ct, bool regularFromLatest = false, TimeSpan? lateFirstSnapshotAfter = null, bool extraLate = false)
    {
        var scratch = await ScratchPostgres.CreateAsync(baseCs, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection, @"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (@server_id, 'qsasof', 'qsasof', TRUE, 16, now(), now())
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE;", null, ct);

        /* #6374: the seed never sits in the product's future, so an override ahead of the real clock reads the same store. */
        var start = LiveClock.NowNotAfterReal().AddHours(-24);
        start = start.AddTicks(-(start.Ticks % TimeSpan.TicksPerSecond));
        var baselineStart = start.AddDays(-DarlingQueryStoreRegressionReader.BaselineLookbackDays);

        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var context = new CollectorContext { ServerId = ServerId, ServerName = "qsasof-host", CollectionTime = DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc), Deltas = new CollectorDeltaCalculator() };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "qsasof", Host = "qsasof-host" },
            ConnectionString = "Server=qsasof-host",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
            StorageName = "qsasof-host",
            ServerId = ServerId,
            EngineEdition = 3,
        };

        long intervalId = 7000;
        QueryStoreCollector.Row Row(long queryId, long planId, string outcome, DateTime first, long executions, long cpuUs, long durationUs, string database = Db) => new()
        {
            DatabaseName = database,
            QueryId = queryId,
            PlanId = planId,
            ExecutionTypeDesc = outcome,
            FirstExecutionTime = first,
            LastExecutionTime = first.AddMinutes(30),
            QueryHash = "0x" + queryId.ToString("X8", CultureInfo.InvariantCulture),
            QueryPlanHash = "0x" + planId.ToString("X8", CultureInfo.InvariantCulture),
            QueryText = "SELECT " + queryId.ToString(CultureInfo.InvariantCulture),
            ExecutionCount = executions,
            AvgCpuTimeUs = cpuUs,
            AvgDurationUs = durationUs,
            AvgLogicalIoReads = cpuUs / 10,
            IsForcedPlan = false,
            ForceFailureCount = 0,
            RuntimeStatsIntervalId = intervalId,
            IntervalStartTimeUtc = first,
        };

        /* One interval, collected twice: a first snapshot 20 minutes in (count k = 1) and the latest 50 minutes in (k = 3). */
        async Task IntervalAsync(DateTime first, Func<DateTime, long, List<QueryStoreCollector.Row>> rows, TimeSpan? firstSnapshotAfter = null)
        {
            intervalId++;
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, rows(first, 1), server, first + (firstSnapshotAfter ?? TimeSpan.FromMinutes(20)), context, ct);
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, rows(first, 3), server, first.AddMinutes(50), context, ct);
        }

        /* The table's floor: an interval two days before the baseline, outside both arms. */
        await IntervalAsync(baselineStart.AddDays(-2), (f, k) => [Row(30, 301, "Regular", f, 5 * k, 1_000, 2_000)]);
        foreach (var day in new[] { 1, 3, 5 })
        {
            await IntervalAsync(baselineStart.AddDays(day), (f, k) =>
            [
                Row(10, 101, "Regular", f, 10 * k, 1_000, 2_000),
                Row(20, 201, "Regular", f, 4 * k, 3_000, 3_000),
            ]);
        }

        /* The window: query 10 regresses at hour 2 (closed long before the end) and at hour 10, whose second snapshot comes after the end. */
        foreach (var hour in new[] { 2, 10 })
        {
            await IntervalAsync(start.AddHours(hour), (f, k) =>
            [
                Row(10, 102, "Regular", f, 6 * k, 60_000, 9_000),
                Row(10, 102, "Aborted", f, k, 40_000, 30_000_000),
                Row(20, 201, "Regular", f, 4 * k, 3_000, 3_000),
            ], hour == 10 ? lateFirstSnapshotAfter : null);
        }

        if (extraLate)
        {
            /* #11358: three more late intervals around the newest first execution raw holds for Db (the hour-10 interval's, 10:00). Query 11
               starts at exactly that first execution and has a snapshot before the end (10:20), so the late read must still find it. Query 12
               starts after it (10:30) and has no snapshot before the end, as do query 13 in a second database with no raw row in the window
               at all (its first snapshot is 10:40). The end is 10:35. */
            await IntervalAsync(start.AddHours(10), (f, k) => [Row(11, 111, "Regular", f, 7 * k, 5_000, 5_000)]);
            await IntervalAsync(start.AddHours(10).AddMinutes(30), (f, k) => [Row(12, 121, "Regular", f, 7 * k, 5_000, 5_000)]);
            await IntervalAsync(start.AddHours(10), (f, k) => [Row(13, 131, "Regular", f, 8 * k, 5_000, 5_000, OtherDb)], TimeSpan.FromMinutes(40));
        }

        /* The seed's writer stamps applied_through with the real clock (#6374), so the coverage row ends at the real now: a literal end
           in the past is before it, which is the case under test. */
        var realNow = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var end = realNow;
        end = end.AddTicks(-(end.Ticks % TimeSpan.TicksPerSecond)).AddSeconds(1);
        await QueryStoreIntervalWideBelowFloorLiveTests.SeedQueryStoreLogAsync(connection, ServerId, baselineStart.AddDays(-5), end, null, null, ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ForceFilledSinceAsync(connection, baselineStart.AddDays(-3), ct);
        if (regularFromLatest)
        {
            /* #11340: the latest table's own coverage claim, older than the baseline, so the Regular arms read query_store_interval_latest. */
            await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection,
                "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @cutoff WHERE server_id = @server_id", baselineStart.AddDays(-3), ct);
        }

        /* Between the hour-10 interval's two snapshots (20 and 50 minutes in). */
        var asOf = lateFirstSnapshotAfter is { } early ? start.AddHours(10) + early + TimeSpan.FromMinutes(5) : start.AddHours(10).AddMinutes(35);
        return new Store(scratch, connection, postgres, start, baselineStart, end, asOf);
    }

    private static string Describe(DarlingQueryStoreRegressionReader.RegressionRow r) => string.Join("|",
        r.DatabaseName, r.QueryId, Math.Round(r.BaselineDurationMs, 6), Math.Round(r.RecentDurationMs, 6), Math.Round(r.BaselineCpuMs, 6),
        Math.Round(r.RecentCpuMs, 6), Math.Round(r.AdditionalDurationMs, 6),
        r.BaselineExecCount, r.RecentExecCount, r.BaselinePlanCount, r.RecentPlanCount, r.Severity, r.QueryTextSample, r.LastExecutionTime);

    [Fact]
    public async Task AnAsOfEndBeforeAppliedThrough_ReadsTheIntervalTable_AndAnswersWithTheAsOfCounts() =>
        await AssertAsOfAnswerEqualsRawAsync(regularFromLatest: false);

    /// <summary>
    /// The same read with the Regular arms on <c>query_store_interval_latest</c>. Latest keeps the same newest snapshot per interval as the wide
    /// table (one upsert rule, <c>(collection_time, execution_count)</c> running maximum, written in the same transaction as the wide upsert), so
    /// the arms drop the hour-10 row collected after the end and <c>asof_late</c> re-adds it from raw once: no interval is lost or counted twice.
    /// </summary>
    [Fact]
    public async Task AnAsOfEndBeforeAppliedThrough_WithTheRegularArmsOnLatest_AnswersWithTheAsOfCounts() =>
        await AssertAsOfAnswerEqualsRawAsync(regularFromLatest: true);

    private static async Task AssertAsOfAnswerEqualsRawAsync(bool regularFromLatest)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11340 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAsync(baseCs!, ct, regularFromLatest);

        /* The split read under test, taken first: the gate takes the table for this end, so the table path serves it. */
        var table = await DarlingQueryStoreRegressionReader.TryGetQueryStoreRegressionsFromTableAsync(
            store.Postgres, ServerId, store.Start, store.AsOf, DatabaseFilter.One(Db), 50, store.BaselineStart, ct);
        /* Null is the gate sending the read to raw, which is what a literal end before applied_through did before #11340. */
        Assert.NotNull(table);
        var served = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            store.Postgres, ServerId, store.Start, store.AsOf, DatabaseFilter.One(Db), 50, store.BaselineStart, null, ct);
        Assert.Equal(ReadScope.SourceIntervalTable, served.Source);
        if (regularFromLatest)
        {
            Assert.True(served.Spans!.CostFromLatest, "the Regular arms should have read query_store_interval_latest");
        }

        /* Raw held the as-of snapshot of the one late interval, so no interval stands on a snapshot collected after the end. */
        Assert.Equal(0, served.AsOfAfterEnd);

        /* Oracle one, the seed's own figures: the answer does not come from any read path. */
        AssertAsOfSeedFigures(Assert.Single(table));
        AssertAsOfSeedFigures(Assert.Single(served.Rows));

        /* Oracle two, the raw path: the table's coverage is moved to start after the baseline, which sends the gate to raw (the
           same store, the same end), and raw holds the whole window. The table read above never ran this code. */
        await QueryStoreIntervalWideBelowFloorLiveTests.ForceFilledSinceAsync(store.Connection, store.BaselineStart.AddDays(1), ct);
        var raw = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            store.Postgres, ServerId, store.Start, store.AsOf, DatabaseFilter.One(Db), 50, store.BaselineStart, null, ct);
        Assert.Equal(ReadScope.SourceRaw, raw.Source);
        AssertAsOfSeedFigures(Assert.Single(raw.Rows));
        Assert.Equal(raw.Rows.Select(Describe).ToList(), table.Select(Describe).ToList());
        Assert.Equal(raw.Rows.Select(Describe).ToList(), served.Rows.Select(Describe).ToList());
    }

    /// <summary>
    /// What the seed alone says query 10's as-of answer is. Baseline (three days, plan 101): 30 runs a day, so 90, at 1 ms CPU and 2 ms
    /// duration. Recent (plan 102): the hour-2 interval's last snapshot (3 units, 18 runs) and the hour-10 interval as of the end (its
    /// first snapshot, 1 unit, 6 runs), so 24 runs, not the 36 the table's newest snapshot would give, at 60 ms CPU and 9 ms duration.
    /// The Aborted runs of the same plan: 3 and 1 units, so 4 recent runs at 40 ms CPU and 30000 ms duration, none in the baseline.
    /// </summary>
    private static void AssertAsOfSeedFigures(DarlingQueryStoreRegressionReader.RegressionRow row)
    {
        Assert.Equal(Db, row.DatabaseName);
        Assert.Equal(10, row.QueryId);
        Assert.Equal(90, row.BaselineExecCount);
        Assert.Equal(24, row.RecentExecCount);
        Assert.Equal(1, row.BaselinePlanCount);
        Assert.Equal(1, row.RecentPlanCount);
        Assert.Equal(2.0, row.BaselineDurationMs, 3);
        Assert.Equal(9.0, row.RecentDurationMs, 3);
        Assert.Equal(1.0, row.BaselineCpuMs, 3);
        Assert.Equal(60.0, row.RecentCpuMs, 3);
        Assert.NotNull(row.Aborted);
        Assert.Equal(0, row.Aborted!.BaselineCount);
        Assert.Equal(4, row.Aborted.RecentCount);
        Assert.Equal(40.0, row.Aborted.RecentCpuMs!.Value, 3);
        Assert.Equal(30_000.0, row.Aborted.RecentDurationMs!.Value, 3);
    }

    /// <summary>
    /// The late probe's three bounds allow <see cref="QueryStoreIntervalWide.AsOfProbeClockSlack"/> between a snapshot's <c>collection_time</c> and
    /// its interval's <c>first_execution_time</c> (#11340): the cycle stamps the first once, at its start, by the service's clock, and the second
    /// is the monitored server's. A monitored clock 30 minutes ahead, or a later database of the cycle read 10 minutes after the stamp, puts the
    /// as-of snapshot well before the interval's first execution, and the interval's first execution after the end. Raw holds that snapshot, so
    /// the as-of read finds it and the answer is the as-of one, not the table row collected after the end, and nothing is counted as after the end.
    /// </summary>
    [Theory]
    [InlineData(-30)]
    [InlineData(-10)]
    public async Task AnAsOfSnapshotStampedBeforeItsFirstExecution_IsStillFoundInRaw(int snapshotMinutesAfterFirstExecution)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11340 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAsync(baseCs!, ct, lateFirstSnapshotAfter: TimeSpan.FromMinutes(snapshotMinutesAfterFirstExecution));

        var served = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            store.Postgres, ServerId, store.Start, store.AsOf, DatabaseFilter.One(Db), 50, store.BaselineStart, null, ct);
        Assert.Equal(ReadScope.SourceIntervalTable, served.Source);
        Assert.Equal(0, served.AsOfAfterEnd);
        AssertAsOfSeedFigures(Assert.Single(served.Rows));
    }

    [Fact]
    public async Task AnAsOfSnapshotRawNoLongerHolds_IsServedFromItsTableRow_AndTheReadCountsIt()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11340 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAsync(baseCs!, ct);

        /* Raw drops whole chunks from the oldest: here every snapshot collected up to the end is gone, and the one collected after it stays. */
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(store.Connection,
            "DELETE FROM collect.query_store_stats WHERE server_id = @server_id AND collection_time <= @cutoff", store.AsOf, ct);

        var served = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            store.Postgres, ServerId, store.Start, store.AsOf, DatabaseFilter.One(Db), 50, store.BaselineStart, null, ct);
        Assert.Equal(ReadScope.SourceIntervalTable, served.Source);
        /* The hour-10 interval is the one the incident ends in: its table row (collected after the end) answers, and the read counts it. */
        Assert.Equal(1, served.AsOfAfterEnd);
        var row = Assert.Single(served.Rows);
        Assert.Equal(36, row.RecentExecCount);

        /* The tool's note, word for word: the field timer reads it. One interval takes the singular form. */
        var asOfText = store.AsOf.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
        var payload = JsonDocument.Parse(await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(
            store.Postgres, "qsasof", 11, as_of: asOfText, cancellationToken: ct)).RootElement;
        Assert.Equal("interval_table", payload.GetProperty("history_source").GetString());
        Assert.Contains(
            "1 interval is counted from a snapshot collected after as_of, because the snapshot as of that time is no longer kept, so its figures can include runs after as_of.",
            payload.GetProperty("truncation_note").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>
    /// The as-of count rides the read's own statement as a column on every row (#11340), so an answer with no rows has no column to read it
    /// from. A row cap of zero gives that answer over the same store as the test above, and the count must still be the one the read gave
    /// before the fold: the interval the read kept from a later table row.
    /// </summary>
    [Fact]
    public async Task AnAnswerWithNoRows_StillCountsTheIntervalsServedFromALaterTableRow()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11340 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAsync(baseCs!, ct);

        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(store.Connection,
            "DELETE FROM collect.query_store_stats WHERE server_id = @server_id AND collection_time <= @cutoff", store.AsOf, ct);

        var served = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            store.Postgres, ServerId, store.Start, store.AsOf, DatabaseFilter.One(Db), 0, store.BaselineStart, null, ct);
        Assert.Equal(ReadScope.SourceIntervalTable, served.Source);
        Assert.Empty(served.Rows);
        Assert.Equal(1, served.AsOfAfterEnd);
    }

    /// <summary>
    /// The server reports 60 minute intervals, so the read measures an edge margin well under <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>
    /// and writes it into its statement, <c>asof_late</c> included. The collector was down from five hours before the end until after it:
    /// raw holds a snapshot inside the full 26 hours (hour 2 of the window) but none inside the measured margin before the end, and the
    /// hour-10 interval's only table row was collected after the end. The read's coverage probe, at the measured margin, finds raw empty
    /// there, so that table row stands and its runs are in the figures. The count must make the same call, or the figures carry runs after
    /// as_of with no note (a count at the full margin finds the hour-2 snapshot, believes raw covers the end, and counts none).
    /// </summary>
    [Fact]
    public async Task AGapLongerThanTheMeasuredMargin_StillCountsTheIntervalTheReadKept()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11340 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAsync(baseCs!, ct);

        /* The server's own interval length, as the health collector stores it: 60 minutes, from before the read's first day. */
        await using (var health = new NpgsqlCommand(@"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
SELECT row_number() OVER (), c.c, @server_id, 'qsasof', @db, 60
FROM generate_series(@from::timestamp, @to::timestamp, interval '6 hours') AS c(c)", store.Connection))
        {
            health.Parameters.AddWithValue("server_id", ServerId);
            health.Parameters.AddWithValue("db", Db);
            health.Parameters.AddWithValue("from", NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(store.BaselineStart.AddDays(-3), DateTimeKind.Unspecified));
            health.Parameters.AddWithValue("to", NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(store.End.AddHours(1), DateTimeKind.Unspecified));
            await health.ExecuteNonQueryAsync(ct);
        }

        /* The outage: no raw snapshot in the five hours up to the end. The hour-2 snapshots (about 8 hours before the end) stay, and so does
           the hour-10 interval's snapshot after the end. */
        await using (var gap = new NpgsqlCommand(
            "DELETE FROM collect.query_store_stats WHERE server_id = @server_id AND collection_time > @from AND collection_time <= @to", store.Connection))
        {
            gap.Parameters.AddWithValue("server_id", ServerId);
            gap.Parameters.AddWithValue("from", NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(store.AsOf.AddHours(-5), DateTimeKind.Unspecified));
            gap.Parameters.AddWithValue("to", NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(store.AsOf, DateTimeKind.Unspecified));
            await gap.ExecuteNonQueryAsync(ct);
        }

        var served = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            store.Postgres, ServerId, store.Start, store.AsOf, DatabaseFilter.One(Db), 50, store.BaselineStart, null, ct);
        Assert.Equal(ReadScope.SourceIntervalTable, served.Source);
        Assert.True(served.Spans!.EdgeMargin < QueryStoreIntervalWide.PurgeEdgeMargin,
            $"the read should have measured an edge margin under {QueryStoreIntervalWide.PurgeEdgeMargin}, got {served.Spans.EdgeMargin}");

        /* The read kept the hour-10 table row (3 units, 18 runs) beside the hour-2 interval's 18: 36 runs, with runs after as_of among them. */
        Assert.Equal(36, Assert.Single(served.Rows).RecentExecCount);
        Assert.Equal(1, served.AsOfAfterEnd);

        var asOfText = store.AsOf.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
        var payload = JsonDocument.Parse(await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(
            store.Postgres, "qsasof", 11, as_of: asOfText, cancellationToken: ct)).RootElement;
        Assert.Contains(
            DarlingMcpQueryStoreRegressionTools.AsOfAfterEndNote(1),
            payload.GetProperty("truncation_note").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>The late set at the as-of end over every database, as "database|query|outcome|runs|from_after_end", sorted.</summary>
    private static async Task<List<string>> ReadLateSetAsync(Store store, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT late.database_name, late.query_id, late.execution_type_desc, late.execution_count, late.from_after_end FROM ("
            + QueryStoreRegressionBaseline.AsOfLateSetSql("$1", "$2", "$3") + ") AS late", store.Connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(store.AsOf, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text, Value = DBNull.Value });
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(string.Join("|", reader.GetString(0), reader.GetInt64(1), reader.GetString(2), reader.GetInt64(3), reader.GetBoolean(4)));
        }

        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    /// <summary>
    /// #11358: the late set probes raw only for a row that can match, one whose first execution is at or below the newest first execution
    /// raw holds for its database in the probe's window. Raw covers the end here, so a late row raw has no snapshot for is left out. Query 11
    /// starts at exactly that newest first execution and is found, at its first snapshot (7 runs, not the table row's 21). Query 12 starts
    /// after it and query 13 sits in a database with no raw row in the window: neither can be found and both are left out, as before.
    /// </summary>
    [Fact]
    public async Task TheLateSet_FindsARowAtTheNewestRawFirstExecution_AndLeavesOutRowsThatCannotBeFound()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11358 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAsync(baseCs!, ct, extraLate: true);

        Assert.Equal(
            [
                "qsAsOf|10|Aborted|1|False",
                "qsAsOf|10|Regular|6|False",
                "qsAsOf|11|Regular|7|False",
                "qsAsOf|20|Regular|4|False",
            ],
            await ReadLateSetAsync(store, ct));
    }

    /// <summary>
    /// #11358: with raw empty up to the end, raw does not cover the end, so every late row stands on its table row, whether or not it
    /// could have been found: the rows the gate skips (queries 12 and 13) are marked from_after_end exactly as the rows it would have probed.
    /// </summary>
    [Fact]
    public async Task TheLateSet_WithRawEmptyUpToTheEnd_KeepsEveryRowOnItsTableRow()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11358 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAsync(baseCs!, ct, extraLate: true);

        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(store.Connection,
            "DELETE FROM collect.query_store_stats WHERE server_id = @server_id AND collection_time <= @cutoff", store.AsOf, ct);

        Assert.Equal(
            [
                "qsAsOf|10|Aborted|3|True",
                "qsAsOf|10|Regular|18|True",
                "qsAsOf|11|Regular|21|True",
                "qsAsOf|12|Regular|21|True",
                "qsAsOf|20|Regular|12|True",
                "qsOther|13|Regular|24|True",
            ],
            await ReadLateSetAsync(store, ct));
    }

    /// <summary>
    /// #13435: raw kept nothing up to the end but one snapshot two minutes before it, of another database or of another query in the same one.
    /// It proves nothing about the intervals begun before it, so each stands on its table row and the read counts them.
    /// </summary>
    [Theory]
    [InlineData(OtherDb)]
    [InlineData(Db)]
    public async Task TheLateSet_WithRawStartingJustBeforeTheEnd_KeepsEveryRowOnItsTableRow(string survivor)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #13435 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAsync(baseCs!, ct, extraLate: true);

        /* Query 30 has one old interval and no late row, so its raw rows can play the snapshot that is left. */
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(store.Connection,
            "DELETE FROM collect.query_store_stats WHERE server_id = @server_id AND collection_time <= @cutoff AND query_id <> 30", store.AsOf, ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(store.Connection,
            $"UPDATE collect.query_store_stats SET database_name = '{survivor}', collection_time = @cutoff WHERE server_id = @server_id AND query_id = 30",
            store.AsOf.AddMinutes(-2), ct);

        Assert.Equal(
            [
                "qsAsOf|10|Aborted|3|True",
                "qsAsOf|10|Regular|18|True",
                "qsAsOf|11|Regular|21|True",
                "qsAsOf|12|Regular|21|True",
                "qsAsOf|20|Regular|12|True",
                "qsOther|13|Regular|24|True",
            ],
            await ReadLateSetAsync(store, ct));

        /* Filtered to the first database: queries 10 and 20 share an interval, 11 and 12 have one each. */
        var served = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            store.Postgres, ServerId, store.Start, store.AsOf, DatabaseFilter.One(Db), 50, store.BaselineStart, null, ct);
        Assert.Equal(ReadScope.SourceIntervalTable, served.Source);
        Assert.Equal(3, served.AsOfAfterEnd);
    }

    /// <summary>Two or more intervals take the plural form, with no "(s)".</summary>
    [Fact]
    public void TheNoteForSeveralIntervals_IsThePluralSentence()
    {
        var note = DarlingMcpQueryStoreRegressionTools.AsOfAfterEndNote(2);
        Assert.Contains("2 intervals", note);
        Assert.Contains("as_of", note);
    }

    /// <summary>
    /// The field case: a 168 hour window whose baseline reaches below raw's floor (raw keeps less than the recent window, the tables keep the
    /// baseline), read with an <c>as_of</c> end before the interval table's applied point. The baseline comes from the table, and the spans
    /// (cost_baseline_start, failure_baseline_start, baseline_is) and the rows equal the same window read with its end at or after the applied
    /// point, which is the read that never needed the split. On the gate before #11340 the end before applied_through sent the read to raw,
    /// which has no baseline: history_source was raw and the cost regression was missing.
    /// </summary>
    [Fact]
    public async Task AnAsOfWindowBelowRawsFloor_TakesItsBaselineFromTheTable_AsTheReadWithoutTheSplitDoes()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await QueryStoreRegressionsPerArmStartLiveTests.StartAsync(ct);
        var asOf = rig.Now.AddMinutes(-2);
        var asOfText = asOf.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);

        var applied = (DateTime)(await QueryStoreIntervalWideBelowFloorLiveTests.ScalarAsync(rig.Connection,
            "SELECT applied_through FROM collect.query_store_interval_wide_coverage WHERE server_id = " + ServerId.ToString(CultureInfo.InvariantCulture), ct))!;
        Assert.True(asOf < applied, $"the as_of end {asOf:o} should be before the table's applied point {applied:o}");

        var split = JsonDocument.Parse(await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(
            rig.Postgres, QueryStoreRegressionsPerArmStartLiveTests.ServerName, 168, limit: 30, as_of: asOfText, cancellationToken: ct)).RootElement;

        /* The same window with the applied point moved before its end: the gate takes the table without the split. */
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
            "UPDATE collect.query_store_interval_wide_coverage SET applied_through = @cutoff WHERE server_id = @server_id", asOf.AddHours(-1), ct);
        var plain = JsonDocument.Parse(await DarlingMcpQueryStoreRegressionTools.GetQueryStoreRegressions(
            rig.Postgres, QueryStoreRegressionsPerArmStartLiveTests.ServerName, 168, limit: 30, as_of: asOfText, cancellationToken: ct)).RootElement;

        Assert.Equal("interval_table", plain.GetProperty("history_source").GetString());
        Assert.Equal("interval_table", split.GetProperty("history_source").GetString());
        foreach (var key in new[] { "baseline_start", "baseline_end", "cost_baseline_start", "failure_baseline_start", "baseline_is", "effective_start", "window_truncated", "regression_count" })
        {
            Assert.Equal(plain.GetProperty(key).ToString(), split.GetProperty(key).ToString());
        }

        Assert.StartsWith("Cost: Query Store Regular runs from cost_baseline_start", split.GetProperty("baseline_is").GetString()!, StringComparison.Ordinal);
        static string Shape(JsonElement r) => string.Join("|", r.GetProperty("query_id").GetInt64(), r.GetProperty("regression_reason").GetString(),
            r.GetProperty("baseline_cpu_ms").GetDouble(), r.GetProperty("recent_cpu_ms").GetDouble(), r.GetProperty("recent_exec_count").GetInt64());
        Assert.Equal(plain.GetProperty("regressions").EnumerateArray().Select(Shape).ToList(), split.GetProperty("regressions").EnumerateArray().Select(Shape).ToList());

        /* The baseline is the table's: the cost query was flagged against its 1 ms baseline, which raw (floor after the window start) does not hold. */
        var cost = Assert.Single(split.GetProperty("regressions").EnumerateArray(), r => r.GetProperty("query_id").GetInt64() == QueryStoreRegressionsPerArmStartLiveTests.CostQuery);
        Assert.Equal("cost", cost.GetProperty("regression_reason").GetString());
        Assert.InRange(cost.GetProperty("baseline_cpu_ms").GetDouble(), 0.99, 1.01);
    }
}
