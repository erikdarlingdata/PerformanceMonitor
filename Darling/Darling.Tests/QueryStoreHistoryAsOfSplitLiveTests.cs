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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// An <c>as_of</c> before the interval table's applied point, for the two reads of one query. <c>get_plan_force_precheck</c> answers as of the
/// end (#11340, #13005): the table for every interval whose stored snapshot was collected at or before the end, and raw's newest snapshot up to the
/// end for an interval collected after it. <c>get_query_store_query_history</c> takes the grid's whole intervals (#13341). The window holds a
/// closed interval, an interval collected twice with the end between the two snapshots, and an interval that began after the end.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test here reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres and works entirely inside it. It shares the gap-cache collection with the other interval-table
   tests, because the gate's cadence check reads a process-wide cache. */
[Collection("gap-cache-serial")]
public sealed class QueryStoreHistoryAsOfSplitLiveTests
{
    private const int ServerId = QueryStoreIntervalWideBelowFloorLiveTests.ServerId;
    private const string Db = "qsHistAsOf";
    private const long QueryId = 10;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>A seeded store. Disposing it drops the scratch database.</summary>
    private sealed record Store(ScratchPostgres Scratch, NpgsqlConnection Connection, NpgsqlDataSource Postgres, DateTime Start, DateTime AsOf) : IAsyncDisposable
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
       puts the as-of end 5 minutes after that snapshot, so the interval's first execution is after the end. */
    private static async Task<Store> SeedAsync(string baseCs, CancellationToken ct, TimeSpan? lateFirstSnapshotAfter = null, bool startedBeforeTheWindow = false)
    {
        var scratch = await ScratchPostgres.CreateAsync(baseCs, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection, @"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (@server_id, 'qshistasof', 'qshistasof', TRUE, 16, now(), now())
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE;", null, ct);

        /* #6374: the seed never sits in the product's future, so an override ahead of the real clock reads the same store. */
        var start = LiveClock.NowNotAfterReal().AddHours(-24);
        start = start.AddTicks(-(start.Ticks % TimeSpan.TicksPerSecond));

        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var context = new CollectorContext { ServerId = ServerId, ServerName = "qshistasof-host", CollectionTime = DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc), Deltas = new CollectorDeltaCalculator() };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "qshistasof", Host = "qshistasof-host" },
            ConnectionString = "Server=qshistasof-host",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
            StorageName = "qshistasof-host",
            ServerId = ServerId,
            EngineEdition = 3,
        };

        long intervalId = 7000;
        QueryStoreCollector.Row Row(long queryId, long planId, DateTime first, long executions) => new()
        {
            DatabaseName = Db,
            QueryId = queryId,
            PlanId = planId,
            ExecutionTypeDesc = "Regular",
            FirstExecutionTime = first,
            LastExecutionTime = first.AddMinutes(30),
            QueryHash = "0x" + queryId.ToString("X8", CultureInfo.InvariantCulture),
            QueryPlanHash = "0x" + planId.ToString("X8", CultureInfo.InvariantCulture),
            QueryText = "SELECT " + queryId.ToString(CultureInfo.InvariantCulture),
            ExecutionCount = executions,
            AvgCpuTimeUs = 1_000,
            AvgDurationUs = 2_000,
            AvgLogicalIoReads = 100,
            IsForcedPlan = false,
            ForceFailureCount = 0,
            RuntimeStatsIntervalId = intervalId,
            IntervalStartTimeUtc = first,
        };

        /* One interval, collected twice: a first snapshot 20 minutes in (count k = 1) and the latest 50 minutes in (k = 3). */
        async Task IntervalAsync(DateTime first, long planId, long baseRuns, TimeSpan? firstSnapshotAfter = null)
        {
            intervalId++;
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, [Row(QueryId, planId, first, baseRuns)], server, first + (firstSnapshotAfter ?? TimeSpan.FromMinutes(20)), context, ct);
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, [Row(QueryId, planId, first, baseRuns * 3)], server, first.AddMinutes(50), context, ct);
        }

        /* The table's floor: an interval days before the window, outside it. */
        intervalId++;
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, [Row(30, 301, start.AddDays(-5), 5)], server, start.AddDays(-5).AddMinutes(20), context, ct);
        await IntervalAsync(start.AddHours(2), 102, 6);
        await IntervalAsync(start.AddHours(10), 102, 6, lateFirstSnapshotAfter);
        if (startedBeforeTheWindow)
        {
            /* The window starts at 13:25 h before the seed's start (24 h before the as-of end). This interval starts before that and is collected in it. */
            await IntervalAsync(start.AddHours(-13).AddMinutes(-35), 104, 50, TimeSpan.FromMinutes(40));
        }

        /* Began after the end: collected only after it, so a read as of the end has not seen it. */
        await IntervalAsync(start.AddHours(11), 103, 4);

        /* The seed's writer stamps applied_through with the real clock (#6374), so the coverage row ends at the real now: a literal end
           in the past is before it, which is the case under test. */
        var end = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        end = end.AddTicks(-(end.Ticks % TimeSpan.TicksPerSecond)).AddSeconds(1);
        await QueryStoreIntervalWideBelowFloorLiveTests.SeedQueryStoreLogAsync(connection, ServerId, start.AddDays(-8), end, null, null, ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ForceFilledSinceAsync(connection, start.AddDays(-6), ct);

        /* Between the hour-10 interval's two snapshots (20 and 50 minutes in). */
        return new Store(scratch, connection, postgres, start,
            lateFirstSnapshotAfter is { } early ? start.AddHours(10) + early + TimeSpan.FromMinutes(5) : start.AddHours(10).AddMinutes(35));
    }

    private static string AsOfText(DateTime asOf) => DateTime.SpecifyKind(asOf, DateTimeKind.Utc).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

    /// <summary>The precheck's raw read over the window: the rows an as-of read must give.</summary>
    private static async Task<List<(long PlanId, DateTime CollectionTime, long Executions)>> RawRowsAsync(Store store, CancellationToken ct)
    {
        await using var command = store.Postgres.CreateCommand(DarlingMcpPlanForcePrecheckTools.RawPlanRowsSql);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(Db);
        command.Parameters.AddWithValue(QueryId);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, store.AsOf.AddHours(-24));
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, store.AsOf);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return (await ReadRowsAsync(reader, ct)).Select(r => (r.PlanId, r.CollectionTime, r.Executions)).ToList();
    }

    private static async Task<List<(long PlanId, DateTime CollectionTime, long Executions, bool FromAfterEnd)>> ReadRowsAsync(NpgsqlDataReader reader, CancellationToken ct)
    {
        var rows = new List<(long, DateTime, long, bool)>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetInt64(0), reader.GetDateTime(1), reader.GetInt64(2), reader.FieldCount > 13 && reader.GetBoolean(13)));
        }

        return rows;
    }

    /// <summary>The precheck's table read with its as-of statement. Null is the gate sending the read to raw.</summary>
    private static async Task AssertTableGivesTheRawRowsAsync(Store store, List<(long PlanId, DateTime CollectionTime, long Executions)> raw, CancellationToken ct)
    {
        var table = await DarlingMcpQueryStoreHistoryTools.TryReadFromTableAsync(
            store.Postgres, ServerId, Db, QueryId, store.AsOf.AddHours(-24), store.AsOf,
            DarlingMcpPlanForcePrecheckTools.TablePlanRowsSql, ReadRowsAsync, ct, DarlingMcpPlanForcePrecheckTools.TablePlanRowsAsOfSql);
        Assert.NotNull(table);
        Assert.True(table.Value.Plan.SplitAtEnd);
        Assert.Equal(raw, table.Value.Rows.Select(r => (r.PlanId, r.CollectionTime, r.Executions)).ToList());
        /* Raw held the as-of snapshot of the one late interval, so no interval stands on a snapshot collected after the end. */
        Assert.DoesNotContain(table.Value.Rows, r => r.FromAfterEnd);
    }

    [Fact]
    public async Task AnAsOfEndBeforeAppliedThrough_ReadsTheIntervalTable_AndAnswersWithTheRawAsOfRows()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11340 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var store = await SeedAsync(baseCs!, ct);
        await using var scratchStore = store;

        /* Raw holds the whole window: hour 2 (both snapshots), and hour 10 as of its first snapshot. The hour-11 interval is not in it. */
        var raw = await RawRowsAsync(store, ct);
        Assert.Equal(2, raw.Count);
        /* The leak: the table holds the hour-10 interval's later snapshot (18 runs), the as-of count is its first (6). */
        Assert.Equal(6, raw[1].Executions);

        await AssertTableGivesTheRawRowsAsync(store, raw, ct);
    }

    /// <summary>
    /// The late probe's bounds allow <see cref="QueryStoreIntervalWide.AsOfProbeClockSlack"/> between a snapshot's <c>collection_time</c> and its
    /// interval's <c>first_execution_time</c> (#11340): a monitored clock 30 minutes ahead of the service's, or a later database of the cycle read
    /// 10 minutes after the stamp, puts the as-of snapshot before its interval's first execution, which is then after the end. Raw holds that
    /// snapshot, so the as-of read finds it: the raw rows are the answer and nothing is counted as after the end.
    /// </summary>
    [Theory]
    [InlineData(-30)]
    [InlineData(-10)]
    public async Task AnAsOfSnapshotStampedBeforeItsFirstExecution_IsStillFoundInRaw(int snapshotMinutesAfterFirstExecution)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11340 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var store = await SeedAsync(baseCs!, ct, TimeSpan.FromMinutes(snapshotMinutesAfterFirstExecution));
        await using var scratchStore = store;

        var raw = await RawRowsAsync(store, ct);
        Assert.Equal(2, raw.Count);
        Assert.Equal(6, raw[1].Executions);

        await AssertTableGivesTheRawRowsAsync(store, raw, ct);
    }

    /// <summary>
    /// #13341: the history of a past end from the interval table gives its grid's executions and averages, before and after raw drops the window.
    /// The end is in the middle of the hour-10 interval, or on the border where the hour-11 interval starts.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(25)]
    public async Task APastEnd_FromTheIntervalTable_CountsTheIntervalsItsGridCounts(int minutesAfterTheMiddle)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #13341 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var store = await SeedAsync(baseCs!, ct, startedBeforeTheWindow: true);
        await using var scratchStore = store;
        var asOf = AsOfText(store.AsOf.AddMinutes(minutesAfterTheMiddle));

        async Task AssertAsTheGridAsync()
        {
            using var history = JsonDocument.Parse(await DarlingMcpQueryStoreHistoryTools.GetQueryStoreQueryHistory(
                store.Postgres, Db, QueryId, "qshistasof", hours_back: 24, as_of: asOf, cancellationToken: ct));
            using var grid = JsonDocument.Parse(await DarlingMcpDataTools.GetQueryStoreTop(
                store.Postgres, "qshistasof", hours_back: 24, database_name: Db, as_of: asOf, cancellationToken: ct));
            Assert.Equal("interval_table", grid.RootElement.GetProperty("history_source").GetString());
            var gridRow = Assert.Single(grid.RootElement.GetProperty("queries").EnumerateArray(), r => r.GetProperty("query_id").GetInt64() == QueryId);
            var plan = Assert.Single(history.RootElement.GetProperty("plans").EnumerateArray());
            Assert.Equal(102, plan.GetProperty("plan_id").GetInt64());
            /* Hour 2 and hour 10 whole, 18 runs each. The plan 104 interval started before the window, the hour-11 one not before the end. */
            Assert.Equal(36, plan.GetProperty("execution_count").GetInt64());
            Assert.Equal(gridRow.GetProperty("execution_count").GetInt64(), plan.GetProperty("execution_count").GetInt64());
            Assert.Equal(gridRow.GetProperty("avg_duration_ms").GetDouble(), plan.GetProperty("avg_duration_ms").GetDouble(), 2);
            Assert.Equal(36, history.RootElement.GetProperty("points").EnumerateArray().Sum(p => p.GetProperty("execution_count").GetInt64()));
        }

        await AssertAsTheGridAsync();
        /* Raw drops whole chunks from the oldest: here every snapshot collected up to the end is gone, and the later ones stay. */
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(store.Connection,
            "DELETE FROM collect.query_store_stats WHERE server_id = @server_id AND collection_time <= @cutoff", store.AsOf, ct);
        await AssertAsTheGridAsync();
    }
}
