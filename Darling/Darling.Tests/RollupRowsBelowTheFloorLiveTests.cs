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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10222: a day partition drops only when it lies wholly below the floor, and a row delete never reaches a day partition, so the day that holds the
/// floor keeps the rows of its hours below the floor until the whole day drops. The hour ledgers are trimmed at hour grain, and every reader plans the
/// hours it takes from a rollup table out of its ledger, so none of them returns those rows. Each fact builds one group's store to the state after the
/// retention has run (converted, day partitions ahead, the writer's own prune or cleanup at a floor inside a kept day), plants a row for each server five
/// hours below the floor in that day's partition of every table of the group and four built hours at and above the floor, proves the rows are still there,
/// and then calls the product readers over a window that spans the floor: none of them takes those rows.
/// </summary>
/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
public sealed class RollupRowsBelowTheFloorLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to run the #10222 rows-below-the-floor reader facts (each test mints its own scratch database).";

    private const int RetentionDays = 3;

    /// <summary>Hours a prune transaction removes: more than the span of the rows below, so each prune drains in a few slices.</summary>
    private const int SliceHours = 24 * 30;

    /// <summary>The built hours at and above the floor of each group, each with a row per server in every table.</summary>
    private const int AboveHours = 4;

    private static readonly DateTime T0 = new(2026, 12, 10, 10, 30, 0, DateTimeKind.Unspecified);

    private static readonly int[] Servers = [1, 2];

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string At(DateTime value) => ComposeStampLiveSupport.At(value);

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.ExecAsync(connection, sql, ct);

    private static Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.CountAsync(connection, sql, ct);

    private static Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.TextAsync(connection, sql, ct);

    /// <summary>One group's side of the fact: its ledger rows for an hour, the prune that trims them at hour grain, and its floor.</summary>
    private sealed record Group(
        QueryStoreRollupPartitions.RollupGroup Id,
        Func<DateTime, DateTime> Floor,
        Func<DateTime, string> LedgerSql,
        string LedgerCountBelowSql,
        Func<NpgsqlConnection, DateTime, DateTime, CancellationToken, Task> Prune);

    private static readonly Group Compose = new(
        QueryStoreRollupPartitions.RollupGroup.Compose,
        now => QueryStoreComposeStamp.FloorHour(now, RetentionDays),
        hour => string.Join(
            ";\n",
            Servers.Select(server => $"INSERT INTO collect.query_store_compose_stamp_built (server_id, hour, late_seq, built_seq, hash_built_seq, fleet_built_seq, top_built_seq) VALUES ({server}, TIMESTAMP '{At(hour)}', 0, 0, 0, 0, 0)")
                .Append($"INSERT INTO collect.query_store_compose_stamp_hours (hour, built_at) VALUES (TIMESTAMP '{At(hour)}', TIMESTAMP '{At(hour)}')")),
        "SELECT (SELECT count(*) FROM collect.query_store_compose_stamp_hours WHERE hour < TIMESTAMP '{0}') + (SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE hour < TIMESTAMP '{0}')",
        async (connection, now, floor, ct) =>
        {
            foreach (var table in QueryStoreRollupPartitions.InGroup(QueryStoreRollupPartitions.RollupGroup.Compose))
            {
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.DropExpiredAsync(connection, table, floor, NullLogger.Instance, ct)).Outcome);
            }

            await QueryStoreComposeStamp.GcAsync(connection, now, RetentionDays, ct);
        });

    private static readonly Group Clutter = new(
        QueryStoreRollupPartitions.RollupGroup.Clutter,
        now => QueryStoreRollupPartitions.HorizonFloor(now, RetentionDays),
        hour => string.Join(";\n", Servers.Select(server => $"INSERT INTO collect.query_store_clutter_hour_built (server_id, hour_utc, built_at) VALUES ({server}, TIMESTAMP '{At(hour)}', TIMESTAMP '{At(hour)}')")),
        "SELECT count(*) FROM collect.query_store_clutter_hour_built WHERE hour_utc < TIMESTAMP '{0}'",
        (connection, now, _, ct) => QueryStoreClutterHourly.PruneAsync(connection, now, RetentionDays, SliceHours, () => TimeSpan.Zero, null, NullLogger.Instance, ct));

    private static readonly Group Heatmap = new(
        QueryStoreRollupPartitions.RollupGroup.Heatmap,
        now => QueryStoreRollupPartitions.HorizonFloor(now, RetentionDays),
        hour => string.Join(
            ";\n",
            Servers.Select(server => $"INSERT INTO collect.query_heatmap_hourly_built (server_id, bucket, built_at, raw_rows, ledger_rows) VALUES ({server}, TIMESTAMP '{At(hour)}', TIMESTAMP '{At(hour)}', 1, 1)")
                .Concat(Servers.Select(server => $"INSERT INTO collect.query_stats_hour_ledger (server_id, server_name, bucket, n) VALUES ({server}, 'srv{server}', TIMESTAMP '{At(hour)}', 1)"))),
        "SELECT count(*) FROM collect.query_heatmap_hourly_built WHERE bucket < TIMESTAMP '{0}'",
        async (connection, _, floor, ct) => await QueryHeatmapHourly.PruneBeforeAsync(connection, floor, () => TimeSpan.Zero, ct));

    private static readonly Group Host = new(
        QueryStoreRollupPartitions.RollupGroup.Host,
        now => QueryStoreRollupPartitions.HorizonFloor(now, RetentionDays),
        hour => string.Join(
            ";\n",
            Servers.Select(server => $"INSERT INTO collect.query_stats_host_hourly_built (server_id, bucket, built_at, raw_rows, ledger_rows) VALUES ({server}, TIMESTAMP '{At(hour)}', TIMESTAMP '{At(hour)}', 1, 1)")
                .Concat(Servers.Select(server => $"INSERT INTO collect.query_stats_hour_ledger (server_id, server_name, bucket, n) VALUES ({server}, 'srv{server}', TIMESTAMP '{At(hour)}', 1)"))),
        "SELECT count(*) FROM collect.query_stats_host_hourly_built WHERE bucket < TIMESTAMP '{0}'",
        (connection, now, _, ct) => QueryStatsHostHourly.PruneAsync(connection, now, RetentionDays, SliceHours, () => TimeSpan.Zero, null, ct));

    /// <summary>The state a group's tables are in after the retention has run at a floor inside a kept day, with the planted rows and ledgers.</summary>
    private sealed record Store(NpgsqlConnection Connection, string ConnectionString, DateTime Floor, DateTime Below, IReadOnlyList<DateTime> Above);

    /// <summary>
    /// Converts and promotes the group's tables at <see cref="T0"/>, creates the day partitions ahead three days later, plants for each table and server
    /// one row five hours below the floor and one row in each of four hours from the floor, plants the group's ledger for all five hours, and runs the
    /// group's own retention at a clock five days after that, which puts the floor inside the third day. Asserts the state a reader meets: the ledger holds
    /// no hour below the floor, and the one row below it is still in the partition of its day.
    /// </summary>
    private static async Task<Store> ArrangeAsync(ScratchPostgres scratch, NpgsqlConnection connection, Group group, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        var log = NullLogger.Instance;
        var tables = QueryStoreRollupPartitions.InGroup(group.Id);
        foreach (var table in tables)
        {
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, log, ct)).Outcome);
        }

        var tA = T0.AddDays(3);
        foreach (var table in tables)
        {
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, tA, RetentionDays, log, ct)).Outcome);
        }

        var tB = T0.AddDays(8);
        var floor = group.Floor(tB);
        var below = floor.AddHours(-5);
        Assert.Equal(floor.Date, below.Date);
        Assert.True(floor > floor.Date, "the floor sits inside its day");
        var above = Enumerable.Range(0, AboveHours).Select(h => floor.AddHours(h)).ToList();
        foreach (var hour in above.Prepend(below))
        {
            await ExecAsync(connection, group.LedgerSql(hour), ct);
            foreach (var table in tables)
            {
                foreach (var server in Servers)
                {
                    await ExecAsync(connection, QueryStoreRollupPartitionsLiveTests.InsertSql(table, hour, server), ct);
                }
            }
        }

        await QueryStatsLedgerSeed.SetCountedSinceAsync(connection, QueryStatsLedgerSeed.Low, ct);
        await group.Prune(connection, tB, floor, ct);

        Assert.Equal(0L, await CountAsync(connection, string.Format(System.Globalization.CultureInfo.InvariantCulture, group.LedgerCountBelowSql, At(floor)), ct));
        foreach (var table in tables)
        {
            /* The rows below the floor are still in the table: only the row planted five hours below it, once per server, in the partition of the floor's day. */
            Assert.Equal(Servers.Length, await CountAsync(connection, $"SELECT count(*) FROM {table.Parent} WHERE {table.TimeColumn} < TIMESTAMP '{At(floor)}'", ct));
            Assert.Equal(
                table.DayPartition(floor.Date),
                "collect." + await TextAsync(connection, $"SELECT DISTINCT c.relname FROM {table.Parent} AS t JOIN pg_class AS c ON c.oid = t.tableoid WHERE t.{table.TimeColumn} < TIMESTAMP '{At(floor)}'", ct));
            Assert.Equal((long)Servers.Length * AboveHours, await CountAsync(connection, $"SELECT count(*) FROM {table.Parent} WHERE {table.TimeColumn} >= TIMESTAMP '{At(floor)}'", ct));
        }

        return new Store(connection, scratch.ConnectionString, floor, below, above);
    }

    private static async Task RunAsync(Group group, Func<Store, CancellationToken, Task> readers)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            var store = await ArrangeAsync(scratch, connection, group, ct);
            await readers(store, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The compose group. The hash route plans its table pairs from the hours ledger and the pairs' build levels: over a window that starts hours
    /// below the floor it plans exactly the four hours from the floor for each server, and no pair below it. The fleet read counts the fleet table's rows
    /// of the hours its ledger serves: the four hours' rows, not the row below the floor that sits in the same table and the same window. The top
    /// hourly reader (<c>QueryStoreTopBuiltDaysAndHoursSql</c>) and the day fold (<c>QueryStoreHashDaily.PlanSql</c>, 24 hours in the ledger) take their
    /// hours from the same two ledger tables, which hold no hour below the floor. The stamp relation of the compose route has its own fact below.
    /// </summary>
    [Fact]
    public Task TheComposeRollups_ReturnNoRowBelowTheFloor_ThroughTheHashRouteAndTheFleetRead() => RunAsync(Compose, async (store, ct) =>
    {
        var start = store.Floor.AddHours(-9).AddMinutes(17);
        var end = store.Floor.AddHours(AboveHours).AddMinutes(40);
        var allowed = Servers.ToDictionary(server => server, _ => start);
        var plan = await QueryTagRollupHashRoute.TryPlanAsync(store.Connection, allowed, start, end, 120, ct);
        Assert.NotNull(plan);
        var hours = plan!.TablePairs.Select(p => p.Hour).Distinct().Order().ToList();
        Assert.True(hours.SequenceEqual(store.Above), $"the hash route reads the hours [{string.Join(", ", hours.Select(At))}] and not exactly the four hours from the floor");
        Assert.Equal(Servers.Length * AboveHours, plan.TablePairs.Count);
        Assert.DoesNotContain(plan.TablePairs, p => p.Hour < store.Floor);

        /* The hourly arm of the routed statement reads the one range [floor, floor + 4 h): the hours below the floor are in no range and in no gap. */
        var hourly = QueryTagRollupHashRoute.HourlyReadFor(plan, end);
        Assert.Equal(new[] { store.Floor }, hourly.RangeFrom);
        Assert.Equal(new[] { store.Floor.AddHours(AboveHours) }, hourly.RangeTo);

        await using var source = NpgsqlDataSource.Create(store.ConnectionString);
        var serving = await QueryStoreWideReadGuard.FleetServingAsync(source, store.Floor.AddHours(-9), store.Floor.AddHours(AboveHours), null, 60, ct, utcNow: store.Floor.AddHours(10));
        Assert.NotNull(serving);
        var inWindow = await CountAsync(store.Connection, $"SELECT count(*) FROM collect.query_store_compose_fleet WHERE collection_time >= TIMESTAMP '{At(store.Floor.AddHours(-9))}' AND collection_time < TIMESTAMP '{At(store.Floor.AddHours(AboveHours))}'", ct);
        Assert.Equal((long)Servers.Length * AboveHours + Servers.Length, inWindow);
        Assert.Equal(AboveHours, serving!.Value.Hours);
        Assert.Equal((long)Servers.Length * AboveHours, serving.Value.Rows);
    });

    private const string StampPanel = "{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}";

    /// <summary>Compiles <see cref="StampPanel"/> over the window with the given stamp-through (null: the wide-table text) and runs it: the compiled text and its (bucket, value) rows, oldest bucket first.</summary>
    private static async Task<(string Sql, List<(DateTime Bucket, double Value)> Rows)> RunStampPanelAsync(
        NpgsqlConnection connection, DateTime start, DateTime end, DateTime? through, CancellationToken ct)
    {
        var context = QueryStoreRankedHarness.WideContext(start, end) with { QueryStoreStampThrough = through };
        var (compiled, error) = QueryStoreRankedHarness.Product(QueryStoreRankedHarness.Parse(StampPanel), context);
        Assert.True(error is null, error);
        await using var command = new NpgsqlCommand(compiled!.Sql, connection) { CommandTimeout = 120 };
        foreach (var parameter in compiled.Parameters)
        {
            command.Parameters.Add(parameter);
        }

        var rows = new List<(DateTime Bucket, double Value)>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            Assert.Equal(2, reader.FieldCount);
            rows.Add((reader.GetDateTime(0), Convert.ToDouble(reader.GetValue(1), System.Globalization.CultureInfo.InvariantCulture)));
        }

        return (compiled.Sql, rows.OrderBy(r => r.Bucket).ToList());
    }

    /// <summary>
    /// The compose stamp route (<c>ComposeCompiler.BuildStampRelation</c>, the planner of every Query Store compose panel that reads the rollup). Each of the
    /// table's rows below the floor holds an execution sum, and the stamp table still holds them. A window that starts below the floor is not served from the
    /// stamp at all: the lookup of the stamp-through (<c>ResolveQueryStoreStampThroughAsync</c>) finds its first hour unbuilt and answers null, so the panel
    /// compiles to the wide-table text, which names no stamp table. A window that starts at the floor is served: the four hours from the floor, two servers
    /// each. A lookup that answered before the retention trimmed the ledger is the case the rollup arm's own guard covers: the stamp-through one hour past the
    /// last built hour over a window that starts below the floor still reads the four built hours only, because arm 1 takes a row of an hour only when the
    /// ledger holds a built pair for it, and the hour below the floor has none.
    /// </summary>
    [Fact]
    public Task TheComposeStampRoute_ReadsNoRowBelowTheFloor_ThroughItsLookupOrItsRollupArm() => RunAsync(Compose, async (store, ct) =>
    {
        await ExecAsync(store.Connection, "INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES (1, 'srv1', TRUE), (2, 'srv2', TRUE) ON CONFLICT (server_id) DO NOTHING", ct);
        await ExecAsync(store.Connection, "UPDATE collect.query_store_compose_stamp SET ec_sum = 10", ct);
        Assert.Equal((long)Servers.Length, await CountAsync(store.Connection, $"SELECT count(*) FROM collect.query_store_compose_stamp WHERE collection_time = TIMESTAMP '{At(store.Below)}'", ct));
        var allThrough = store.Floor.AddHours(AboveHours);
        var end = store.Floor.AddHours(AboveHours).AddMinutes(40);
        var expected = store.Above.Select(hour => (hour, 10d * Servers.Length)).ToList();

        /* The window starts below the floor: the lookup answers null, the compile is the wide-table text, and the wide table is empty. */
        var below = store.Floor.AddHours(-9).AddMinutes(17);
        Assert.Null(await ComposeStampLiveSupport.StampThroughAsync(store.Connection, below, end, ct));
        var (wideSql, wideRows) = await RunStampPanelAsync(store.Connection, below, end, null, ct);
        Assert.DoesNotContain("query_store_compose_stamp", wideSql, StringComparison.Ordinal);
        Assert.Empty(wideRows);

        /* The window starts at the floor: the lookup answers the first hour no ledger row covers, and the stamp serves the four hours. */
        Assert.Equal(allThrough, await ComposeStampLiveSupport.StampThroughAsync(store.Connection, store.Floor, end, ct));
        var (servedSql, served) = await RunStampPanelAsync(store.Connection, store.Floor, end, allThrough, ct);
        Assert.Contains("query_store_compose_stamp", servedSql, StringComparison.Ordinal);
        Assert.Equal(expected, served.Select(r => (r.Bucket, r.Value)).ToList());

        /* A stamp-through that the trim has overtaken, over a window that starts below the floor: the rollup arm leaves the hour below the floor out. */
        var (guardedSql, guarded) = await RunStampPanelAsync(store.Connection, below, end, allThrough, ct);
        Assert.Contains("query_store_compose_stamp", guardedSql, StringComparison.Ordinal);
        Assert.Equal(expected, guarded.Select(r => (r.Bucket, r.Value)).ToList());
    });

    /// <summary>
    /// The top compiled planner (<c>DarlingDataReader.TryGetQueryStoreTopFromTableAsync</c>). It plans hourly edges only around a built whole-day span of
    /// <c>query_store_top_daily</c>, and takes an edge hour from <c>query_store_top_hourly</c> only when <c>QueryStoreTopBuiltDaysAndHoursSql</c> lists it:
    /// an hour of the hours ledger whose pair has a level top build. The arrangement is the one the planner reads: two built whole days after the floor's
    /// day, a window that starts inside the floor's day, so its leading edge holds the hour planted below the floor and the four built hours from the floor.
    /// Each summary row carries its own query id, and the one below the floor ranks first by a wide margin, so it shows if any statement takes it. The
    /// routed statement is the hourly-edges statement over exactly the four hours from the floor and returns exactly their rows. The non-vacuity half runs
    /// the planner's own statement over a plan whose valid hours include the hour below the floor, and that statement returns the row: only the ledger
    /// keeps it out.
    /// </summary>
    [Fact]
    public Task TheTopCompiledPlanner_ReadsNoHourBelowTheFloorFromTheHourlySummary_AndOnlyTheLedgerKeepsItOut() => RunAsync(Compose, async (store, ct) =>
    {
        var day = DateOnly.FromDateTime(store.Floor);
        var midnight = day.ToDateTime(TimeOnly.MinValue);
        var spanStart = day.AddDays(1);
        var spanEnd = day.AddDays(3);
        var start = midnight.AddMinutes(20);
        var end = spanEnd.ToDateTime(TimeOnly.MinValue);
        Assert.True(store.Below >= QueryStoreTopHourlyEdges.CeilHour(start), "the hour below the floor is inside the window's leading edge");

        async Task MarkAsync(DateTime hour, long query, long executions)
        {
            await using var command = new NpgsqlCommand($"UPDATE collect.query_store_top_hourly SET database_name = 'db', query_id = {query}, plan_id = {query}, query_hash = 'h{query}', execution_type_desc = 'Regular', execution_count_sum = {executions}, avg_duration_us_wsum = {executions * 1000}, avg_cpu_time_us_wsum = {executions * 100}, avg_logical_io_reads_wsum = {executions}, avg_logical_io_writes_wsum = 1, avg_physical_io_reads_wsum = 1, avg_rowcount_wsum = 1, last_execution_time_max = TIMESTAMP '{At(hour)}', query_plan_hash_max = 'ph' WHERE server_id = 1 AND hour = TIMESTAMP '{At(hour)}'", store.Connection);
            Assert.Equal(1, await command.ExecuteNonQueryAsync(ct));
        }

        const long BelowQuery = 900;
        await MarkAsync(store.Below, BelowQuery, 5000);
        for (var i = 0; i < store.Above.Count; i++)
        {
            await MarkAsync(store.Above[i], 11 + i, 10);
        }

        /* The gate's inputs: the server, a wide row older than the window, the coverage claim, and the two built days. */
        await ExecAsync(store.Connection, "INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES (1, 'srv1', TRUE), (2, 'srv2', TRUE) ON CONFLICT (server_id) DO NOTHING", ct);
        await QueryStoreTopDailyReadLiveTests.InsertRowAsync(store.Connection, midnight.AddDays(-4), 5, ct);
        await ExecAsync(store.Connection, $"INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES (1, TIMESTAMP '{At(midnight.AddDays(-6))}', TIMESTAMP '{At(midnight.AddDays(-6))}')", ct);
        foreach (var built in new[] { spanStart, spanStart.AddDays(1) })
        {
            await ExecAsync(store.Connection, $"INSERT INTO collect.query_store_top_daily_built (server_id, day, pass, built_at, source_rows) VALUES (1, DATE '{built.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture)}', 1, TIMESTAMP '{At(end)}', 0)", ct);
        }

        await using var source = NpgsqlDataSource.Create(store.ConnectionString);
        using var scope = ReadScope.Open(null);
        var read = await QueryStoreTopDailyReadLiveTests.RouteAsync(source, start, end, null, null, null, ct);
        Assert.NotNull(read.Table);
        Assert.Equal(spanStart, read.DailySpan!.Value.Start);
        Assert.Equal(spanEnd, read.DailySpan!.Value.EndExclusive);
        Assert.Equal(ReadScope.SourceHourlyEdges, scope.Scope.Source);
        Assert.Equal($"{AboveHours} summary hours, 2 days", scope.Scope.SourceReason);
        var queries = read.Rows.Select(r => r.QueryId).Order().ToList();
        Assert.True(
            queries.SequenceEqual(Enumerable.Range(11, AboveHours).Select(q => (long)q)),
            $"the routed read returned the queries [{string.Join(", ", queries)}] and not exactly the four from the floor, the one below it is {BelowQuery}");
        Assert.All(read.Rows, row => Assert.Equal(10L, row.TotalExecutions));

        /* The same statement over a plan that takes the hour below the floor as valid returns its row: the summary holds it, and only the ledger keeps it out. */
        var vouched = QueryStoreTopHourlyEdges.Segment(read.Table!.Value.ReadStart, end, spanStart, spanEnd, store.Above.Prepend(store.Below));
        Assert.Equal(AboveHours + 1, vouched.SummaryHours.Count);
        var withBelow = await QueryStoreTopDailyReadLiveTests.RunSqlAsync(
            store.Connection, QueryStoreTopHourlyEdges.BuildSql(vouched), read.Table!.Value.ReadStart, end, null, null, null, (spanStart, spanEnd), ct, vouched);
        Assert.Contains(withBelow.Select(QueryStoreTopDailyReadLiveTests.ToRow), row => row.QueryId == BelowQuery);
    });

    /// <summary>
    /// The clutter pair. The day fold counts the built, unmarked hours of a day under its claim and folds a day only with all 24: the day that holds the
    /// floor counts four, so it is never folded, and the hourly rows below the floor never reach the daily table. The closed-hours reader
    /// (<c>DarlingQueryStoreClutterReader.ResolveClutterRouteAsync</c>) serves only the unbroken run of built hours that joins the served days, and the
    /// ledger it reads holds no hour below the floor.
    /// </summary>
    [Fact]
    public Task TheClutterRollups_ReturnNoRowBelowTheFloor_ThroughTheDayFoldsHourGate() => RunAsync(Clutter, async (store, ct) =>
    {
        foreach (var server in Servers)
        {
            await using var count = new NpgsqlCommand(QueryStoreClutterDayFold.CountBuiltHoursSql, store.Connection);
            count.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = server });
            count.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(store.Floor.Date, DateTimeKind.Unspecified) });
            Assert.Equal((long)AboveHours, Convert.ToInt64(await count.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture));
        }

        Assert.Equal(
            0L,
            await CountAsync(store.Connection, $"SELECT count(*) FROM collect.query_store_clutter_hour_built WHERE hour_utc = TIMESTAMP '{At(store.Below)}'", ct));
    });

    /// <summary>
    /// The heatmap cells. The Viewer's read (<c>ViewerDataService.ReadQueryHeatmapCellsAsync</c>) takes the table's cells for the whole hours of its
    /// window minus the hours the plan excludes (<see cref="QueryHeatmapHourly.PlanReadAsync"/>: no built row, a stale one, or an hour before the
    /// ledger's start). The window starts hours below the floor, so the hours of its mid below the floor have no built row and are excluded, among them the
    /// hour of the rows planted five hours below the floor, and the table read returns the four hours from the floor and no cell below it.
    /// </summary>
    [Fact]
    public Task TheHeatmapCells_ReturnNoRowBelowTheFloor_ThroughThePlanAndTheTableRead() => RunAsync(Heatmap, async (store, ct) =>
    {
        var start = store.Floor.AddHours(-9).AddMinutes(30);
        var end = store.Floor.AddHours(AboveHours).AddMinutes(10);
        await using var transaction = await store.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        var plan = await QueryHeatmapHourly.PlanReadAsync(store.Connection, transaction, 1, start, end, 30, ct);
        Assert.NotNull(plan);
        Assert.Contains(store.Below, plan!.Excluded);
        Assert.DoesNotContain(plan.Excluded, hour => hour >= store.Floor);
        var cells = await QueryHeatmapHourly.ReadCellsAsync(store.Connection, transaction, 1, 1, "db", plan, 30, ct);
        Assert.Equal(AboveHours, cells.Count);
        Assert.All(cells, cell => Assert.True(cell.TimeBin >= store.Floor, $"the table read returned the cell of {At(cell.TimeBin)}, below the floor {At(store.Floor)}"));
        Assert.Equal(store.Above, cells.Select(c => c.TimeBin).Order().ToList());
        await transaction.RollbackAsync(ct);
    });

    /// <summary>
    /// The host rollup. The top-queries read (<c>DarlingDataReader.GetTopQueriesByCpuRoutedAsync</c>) and the Viewer's query stats read take the table's
    /// rows of <c>[MidStart, MidEnd)</c> only to the end <see cref="QueryStatsHostHourly.UsableMidEndAsync"/> answers, and it answers null when an hour
    /// of the mid is not built anywhere but at its end. A mid that starts below the floor (eight, five or one hour below it) has no built first hour,
    /// so the read takes everything from raw. A mid that starts at the floor reads the table through its last built hour.
    /// </summary>
    [Fact]
    public Task TheHostRows_ReturnNoRowBelowTheFloor_ThroughTheUsableMidGate() => RunAsync(Host, async (store, ct) =>
    {
        await using var transaction = await store.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        var end = store.Floor.AddHours(AboveHours);
        foreach (var midStart in new[] { store.Floor.AddHours(-8), store.Below, store.Floor.AddHours(-1) })
        {
            Assert.Null(await QueryStatsHostHourly.UsableMidEndAsync(store.Connection, transaction, 1, midStart, end, 30, ct));
        }

        Assert.Equal(end, await QueryStatsHostHourly.UsableMidEndAsync(store.Connection, transaction, 1, store.Floor, end, 30, ct));
        await transaction.RollbackAsync(ct);
    });
}
