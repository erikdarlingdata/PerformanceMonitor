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
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;
using static Darling.Tests.QueryStoreComparisonTableLiveTests;

namespace Darling.Tests;

/// <summary>
/// #11493: the comparison's wide read serves each window's whole hours from the per-id hourly rollup
/// (<see cref="ViewerDataService.QueryStoreComparisonHourlySql"/>). Its rows must be exactly the raw statement's and exactly the interval-table
/// statement's (<see cref="ViewerDataService.QueryStoreComparisonTableSql"/>), every column, text included, on one repeatable-read snapshot.
/// One test per scenario, each on its own clone of one prepared store: whole and partial hours, rows exactly at an on-the-hour lo and hi, a tie at the cut of 100, NULL
/// and empty keys, a stale hour, a raw store that does or does not reach the window's end, a row whose first execution is ahead of the window's bound,
/// and the monitor's own statement. A mismatch names the first row that differs, with its key and every compared field, for each pair of reads.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")], as QueryStoreComparisonTableLiveTests. */
public sealed class QueryStoreComparisonHourlyReadLiveTests
{
    private static readonly DateTime Lo = new(2026, 9, 19, 20, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Hi = new(2026, 9, 20, 20, 0, 0, DateTimeKind.Unspecified);

    private static DateTime At(int day, int hour, int minute) => new(2026, 9, day, hour, minute, 0, DateTimeKind.Unspecified);

    internal static QueryStoreCollector.Row ExtraRow(string db, long qid, string? hash, DateTime firstExecution, DateTime collectedAt, long executions, DateTime? intervalStart = null) => new()
    {
        QueryText = "inline text of extra " + qid.ToString(CultureInfo.InvariantCulture),
        DatabaseName = db, QueryId = qid, PlanId = qid * 10, ExecutionTypeDesc = "Regular",
        FirstExecutionTime = firstExecution, LastExecutionTime = collectedAt, QueryHash = hash,
        QueryPlanHash = "0x" + (qid * 10).ToString("X8", CultureInfo.InvariantCulture),
        ExecutionCount = executions, AvgCpuTimeUs = 111, AvgDurationUs = 777, AvgLogicalIoReads = 33,
        ReplicaRole = null, RuntimeStatsIntervalId = 5_000_000 + qid, IntervalStartTimeUtc = intervalStart ?? firstExecution, IntervalEndTimeUtc = (intervalStart ?? firstExecution).AddHours(1),
    };

    /// <summary>The seed, the rows at exactly lo and hi, a NULL and an empty hash, a NULL database, then every hour built as the compose pass does. Built once and cloned per test.</summary>
    private static readonly PreparedStore BuiltHours = new(SeededStore, async (connection, connectionString, ct) =>
    {
        await using var postgres = NpgsqlDataSource.Create(connectionString);
        await ExecAsync(connection, "SET search_path = collect, config, public", ct);

        /* Rows at exactly an on-the-hour lo and hi, a NULL and an empty hash, a NULL database, and a statement the key table can hide. Counts far above the seed's
           put each in the top 100, so a miscount shows in a row. */
        await WriteExtraAsync(postgres, Lo, ExtraRow("dbA", 70001, "0xE0000001", At(19, 19, 30), Lo, 900_000), ct);
        await WriteExtraAsync(postgres, Hi, ExtraRow("dbA", 70002, "0xE0000002", At(20, 19, 30), Hi, 800_000), ct);
        await WriteExtraAsync(postgres, At(20, 6, 30), ExtraRow("dbA", 70003, null, At(20, 6, 0), At(20, 6, 30), 700_000), ct);
        await WriteExtraAsync(postgres, At(20, 7, 30), ExtraRow("dbA", 70004, "", At(20, 7, 0), At(20, 7, 30), 600_000), ct);
        await WriteExtraAsync(postgres, At(20, 8, 30), ExtraRow("dbA", 70005, "0xE0000005", At(20, 8, 0), At(20, 8, 30), 500_000), ct);
        await WriteExtraAsync(postgres, At(20, 9, 30), ExtraRow("dbA", 70006, "0xE0000006", At(20, 9, 0), At(20, 9, 30), 400_000), ct);
        await ExecAsync(connection, "UPDATE collect.query_store_stats SET database_name = NULL WHERE server_id = @server_id AND query_id = 70005", ct, ("server_id", ServerId));
        await ExecAsync(connection, "UPDATE collect.query_store_interval_wide SET database_name = NULL WHERE server_id = @server_id AND query_id = 70005", ct, ("server_id", ServerId));
        await ExecAsync(connection, "UPDATE collect.query_store_interval_wide_coverage SET filled_since = @since WHERE server_id = @server_id", ct,
            ("server_id", ServerId), ("since", SeedFrom.AddDays(-1)));

        for (var hour = SeedFrom; hour <= SeedThrough; hour = hour.AddHours(1))
        {
            Assert.NotNull(await QueryStoreComposeStamp.BuildHourAsync(connection, hour, SeedThrough.AddDays(1), ct));
        }

        Assert.Equal(0, await CountAsync(connection, "SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE cmp_built_seq IS DISTINCT FROM late_seq", ct));
        Assert.True(await CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_hourly", ct) > 1000);

        /* #11493: the seed and the hour builds leave these tables with no planner statistics, and a clone's own autovacuum analyzes them at a time of its own, in the middle of a test.
           The slow reads ran 3.7 to 10.7 seconds on the CPU (no lock wait, no blocker in pg_stat_activity) where the same statements usually take 0.1 to 0.6, most likely on a plan made
           before or across that analyze (the slow plan was not captured), and the command's 30 second default is what a loaded batch of 4 collection threads then crosses. Analyzing
           here gives every read of every clone statistics to plan on from the start. */
        await ExecAsync(connection, "ANALYZE collect.query_store_stats", ct);
        await ExecAsync(connection, "ANALYZE collect.query_store_interval_wide", ct);
        await ExecAsync(connection, "ANALYZE collect.query_store_comparison_hourly", ct);
    });

    /// <summary>#11493: <see cref="BuiltHours"/> with the days Sep 13 to Sep 19 of the daily table built (every hour of them is built), as the compose tick does.</summary>
    internal static readonly PreparedStore BuiltDays = new(BuiltHours, async (connection, _, ct) =>
    {
        for (var day = At(13, 0, 0); day < At(20, 0, 0); day = day.AddDays(1))
        {
            Assert.NotNull(await QueryStoreComparisonDaily.Builder.BuildDayAsync(connection, day, SeedThrough.AddDays(1), ct));
        }

        await ExecAsync(connection, "ANALYZE collect.query_store_comparison_daily", ct);
    });

    /// <summary>One test's own clone of <see cref="BuiltHours"/>, or of the prepared store it names.</summary>
    private sealed class Store : IAsyncDisposable
    {
        private readonly ScratchPostgres _scratch;
        internal NpgsqlConnection Connection { get; }
        internal NpgsqlDataSource Postgres { get; }
        internal ViewerDataService Viewer { get; }

        private Store(ScratchPostgres scratch, NpgsqlConnection connection, NpgsqlDataSource postgres, ViewerDataService viewer)
        {
            _scratch = scratch;
            Connection = connection;
            Postgres = postgres;
            Viewer = viewer;
        }

        internal static async Task<Store> OpenAsync(CancellationToken ct, PreparedStore? prepared = null)
        {
            var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11493 live test.");

            var scratch = await (prepared ?? BuiltHours).CloneAsync(baseCs!, ct);
            var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await ExecAsync(connection, "SET search_path = collect, config, public", ct);
            var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            return new Store(scratch, connection, postgres, new ViewerDataService(scratch.ConnectionString));
        }

        public async ValueTask DisposeAsync()
        {
            await Viewer.DisposeAsync();
            await Postgres.DisposeAsync();
            await Connection.DisposeAsync();
            await _scratch.DisposeAsync();
        }
    }

    internal static async Task WriteExtraAsync(NpgsqlDataSource postgres, DateTime collectedAt, QueryStoreCollector.Row row, CancellationToken ct)
    {
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var context = new CollectorContext { ServerId = ServerId, ServerName = "srv", CollectionTime = DateTime.UtcNow, Deltas = new CollectorDeltaCalculator() };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "srv", Host = "srv" }, ConnectionString = "Server=srv",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 }, StorageName = "srv", ServerId = ServerId, EngineEdition = 3,
        };
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, new List<QueryStoreCollector.Row> { row }, server, collectedAt, context, ct);
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<List<Item>> RunAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string sql, IEnumerable<NpgsqlParameter> extras,
        DateTime currentStart, DateTime currentEnd, DateTime baselineStart, DateTime baselineEnd, string[]? filter, bool keyTest, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(keyTest ? QueryStoreSelfStatement.WithComparisonKeyTest(sql) : sql, connection, transaction);
        ViewerDataService.AddComparisonParameters(command, ServerId, currentStart, currentEnd, baselineStart, baselineEnd);
        command.Parameters.Add(ViewerDataService.DatabaseFilterParameter(filter));
        foreach (var parameter in extras)
        {
            command.Parameters.Add(parameter);
        }

        return Canonical(await ViewerDataService.ReadComparisonRowsAsync(command, ct));
    }

    /// <summary>The read maps a NULL database and a NULL hash to the empty string, so a NULL-hash group and an empty-hash group of one database share (Db, Hash), and the statement
    /// gives no order to its rows: a total order on every field makes two reads comparable row for row.</summary>
    private static List<Item> Canonical(IEnumerable<QueryStatsComparisonItem> rows) =>
        rows.Select(Of).OrderBy(i => i.Db, StringComparer.Ordinal).ThenBy(i => i.Hash, StringComparer.Ordinal).ThenBy(i => i.Text, StringComparer.Ordinal)
            .ThenBy(i => i.Exec).ThenBy(i => i.BExec).ThenBy(i => i.Dur).ThenBy(i => i.BDur).ToList();

    /// <summary>The key of a row in a list ordered by <see cref="Canonical"/>: its (Db, Hash) and its place among the rows that share them.</summary>
    private static List<(string Key, Item Row)> Keyed(List<Item> rows)
    {
        var seen = new Dictionary<string, int>(StringComparer.Ordinal);
        var keyed = new List<(string, Item)>();
        foreach (var row in rows)
        {
            var key = row.Db + " | " + row.Hash;
            seen[key] = seen.GetValueOrDefault(key) + 1;
            keyed.Add((key + " #" + seen[key].ToString(CultureInfo.InvariantCulture), row));
        }

        return keyed;
    }

    private static string Describe(Item i) =>
        string.Create(CultureInfo.InvariantCulture,
            $"exec={i.Exec} dur={i.Dur:R} cpu={i.Cpu:R} reads={i.Reads:R} | baseline exec={i.BExec} dur={i.BDur:R} cpu={i.BCpu:R} reads={i.BReads:R} | text={((string?)i.Text) ?? "<NULL>"}");

    /// <summary>Fails with the first row (in the sorted order) whose key is missing from one side or whose fields differ, naming both sides' fields, and the counts of each kind.</summary>
    private static void AssertSameRows(string label, string pair, List<Item> expected, List<Item> actual)
    {
        if (expected.SequenceEqual(actual))
        {
            return;
        }

        var expectedByKey = Keyed(expected).ToDictionary(k => k.Key, k => k.Row);
        var actualByKey = Keyed(actual).ToDictionary(k => k.Key, k => k.Row);
        var keys = expectedByKey.Keys.Concat(actualByKey.Keys).Distinct().OrderBy(k => k, StringComparer.Ordinal).ToList();
        var missing = 0;
        var extra = 0;
        var changed = 0;
        var report = new StringBuilder();
        var shown = 0;
        foreach (var key in keys)
        {
            var hasExpected = expectedByKey.TryGetValue(key, out var e);
            var hasActual = actualByKey.TryGetValue(key, out var a);
            if (hasExpected && hasActual && e == a)
            {
                continue;
            }

            if (!hasActual)
            {
                missing++;
            }
            else if (!hasExpected)
            {
                extra++;
            }
            else
            {
                changed++;
            }

            if (shown++ < 3)
            {
                report.AppendLine(CultureInfo.InvariantCulture, $"  key {key}");
                report.AppendLine("    expected: " + (hasExpected ? Describe(e!) : "<no row>"));
                report.AppendLine("    actual:   " + (hasActual ? Describe(a!) : "<no row>"));
            }
        }

        Assert.Fail(string.Create(CultureInfo.InvariantCulture,
            $"{label}: {pair}: expected {expected.Count} rows, got {actual.Count}: {missing} missing, {extra} extra, {changed} changed. First differing rows:\n{report}"));
    }

    private sealed record Checked(QueryStoreComparisonHourlyEdges.Plan? Current, QueryStoreComparisonHourlyEdges.Plan? Baseline, List<Item> Rows);

    /// <summary>
    /// Reads one window pair with the hourly statement, the interval-table statement and (when <paramref name="vsRaw"/>) the raw statement, on one
    /// repeatable-read snapshot, and asserts they return the same rows, then that the public read does too. Returns the plans so a test can name the hours the rollup served.
    /// </summary>
    private static async Task<Checked> CheckAsync(
        Store store, string label,
        DateTime currentStart, DateTime currentEnd, DateTime baselineStart, DateTime baselineEnd,
        string[]? filter, bool keyTest, bool vsRaw, CancellationToken ct)
    {
        var margin = QueryStoreIntervalWide.PurgeEdgeMargin;
        var connection = store.Connection;
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        var currentPlan = await ViewerDataService.ReadComparisonHourlyPlanAsync(connection, transaction, ServerId, currentStart, currentEnd, margin, ct, longestSpan: TimeSpan.FromHours(1));
        var baselinePlan = await ViewerDataService.ReadComparisonHourlyPlanAsync(connection, transaction, ServerId, baselineStart, baselineEnd, margin, ct, longestSpan: TimeSpan.FromHours(1));
        Assert.NotNull(currentPlan);
        Assert.NotNull(baselinePlan);

        var (hourlySql, extras) = ViewerDataService.QueryStoreComparisonHourlySql(true, margin, currentPlan, true, margin, baselinePlan);
        var viaHourly = await RunAsync(connection, transaction, hourlySql, extras, currentStart, currentEnd, baselineStart, baselineEnd, filter, keyTest, ct);
        var viaTable = await RunAsync(connection, transaction, ViewerDataService.QueryStoreComparisonTableSql(true, margin, true, margin), [], currentStart, currentEnd, baselineStart, baselineEnd, filter, keyTest, ct);
        Assert.True(viaHourly.Count > 50, $"{label}: only {viaHourly.Count} rows, so the check proves little");
        var plans = $"rollup hours: current {currentPlan.SummaryHours.Count} ({string.Join(",", currentPlan.SummaryHours.Select(h => h.ToString("dd HH", CultureInfo.InvariantCulture)))}), baseline {baselinePlan.SummaryHours.Count}";
        AssertSameRows(label, "rollup read vs table read (" + plans + ")", viaTable, viaHourly);
        if (vsRaw)
        {
            var viaRaw = await RunAsync(connection, transaction, QueryStoreComparisonReferenceSql.Sql, [], currentStart, currentEnd, baselineStart, baselineEnd, filter, keyTest, ct);
            AssertSameRows(label, "rollup read vs raw read (" + plans + ")", viaRaw, viaHourly);
        }

        await transaction.CommitAsync(ct);

        /* The public read lands on the same rows. */
        if (vsRaw && !keyTest)
        {
            AssertSameRows(label, "rollup read vs the public read", viaHourly, Canonical(await store.Viewer.GetQueryStoreComparisonAsync(ServerId, currentStart, currentEnd, baselineStart, baselineEnd, filter, ct)));
        }

        return new Checked(currentPlan, baselinePlan, viaHourly);
    }

    private static (DateTime From, DateTime To) Yesterday() => ViewerServerTab.ShiftComparisonRange(1, End.AddHours(-24), End)!.Value;

    [Fact]
    public async Task PartialHoursAtBothEndsOfBothWindows_ReturnTheRowsOfRawAndOfTheTableRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);
        var yesterday = Yesterday();

        var read = await CheckAsync(store, "Yesterday", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: true, ct);
        Assert.True(read.Current!.SummaryHours.Count >= 20 && read.Baseline!.SummaryHours.Count >= 20, "the rollup served most of each window");
    }

    [Fact]
    public async Task PartialHoursWithADatabaseFilter_ReturnTheRowsOfRawAndOfTheTableRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);
        var yesterday = Yesterday();

        await CheckAsync(store, "Yesterday, filter dbB", End.AddHours(-24), End, yesterday.From, yesterday.To, ["dbB"], keyTest: false, vsRaw: true, ct);
    }

    [Fact]
    public async Task WholeHours_WithLoAndHiOnTheHour_ReturnTheRowsOfRawAndOfTheTableRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);

        var read = await CheckAsync(store, "lo and hi on the hour", Lo, Hi, Lo.AddDays(-1), Lo, null, keyTest: false, vsRaw: true, ct);
        Assert.True(read.Current!.SummaryHours.Count >= 20 && read.Baseline!.SummaryHours.Count >= 20, "the rollup served most of each window");
    }

    [Fact]
    public async Task RowsExactlyAtAnOnTheHourLoAndHi_AreOutsideAtLoAndInsideAtHi()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);

        /* A row collected at exactly lo is of an interval that began before it, so the hour that starts at lo is not the rollup's: floor(lo) + 1h is its first hour, never ceil(lo). */
        var read = await CheckAsync(store, "lo and hi on the hour", Lo, Hi, Lo.AddDays(-1), Lo, null, keyTest: false, vsRaw: true, ct);
        Assert.DoesNotContain(Lo, read.Current!.SummaryHours);
        Assert.DoesNotContain(Hi, read.Current.SummaryHours);
        Assert.Contains(read.Rows, i => i.Hash == "0xE0000002" && i.Exec == 800_000);
        Assert.DoesNotContain(read.Rows, i => i.Hash == "0xE0000001" && i.Exec > 0 && i.BExec == 0);
        Assert.Contains(read.Rows, i => i.Hash == "0xE0000001" && i.Exec == 0 && i.BExec == 900_000);
    }

    [Fact]
    public async Task ATieAtTheCutOfOneHundred_KeepsTheSameStatementsAsTheTableReadAndRaw()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);
        var yesterday = Yesterday();

        /* 140 groups compete for 100 places in a window of the seed, and its counts repeat, so the cut falls among groups tied on the count. */
        var read = await CheckAsync(store, "tie at the cut", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: true, ct);
        Assert.True(read.Rows.Count(i => i.Exec > 0) >= 100, "the cut of 100 applies to the current window");
    }

    [Fact]
    public async Task NullAndEmptyKeys_StayApartAndANullDatabaseIsItsOwnGroup()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);
        var yesterday = Yesterday();

        var read = await CheckAsync(store, "NULL and empty keys", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: true, ct);
        /* The read maps NULL to the empty string, so a NULL hash and an empty hash of one database are two rows with the same (Db, Hash) here: the NULL one holds its own 700000
           executions and the empty one its own 600000, never their sum. A NULL database is its own group, shown with an empty Db. */
        Assert.Single(read.Rows, i => i.Hash == "" && i.Db == "dbA" && i.Exec == 700_000);
        Assert.Single(read.Rows, i => i.Hash == "" && i.Db == "dbA" && i.Exec == 600_000);
        Assert.DoesNotContain(read.Rows, i => i.Hash == "" && i.Db == "dbA" && i.Exec == 1_300_000);
        Assert.Single(read.Rows, i => i.Db == "" && i.Hash == "0xE0000005" && i.Exec == 500_000);
    }

    [Fact]
    public async Task AStaleHour_IsReadFromTheWideTable_AndTheRowsAreTheSameBeforeAndAfterItsRebuild()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);
        var yesterday = Yesterday();

        /* A late row in a built hour leaves its pair stale for the rollup: the hour is read from the wide table, and the rows are the same. */
        await WriteExtraAsync(store.Postgres, At(20, 2, 30), ExtraRow("dbA", 70007, "0xE0000007", At(20, 2, 0), At(20, 2, 30), 300_000), ct);
        var stale = await CheckAsync(store, "a stale hour", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: true, ct);
        Assert.DoesNotContain(At(20, 2, 0), stale.Current!.SummaryHours);
        Assert.Contains(At(20, 1, 0), stale.Current.SummaryHours);
        Assert.Contains(At(20, 3, 0), stale.Current.SummaryHours);
        Assert.Contains(stale.Rows, i => i.Hash == "0xE0000007" && i.Exec == 300_000);

        Assert.NotNull(await QueryStoreComposeStamp.BuildHourAsync(store.Connection, At(20, 2, 0), SeedThrough.AddDays(1), ct));
        var rebuilt = await CheckAsync(store, "the stale hour rebuilt", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: true, ct);
        Assert.Contains(At(20, 2, 0), rebuilt.Current!.SummaryHours);
        Assert.Contains(rebuilt.Rows, i => i.Hash == "0xE0000007" && i.Exec == 300_000);
    }

    [Fact]
    public async Task AnOpenIntervalAtHi_WithRawReachingTheEnd_IsTheRowsOfRawAndOfTheTableRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);
        var yesterday = Yesterday();

        /* End is twenty minutes into the hour of the last interval, and raw holds every snapshot up to it: the second arm rebuilds the open interval from raw. */
        var read = await CheckAsync(store, "open interval, raw reaches the end", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: true, ct);
        Assert.Contains(At(20, 19, 0), read.Current!.SummaryHours);
        Assert.DoesNotContain(At(20, 20, 0), read.Current.SummaryHours);
    }

    [Fact]
    public async Task AnOpenIntervalAtHi_WithRawAgedPastTheEnd_IsTheRowsOfTheTableRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);
        var yesterday = Yesterday();

        /* Raw that no longer reaches the window's end: the third arm keeps the table's row of each open interval, and the rollup read agrees with the table read. */
        await ExecAsync(store.Connection, "DELETE FROM collect.query_store_stats WHERE server_id = @server_id AND collection_time <= @end", ct, ("server_id", ServerId), ("end", End.AddHours(1)));
        await CheckAsync(store, "raw aged past the end", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: false, ct);
    }

    [Fact]
    public async Task AClockAheadRow_TripsTheFirstExecutionGuard_SoItsHourIsNotReadFromTheRollup()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);
        var yesterday = Yesterday();

        /* A row whose first execution is ahead of the window's upper bound: the wide read drops it, so the hour that holds it must not come from the rollup, which kept it. */
        await WriteExtraAsync(store.Postgres, At(20, 5, 30), ExtraRow("dbA", 70008, "0xE0000008", End.AddHours(13), At(20, 5, 30), 200_000), ct);
        Assert.NotNull(await QueryStoreComposeStamp.BuildHourAsync(store.Connection, At(20, 5, 0), SeedThrough.AddDays(1), ct));
        var ahead = await CheckAsync(store, "a clock-ahead row", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: false, ct);
        Assert.DoesNotContain(At(20, 5, 0), ahead.Current!.SummaryHours);
        Assert.Contains(At(20, 4, 0), ahead.Current.SummaryHours);
        Assert.DoesNotContain(ahead.Rows, i => i.Hash == "0xE0000008");
    }

    [Fact]
    public async Task ASelfKey_HidesTheMonitorsOwnStatementFromEveryRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);
        var yesterday = Yesterday();

        var before = await CheckAsync(store, "before the self key", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: true, ct);
        Assert.Contains(before.Rows, i => i.Hash == "0xE0000006");

        /* The key table hides the statement from every statement, ahead of the top-100 cut. */
        await ExecAsync(store.Connection, "INSERT INTO collect.query_store_self_keys (server_id, database_name, query_id) VALUES (@server_id, 'dbA', 70006)", ct, ("server_id", ServerId));
        var keyed = await CheckAsync(store, "a self key", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: true, vsRaw: true, ct);
        Assert.DoesNotContain(keyed.Rows, i => i.Hash == "0xE0000006");
    }

    /// <summary>The current window <c>(End - 24h, End]</c> read with the hourly statement alone (the baseline is a month back, raw), on one repeatable-read snapshot, with the plan it used.</summary>
    private static async Task<(QueryStoreComparisonHourlyEdges.Plan Plan, List<Item> Hourly, List<Item> Table)> HourlyAndTableAsync(Store store, CancellationToken ct)
    {
        var margin = QueryStoreIntervalWide.PurgeEdgeMargin;
        var start = End.AddHours(-24);
        await using var transaction = await store.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        var plan = await ViewerDataService.ReadComparisonHourlyPlanAsync(store.Connection, transaction, ServerId, start, End, margin, ct, longestSpan: TimeSpan.FromHours(1));
        Assert.NotNull(plan);
        var (sql, extras) = ViewerDataService.QueryStoreComparisonHourlySql(true, margin, plan, false, margin, null);
        var hourly = await RunAsync(store.Connection, transaction, sql, extras, start, End, start.AddDays(-30), start.AddDays(-29), null, keyTest: false, ct);
        var table = await RunAsync(store.Connection, transaction, ViewerDataService.QueryStoreComparisonTableSql(true, margin, false, margin), [], start, End, start.AddDays(-30), start.AddDays(-29), null, keyTest: false, ct);
        await transaction.CommitAsync(ct);
        return (plan!, hourly, table);
    }

    [Fact]
    public async Task ARowOlderThanItsRangesOwnFloor_IsNotReadByAnInteriorOrATailRange()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);
        var margin = QueryStoreIntervalWide.PurgeEdgeMargin;

        /* #11493: a range's first_execution_time floor is its own start minus the margin, not the window's. The table never holds a row whose first execution is older than its
           collection minus the margin (#11207), so these two are rows the contract forbids: one collected in an interior range (the stale hour at 02:00), one in the tail range
           (the last partial hour), each first executed an hour before its range's floor but after the window's own (lo - margin). The unsegmented table read keeps the window's
           floor and reads both, the hourly read's ranges do not. */
        await WriteExtraAsync(store.Postgres, At(20, 2, 30), ExtraRow("dbA", 71001, "0xE1000001", At(20, 2, 0) - margin - TimeSpan.FromHours(1), At(20, 2, 30), 1_100_000, intervalStart: At(20, 2, 0)), ct);
        await WriteExtraAsync(store.Postgres, At(20, 20, 10), ExtraRow("dbA", 71002, "0xE1000002", At(20, 20, 0) - margin - TimeSpan.FromHours(1), At(20, 20, 10), 1_200_000, intervalStart: At(20, 20, 0)), ct);

        var (plan, hourly, table) = await HourlyAndTableAsync(store, ct);
        Assert.DoesNotContain(At(20, 2, 0), plan.SummaryHours);
        Assert.Contains(plan.WideRanges, r => r.Start == At(20, 2, 0) && r.StartInclusive);
        Assert.Contains(plan.WideRanges, r => r.Start == At(20, 20, 0) && r.StartInclusive);
        Assert.Contains(table, i => i.Hash == "0xE1000001" && i.Exec == 1_100_000);
        Assert.Contains(table, i => i.Hash == "0xE1000002" && i.Exec == 1_200_000);
        Assert.DoesNotContain(hourly, i => i.Hash == "0xE1000001");
        Assert.DoesNotContain(hourly, i => i.Hash == "0xE1000002");
    }

    [Fact]
    public async Task RowsAtTheMarginExtremesOfEveryRange_AreReadAndTheRowsAreTheRowsOfRawAndOfTheTableRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);
        var yesterday = Yesterday();
        var margin = QueryStoreIntervalWide.PurgeEdgeMargin;
        var oneMinute = TimeSpan.FromMinutes(1);

        /* #11493: each range reads from its own start minus the margin. A row at the start of its range with the oldest first execution the table allows (just newer than collection minus
           the margin), and one at the range's end with the newest, are inside it. The first range (starts at lo), a stale hour (an interior range, collected at both of its ends) and the
           tail range (collected at hi) each hold both. */
        var lo = End.AddHours(-24);
        await WriteExtraAsync(store.Postgres, lo.AddSeconds(1), ExtraRow("dbA", 72001, "0xE2000001", lo.AddSeconds(1) - margin + oneMinute, lo.AddSeconds(1), 1_100_000, intervalStart: lo), ct);
        await WriteExtraAsync(store.Postgres, At(20, 3, 0), ExtraRow("dbA", 72002, "0xE2000002", At(20, 3, 0) - margin + oneMinute, At(20, 3, 0), 1_200_000, intervalStart: At(20, 2, 0)), ct);
        await WriteExtraAsync(store.Postgres, At(20, 3, 59), ExtraRow("dbA", 72003, "0xE2000003", At(20, 3, 59), At(20, 3, 59), 1_300_000), ct);
        await WriteExtraAsync(store.Postgres, At(20, 20, 0), ExtraRow("dbA", 72004, "0xE2000004", At(20, 20, 0) - margin + oneMinute, At(20, 20, 0), 1_400_000, intervalStart: At(20, 19, 0)), ct);
        await WriteExtraAsync(store.Postgres, End, ExtraRow("dbA", 72005, "0xE2000005", End.AddMinutes(-1), End, 1_500_000), ct);

        var read = await CheckAsync(store, "margin extremes", lo, End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: true, ct);
        Assert.DoesNotContain(At(20, 3, 0), read.Current!.SummaryHours);
        Assert.Contains(At(20, 4, 0), read.Current.SummaryHours);
        Assert.Contains(read.Rows, i => i.Hash == "0xE2000001" && i.Exec == 1_100_000);
        Assert.Contains(read.Rows, i => i.Hash == "0xE2000002" && i.Exec == 1_200_000);
        Assert.Contains(read.Rows, i => i.Hash == "0xE2000003" && i.Exec == 1_300_000);
        Assert.Contains(read.Rows, i => i.Hash == "0xE2000004" && i.Exec == 1_400_000);
        Assert.Contains(read.Rows, i => i.Hash == "0xE2000005" && i.Exec == 1_500_000);
    }

    [Fact]
    public async Task TheRollup_IsWhatTheReadTakesAWholeHourFrom()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);
        var yesterday = Yesterday();

        /* The window starts inside an interval, so the public read needs the interval length to take the hours after that interval from the rollup (#13342). */
        await ExecAsync(store.Connection, @"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
SELECT 1334200 + row_number() OVER (), c, @server_id, 'srv', d, 60
FROM generate_series(@from::timestamp, @through::timestamp, interval '12 hours') AS caps(c)
CROSS JOIN (SELECT DISTINCT database_name FROM collect.query_store_interval_wide WHERE server_id = @server_id AND database_name IS NOT NULL) AS dbs(d)", ct,
            ("server_id", ServerId), ("from", SeedFrom.AddDays(-3)), ("through", SeedThrough));

        /* One tampered partial shows in exactly that statement's row, in the rollup read and the public read, and in no other read: the hour is not read from the wide table. */
        await ExecAsync(store.Connection, "UPDATE collect.query_store_comparison_hourly SET exec_count = exec_count + 1000 WHERE server_id = @server_id AND query_id = 70003", ct, ("server_id", ServerId));
        var margin = QueryStoreIntervalWide.PurgeEdgeMargin;
        var start = End.AddHours(-24);
        await using (var transaction = await store.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct))
        {
            var plan = await ViewerDataService.ReadComparisonHourlyPlanAsync(store.Connection, transaction, ServerId, start, End, margin, ct, longestSpan: TimeSpan.FromHours(1));
            Assert.Contains(At(20, 6, 0), plan!.SummaryHours);
            var (sql, extras) = ViewerDataService.QueryStoreComparisonHourlySql(true, margin, plan, false, margin, null);
            var rollupRows = await RunAsync(store.Connection, transaction, sql, extras, start, End, start.AddDays(-30), start.AddDays(-29), null, keyTest: false, ct);
            var tableRows = await RunAsync(store.Connection, transaction, ViewerDataService.QueryStoreComparisonTableSql(true, margin, false, margin), [], start, End, start.AddDays(-30), start.AddDays(-29), null, keyTest: false, ct);
            await transaction.CommitAsync(ct);
            Assert.Equal(701_000, rollupRows.Single(i => i.Text.EndsWith("extra 70003", StringComparison.Ordinal)).Exec);
            Assert.Equal(700_000, tableRows.Single(i => i.Text.EndsWith("extra 70003", StringComparison.Ordinal)).Exec);
        }

        var served = await store.Viewer.GetQueryStoreComparisonAsync(ServerId, start, End, yesterday.From, yesterday.To, null, ct);
        Assert.Equal(701_000, served.Single(i => i.QueryText.EndsWith("extra 70003", StringComparison.Ordinal)).ExecutionCount);

        /* A build covers only the stale pairs of an hour, and this pair is level with its late_seq: a build does not restore the partial. Whatever follows a tamper reads it too, so the
           tamper is this test's alone (the first form of this test tampered, "rebuilt", and read on, and the rollup read differed from the table read by exactly the tamper). */
        Assert.NotNull(await QueryStoreComposeStamp.BuildHourAsync(store.Connection, At(20, 6, 0), SeedThrough.AddDays(1), ct));
        var afterBuild = await store.Viewer.GetQueryStoreComparisonAsync(ServerId, start, End, yesterday.From, yesterday.To, null, ct);
        Assert.Equal(701_000, afterBuild.Single(i => i.QueryText.EndsWith("extra 70003", StringComparison.Ordinal)).ExecutionCount);
    }

    /// <summary>Reads the window with the daily table and with the interval table on one snapshot, asserts the same rows, and returns the daily plan and the rows.</summary>
    private static async Task<(QueryStoreComparisonHourlyEdges.Plan Plan, List<Item> Rows)> DailyAndTableAsync(
        Store store, DateTime start, DateTime end, CancellationToken ct)
    {
        var margin = QueryStoreIntervalWide.PurgeEdgeMargin;
        await using var transaction = await store.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        var plan = await ViewerDataService.ReadComparisonHourlyPlanAsync(store.Connection, transaction, ServerId, start, end, margin, ct, useDailyTable: true, longestSpan: TimeSpan.FromHours(1));
        Assert.NotNull(plan);
        var (sql, extras) = ViewerDataService.QueryStoreComparisonHourlySql(true, margin, plan, false, margin, null);
        var viaDaily = await RunAsync(store.Connection, transaction, sql, extras, start, end, start.AddDays(-30), start.AddDays(-29), null, keyTest: false, ct);
        var viaTable = await RunAsync(store.Connection, transaction, ViewerDataService.QueryStoreComparisonTableSql(true, margin, false, margin), [], start, end, start.AddDays(-30), start.AddDays(-29), null, keyTest: false, ct);
        await transaction.CommitAsync(ct);
        Assert.True(viaDaily.Count > 50, "the check proves little with so few rows");
        AssertSameRows("daily", "daily read vs table read", viaTable, viaDaily);
        return (plan, viaDaily);
    }

    [Fact]
    public async Task AMultiDayWindow_ReadsItsWholeDaysFromTheDailyTable_AndReturnsTheRowsOfTheTableRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct, BuiltDays);

        var (plan, _) = await DailyAndTableAsync(store, At(12, 6, 20), End, ct);
        Assert.Equal(7, plan.SummaryDays!.Count);
        Assert.DoesNotContain(plan.SummaryHours, h => h >= At(13, 0, 0) && h < At(20, 0, 0));

        /* One tampered daily row shows in the read of the day it is in: the day is read from the daily table, not from its hours. */
        await ExecAsync(store.Connection, "UPDATE collect.query_store_comparison_daily SET exec_count = exec_count + 1000 WHERE ctid = (SELECT ctid FROM collect.query_store_comparison_daily WHERE server_id = @server_id AND day = @day AND exec_count > 0 LIMIT 1)", ct, ("server_id", ServerId), ("day", At(15, 0, 0)));
        var margin = QueryStoreIntervalWide.PurgeEdgeMargin;
        var start = At(12, 6, 20);
        await using var transaction = await store.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        var tamperedPlan = await ViewerDataService.ReadComparisonHourlyPlanAsync(store.Connection, transaction, ServerId, start, End, margin, ct, useDailyTable: true, longestSpan: TimeSpan.FromHours(1));
        var (sql, extras) = ViewerDataService.QueryStoreComparisonHourlySql(true, margin, tamperedPlan, false, margin, null);
        var daily = await RunAsync(store.Connection, transaction, sql, extras, start, End, start.AddDays(-30), start.AddDays(-29), null, keyTest: false, ct);
        var table = await RunAsync(store.Connection, transaction, ViewerDataService.QueryStoreComparisonTableSql(true, margin, false, margin), [], start, End, start.AddDays(-30), start.AddDays(-29), null, keyTest: false, ct);
        await transaction.CommitAsync(ct);
        Assert.NotEqual(table.Sum(i => i.Exec), daily.Sum(i => i.Exec));
    }

    [Fact]
    public async Task ALateRowInABuiltDay_SendsThatDayBackToTheHourlyAndWideReads_AndTheRowsStayTheTableReads()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct, BuiltDays);

        await WriteExtraAsync(store.Postgres, At(15, 9, 30), ExtraRow("dbA", 70101, "0xE0000101", At(15, 9, 0), At(15, 9, 30), 300_000), ct);
        var (plan, _) = await DailyAndTableAsync(store, At(12, 6, 20), End, ct);
        Assert.Equal(6, plan.SummaryDays!.Count);
        Assert.DoesNotContain(At(15, 0, 0), plan.SummaryDays);
        Assert.DoesNotContain(plan.SummaryHours, h => h >= At(15, 0, 0) && h < At(16, 0, 0) && h == At(15, 9, 0));

        /* A day with one hour out of the hours table is read from the hours that are there, never from the day. */
        await ExecAsync(store.Connection, "DELETE FROM collect.query_store_compose_stamp_hours WHERE hour = @hour", ct, ("hour", At(17, 5, 0)));
        var (plan2, _) = await DailyAndTableAsync(store, At(12, 6, 20), End, ct);
        Assert.DoesNotContain(At(17, 0, 0), plan2.SummaryDays!);
    }

    /// <summary>
    /// #13853: once the index over the rows without an interval start is built, the read has narrower bounds and returns the same rows: a late group, a left out database,
    /// an open interval and rows at the wide bounds. The rows written last show the bounds: two run hours outside their own interval, which Query Store does not store, and
    /// one of a server whose clock runs further ahead than <see cref="QueryStoreIntervalWide.FirstExecUpperSlack"/>, collected before the rollup's first hour.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheReadBoundedByTheIntervals_ReturnsTheRowsOfTheWideBounds(bool rollup)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #13853 live test.");
        var ct = TestContext.Current.CancellationToken;
        using var loadedLegDeadline = LoadedLegDeadline();
        await using var scratch = await BuiltDays.CloneAsync(baseCs!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var (lo, hi) = (End.AddMinutes(-20).AddHours(-24), End.AddMinutes(-20));
        Task WriteAsync(string database, long queryId, string hash, DateTime firstExecution, DateTime collectedAt, long executions, DateTime? intervalStart = null) =>
            WriteExtraAsync(
                postgres, collectedAt, ExtraRow(database, queryId, hash, firstExecution, collectedAt, executions, intervalStart), ct);
        await ExecAsync(connection, @"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
SELECT 138530 + row_number() OVER (), c, @server_id, 'srv', d, 60
FROM unnest(ARRAY['dbA', 'dbB', 'dbC']) AS dbs(d)
CROSS JOIN generate_series(@from::timestamp, @through::timestamp, interval '12 hours') AS caps(c)", ct,
            ("server_id", ServerId), ("from", SeedFrom), ("through", SeedThrough));

        await WriteAsync("dbA", 73001, "0xE3000001", lo.AddHours(-3), lo.AddMinutes(1), 1_100_000);
        await WriteAsync("dbA", 73002, "0xE3000002", hi.AddHours(11), hi.AddMinutes(-1), 1_200_000);
        await ExecAsync(connection, "UPDATE collect.query_store_interval_wide SET interval_start_time_utc = NULL, interval_end_time_utc = NULL WHERE server_id = @server_id AND query_id IN (73001, 73002)", ct, ("server_id", ServerId));
        await WriteAsync("dbA", 73003, "0xE3000003", lo, lo.AddMinutes(30), 1_300_000);
        await WriteAsync("dbA", 73004, "0xE3000004", hi.AddSeconds(-1), hi.AddMinutes(5), 1_400_000, intervalStart: hi.AddHours(-1));
        await WriteAsync("dbA", 73008, "0xE3000008", lo.AddHours(12), lo.AddMinutes(33), 1_450_000);
        await WriteAsync("dbC", 73005, "0xE3000005", hi.AddHours(-1), hi.AddMinutes(6), 1_500_000);
        if (!rollup)
        {
            await ExecAsync(connection, "DELETE FROM collect.query_store_compose_stamp_hours", ct);
        }

        await using (var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct))
        {
            var hour = TimeSpan.FromHours(1);
            foreach (var day in new[] { 0, -1 })
            {
                var plan = await ViewerDataService.ReadComparisonHourlyPlanAsync(
                    connection, transaction, ServerId, lo.AddDays(day), hi.AddDays(day), QueryStoreIntervalWide.EdgeMarginFor(hour), ct, useDailyTable: true, longestSpan: hour);
                Assert.Equal(rollup, plan?.SummaryHours.Contains(lo.AddDays(day).AddHours(1)) ?? false);
            }
        }

        var window = new PerformanceMonitor.Common.QueryStoreFinishedIntervals.Window(lo, hi, true)
        {
            LeftOut = ["dbC"],
            Late = [new(lo.AddHours(-1), hi.AddHours(-1), ["dbB"])],
        };
        async Task<List<Item>> ReadAsync()
        {
            var rows = (await viewer.GetFinishedQueryStoreComparisonAsync(ServerId, window, (from, to) => (from.AddDays(-1), to.AddDays(-1)), null, null, ct))
                .Select(Of).OrderBy(i => i.ToString(), StringComparer.Ordinal).ToList();
            Assert.Null(viewer.LastComparisonTableReadFailure);
            return rows;
        }

        var wide = await ReadAsync();
        foreach (var (hash, executions) in new[] { ("0xE3000001", 1_100_000L), ("0xE3000002", 1_200_000L), ("0xE3000003", 1_300_000L), ("0xE3000004", 1_400_000L), ("0xE3000008", 1_450_000L) })
        {
            Assert.Contains(wide, i => i.Hash == hash && i.Exec == executions);
        }

        Assert.DoesNotContain(wide, i => i.Db == "dbC");
        Assert.Contains(wide, i => i.Db == "dbB" && i.Exec > 0 && i.BExec > 0);

        await QueryStoreBackgroundIndexes.EnsureAsync(
            connection, QueryStoreBackgroundIndexes.WideNullStartFirstExec, Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance, ct);
        Assert.True(await QueryStoreBackgroundIndexes.IsBuiltAsync(connection, null, QueryStoreBackgroundIndexes.WideNullStartFirstExec, 30, ct));
        Assert.Equal(wide, await ReadAsync());

        await WriteAsync("dbA", 73006, "0xE3000006", lo.AddHours(-3), lo.AddMinutes(31), 1_600_000, intervalStart: lo);
        await WriteAsync("dbA", 73007, "0xE3000007", hi.AddHours(3), hi.AddMinutes(7), 1_700_000, intervalStart: hi.AddHours(-1));
        if (rollup)
        {
            await WriteAsync("dbA", 73009, "0xE3000009", lo.AddHours(14), lo.AddMinutes(32), 1_800_000);
        }

        Assert.Equal(wide, await ReadAsync());
    }

    /// <summary>#13522: a query tag cuts both windows before their first 100 are picked, in the daily table, the hourly rollup and the interval table alike.</summary>
    [Fact]
    public async Task AQueryTag_PicksItsFirst100AmongTheTagsOwnRows_FromEverySourceOfTheRead()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #13522 live test.");
        var ct = TestContext.Current.CancellationToken;
        using var loadedLegDeadline = LoadedLegDeadline();
        await using var scratch = await BuiltDays.CloneAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await ExecAsync(connection, "SET search_path = collect, config, public", ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        var current = (From: SeedFrom.AddDays(6).AddMinutes(380), To: End);
        var baseline = (From: SeedFrom.AddDays(2).AddMinutes(380), To: SeedFrom.AddDays(5).AddMinutes(1220));
        var margin = QueryStoreIntervalWide.PurgeEdgeMargin;
        List<Item> every;
        await using (var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct))
        {
            foreach (var (from, to) in new[] { current, baseline })
            {
                var plan = await ViewerDataService.ReadComparisonHourlyPlanAsync(connection, transaction, ServerId, from, to, margin, ct, useDailyTable: true, longestSpan: TimeSpan.FromHours(1));
                Assert.True(plan is { SummaryDays.Count: > 0, SummaryHours.Count: > 0, WideRanges.Count: > 0 });
            }

            /* The oracle: the interval-table read with no cut to speak of. */
            var uncut = ViewerDataService.QueryStoreComparisonTableSql(true, margin, true, margin).Replace("LIMIT 100", "LIMIT 100000", StringComparison.Ordinal);
            await using var command = new NpgsqlCommand(uncut, connection, transaction);
            ViewerDataService.AddComparisonParameters(command, ServerId, current.From, current.To, baseline.From, baseline.To);
            command.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
            every = Sorted(await ViewerDataService.ReadComparisonRowsAsync(command, ct));
        }

        async Task<List<Item>> ReadAsync(string? tag) => Sorted(await viewer.GetQueryStoreComparisonAsync(
            ServerId, current.From, current.To, baseline.From, baseline.To, null, null, ct, tags: await viewer.ResolveQueryTagFilterAsync(tag, ct)));
        var all = await ReadAsync(null);
        var shown = all.Select(i => i.Hash).ToHashSet(StringComparer.Ordinal);
        var outside = every.First(i => i.Hash.Length > 0 && i.Exec > 0 && i.BExec > 0 && !shown.Contains(i.Hash)).Hash;
        var top = all.Where(i => i.Hash.Length > 0 && i.BExec > 0).MaxBy(i => i.Exec)!.Hash;
        await QueryTagReadsTierLiveTests.TagAsync(connection, ServerId, "hash", "CompareTag", [outside, top], ct);

        Assert.Equal(every.Where(i => i.Hash == outside || i.Hash == top), await ReadAsync("CompareTag"));
        var untagged = await ReadAsync(ViewerDataService.UntaggedChoice);
        Assert.True(untagged.Count >= 100, $"untagged answered {untagged.Count} rows");
        Assert.DoesNotContain(untagged, i => i.Hash == outside || i.Hash == top);
        Assert.Null(viewer.LastComparisonTableReadFailure);

        /* #13812: with the six most executed statements WAITFOR shells, the next ranked ones take their places in both windows.
           The store has a statement with a NULL database, and the text table takes none, so the six are named ones. */
        var shells = every.Where(i => i.Hash.Length > 0 && i.Db.Length > 0).OrderByDescending(i => i.Exec).Select(i => i.Hash).Distinct().Take(6).ToArray();
        await ExecAsync(connection, @"
INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen)
SELECT DISTINCT server_id, database_name, query_id, 'WaitFor Delay ''00:00:01''', now()
FROM collect.query_store_stats
WHERE server_id = @server_id AND query_hash = ANY(@hashes)
ON CONFLICT (server_id, database_name, query_id) DO UPDATE SET query_sql_text = EXCLUDED.query_sql_text", ct, ("server_id", ServerId), ("hashes", shells));
        var queries = every.Where(i => !shells.Contains(i.Hash)).ToList();
        IEnumerable<Item> First100(Func<Item, long> executions) => queries.Where(i => executions(i) > 0)
            .OrderByDescending(executions).ThenBy(i => i.Hash, StringComparer.Ordinal).ThenBy(i => i.Db, StringComparer.Ordinal).Take(100);
        /* A NULL and an empty hash read the same, so the counts tell the two rows apart. */
        static IEnumerable<string> Keys(IEnumerable<Item> items) => items.Select(i => $"{i.Db}|{i.Hash}|{i.Exec}|{i.BExec}").Order(StringComparer.Ordinal);
        Assert.Equal(Keys(First100(i => i.Exec).Union(First100(i => i.BExec))), Keys(await ReadAsync(null)));
        Assert.Null(viewer.LastComparisonTableReadFailure);
    }
}
