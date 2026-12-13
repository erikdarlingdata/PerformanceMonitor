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
/// statement's (<see cref="ViewerDataService.QueryStoreComparisonTableSql"/>), every column, text included, on one repeatable-read snapshot,
/// for whole and partial hours, rows exactly at an on-the-hour lo and hi, a stale hour, NULL and empty keys, the monitor's own statement, a raw store
/// that no longer reaches the window's end, and a row whose first execution is ahead of the window's bound.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")], as QueryStoreComparisonTableLiveTests. */
public sealed class QueryStoreComparisonHourlyReadLiveTests
{
    private static readonly DateTime Lo = new(2026, 9, 19, 20, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Hi = new(2026, 9, 20, 20, 0, 0, DateTimeKind.Unspecified);

    private static DateTime At(int day, int hour, int minute) => new(2026, 9, day, hour, minute, 0, DateTimeKind.Unspecified);

    private static QueryStoreCollector.Row ExtraRow(string db, long qid, string? hash, DateTime firstExecution, DateTime collectedAt, long executions) => new()
    {
        QueryText = "inline text of extra " + qid.ToString(System.Globalization.CultureInfo.InvariantCulture),
        DatabaseName = db, QueryId = qid, PlanId = qid * 10, ExecutionTypeDesc = "Regular",
        FirstExecutionTime = firstExecution, LastExecutionTime = collectedAt, QueryHash = hash,
        QueryPlanHash = "0x" + (qid * 10).ToString("X8", System.Globalization.CultureInfo.InvariantCulture),
        ExecutionCount = executions, AvgCpuTimeUs = 111, AvgDurationUs = 777, AvgLogicalIoReads = 33,
        ReplicaRole = null, RuntimeStatsIntervalId = 5_000_000 + qid, IntervalStartTimeUtc = firstExecution, IntervalEndTimeUtc = firstExecution.AddHours(1),
    };

    private static async Task WriteExtraAsync(NpgsqlDataSource postgres, DateTime collectedAt, QueryStoreCollector.Row row, CancellationToken ct)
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

    /// <summary>Builds every hour of the seed (and the one after it), each in its own transaction, as the compose pass does.</summary>
    private static async Task BuildAllHoursAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        for (var hour = SeedFrom; hour <= SeedThrough; hour = hour.AddHours(1))
        {
            Assert.NotNull(await QueryStoreComposeStamp.BuildHourAsync(connection, hour, SeedThrough.AddDays(1), ct));
        }

        Assert.Equal(0, await CountAsync(connection, "SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE cmp_built_seq IS DISTINCT FROM late_seq", ct));
        Assert.True(await CountAsync(connection, "SELECT count(*) FROM collect.query_store_comparison_hourly", ct) > 1000);
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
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

        return Sorted(await ViewerDataService.ReadComparisonRowsAsync(command, ct));
    }

    /// <summary>
    /// Reads one window pair with the hourly statement, the interval-table statement and (when <paramref name="vsRaw"/>) the raw statement, on one
    /// repeatable-read snapshot, and asserts they return the same rows. Returns the plans so a test can name the hours the rollup served.
    /// </summary>
    private static async Task<(QueryStoreComparisonHourlyEdges.Plan? Current, QueryStoreComparisonHourlyEdges.Plan? Baseline, List<Item> Rows)> CheckAsync(
        NpgsqlConnection connection, ViewerDataService viewer, string label,
        DateTime currentStart, DateTime currentEnd, DateTime baselineStart, DateTime baselineEnd,
        string[]? filter, bool keyTest, bool vsRaw, CancellationToken ct)
    {
        var margin = QueryStoreIntervalWide.PurgeEdgeMargin;
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        var currentPlan = await ViewerDataService.ReadComparisonHourlyPlanAsync(connection, transaction, ServerId, currentStart, currentEnd, margin, ct);
        var baselinePlan = await ViewerDataService.ReadComparisonHourlyPlanAsync(connection, transaction, ServerId, baselineStart, baselineEnd, margin, ct);
        Assert.NotNull(currentPlan);
        Assert.NotNull(baselinePlan);

        var (hourlySql, extras) = ViewerDataService.QueryStoreComparisonHourlySql(true, margin, currentPlan, true, margin, baselinePlan);
        var viaHourly = await RunAsync(connection, transaction, hourlySql, extras, currentStart, currentEnd, baselineStart, baselineEnd, filter, keyTest, ct);
        var viaTable = await RunAsync(connection, transaction, ViewerDataService.QueryStoreComparisonTableSql(true, margin, true, margin), [], currentStart, currentEnd, baselineStart, baselineEnd, filter, keyTest, ct);
        Assert.True(viaHourly.Count > 50, $"{label}: only {viaHourly.Count} rows, so the check proves little");
        Assert.Equal(viaTable, viaHourly);
        if (vsRaw)
        {
            var viaRaw = await RunAsync(connection, transaction, QueryStoreComparisonReferenceSql.Sql, [], currentStart, currentEnd, baselineStart, baselineEnd, filter, keyTest, ct);
            Assert.Equal(viaRaw, viaHourly);
        }

        await transaction.CommitAsync(ct);

        /* The public read lands on the same rows. */
        if (vsRaw && !keyTest)
        {
            Assert.Equal(viaHourly, Sorted(await viewer.GetQueryStoreComparisonAsync(ServerId, currentStart, currentEnd, baselineStart, baselineEnd, filter, ct)));
        }

        return (currentPlan, baselinePlan, viaHourly);
    }

    [Fact]
    public async Task TheHourlyRead_ReturnsExactlyTheRowsOfRawAndOfTheTableRead_ForEveryBoundaryAndEveryStaleCase()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11493 live test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ExecAsync(connection, "SET search_path = collect, config, public", ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedAsync(postgres, ct);

        /* Rows at exactly an on-the-hour lo and hi, a NULL and an empty hash, a NULL database, and a statement the key table will hide. Counts far above the seed's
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
        await BuildAllHoursAsync(connection, ct);

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var yesterday = ViewerServerTab.ShiftComparisonRange(1, End.AddHours(-24), End)!.Value;

        /* Partial hours at both ends of both windows. */
        var partial = await CheckAsync(connection, viewer, "Yesterday", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: true, ct);
        Assert.True(partial.Current!.SummaryHours.Count >= 22 && partial.Baseline!.SummaryHours.Count >= 22, "the rollup served most of each window");
        await CheckAsync(connection, viewer, "Yesterday, filter dbB", End.AddHours(-24), End, yesterday.From, yesterday.To, ["dbB"], keyTest: false, vsRaw: true, ct);

        /* lo and hi on the hour, with a row at exactly lo (outside the current window, inside the baseline's end) and at exactly hi (inside). */
        var onTheHour = await CheckAsync(connection, viewer, "lo and hi on the hour", Lo, Hi, Lo.AddDays(-1), Lo, null, keyTest: false, vsRaw: true, ct);
        Assert.DoesNotContain(Lo, onTheHour.Current!.SummaryHours);
        Assert.DoesNotContain(Hi, onTheHour.Current.SummaryHours);
        Assert.Contains(onTheHour.Rows, i => i.Hash == "0xE0000002" && i.Exec == 800_000);
        Assert.DoesNotContain(onTheHour.Rows, i => i.Hash == "0xE0000001" && i.Exec > 0 && i.BExec == 0);
        Assert.Contains(onTheHour.Rows, i => i.Hash == "0xE0000001" && i.Exec == 0 && i.BExec == 900_000);

        /* NULL and empty keys stay apart, a NULL database is its own group. */
        Assert.Contains(partial.Rows, i => i.Hash == "" && i.Db == "dbA" && i.Exec == 600_000);
        Assert.Contains(partial.Rows, i => i.Hash == "0xE0000005" && i.Exec == 500_000);

        /* A late row in a built hour leaves its pair stale for the rollup: the hour is read from the wide table, and the rows are the same. */
        await WriteExtraAsync(postgres, At(20, 2, 30), ExtraRow("dbA", 70007, "0xE0000007", At(20, 2, 0), At(20, 2, 30), 300_000), ct);
        var stale = await CheckAsync(connection, viewer, "a stale hour", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: true, ct);
        Assert.DoesNotContain(At(20, 2, 0), stale.Current!.SummaryHours);
        Assert.Contains(At(20, 1, 0), stale.Current.SummaryHours);
        Assert.Contains(At(20, 3, 0), stale.Current.SummaryHours);
        Assert.Contains(stale.Rows, i => i.Hash == "0xE0000007" && i.Exec == 300_000);
        Assert.NotNull(await QueryStoreComposeStamp.BuildHourAsync(connection, At(20, 2, 0), SeedThrough.AddDays(1), ct));
        var rebuilt = await CheckAsync(connection, viewer, "the stale hour rebuilt", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: true, ct);
        Assert.Contains(At(20, 2, 0), rebuilt.Current!.SummaryHours);

        /* The rollup is what the read takes an hour from: one tampered partial shows in exactly that statement's row, and a rebuild restores it. */
        await ExecAsync(connection, "UPDATE collect.query_store_comparison_hourly SET exec_count = exec_count + 1000 WHERE server_id = @server_id AND query_id = 70003", ct, ("server_id", ServerId));
        var tampered = await CheckTamperedAsync(connection, ct);
        Assert.Equal(701_000, tampered);
        var served = await viewer.GetQueryStoreComparisonAsync(ServerId, End.AddHours(-24), End, yesterday.From, yesterday.To, null, ct);
        Assert.Equal(701_000, served.Single(i => i.QueryText.EndsWith("extra 70003", StringComparison.Ordinal)).ExecutionCount);
        Assert.NotNull(await QueryStoreComposeStamp.BuildHourAsync(connection, At(20, 6, 0), SeedThrough.AddDays(1), ct));

        /* The monitor's own statement: the key table hides it from every statement, ahead of the top-100 cut. */
        await ExecAsync(connection, "INSERT INTO collect.query_store_self_keys (server_id, database_name, query_id) VALUES (@server_id, 'dbA', 70006)", ct, ("server_id", ServerId));
        var keyed = await CheckAsync(connection, viewer, "a self key", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: true, vsRaw: true, ct);
        Assert.DoesNotContain(keyed.Rows, i => i.Hash == "0xE0000006");
        Assert.Contains(partial.Rows, i => i.Hash == "0xE0000006");

        /* Raw that no longer reaches the window's end: the third arm keeps the table's row of each open interval, and the rollup read agrees with the table read. */
        await ExecAsync(connection, "DELETE FROM collect.query_store_stats WHERE server_id = @server_id AND collection_time <= @end", ct, ("server_id", ServerId), ("end", End.AddHours(1)));
        await CheckAsync(connection, viewer, "raw aged past the end", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: false, ct);

        /* A row whose first execution is ahead of the window's upper bound: the wide read drops it, so the hour that holds it must not come from the rollup, which kept it. */
        await WriteExtraAsync(postgres, At(20, 5, 30), ExtraRow("dbA", 70008, "0xE0000008", End.AddHours(13), At(20, 5, 30), 200_000), ct);
        Assert.NotNull(await QueryStoreComposeStamp.BuildHourAsync(connection, At(20, 5, 0), SeedThrough.AddDays(1), ct));
        var ahead = await CheckAsync(connection, viewer, "a clock-ahead row", End.AddHours(-24), End, yesterday.From, yesterday.To, null, keyTest: false, vsRaw: false, ct);
        Assert.DoesNotContain(At(20, 5, 0), ahead.Current!.SummaryHours);
        Assert.Contains(At(20, 4, 0), ahead.Current.SummaryHours);
        Assert.DoesNotContain(ahead.Rows, i => i.Hash == "0xE0000008");
    }

    /// <summary>The executions the hourly statement gives the NULL-hash statement after its rollup partial was changed: the rollup must be what the read takes the hour from.</summary>
    private static async Task<long> CheckTamperedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var margin = QueryStoreIntervalWide.PurgeEdgeMargin;
        var start = End.AddHours(-24);
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        var plan = await ViewerDataService.ReadComparisonHourlyPlanAsync(connection, transaction, ServerId, start, End, margin, ct);
        Assert.Contains(At(20, 6, 0), plan!.SummaryHours);
        var (sql, extras) = ViewerDataService.QueryStoreComparisonHourlySql(true, margin, plan, false, margin, null);
        var rows = await RunAsync(connection, transaction, sql, extras, start, End, start.AddDays(-30), start.AddDays(-29), null, keyTest: false, ct);
        await transaction.CommitAsync(ct);
        return rows.Single(i => i.Text.EndsWith("extra 70003", StringComparison.Ordinal)).Exec;
    }
}
