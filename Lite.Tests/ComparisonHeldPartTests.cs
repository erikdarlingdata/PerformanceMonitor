/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #13201: a baseline the store holds only in part is named with its start. One held in full, held not at all, shortened only by the
/// window's own length, or of unknown start is not.
/// </summary>
public sealed class ComparisonHeldPartTests(SharedDuckDbFixture fixture) : IClassFixture<SharedDuckDbFixture>
{
    /* startsAfter is where the server's data starts, in hours after the baseline's start. Null is a start that could not be read. */
    [Theory]
    [InlineData(24, null, true, false)]
    [InlineData(24, -30.0, true, false)]
    [InlineData(24, 1.0, true, false)]
    [InlineData(24, 16.0, true, true)]
    [InlineData(24, 16.0, false, false)]
    [InlineData(24, 24.0, true, false)]
    [InlineData(168, -30.0, true, false)]
    [InlineData(168, 16.0, true, true)]
    public void OnlyABaselineHeldInPart_IsNamedWithItsStart(int windowHours, double? startsAfter, bool hasBaselineRows, bool heldInPart)
    {
        var end = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);
        var baseline = ServerTab.ShiftComparisonRange(1, end.AddHours(-windowHours), end)!.Value;
        Assert.Equal(24, (baseline.To - baseline.From).TotalHours, 6);
        DateTime? dataStart = startsAfter is { } after ? baseline.From.AddHours(after) : null;

        var heldFrom = ComparisonBaselineNote.HeldFrom(hasBaselineRows, baseline, dataStart, (floor, from) => McpQueryTools.IsWindowTruncated(floor, from));

        Assert.Equal(heldInPart ? dataStart : null, heldFrom);
        Assert.Contains("03-09 09:00", ComparisonBaselineNote.PartlyHeld("03-09 09:00"), StringComparison.Ordinal);
    }

    /// <summary>
    /// #13522: a query of the baseline alone is GONE, with its -100 percent, only when the whole current range was watched. A verdict never moves a row.
    /// </summary>
    [Fact]
    public void AQueryOfTheBaselineAlone_IsGoneOnlyWhenTheRangeWasWatched()
    {
        var end = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);
        List<QueryStatsComparisonItem> Rows()
        {
            List<QueryStatsComparisonItem> rows =
            [
                new() { ExecutionCount = 60, AvgDurationMs = 2, AvgCpuMs = 2, AvgReads = 2, BaselineExecutionCount = 240, BaselineAvgDurationMs = 1, BaselineAvgCpuMs = 1, BaselineAvgReads = 1 },
                new() { AvgReads = 0, BaselineExecutionCount = 240, BaselineAvgDurationMs = 1, BaselineAvgCpuMs = 1, BaselineAvgReads = 1 },
            ];
            ComparisonItemBase.StampWindows(rows, end.AddHours(-24), end, end.AddHours(-48), end.AddHours(-24));
            ComparisonBaselineNote.Bind("banner", rows);
            return rows;
        }

        foreach (var kind in Enum.GetValues<WatchKind>())
        {
            var rows = Rows();
            var (ran, alone) = (rows[0], rows[1]);
            Assert.Equal(("", 2), (alone.StatusBadge, alone.SortGroup));
            var note = ComparisonBaselineNote.NoteCurrent(rows, new WatchVerdict(kind, "why."), "query_stats", (end.AddHours(-24), end));

            var watched = kind == WatchKind.AllClear;
            Assert.Equal((watched, watched ? "GONE" : "", 2), (alone.IsGone, alone.StatusBadge, alone.SortGroup));
            double? change = watched ? -100 : null;
            Assert.Equal((change, change, change, change), (alone.DurationDeltaPct, alone.CpuDeltaPct, alone.ReadsDeltaPct, alone.ExecutionDeltaPct));
            Assert.Equal((watched, (double?)100), (note is null, ran.DurationDeltaPct));
            Assert.True(watched || note!.Contains("why.", StringComparison.Ordinal));
        }

        /* No row has both counts, so there is no Exec Delta to explain. */
        QueryStatsComparisonItem[] ranOnly = [new() { ExecutionCount = 5 }];
        Assert.DoesNotContain("Exec Delta", ComparisonBaselineNote.NoteCurrent(ranOnly, new WatchVerdict(WatchKind.NotWatched, "why."), "query_stats", (end.AddHours(-24), end)), StringComparison.Ordinal);
    }

    private const string Blank = "is blank", PerHour = "per hour", Counts = "that were counted";

    /// <summary>
    /// #13522: Exec Delta of a steady query over runs and rows as the collectors leave them. Per hour only over a part that starts with the range. A part
    /// that starts late or has a gap counts the executions of the pause, and the Query Store backfill fills hours without a run, so the counts are
    /// compared while a tenth of the range or less is unwatched, and nothing is compared over more. Times are minutes from the start of the range.
    /// </summary>
    [Theory]
    [InlineData("query_stats", 60, -16, 29, Blank)]
    [InlineData("query_stats", 1440, 360, 1560, PerHour)]
    [InlineData("query_stats", 1200, -100, 100, Counts)]
    [InlineData("query_stats", 1200, 600, 720, Counts)]
    [InlineData("query_stats", 1200, 600, 721, Blank)]
    [InlineData("query_store", 1440, -100, 1200, Blank)]
    [InlineData("query_store", 1440, 1080, 1560, Blank)]
    [InlineData("query_store", 1440, 600, 720, Counts)]
    public async Task ARangeWatchedInPart_ComparesOnlyWhatItsCountCovers(string collector, int minutes, int stop, int resume, string says)
    {
        const int Server = 135221;
        fixture.ResetData();
        var service = new LocalDataService(fixture.DuckDb);
        using var connection = fixture.DuckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        var hour = DateTime.UtcNow.AddHours(-4);
        var start = new DateTime(hour.Year, hour.Month, hour.Day, hour.Hour, 0, 0, DateTimeKind.Unspecified).AddMinutes(-minutes);
        var end = start.AddMinutes(minutes);
        var id = 0L;
        async Task ExecAsync(string sql, params object[] values)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            foreach (var value in values)
            {
                command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = value });
            }

            await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        Task RunAsync(DateTime at) => ExecAsync("INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) VALUES ($1, $2, 'srv', $3, $4, 10, 'SUCCESS', 1)",
            ++id, Server, collector, at);
        Task CountAsync(DateTime at, long executions) => collector == "query_stats"
            ? ExecAsync("INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads) VALUES ($1, $2, $3, 'srv', 'db', '0xA', $4, 1, 1, 1)",
                ++id, at, Server, executions)
            : ExecAsync("INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, first_execution_time, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, runtime_stats_interval_id, interval_start_time_utc) VALUES ($1, $2, $3, 'srv', 'db', 1, 1, $4, '0xA', $5, 1, 1, 1, $1, $4)",
                ++id, at.AddHours(1), Server, at, executions);

        /* A run each five minutes, with a stop. Each stores the executions since the run before, one a minute, unless that is over an hour ago. */
        var runs = Enumerable.Range(0, (stop + 120) / 5 + 1).Select(i => stop - 5 * i).Reverse()
            .Concat(Enumerable.Range(0, (Math.Max(minutes, resume) + 120 - resume) / 5).Select(i => resume + 5 * i)).ToList();
        for (var i = 1; i < runs.Count; i++)
        {
            await RunAsync(start.AddMinutes(runs[i]));
            if (collector == "query_stats" && runs[i] - runs[i - 1] is var since and <= 60)
            {
                await CountAsync(start.AddMinutes(runs[i]), since);
            }
        }

        /* The baseline two days before, and for Query Store each hour of the range, as the backfill leaves it. */
        for (var m = 0; m < minutes; m += 60)
        {
            await CountAsync(start.AddDays(-2).AddMinutes(m + 30), 60);
            if (collector == "query_store")
            {
                await CountAsync(start.AddMinutes(m), 60);
            }
        }

        var items = collector == "query_stats"
            ? await service.GetQueryStatsComparisonAsync(Server, start, end, start.AddDays(-2), end.AddDays(-2))
            : await service.GetQueryStoreComparisonAsync(Server, start, end, start.AddDays(-2), end.AddDays(-2));
        var verdict = await service.JudgeWatchedRangeAsync(Server, collector, start, end, overRows: true);
        ComparisonItemBase.StampWindows(items, start, end, start.AddDays(-2), end.AddDays(-2));
        ComparisonBaselineNote.Bind("banner", items);
        var row = Assert.Single(items);
        Assert.True(row.ExecutionCount > 0 && row.BaselineExecutionCount > 0);
        var note = ComparisonBaselineNote.NoteCurrent(items, verdict, collector, (start, end));

        Assert.EndsWith(says + ".", note, StringComparison.Ordinal);
        if (says == PerHour)
        {
            Assert.InRange(row.ExecutionDeltaPct!.Value, -3, 3);
            return;
        }

        double? counts = (double)(row.ExecutionCount - row.BaselineExecutionCount) / row.BaselineExecutionCount * 100;
        Assert.Equal(says == Counts ? counts : null, row.ExecutionDeltaPct);
    }
}
