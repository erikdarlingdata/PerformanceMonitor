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

        /* The part before the run history is unknown and not unwatched, so the counts stand and only GONE waits. */
        var older = Rows();
        var olderNote = ComparisonBaselineNote.NoteCurrent(older, new WatchVerdict(WatchKind.PartlyWatched, "why.", end.AddHours(-6), end) { OnlyOlderPartUnknown = true }, "query_stats", (end.AddHours(-24), end));
        Assert.Equal(((double?)-75, ""), (older[0].ExecutionDeltaPct, older[1].StatusBadge));
        Assert.DoesNotContain("Exec Delta", olderNote, StringComparison.Ordinal);

        /* No row has both counts, so there is no Exec Delta to explain. */
        QueryStatsComparisonItem[] ranOnly = [new() { ExecutionCount = 5 }];
        Assert.DoesNotContain("Exec Delta", ComparisonBaselineNote.NoteCurrent(ranOnly, new WatchVerdict(WatchKind.NotWatched, "why."), "query_stats", (end.AddHours(-24), end)), StringComparison.Ordinal);
    }

    /// <summary>
    /// #13988: a baseline that has rows is judged as the current range is: a query without executions in it is NEW only when it was watched, and a baseline
    /// that ended early is compared per hour from its held start to the end of the watching.
    /// </summary>
    [Fact]
    public void AQueryOfTheRangeAlone_IsNewOnlyWhenTheBaselineWasWatched()
    {
        var end = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);
        var (current, baseline) = ((From: end.AddHours(-24), To: end), (From: end.AddHours(-48), To: end.AddHours(-24)));
        var clear = new WatchVerdict(WatchKind.AllClear, null);
        List<QueryStatsComparisonItem> Rows()
        {
            List<QueryStatsComparisonItem> rows = [new() { ExecutionCount = 240, BaselineExecutionCount = 160 }, new() { ExecutionCount = 5 }, new() { BaselineExecutionCount = 5 }];
            ComparisonItemBase.StampWindows(rows, current.From, current.To, baseline.From, baseline.To);
            ComparisonBaselineNote.Bind("banner", rows);
            Assert.Equal("", rows[1].StatusBadge);
            return rows;
        }

        foreach (var kind in Enum.GetValues<WatchKind>())
        {
            var rows = Rows();
            var note = ComparisonBaselineNote.NoteCurrent(rows, clear, "query_stats", current, baseline: (new WatchVerdict(kind, "why."), baseline));

            var watched = kind == WatchKind.AllClear;
            Assert.Equal((watched ? "NEW" : "", watched), (rows[1].StatusBadge, note is null));
            Assert.True(watched || note!.Contains("why.", StringComparison.Ordinal));
            var compares = kind is WatchKind.AllClear or WatchKind.NotHeld or WatchKind.Unknown;
            Assert.Equal(compares ? (50d, -100d) : ((double?)null, (double?)null), (rows[0].ExecutionDeltaPct, rows[2].ExecutionDeltaPct));
            Assert.Equal("GONE", rows[2].StatusBadge);
        }

        /* One hour is within the slack in which a late start is not reported. It still counts for the hours. */
        foreach (var missing in new[] { 1, 2 })
        {
            var early = Rows();
            var held = (From: baseline.From.AddHours(missing), baseline.To);
            ComparisonBaselineNote.NoteCurrent(early, clear, "query_stats", current,
                baseline: (new WatchVerdict(WatchKind.PartlyWatched, "why.", held.From, baseline.From.AddHours(18)), held));
            ComparisonBaselineNote.StampHeldPart(early, current, baseline, held.From, (floor, from) => McpQueryTools.IsWindowTruncated(floor, from), time => "");
            Assert.Equal((24d, 18d - missing), (early[0].WindowHours, early[0].BaselineWindowHours));
        }
    }

    private const string Blank = "is blank", PerHour = "per hour", Counts = "for the part that was not watched";

    /// <summary>
    /// #13522: Exec Delta of a steady query over runs and rows as the collectors leave them. Per hour only over a part that starts with the range and is half of it. A part
    /// that starts late or has a gap counts the executions of the pause, and the Query Store backfill fills hours without a run, so the counts are
    /// compared while a tenth of the range or less is unwatched, and nothing is compared over more. Pauses are pairs of stop and
    /// resume, in minutes from the start of the range. A baseline of another length compares executions per hour of the two ranges.
    /// </summary>
    [Theory]
    [InlineData("query_stats", 60, new[] { -16, 29 }, Blank)]
    [InlineData("query_stats", 1440, new[] { 1080, 1560 }, PerHour)]
    [InlineData("query_stats", 1440, new[] { 360, 1560 }, Blank)]
    [InlineData("query_stats", 1200, new[] { -100, 100 }, Counts)]
    [InlineData("query_stats", 1200, new[] { 600, 720 }, Counts)]
    [InlineData("query_stats", 1200, new[] { 600, 720 }, Counts, 600)]
    [InlineData("query_stats", 1200, new[] { 600, 721 }, Blank)]
    [InlineData("query_stats", 1200, new[] { 300, 400, 700, 800 }, Blank)]
    [InlineData("query_store", 1440, new[] { -100, 1200 }, Blank)]
    [InlineData("query_store", 1440, new[] { 1080, 1560 }, Blank)]
    [InlineData("query_store", 1440, new[] { 600, 720 }, Counts)]
    [InlineData("query_store", 1440, new[] { 300, 400, 900, 1000 }, Blank)]
    public async Task ARangeWatchedInPart_ComparesOnlyWhatItsCountCovers(string collector, int minutes, int[] pauses, string says, int baselineMinutes = 0)
    {
        const int Server = 135221;
        fixture.ResetData();
        var service = new LocalDataService(fixture.DuckDb);
        using var connection = fixture.DuckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        var hour = DateTime.UtcNow.AddHours(-4);
        var start = new DateTime(hour.Year, hour.Month, hour.Day, hour.Hour, 0, 0, DateTimeKind.Unspecified).AddMinutes(-minutes);
        var end = start.AddMinutes(minutes);
        var length = baselineMinutes == 0 ? minutes : baselineMinutes;
        var baseline = (From: start.AddDays(-2), To: start.AddDays(-2).AddMinutes(length));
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

        /* A run each five minutes, but for the pauses. Each stores the executions since the run before, one a minute, unless that is over an hour ago. */
        var runs = Enumerable.Range(0, (pauses[0] + 120) / 5 + 1).Select(i => pauses[0] - 5 * i).Reverse().ToList();
        for (var p = 1; p < pauses.Length; p += 2)
        {
            var last = p + 1 < pauses.Length ? pauses[p + 1] : Math.Max(minutes, pauses[p]) + 115;
            runs.AddRange(Enumerable.Range(0, (last - pauses[p]) / 5 + 1).Select(i => pauses[p] + 5 * i));
        }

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
            if (m < length)
            {
                await CountAsync(start.AddDays(-2).AddMinutes(m + 30), 60);
            }

            if (collector == "query_store")
            {
                await CountAsync(start.AddMinutes(m), 60);
            }
        }

        var items = collector == "query_stats"
            ? await service.GetQueryStatsComparisonAsync(Server, start, end, baseline.From, baseline.To)
            : await service.GetQueryStoreComparisonAsync(Server, start, end, baseline.From, baseline.To);
        var verdict = await service.JudgeWatchedRangeAsync(Server, collector, start, end, overRows: true);
        ComparisonItemBase.StampWindows(items, start, end, baseline.From, baseline.To);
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

        if (says == Blank)
        {
            Assert.Null(row.ExecutionDeltaPct);
            return;
        }

        Assert.Equal(((double)row.ExecutionCount / minutes / ((double)row.BaselineExecutionCount / length) - 1) * 100, row.ExecutionDeltaPct!.Value, 6);
    }

    /// <summary>
    /// #13665: three databases, one read-only from the middle of a period on, one written all the time and one without a capture. Only the first one's
    /// rows lose GONE when it is the current range, and NEW when it is the baseline.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AStoppedQueryStore_ChangesOnlyTheRowsOfItsDatabase(bool inCurrent)
    {
        const int Server = 136651;
        var ct = TestContext.Current.CancellationToken;
        fixture.ResetData();
        var service = new LocalDataService(fixture.DuckDb);
        using var connection = fixture.DuckDb.CreateConnection();
        await connection.OpenAsync(ct);
        var end = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);
        var (current, baseline) = ((From: end.AddHours(-4), To: end), (From: end.AddHours(-28), To: end.AddHours(-24)));
        var stopped = inCurrent ? current : baseline;
        var id = 0L;
        async Task ExecAsync(string sql, params object[] values)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            foreach (var value in values)
            {
                command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = value });
            }

            await command.ExecuteNonQueryAsync(ct);
        }

        var middle = stopped.From.AddHours(2);
        for (var at = baseline.From.AddHours(-3); at < current.To; at = at.AddHours(1))
        {
            foreach (var database in new[] { "full", "written" })
            {
                var state = database == "full" && at >= middle && at < stopped.To ? "READ_ONLY" : "READ_WRITE";
                await ExecAsync("INSERT INTO query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state) VALUES ($1, $2, $3, 'srv', $4, $5)", ++id, at, Server, database, state);
            }
        }

        string[] databases = ["full", "written", "unseen"];
        var stores = new ComparedQueryStores(
            await service.GetQueryStoreStopsAsync(Server, current.From, current.To, databases), await service.GetQueryStoreStopsAsync(Server, baseline.From, baseline.To, databases));
        var (hit, clear) = inCurrent ? (stores.Current, stores.Baseline) : (stores.Baseline, stores.Current);
        Assert.Empty(clear!);
        Assert.Equal(new QueryStoreStop("full", "READ_ONLY", middle, null, 1, CountsCompare: false), Assert.Single(hit!));
        Assert.Empty((await service.GetQueryStoreStopsAsync(Server, stopped.From, stopped.To, ["written", "unseen"]))!);

        List<QueryStatsComparisonItem> rows = [.. databases.SelectMany(database => new QueryStatsComparisonItem[]
        {
            new() { DatabaseName = database, ExecutionCount = 60, BaselineExecutionCount = 240 },
            new() { DatabaseName = database, ExecutionCount = 60 },
            new() { DatabaseName = database, BaselineExecutionCount = 240 },
        })];
        ComparisonItemBase.StampWindows(rows, current.From, current.To, baseline.From, baseline.To);
        ComparisonBaselineNote.Bind("banner", rows, readsQueryStore: true);
        var note = ComparisonBaselineNote.NoteCurrent(rows, new WatchVerdict(WatchKind.AllClear, null), "query_store", current, stores);

        Assert.Contains("full", note, StringComparison.Ordinal);
        Assert.Equal(["", inCurrent ? "NEW" : "", inCurrent ? "" : "GONE", "", "NEW", "GONE", "", "NEW", "GONE"], rows.Select(r => r.StatusBadge));
        await ExecAsync("UPDATE query_store_health SET actual_state = 'OFF' WHERE server_id = $1 AND database_name = 'full' AND capture_time = $2", Server, middle);
        var twoStates = Assert.Single((await service.GetQueryStoreStopsAsync(Server, stopped.From, stopped.To, databases))!);
        Assert.Equal((null, (DateTime?)middle, 1L), (twoStates.State, twoStates.From, twoStates.Times));
        Assert.Equal([null, -75.0, -75.0], new[] { rows[0], rows[3], rows[6] }.Select(r => r.ExecutionDeltaPct));
    }
}
