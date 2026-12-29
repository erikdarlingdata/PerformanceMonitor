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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13201: a baseline the store holds only in part is named with its start. One held in full, held not at all, shortened only by the
/// window's own length, or of unknown start is not.
/// </summary>
public sealed class ViewerComparisonHeldPartTests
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
        var baseline = ViewerServerTab.ShiftComparisonRange(1, end.AddHours(-windowHours), end)!.Value;
        Assert.Equal(24, (baseline.To - baseline.From).TotalHours, 6);
        DateTime? dataStart = startsAfter is { } after ? baseline.From.AddHours(after) : null;

        var heldFrom = ComparisonBaselineNote.HeldFrom(hasBaselineRows, baseline, dataStart, RawWindowFloor.IsTruncated);

        Assert.Equal(heldInPart ? dataStart : null, heldFrom);
        Assert.Contains("03-09 09:00", ComparisonBaselineNote.PartlyHeld("03-09 09:00"), StringComparison.Ordinal);
    }

    /// <summary>#13313: the first stored row is named for a baseline that ended before it and is gone, and for no other.</summary>
    [Fact]
    public void ABaselineThatIsWhollyGone_NamesTheFirstStoredRow()
    {
        var to = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);
        var baseline = (From: to.AddHours(-24), To: to);
        string Words(WatchKind kind, DateTime? dataStart)
        {
            var verdict = new WatchVerdict(kind, "why.");
            var stored = ComparisonBaselineNote.StoredFrom(verdict, baseline, dataStart)?.ToString("O", CultureInfo.InvariantCulture);
            return ComparisonBaselineNote.EmptyBaseline(verdict, heldFrom: null, storedFrom: stored);
        }

        var first = to.AddDays(5);
        var named = first.ToString("O", CultureInfo.InvariantCulture);
        Assert.Contains(named, Words(WatchKind.NotHeld, first), StringComparison.Ordinal);
        Assert.Equal(Words(WatchKind.NotHeld, null), Words(WatchKind.NotHeld, to.AddHours(-1)));
        foreach (var kind in new[] { WatchKind.AllClear, WatchKind.NotWatched, WatchKind.EveryRunFailed, WatchKind.PartlyWatched, WatchKind.Unknown })
        {
            Assert.DoesNotContain(named, Words(kind, first), StringComparison.Ordinal);
        }
    }

    /// <summary>#13313: over rows of the current range the strip's sentence about an empty range is hidden. A failed strip read still shows.</summary>
    [Theory]
    [InlineData("The run history no longer covers this range.", true, false)]
    [InlineData("The run history no longer covers this range.", false, true)]
    [InlineData(ViewerServerTab.StripNotLoadedText, true, true)]
    public void AStripSentence_StandsOverRowsOfTheRange_OnlyForAFailedRead(string sentence, bool rangeHasRows, bool stands) =>
        Assert.Equal(stands, ComparisonBaselineNote.StripSentenceStands(sentence, rangeHasRows));

    /// <summary>A steady query reads 0 percent over the held hours, and one with no executions in the held part stays NEW. Rows need Windows.</summary>
    [Fact]
    public void ABaselineHeldInPart_StampsItsHeldHours_AndAFullOneKeepsItsOwn()
    {
        var end = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);
        var current = (From: end.AddHours(-24), To: end);
        var baseline = (From: end.AddHours(-48), To: end.AddHours(-24));
        QueryStatsComparisonItem[] items = [new() { ExecutionCount = 240, BaselineExecutionCount = 80 }, new() { ExecutionCount = 5 }];
        ComparisonItemBase.StampWindows(items, current.From, current.To, baseline.From, baseline.To);
        string? Note(DateTime dataStart) =>
            ComparisonBaselineNote.StampHeldPart(items, current, baseline, dataStart, RawWindowFloor.IsTruncated, time => time.ToString("O", CultureInfo.InvariantCulture));

        Assert.Null(Note(baseline.From));
        Assert.Equal(24, items[0].BaselineWindowHours, 6);

        /* #13437: whole intervals from an hour in: too little is missing to report, and the length is still that of the counted ones. */
        Assert.Equal("", ComparisonBaselineNote.StampHeldPart(items, current, baseline, baseline.From.AddHours(1), RawWindowFloor.IsTruncated, time => "", wholeIntervals: true));
        Assert.Equal(23, items[0].BaselineWindowHours, 6);

        /* A database with a window of its own that ends two hours earlier: its held length ends there too. */
        QueryStatsComparisonItem[] late = [new() { ExecutionCount = 240, BaselineExecutionCount = 210 }];
        ComparisonItemBase.StampWindows(late, current.From.AddHours(-2), current.To.AddHours(-2), baseline.From.AddHours(-2), baseline.To.AddHours(-2));
        ComparisonBaselineNote.StampHeldPart(late, current, baseline, baseline.From.AddHours(1), RawWindowFloor.IsTruncated, time => "", wholeIntervals: true);
        Assert.Equal((24d, 21d), (late[0].WindowHours, late[0].BaselineWindowHours));

        Assert.Contains(baseline.From.AddHours(16).ToString("O", CultureInfo.InvariantCulture), Note(baseline.From.AddHours(16)), StringComparison.Ordinal);
        Assert.Equal(0.0, items[0].ExecutionDeltaPct!.Value, 6);
        Assert.True(items[1].IsNew);

        /* #13253: with no baseline row at all, NEW waits for the verdict and stands only for a baseline that was watched and is held. */
        QueryStatsComparisonItem[] alone = [new() { ExecutionCount = 5, AvgReads = 1, BaselineAvgReads = 0 }];
        Assert.Equal("banner", ComparisonBaselineNote.Bind("banner", alone));
        Assert.Equal("", alone[0].StatusBadge);
        foreach (var kind in Enum.GetValues<WatchKind>())
        {
            ComparisonBaselineNote.NoteEmpty(alone, new WatchVerdict(kind, "why"));
            Assert.Equal(kind == WatchKind.AllClear ? "NEW" : "", alone[0].StatusBadge);
        }

        ComparisonBaselineNote.NoteEmpty(alone, new WatchVerdict(WatchKind.AllClear, null), "later");
        Assert.False(alone[0].IsNew);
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
            ComparisonBaselineNote.StampHeldPart(early, current, baseline, held.From, RawWindowFloor.IsTruncated, time => "");
            Assert.Equal((24d, 18d - missing), (early[0].WindowHours, early[0].BaselineWindowHours));
        }
    }

    /// <summary>
    /// #13665: rows of a database whose Query Store stopped are not GONE or NEW, and their Exec Delta is blank when more than a tenth is missing. The rows
    /// of another database keep theirs, whatever comes later for the whole baseline.
    /// </summary>
    [Fact]
    public void AStoppedQueryStore_ChangesOnlyTheRowsOfItsDatabase()
    {
        var end = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);
        var (current, baseline) = ((From: end.AddHours(-24), To: end), (From: end.AddHours(-48), To: end.AddHours(-24)));
        var clear = new WatchVerdict(WatchKind.AllClear, null);
        static QueryStoreStop[] Stopped((DateTime From, DateTime To) range, double hours, string database = "a") =>
            [QueryStoreStop.Of(database, "READ_ONLY", range.To.AddHours(-hours), range.To, TimeSpan.FromHours(hours), 1, range)];
        List<QueryStatsComparisonItem> Rows()
        {
            List<QueryStatsComparisonItem> rows = [.. new[] { "a", "b" }.SelectMany(database => new QueryStatsComparisonItem[]
            {
                new() { DatabaseName = database, ExecutionCount = 60, BaselineExecutionCount = 240 },
                new() { DatabaseName = database, ExecutionCount = 60 },
                new() { DatabaseName = database, BaselineExecutionCount = 240 },
            })];
            ComparisonItemBase.StampWindows(rows, current.From, current.To, baseline.From, baseline.To);
            ComparisonBaselineNote.Bind("banner", rows, readsQueryStore: true);
            return rows;
        }

        (string Marks, double? A, double? B, string? Note) Say(ComparedQueryStores stores, WatchVerdict? verdict = null)
        {
            var rows = Rows();
            var note = ComparisonBaselineNote.NoteCurrent(rows, verdict ?? clear, "query_store", current, stores, time => time.ToString("O", CultureInfo.InvariantCulture));
            Assert.Equal([1, 0, 2, 1, 0, 2], rows.Select(r => r.SortGroup));
            return (string.Join(",", rows.Select(r => r.StatusBadge)), rows[0].ExecutionDeltaPct, rows[3].ExecutionDeltaPct, note);
        }

        Assert.Equal((",NEW,GONE,,NEW,GONE", -75, -75, null), Say(new([], [])));

        var now = Say(new(Stopped(current, 12), []));
        Assert.Equal((",NEW,,,NEW,GONE", null, -75), (now.Marks, now.A, now.B));
        Assert.Contains(current.To.AddHours(-12).ToString("O", CultureInfo.InvariantCulture), now.Note, StringComparison.Ordinal);

        /* More than one state: the banner has the time and names none of them. */
        var twoStates = Say(new([Stopped(current, 12)[0] with { State = null }], []));
        Assert.Contains(current.To.AddHours(-12).ToString("O", CultureInfo.InvariantCulture), twoStates.Note, StringComparison.Ordinal);
        Assert.DoesNotContain(" was ", twoStates.Note, StringComparison.Ordinal);

        var before = Say(new([], Stopped(baseline, 12)));
        Assert.Equal((",,GONE,,NEW,GONE", null, -75), (before.Marks, before.A, before.B));

        /* A tenth or less is missing: the counts still compare, and nothing is known about a row that is absent. */
        Assert.Equal((",NEW,,,NEW,GONE", -75), (Say(new(Stopped(current, 2), [])).Marks, Say(new(Stopped(current, 2), [])).A));

        /* Captures that could not be read mark nothing. The change of a row with both counts stays. */
        var unread = Say(new(null, null));
        Assert.Equal((",,,,,", -75, -75), (unread.Marks, unread.A, unread.B));
        Assert.NotNull(unread.Note);

        /* Nothing is known of the whole server: that still decides for every row. */
        Assert.Equal((",NEW,,,NEW,", null, null), Say(new([], []), new WatchVerdict(WatchKind.NotWatched, "why.")) is var none ? (none.Marks, none.A, none.B) : default);

        /* Before the answer no row has a mark, and each has its place already. */
        var waiting = Rows();
        Assert.All(waiting, row => Assert.Equal("", row.StatusBadge));
        Assert.Equal([1, 0, 2, 1, 0, 2], waiting.Select(r => r.SortGroup));

        /* No row has a baseline: a whole baseline makes the rows NEW, but not those of the stopped database. */
        List<QueryStatsComparisonItem> alone = [new() { DatabaseName = "a", ExecutionCount = 5 }, new() { DatabaseName = "b", ExecutionCount = 5 }];
        ComparisonBaselineNote.Bind("banner", alone, readsQueryStore: true);
        ComparisonBaselineNote.NoteCurrent(alone, clear, "query_store", current, new([], Stopped(baseline, 12)));
        ComparisonBaselineNote.NoteEmpty(alone, clear);
        Assert.Equal(["", "NEW"], alone.Select(r => r.StatusBadge));

        /* The banner names a bounded number of databases. */
        List<QueryStatsComparisonItem> many = [.. Enumerable.Range(0, 9).Select(i => new QueryStatsComparisonItem { DatabaseName = $"many{i}", BaselineExecutionCount = 1 })];
        var said = ComparisonBaselineNote.NoteCurrent(many, clear, "query_store", current, new([.. many.SelectMany(r => Stopped(current, 12, r.DatabaseName))], []))!;
        Assert.InRange(many.Count(r => said.Contains(r.DatabaseName, StringComparison.Ordinal)), 1, 5);
        Assert.All(many, row => Assert.False(row.IsGone));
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
    public Task ARangeWatchedInPart_ComparesOnlyWhatItsCountCovers(string collector, int minutes, int[] pauses, string says, int baselineMinutes = 0) =>
        QueryStatsComparisonRollupLiveTests.WithStoreAsync(async (scratch, connection, ct) =>
    {
        const int Server = -1352201;
        var hour = DateTime.UtcNow.AddHours(-4);
        var start = new DateTime(hour.Year, hour.Month, hour.Day, hour.Hour, 0, 0, DateTimeKind.Unspecified).AddMinutes(-minutes);
        var end = start.AddMinutes(minutes);
        var length = baselineMinutes == 0 ? minutes : baselineMinutes;
        var baseline = (From: start.AddDays(-2), To: start.AddDays(-2).AddMinutes(length));
        var id = 0L;
        async Task ExecAsync(string sql, params object[] values)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            foreach (var value in values)
            {
                command.Parameters.Add(new NpgsqlParameter { Value = value });
            }

            await command.ExecuteNonQueryAsync(ct);
        }

        Task RunAsync(DateTime at) => ExecAsync("INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) VALUES ($1, $2, 'srv', $3, $4, 10, 'SUCCESS', 1)",
            ++id, Server, collector, at);
        Task CountAsync(DateTime at, long executions) => collector == "query_stats"
            ? ExecAsync("INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, sample_interval_seconds) VALUES ($1, $2, $3, 'srv', 'db', '0xA', $4, 1, 1, 1, 300)",
                ++id, at, Server, executions)
            : ExecAsync("INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, replica_role, runtime_stats_interval_id, interval_start_time_utc) VALUES ($1, $2, $3, 'srv', 'db', 1, 1, 'Regular', $4, '0xA', $5, 1, 1, 1, 'PRIMARY', $1, $4)",
                ++id, at.AddHours(1), Server, at, executions);

        await ExecAsync("INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, created_date, modified_date) VALUES ($1, 'srv', 'srv', TRUE, $2, $2)", Server, start.AddDays(-10));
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

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var items = collector == "query_stats"
            ? await viewer.GetQueryStatsComparisonAsync(Server, start, end, baseline.From, baseline.To, cancellationToken: ct)
            : await viewer.GetQueryStoreComparisonAsync(Server, start, end, baseline.From, baseline.To, cancellationToken: ct);
        var verdict = await viewer.JudgeComparedRangeAsync(Server, collector, start, end, readRaw: true, overRows: true, ct);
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
    });

    /// <summary>#13988: four hours without a run in a Query Store baseline of 24 blank Exec Delta, and the note says what the run history shows.</summary>
    [Fact]
    public Task ABaselineWithAGap_BlanksExecDelta() => QueryStatsComparisonRollupLiveTests.WithStoreAsync(async (scratch, connection, ct) =>
    {
        const int Server = -1398801;
        var today = DateTime.UtcNow.Date;
        var current = (From: DateTime.SpecifyKind(today.AddDays(-1), DateTimeKind.Unspecified), To: DateTime.SpecifyKind(today, DateTimeKind.Unspecified));
        var baseline = (From: current.From.AddDays(-1), To: current.From);
        async Task ExecAsync(string sql, params object[] values)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            foreach (var value in values)
            {
                command.Parameters.Add(new NpgsqlParameter { Value = value });
            }

            await command.ExecuteNonQueryAsync(ct);
        }

        await ExecAsync("INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, created_date, modified_date) VALUES ($1, 'srv', 'srv', TRUE, $2, $2)", Server, baseline.From.AddDays(-10));
        await ExecAsync("""
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            SELECT row_number() OVER (ORDER BY at), $1, 'srv', 'query_store', at, 10, 'SUCCESS', 1
            FROM generate_series($2::timestamp - interval '3 hours', $3::timestamp, interval '5 minutes') AS at
            WHERE at <= $2::timestamp + interval '10 hours' OR at >= $2::timestamp + interval '14 hours'
            """, Server, baseline.From, current.To);

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var verdict = await viewer.JudgeComparedRangeAsync(Server, "query_store", baseline.From, baseline.To, readRaw: false, overRows: true, ct);
        Assert.Equal(WatchKind.PartlyWatched, verdict.Kind);
        List<QueryStatsComparisonItem> rows = [new() { ExecutionCount = 240, BaselineExecutionCount = 200 }, new() { ExecutionCount = 5 }];
        ComparisonItemBase.StampWindows(rows, current.From, current.To, baseline.From, baseline.To);
        ComparisonBaselineNote.Bind("banner", rows, readsQueryStore: true);
        var note = ComparisonBaselineNote.NoteCurrent(rows, new WatchVerdict(WatchKind.AllClear, null), "query_store", current, new([], []), baseline: (verdict, baseline));

        Assert.Equal((null, ""), (rows[0].ExecutionDeltaPct, rows[1].StatusBadge));
        Assert.Contains(verdict.Sentence!, note, StringComparison.Ordinal);
    });
}
