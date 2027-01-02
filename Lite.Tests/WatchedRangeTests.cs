/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.WatchedRangeTests;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>The one rule for how much of a range was watched (#12948), and Lite's read of the shared planted log.</summary>
public sealed class WatchedRangeTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerId = 129481;
    private static readonly DateTime End = new(2026, 5, 2, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Start = End.AddHours(-24);
    private readonly SharedDuckDbFixture _fixture;

    public WatchedRangeTests(SharedDuckDbFixture fixture)
    {
        _fixture = fixture;
        fixture.ResetData();
    }

    private static WatchedRange Held(bool catchesUp = false) => new(
        "waiting_tasks", Start, End, 1, catchesUp, FirstOkUtc: Start, LastOkUtc: End, OkRuns: 100, TypicalMinutes: 1,
        HeldFromUtc: Start, RowsStored: 5);

    [Fact]
    public void EachStateOfTheRule_GivesItsKind()
    {
        var none = Held() with { FirstOkUtc = null, LastOkUtc = null, OkRuns = 0, HeldFromUtc = null, RowsStored = null };
        var hole = Held() with { HoleCount = 1, HoleFromUtc = Start.AddHours(2), HoleToUtc = Start.AddHours(8) };
        var caughtUp = hole with { CatchesUp = true };
        var stoppedThenCaughtUp = Held(catchesUp: true) with { LastOkUtc = End.AddHours(-3), NextOkUtc = End.AddMinutes(5) };
        var lateStart = Held(catchesUp: true) with { FirstOkUtc = Start.AddHours(5), PriorOkUtc = Start.AddHours(-2) };
        var daily = Held() with { IntervalMinutes = 1440, FirstOkUtc = Start.AddHours(-20), LastOkUtc = Start.AddHours(-20), OkRuns = 0, RowsStored = null };
        var dailyFailed = daily with { OtherRuns = 1, LastOtherStatus = "ERROR", LastOtherUtc = Start.AddHours(4) };
        var betweenRuns = daily with { FirstOkUtc = Start.AddHours(-8), LastOkUtc = Start.AddHours(-8) };
        var notStarted = none with { StartUtc = End.AddHours(1) };
        var historyEdge = Held() with { FirstOkUtc = Start.AddHours(5), LogFromUtc = Start.AddHours(5).AddMinutes(-1) };
        var thresholdOff = none with { CollectorName = "blocked_process_report", CatchesUp = true, OtherRuns = 3, LostRuns = 3, LastOtherStatus = "SUCCESS", LastOtherUtc = End };
        var limit = TimeSpan.FromHours(1);
        var downThenLate = none with { CatchesUp = true, PriorOkUtc = Start.AddHours(-2), NextOkUtc = End.AddHours(6), HeldFromUtc = Start };
        var freshHole = caughtUp with { FreshHoleCount = 1, FreshHoleFromUtc = Start.AddHours(3), FreshHoleToUtc = Start.AddHours(6) };
        foreach (var (name, range, kind) in new (string, WatchedRange, WatchKind)[]
        {
            ("held", Held(), WatchKind.AllClear),
            ("added after the range", none with { ServerAddedUtc = End.AddHours(1) }, WatchKind.NotWatched),
            ("older than the run history", none with { LogFromUtc = End.AddDays(1) }, WatchKind.NotHeld),
            ("every run failed", none with { OtherRuns = 3, LastOtherStatus = "ERROR", LastOtherUtc = End }, WatchKind.EveryRunFailed),
            ("no run", none, WatchKind.NotWatched),
            ("rows purged", Held() with { HeldFromUtc = null }, WatchKind.NotHeld),
            ("no row was ever stored", Held() with { HeldFromUtc = null, RowsStored = 0 }, WatchKind.AllClear),
            ("a daily run before the range, and the rows of that time were purged", daily with { HeldFromUtc = null }, WatchKind.NotHeld),
            ("first rows purged", Held() with { HeldFromUtc = Start.AddHours(5) }, WatchKind.PartlyWatched),
            ("server added inside", Held() with { FirstOkUtc = Start.AddHours(5), ServerAddedUtc = Start.AddHours(5) }, WatchKind.PartlyWatched),
            ("stopped", Held() with { LastOkUtc = Start.AddHours(2) }, WatchKind.PartlyWatched),
            ("a last run one gap old", Held() with { LastOkUtc = End.AddMinutes(-90) }, WatchKind.AllClear),
            ("stopped, then caught up", stoppedThenCaughtUp, WatchKind.AllClear),
            ("a hole", hole, WatchKind.PartlyWatched),
            ("a hole that was caught up", caughtUp, WatchKind.AllClear),
            ("a hole whose session was missing", caughtUp with { LostRuns = 1 }, WatchKind.PartlyWatched),
            ("a slower schedule", hole with { TypicalMinutes = 240 }, WatchKind.AllClear),
            ("a daily collector", betweenRuns, WatchKind.NotWatched),
            ("a daily collector that reads back", betweenRuns with { CatchesUp = true }, WatchKind.AllClear),
            ("a daily collector whose run is late", daily, WatchKind.AllClear),
            ("a daily collector whose run failed", dailyFailed, WatchKind.EveryRunFailed),
            ("a failed run that was caught up", dailyFailed with { CatchesUp = true, NextOkUtc = End.AddHours(1) }, WatchKind.AllClear),
            ("a failed run after a missing session", dailyFailed with { CatchesUp = true, NextOkUtc = End.AddHours(1), LostRuns = 1 }, WatchKind.EveryRunFailed),
            ("a daily collector on a server added inside", daily with { FirstOkUtc = Start.AddHours(20), LastOkUtc = Start.AddHours(20), OkRuns = 1, ServerAddedUtc = Start.AddHours(20) }, WatchKind.PartlyWatched),
            ("a late start that was caught up", lateStart, WatchKind.AllClear),
            ("a late start with no run before it", lateStart with { PriorOkUtc = null }, WatchKind.PartlyWatched),
            ("down over the whole range, then caught up", none with { CatchesUp = true, PriorOkUtc = Start.AddHours(-2), NextOkUtc = End.AddMinutes(5), HeldFromUtc = Start }, WatchKind.AllClear),
            ("down over the whole range, then caught up, and those rows were purged", none with { CatchesUp = true, PriorOkUtc = Start.AddHours(-2), NextOkUtc = End.AddMinutes(5) }, WatchKind.NotHeld),
            ("down over the whole range, then caught up hours later", downThenLate, WatchKind.AllClear),
            ("down over the whole range, then a run past the limit", downThenLate with { MaxCatchup = TimeSpan.FromHours(12) }, WatchKind.NotWatched),
            ("a hole past the catch-up limit", caughtUp with { MaxCatchup = limit }, WatchKind.PartlyWatched),
            ("a late start past the limit", lateStart with { MaxCatchup = limit }, WatchKind.PartlyWatched),
            ("a late end past the limit", stoppedThenCaughtUp with { MaxCatchup = limit }, WatchKind.PartlyWatched),
            ("no run in or just before a short range, then caught up", none with { CatchesUp = true, StartUtc = End.AddMinutes(-10), PriorOkUtc = End.AddHours(-1), NextOkUtc = End.AddMinutes(2), HeldFromUtc = End.AddHours(-1) }, WatchKind.AllClear),
            ("a start before the run history", historyEdge, WatchKind.PartlyWatched),
            ("the blocked process threshold at 0", thresholdOff, WatchKind.EveryRunFailed),
            ("not started", notStarted, WatchKind.NotWatched),
            ("a late start at a fresh run", lateStart with { PriorOkUtc = null, FirstOkFresh = true }, WatchKind.PartlyWatched),
            ("a late start at a fresh run, with a run before it", lateStart with { FirstOkFresh = true }, WatchKind.PartlyWatched),
            ("a late start that was caught up, then a restart", lateStart with { NextOkUtc = End.AddMinutes(5), NextOkFresh = true }, WatchKind.AllClear),
            ("stopped, then a fresh run", stoppedThenCaughtUp with { NextOkFresh = true }, WatchKind.PartlyWatched),
            ("down over the whole range, then a fresh run", none with { CatchesUp = true, PriorOkUtc = Start.AddHours(-2), NextOkUtc = End.AddMinutes(5), HeldFromUtc = Start, NextOkFresh = true }, WatchKind.NotWatched),
            ("a hole that ends at a fresh run", freshHole, WatchKind.PartlyWatched),
            ("a caught up night, then a restart with no pause", caughtUp with { FreshHoleFromUtc = End.AddHours(-2), FreshHoleToUtc = End.AddHours(-2).AddMinutes(1) }, WatchKind.AllClear),
            ("fresh runs with no pause", Held(catchesUp: true) with { FirstOkFresh = true, NextOkUtc = End.AddMinutes(1), NextOkFresh = true }, WatchKind.AllClear),
            ("a fresh run on a slower schedule", freshHole with { TypicalMinutes = 240 }, WatchKind.AllClear),
            ("a fresh run and a lost run", freshHole with { LostRuns = 1 }, WatchKind.PartlyWatched),
        })
        {
            var verdict = range.Judge();
            Assert.True(kind == verdict.Kind, $"{name}: expected {kind}, got {verdict.Kind} ({verdict.Sentence})");
            Assert.Equal(kind == WatchKind.AllClear, verdict.Sentence is null);
            Assert.Equal(range == betweenRuns || kind is not (WatchKind.EveryRunFailed or WatchKind.NotWatched), verdict.OutweighsRefusal);
        }

        /* Rows in the range show that something looked. */
        Assert.True(betweenRuns.Judge(overRows: true).IsAllClear);

        /* A read that failed proves nothing about the range, so the refusal stands. */
        Assert.False(WatchVerdict.Unknown.OutweighsRefusal);

        Assert.Equal("This range has not started yet, so nothing was watched.", notStarted.Judge().Sentence);
        Assert.Contains(" 3:00 to 6:00", freshHole.Judge(t => t.ToString("H:mm")).Sentence, StringComparison.Ordinal);
        Assert.Contains(" 2:00 to 8:00", (freshHole with { LostRuns = 1 }).Judge(t => t.ToString("H:mm")).Sentence, StringComparison.Ordinal);
        var stopped = Held() with { LastOkUtc = Start.AddHours(2) };
        Assert.Equal("Only 2026-05-01 00:00:00 UTC to 2026-05-01 02:00:00 UTC was watched, and nothing was found in it.", stopped.Judge().Sentence);
        Assert.Equal("Only 0:00 to 2:00 was watched.", stopped.Judge(t => t.Hour + ":00", overRows: true).Sentence);

        /* #13041: one good run is one time. */
        var once = Held() with { FirstOkUtc = Start.AddHours(4), LastOkUtc = Start.AddHours(4), OkRuns = 1 };
        Assert.Equal("Only 2026-05-01 04:00:00 UTC was watched, and nothing was found in it.", once.Judge().Sentence);
        Assert.Equal("The run history starts at 2026-05-01 04:00:00 UTC, so only 2026-05-01 04:00:00 UTC is known to have been watched, and nothing was found in it.",
            (once with { LogFromUtc = Start.AddHours(4) }).Judge().Sentence);
        Assert.Equal("The run history starts at 4:59, so only 5:00 to 0:00 is known to have been watched, and nothing was found in it.", historyEdge.Judge(t => t.ToString("H:mm")).Sentence);
        Assert.Equal("The run history starts at 4:59, so only 5:00 to 0:00 is known to have been watched.", historyEdge.Judge(t => t.ToString("H:mm"), overRows: true).Sentence);
        Assert.StartsWith("Only 2026-05-01 05:00:00 UTC to ", (historyEdge with { ServerAddedUtc = Start.AddHours(5) }).Judge().Sentence, StringComparison.Ordinal);
        Assert.StartsWith("Only 2026-05-01 05:00:00 UTC to ", (historyEdge with { LogFromUtc = Start.AddHours(2) }).Judge().Sentence, StringComparison.Ordinal);
        Assert.True(historyEdge.Judge().OnlyOlderPartUnknown);
        Assert.False((historyEdge with { LastOkUtc = Start.AddHours(10) }).Judge().OnlyOlderPartUnknown);
        Assert.False((historyEdge with { HoleCount = 1, HoleFromUtc = Start.AddHours(8), HoleToUtc = Start.AddHours(16) }).Judge().OnlyOlderPartUnknown);
        Assert.Equal(WatchKind.AllClear, WatchVerdict.Either(stopped.Judge(), Held().Judge()).Kind);
        Assert.Equal(WatchKind.PartlyWatched, WatchVerdict.Both(stopped.Judge(), Held().Judge()).Kind);
    }

    /// <summary>The ring buffer holds about four hours (#14261) and an Azure SQL Database about one (#14611), so a longer gap in the CPU runs lost samples.</summary>
    [Theory]
    [InlineData(3, false, WatchKind.AllClear)]
    [InlineData(5, false, WatchKind.PartlyWatched)]
    [InlineData(0.5, true, WatchKind.AllClear)]
    [InlineData(2, true, WatchKind.PartlyWatched)]
    public void ACpuGap_CountsAsCaughtUp_OnlyWithinWhatTheServerHolds(double hours, bool azureSqlDatabase, WatchKind kind)
    {
        const string cpu = "cpu_utilization";
        var gap = Held(CollectorWatchRules.CatchesUp(cpu)) with
        {
            CollectorName = cpu, HoleCount = 1, HoleFromUtc = Start.AddHours(2), HoleToUtc = Start.AddHours(2 + hours),
            MaxCatchup = CollectorWatchRules.MaxCatchup(cpu, azureSqlDatabase),
        };

        Assert.Equal(kind, gap.Judge().Kind);
    }

    /// <summary>#13971: a range watched from end to end apart from its gaps names the gap, not its own two ends.</summary>
    [Fact]
    public void AWholeRangeWithGaps_NamesTheGap_AndNotItsOwnEnds()
    {
        var one = Held() with { HoleCount = 1, HoleFromUtc = Start.AddHours(2), HoleToUtc = Start.AddHours(8) };
        var three = one with { HoleCount = 3 };
        var fresh = Held(catchesUp: true) with { FreshHoleCount = 3, FreshHoleFromUtc = Start.AddHours(2), FreshHoleToUtc = Start.AddHours(8) };
        var gap = $"{WatchedRange.DefaultTime(Start.AddHours(2))} to {WatchedRange.DefaultTime(Start.AddHours(8))}";
        foreach (var overRows in new[] { false, true })
        {
            foreach (var range in new[] { one, three, fresh })
            {
                var verdict = range.Judge(overRows: overRows);
                Assert.Equal((WatchKind.PartlyWatched, Start, End), (verdict.Kind, verdict.FromUtc, verdict.ToUtc));
                Assert.Contains(gap, verdict.Sentence, StringComparison.Ordinal);
                Assert.DoesNotContain(WatchedRange.DefaultTime(Start), verdict.Sentence, StringComparison.Ordinal);
                Assert.DoesNotContain(WatchedRange.DefaultTime(End), verdict.Sentence, StringComparison.Ordinal);
                Assert.Equal(!overRows, verdict.Sentence!.Contains("found", StringComparison.Ordinal));
            }
        }

        var firstPart = (three with { LastOkUtc = Start.AddHours(12) }).Judge().Sentence;
        Assert.Contains($"{WatchedRange.DefaultTime(Start)} to {WatchedRange.DefaultTime(Start.AddHours(12))}", firstPart, StringComparison.Ordinal);
        Assert.Contains(gap, firstPart, StringComparison.Ordinal);
    }

    /// <summary>#13524: time that no run can read any more takes the all clear away, and is named before what the runs say.</summary>
    [Fact]
    public void LostTime_MakesAWatchedRangePartlyRead_AndTwoStopsAreBothNamed()
    {
        static string Time(DateTime at) => at.ToString("H:mm");
        var stop = new LostSpan(Start.AddHours(1), Start.AddHours(2));
        var one = (Held() with { Lost = [stop] }).Judge(Time);
        Assert.Equal((WatchKind.PartlyWatched, "partly_read"), (one.Kind, one.State));
        Assert.Contains("from 1:00 to 2:00", one.Sentence, StringComparison.Ordinal);

        var partly = Held() with { LastOkUtc = Start.AddHours(5) };
        var two = (partly with { Lost = [stop, new LostSpan(Start.AddHours(3), Start.AddHours(4))] }).Judge(Time);
        Assert.Equal("partly_read", two.State);
        Assert.Contains("from 1:00 to 2:00 and from 3:00 to 4:00", two.Sentence, StringComparison.Ordinal);
        Assert.EndsWith(partly.Judge(Time).Sentence!, two.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void EveryCatalogCollector_HasAnInterval() =>
        Assert.All(CollectorCatalog.All, c => Assert.Contains(c.Name, CollectorScheduleDefaults.All.Keys));

    /// <summary>#14611: the read takes the engine from the connection check when no edition is stored. An unknown engine keeps the four hours.</summary>
    [Theory]
    [InlineData(5, WatchKind.PartlyWatched)]
    [InlineData(3, WatchKind.AllClear)]
    [InlineData(0, WatchKind.AllClear)]
    public async Task TheDuckDbRead_JudgesATwoHourCpuGap_ByTheServersEngine(int engineEdition, WatchKind kind)
    {
        const string cpu = "cpu_utilization";
        var server = ServerId + 10 + engineEdition;
        var now = DateTime.UtcNow;
        var end = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
        using (_fixture.DuckDb.AcquireReadLock())
        using (var connection = _fixture.DuckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var insert = connection.CreateCommand();
            insert.CommandText = $@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT 146110000 + {engineEdition} * 1000 + m.range, {server}, 'CpuGap', '{cpu}', TIMESTAMP '{end:yyyy-MM-dd HH:mm:ss}' - to_minutes(CAST(m.range AS BIGINT)), 10, 'SUCCESS', 0
FROM range(0, 361) AS m
WHERE m.range <= 120 OR m.range >= 240";
            await insert.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        var service = new LocalDataService(_fixture.DuckDb) { LiveEngineEditionLookup = id => id == server ? engineEdition : 0 };
        var range = await service.GetWatchedRangeAsync(server, cpu, end.AddHours(-6), end);

        Assert.Equal(kind, range!.Judge().Kind);
    }

    [Fact]
    public async Task TheDuckDbRead_JudgesThePlantedLog()
    {
        var now = DateTime.UtcNow;
        var end = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
        var service = new LocalDataService(_fixture.DuckDb);
        using (_fixture.DuckDb.AcquireReadLock())
        using (var connection = _fixture.DuckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            var id = 129480000L;
            foreach (var run in WatchedRangePlantedLog.Runs)
            {
                using var insert = connection.CreateCommand();
                insert.CommandText = @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
VALUES ($1, $2, 'WatchedSrv', $3, $4, 10, $5, $6, 0)";
                foreach (var value in new object?[] { id++, ServerId, run.Collector, DateTime.SpecifyKind(end.AddHours(-run.HoursBefore), DateTimeKind.Unspecified), run.Status, run.Note })
                {
                    insert.Parameters.Add(new DuckDBParameter { Value = value ?? DBNull.Value });
                }

                await insert.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            }
        }

        var read = new System.Collections.Generic.Dictionary<(string, int), WatchedRange?>();
        foreach (var hours in new[] { 4, 24 })
        {
            foreach (var collector in WatchedRangePlantedLog.Runs.Select(r => r.Collector).Append("memory_grant_stats").Distinct())
            {
                read[(collector, hours)] = await service.GetWatchedRangeAsync(ServerId, collector, end.AddHours(-hours), end);
            }
        }

        WatchedRangePlantedLog.Check((collector, hours) => read[(collector, hours)], end);
        foreach (var (collector, from, to, kind) in WatchedRangePlantedLog.InsideAPause)
        {
            WatchedRangePlantedLog.CheckInsideAPause(collector, kind,
                await service.GetWatchedRangeAsync(ServerId, collector, end.AddHours(-from), end.AddHours(-to)));
        }
    }
}
