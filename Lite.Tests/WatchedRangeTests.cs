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
        foreach (var (name, range, kind) in new (string, WatchedRange, WatchKind)[]
        {
            ("held", Held(), WatchKind.AllClear),
            ("added after the range", none with { ServerAddedUtc = End.AddHours(1) }, WatchKind.NotWatched),
            ("older than the run history", none with { LogFromUtc = End.AddDays(1) }, WatchKind.NotHeld),
            ("every run failed", none with { OtherRuns = 3, LastOtherStatus = "ERROR", LastOtherUtc = End }, WatchKind.EveryRunFailed),
            ("no run", none, WatchKind.NotWatched),
            ("rows purged", Held() with { HeldFromUtc = null }, WatchKind.NotHeld),
            ("no row was ever stored", Held() with { HeldFromUtc = null, RowsStored = 0 }, WatchKind.AllClear),
            ("first rows purged", Held() with { HeldFromUtc = Start.AddHours(5) }, WatchKind.PartlyWatched),
            ("server added inside", Held() with { FirstOkUtc = Start.AddHours(5), ServerAddedUtc = Start.AddHours(5) }, WatchKind.PartlyWatched),
            ("stopped", Held() with { LastOkUtc = Start.AddHours(2) }, WatchKind.PartlyWatched),
            ("a last run one gap old", Held() with { LastOkUtc = End.AddMinutes(-90) }, WatchKind.AllClear),
            ("stopped, then caught up", Held(catchesUp: true) with { LastOkUtc = End.AddHours(-3), NextOkUtc = End.AddMinutes(5) }, WatchKind.AllClear),
            ("a hole", hole, WatchKind.PartlyWatched),
            ("a hole that was caught up", caughtUp, WatchKind.AllClear),
            ("a hole whose session was missing", caughtUp with { LostRuns = 1 }, WatchKind.PartlyWatched),
            ("a slower schedule", hole with { TypicalMinutes = 240 }, WatchKind.AllClear),
            ("a daily collector", Held() with { IntervalMinutes = 1440, FirstOkUtc = Start.AddHours(-20), LastOkUtc = Start.AddHours(-20), OkRuns = 0, RowsStored = null }, WatchKind.AllClear),
        })
        {
            var verdict = range.Judge();
            Assert.True(kind == verdict.Kind, $"{name}: expected {kind}, got {verdict.Kind} ({verdict.Sentence})");
            Assert.Equal(kind == WatchKind.AllClear, verdict.Sentence is null);
        }

        var stopped = Held() with { LastOkUtc = Start.AddHours(2) };
        Assert.Equal("Only 2026-05-01 00:00:00 UTC to 2026-05-01 02:00:00 UTC was watched, and nothing was found in it.", stopped.Judge().Sentence);
        Assert.Equal("Only 0:00 to 2:00 was watched.", stopped.Judge(t => t.Hour + ":00", overRows: true).Sentence);
        Assert.Equal(WatchKind.AllClear, WatchVerdict.Either(stopped.Judge(), Held().Judge()).Kind);
        Assert.Equal(WatchKind.PartlyWatched, WatchVerdict.Both(stopped.Judge(), Held().Judge()).Kind);
    }

    [Fact]
    public void EveryCatalogCollector_HasAnInterval() =>
        Assert.Empty(CollectorCatalog.All.Select(c => c.Name).Where(n => !CollectorScheduleDefaults.All.ContainsKey(n)));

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
    }
}
