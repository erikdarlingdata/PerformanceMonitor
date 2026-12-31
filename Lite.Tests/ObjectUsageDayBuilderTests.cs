/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14293: which days the builder of the object usage day files finds due, what it writes and what it leaves, on a store with hot and archived rows.</summary>
[Collection("CollectionResetGate")] /* #12556: an archive pass that finds the process-wide archive lock taken exports nothing */
public sealed class ObjectUsageDayBuilderTests : IDisposable
{
    private const int ServerId = ObjectUsageDaySumsTests.ServerId;
    private static readonly TimeSpan Long = TimeSpan.FromHours(1);

    private readonly ObjectUsageDaySumsTests _seed = new();
    private ObjectUsageDayBuilder? _builder;

    public void Dispose() => _seed.Dispose();

    private DuckDbInitializer Store => _seed.Store;

    private DateTime Day(int daysAgo) => _seed.Today.AddDays(-daysAgo);

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private void Write(Action<DuckDBConnection> body)
    {
        using (Store.AcquireReadLock())
        using (var c = Store.CreateConnection())
        {
            c.Open();
            body(c);
        }
    }

    private long Number(string sql)
    {
        var number = 0L;
        Write(c =>
        {
            using var command = c.CreateCommand();
            command.CommandText = sql;
            number = Convert.ToInt64(command.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture);
        });
        return number;
    }

    /// <summary>Nine closed days, the older ones in an archive file, and a row of today.</summary>
    private async Task SeedNineDaysAsync()
    {
        await OpenAsync(c =>
        {
            DuckRun(c, "BEGIN TRANSACTION");
            _seed.SeedDays(c);
            Row(c, Day(0).AddMinutes(1), Day(0), 9);
            DuckRun(c, "COMMIT");
        });
        await _seed.ArchiveAsync(DateTime.UtcNow.Date.AddDays(-4).AddHours(1), hotDataHours: 5 * 24);
    }

    private async Task OpenAsync(Action<DuckDBConnection> rows)
    {
        await _seed.InitStoreAsync();
        _builder = new ObjectUsageDayBuilder(Store, Store.ArchivePath, logger: null);
        Write(rows);
    }

    private static void DuckRun(DuckDBConnection c, string sql) => ObjectUsageDaySumsTests.Run(c, sql);

    /// <summary>One snapshot of an interval of its own, or of the interval of <paramref name="firstExecution"/>.</summary>
    private void Row(DuckDBConnection c, DateTime at, DateTime? start, long queryId, DateTime? firstExecution = null) =>
        _seed.Snapshot(c, at, start, "Sales", queryId, queryId * 1000, 5, "Adhoc", "select " + queryId, viaDimension: false, sharedFirstExecution: firstExecution);

    private Task<ObjectUsageDayPass> PassAsync(Action<string>? afterStep = null, TimeProvider? time = null, TimeSpan? budget = null, DateTime? now = null) =>
        _builder!.RunAsync(now ?? _seed.Today.AddHours(12), budget ?? Long, Token, time, afterStep);

    private List<ObjectUsageDayFiles.DayFile> Files() =>
        [.. ObjectUsageDayFiles.ListServer(Store.ArchivePath, ServerId).Days.Values.OrderByDescending(f => f.Day)];

    private int[] DaysAgo(bool markers = false) =>
        [.. Files().Where(f => f.IsMarker == markers).Select(f => (int)(_seed.Today - f.Day.ToDateTime(TimeOnly.MinValue)).TotalDays)];

    private static string Paths(IEnumerable<string> paths) => "[" + string.Join(", ", paths.Select(p => "'" + p.Replace("\\", "/").Replace("'", "''") + "'")) + "]";

    /// <summary>Builds every closed day of a store of another test class. The pass keeps no archive day rows, so the test decides when they are read.</summary>
    internal static async Task<ObjectUsageDayPass> BuildAllAsync(DuckDbInitializer store, DateTime nowUtc)
    {
        store.ArchiveListingForTests = _ => throw new IOException("not listed");
        try
        {
            return await new ObjectUsageDayBuilder(store, store.ArchivePath, logger: null).RunAsync(nowUtc, Long, Token);
        }
        finally
        {
            store.ArchiveListingForTests = null;
        }
    }

    /// <summary>Deletes the server's files of the days that <paramref name="which"/> takes, so these days are read from their rows.</summary>
    internal static void DeleteDays(DuckDbInitializer store, int serverId, Func<DateOnly, bool> which)
    {
        foreach (var file in ObjectUsageDayFiles.ListServer(store.ArchivePath, serverId).Days.Values.Where(f => which(f.Day)))
        {
            File.Delete(file.Path);
        }
    }

    /// <summary>Makes the reads and the builder take the archive view, as in a store over the limit of kept day rows.</summary>
    private void KeepNoDayRows() => Store.ArchiveListingForTests = _ => throw new IOException("not listed");

    [Fact]
    public async Task EveryClosedDayGetsAFileOnce_AndNeitherAnArchivePassNorAMergeMakesOneDue()
    {
        await SeedNineDaysAsync();
        Assert.Equal(new ObjectUsageDayPass(9, 0, 0, false), await PassAsync());
        Assert.Equal([1, 2, 3, 4, 5, 6, 7, 8, 9], DaysAgo());

        var built = Files();
        var files = Paths(built.Select(f => f.Path));
        /* The newest counts of the seed's intervals on day d: 46 and three times d for the statements, 4 and d for the modules. */
        Assert.Equal(
            (Enumerable.Range(1, 9).Sum(d => 46L + (3 * d)), Enumerable.Range(1, 9).Sum(d => 4L + d)),
            (Number($"SELECT CAST(sum(executions) AS BIGINT) FROM read_parquet({files}) WHERE module_name IS NULL"), Number($"SELECT CAST(sum(executions) AS BIGINT) FROM read_parquet({files}) WHERE module_name IS NOT NULL")));

        Assert.Equal(default, await PassAsync());

        /* The archive pass moves two more days and merges its new file into the one that is there. */
        long[] ArchiveSizes() => [.. new DirectoryInfo(Store.ArchivePath).GetFiles("*query_store_stats*.parquet").Select(f => f.Length)];
        var before = ArchiveSizes();
        await _seed.ArchiveAsync(DateTime.UtcNow.Date.AddDays(-4).AddHours(2), hotDataHours: 3 * 24);
        Assert.Equal(before.Length, ArchiveSizes().Length);
        Assert.NotEqual(before, ArchiveSizes());
        Assert.Equal(default, await PassAsync());
        Assert.Equal(built, Files());
    }

    [Fact]
    public async Task ALateRowRebuildsOnlyItsDay()
    {
        await SeedNineDaysAsync();
        await PassAsync();
        var before = Files();

        Write(c => Row(c, Day(2).AddHours(1), Day(6).AddHours(1), 77));
        Assert.Equal(1, (await PassAsync()).Built);

        var after = Files();
        Assert.Equal([1, 2, 3, 4, 5, 6, 7, 8, 9], DaysAgo());
        Assert.Equal(DateOnly.FromDateTime(Day(6)), Assert.Single(after.Except(before)).Day);
    }

    [Fact]
    public async Task ADayThatCannotBeSummed_GetsAMarker_AndNoDayIsDueTwice()
    {
        await OpenAsync(c =>
        {
            /* An interval on two days, a row with no start, and beside a normal row one collected over a day before its own day. */
            Row(c, Day(3).AddHours(23), Day(3).AddHours(23), 1, firstExecution: Day(3).AddHours(23));
            Row(c, Day(2).AddHours(1), Day(2).AddHours(1), 1, firstExecution: Day(3).AddHours(23));
            Row(c, Day(5).AddHours(1), null, 2);
            Row(c, Day(7).AddHours(1), Day(7).AddHours(1), 3);
            Row(c, Day(9).AddHours(1), Day(7).AddHours(2), 4);
        });

        Assert.Equal(new ObjectUsageDayPass(1, 3, 0, false), await PassAsync());
        Assert.Equal([7], DaysAgo());
        Assert.Equal([2, 3, 5], DaysAgo(markers: true));
        Assert.Equal(1, Number($"SELECT count(*) FROM read_parquet({Paths(Files().Where(f => !f.IsMarker).Select(f => f.Path))}) WHERE module_name IS NULL"));

        Assert.Equal(default, await PassAsync());
        KeepNoDayRows();
        Assert.Equal(default, await PassAsync());
        Assert.Equal([7], DaysAgo());
    }

    [Fact]
    public async Task TheScanWithoutKeptDayRows_FindsTheSameDaysAndFingerprints()
    {
        await SeedNineDaysAsync();
        KeepNoDayRows();
        Assert.Equal(9, (await PassAsync()).Built);
        var built = Files();

        Store.ArchiveListingForTests = null;
        Assert.Equal(default, await PassAsync());
        Assert.NotNull(Store.ArchiveDayRowsNow());
        Assert.Equal(built, Files());
    }

    [Fact]
    public async Task AWriterPollingWhenAStepEnds_GetsTheLockBeforeTheNextStep()
    {
        await SeedNineDaysAsync();
        Store.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        Store.NotesNoMeasuredReadHoldForTests = true;
        var rig = new ObjectUsageDaySumsTests.PollingWriterRig(Store);
        var yieldsBefore = 0;
        Store.WritePollClockForTests = new ObjectUsageDaySumsTests.WakeOnlyPollClock(
            () => Store.PollingWriterYieldCountForTests > yieldsBefore, rig.ReleaseOtherReader, rig.Stop, rig.WriterAsked);
        var heldBeforeNextStep = false;
        try
        {
            await PassAsync(step =>
            {
                if (step == "servers")
                {
                    yieldsBefore = Store.PollingWriterYieldCountForTests;
                    rig.StartWriterBehindAnotherReader();
                }
                else if (step == "due scan")
                {
                    heldBeforeNextStep = Store.PollingWriterYieldCountForTests > yieldsBefore && rig.WriterHoldsTheLock();
                }
            });
        }
        finally
        {
            rig.Finish();
        }

        Assert.Null(rig.WriterFailure);
        Assert.True(heldBeforeNextStep, "the writer did not hold the lock before the builder's next step");
    }

    [Fact]
    public async Task TheBudgetEndsAPassAfterTheNewestDay_AndTheNextPassBuildsTheRest()
    {
        await SeedNineDaysAsync();
        var slow = await PassAsync(time: new ObjectUsageDaySumsTests.SteppedTime(TimeSpan.FromSeconds(30)), budget: TimeSpan.FromSeconds(20));
        Assert.Equal(new ObjectUsageDayPass(1, 0, 8, false), slow);
        Assert.Equal([1], DaysAgo());
        Assert.Equal(new ObjectUsageDayPass(8, 0, 0, false), await PassAsync());
    }

    [Fact]
    public async Task AnIoError_EndsThePassWithNoMarker_AndTheNextPassBuildsTheDays()
    {
        await SeedNineDaysAsync();
        /* The COPY of the sums then has no folder to write to. */
        var failed = await PassAsync(step =>
        {
            if (step == "day texts")
            {
                Directory.Delete(ObjectUsageDayFiles.FolderFor(Store.ArchivePath, ServerId), recursive: true);
            }
        });

        Assert.Equal(new ObjectUsageDayPass(0, 0, 9, true), failed);
        Assert.Empty(Files());
        Assert.Equal(new ObjectUsageDayPass(9, 0, 0, false), await PassAsync());
    }

    [Fact]
    public async Task ADayThatFailsForAnotherReason_IsSkippedUntilARestart_AndTheOlderDaysAreBuilt()
    {
        await SeedNineDaysAsync();
        var failures = 0;
        var pass = await PassAsync(step =>
        {
            if (step == "day texts" && failures++ == 0)
            {
                Write(c => DuckRun(c, "SELECT * FROM no_such_table"));
            }
        });

        Assert.Equal(new ObjectUsageDayPass(8, 0, 0, false), pass);
        Assert.Equal([2, 3, 4, 5, 6, 7, 8, 9], DaysAgo());
        Assert.Empty(Directory.GetFiles(ObjectUsageDayFiles.FolderFor(Store.ArchivePath, ServerId), "*" + ObjectUsageDayFiles.TempSuffix));
        Assert.Equal(default, await PassAsync());

        _builder = new ObjectUsageDayBuilder(Store, Store.ArchivePath, logger: null);
        Assert.Equal(1, (await PassAsync()).Built);
    }

    [Fact]
    public async Task ADamagedTextFile_IsRemovedWithItsMonthsDays_AndTheNextPassBuildsThemAgain()
    {
        await SeedNineDaysAsync();
        await PassAsync();
        foreach (var text in ObjectUsageDayFiles.ListServer(Store.ArchivePath, ServerId).Texts)
        {
            await File.WriteAllTextAsync(text.Path, "this is not a Parquet file", Token);
        }

        /* A late row on every day: each month then has a day that reads its texts. */
        Write(c =>
        {
            for (var d = 1; d <= 9; d++)
            {
                Row(c, Day(d).AddHours(2), Day(d).AddHours(2), 50 + d);
            }
        });
        Assert.True((await PassAsync()).MoreDue);
        Assert.False((await PassAsync()).MoreDue);

        Assert.Equal([1, 2, 3, 4, 5, 6, 7, 8, 9], DaysAgo());
        var texts = ObjectUsageDayFiles.ListServer(Store.ArchivePath, ServerId).Texts.Select(t => t.Path);
        Assert.Equal(0, Number($@"SELECT count(*) FROM read_parquet({Paths(Files().Select(f => f.Path))}) AS d
WHERE d.has_text AND NOT EXISTS (SELECT 1 FROM read_parquet({Paths(texts)}) AS t WHERE t.text_hash = d.text_hash)"));
    }

    [Fact]
    public async Task RowsThatMoveDuringTheScan_CostNoValidFile_AndLeaveNoMarker()
    {
        await SeedNineDaysAsync();
        await PassAsync();
        var valid = Files();

        /* The scan reads the row, and the purge right after it makes the day's file match its rows again. */
        Write(c => Row(c, Day(2).AddHours(1), Day(2).AddHours(1), 77));
        var pass = await PassAsync(step =>
        {
            if (step == "due scan")
            {
                Write(c => DuckRun(c, "DELETE FROM query_store_stats WHERE query_id = 77"));
                Store.QueryStoreRuns.NoteWriteToAllServers();
            }
        });

        Assert.Equal(new ObjectUsageDayPass(0, 0, 1, false), pass);
        Assert.Equal(valid, Files());
        Assert.Equal(default, await PassAsync());
    }

    [Fact]
    public async Task DaysPastTheRetention_LeaveWithTheirFiles_AndTheEmptyFolderGoes()
    {
        await SeedNineDaysAsync();
        await PassAsync();
        var later = _seed.Today.AddHours(12);
        while (ObjectUsageDayPlan.FirstKeptDay(later) < Day(4))
        {
            later = later.AddDays(1);
        }

        await PassAsync(now: later);
        Assert.All(DaysAgo(), d => Assert.True(Day(d) >= ObjectUsageDayPlan.FirstKeptDay(later)));
        Assert.Contains(1, DaysAgo());

        await PassAsync(now: later.AddDays(40));
        Assert.False(Directory.Exists(ObjectUsageDayFiles.FolderFor(Store.ArchivePath, ServerId)));
    }

    /// <summary>Runs the passes, each with the result the script gives it, and returns the last result and the pauses between the passes.</summary>
    private static async Task<(ObjectUsageDayPass Last, List<TimeSpan> Pauses)> RunPassesAsync(Queue<ObjectUsageDayPass> script, Func<bool> canRun)
    {
        var pauses = new List<TimeSpan>();
        var last = await CollectionBackgroundService.RunObjectUsageDayPassesAsync(
            _ => Task.FromResult(script.Dequeue()),
            canRun,
            (wait, _) =>
            {
                pauses.Add(wait);
                return Task.CompletedTask;
            },
            Token);
        return (last, pauses);
    }

    [Fact]
    public async Task PassesFollowEachOtherAfterAShortPause_UntilNoDayIsLeft()
    {
        var script = new Queue<ObjectUsageDayPass>([new(3, 0, 4, false), new(0, 2, 2, false), new(2, 0, 0, false)]);
        var (last, pauses) = await RunPassesAsync(script, () => true);
        Assert.Empty(script);
        Assert.Equal(0, last.Left);
        Assert.Equal([TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5)], pauses);
    }

    [Theory]
    [InlineData(1, true, true, false)] /* The second pass failed. */
    [InlineData(0, false, true, false)] /* The second pass finished no day. */
    [InlineData(1, false, false, true)] /* The service was paused, or its database went down. */
    public async Task ThePassesEndWithDaysLeft_AfterAFailureNoProgressOrAClosedGate(int built, bool failed, bool open, bool dueAtOnce)
    {
        var script = new Queue<ObjectUsageDayPass>([new(1, 0, 9, false), new(built, 0, 8, failed), new(8, 0, 0, false)]);
        var (last, _) = await RunPassesAsync(script, () => open || script.Count > 1);
        Assert.Single(script);

        var now = new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc);
        Assert.Equal(dueAtOnce ? now : now + CollectionBackgroundService.ObjectUsageDaySumsInterval, CollectionBackgroundService.NextObjectUsageDaySumsUtc(last, now));
    }
}
