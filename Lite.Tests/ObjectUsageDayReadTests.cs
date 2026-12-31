/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14293: the object usage reads take the closed days from their Parquet files, and reply the same as a read of every row when a file is stale, damaged or gone.</summary>
[Collection("CollectionResetGate")] /* #12556: an archive pass that finds the process-wide archive lock taken exports nothing */
public sealed class ObjectUsageDayReadTests : IDisposable
{
    private const int ServerId = ObjectUsageDaySumsTests.ServerId;
    private const int ClosedDays = 9;

    private readonly ObjectUsageDaySumsTests _seed = new();
    private ObjectUsageDayBuilder? _builder;
    private LocalDataService? _service;

    public void Dispose() => _seed.Dispose();

    private DuckDbInitializer Store => _seed.Store;

    private DateTime Day(int daysAgo) => _seed.Today.AddDays(-daysAgo);

    private void Write(Action<DuckDBConnection> body)
    {
        using (Store.AcquireReadLock())
        using (var c = Store.CreateConnection())
        {
            c.Open();
            body(c);
        }
    }

    /// <summary>Nine closed days with a file each, the older ones in an archive file, and a row of today.</summary>
    private async Task OpenAsync(bool keepDayRows = true)
    {
        await _seed.InitStoreAsync();
        Write(c =>
        {
            ObjectUsageDaySumsTests.Run(c, "BEGIN TRANSACTION");
            _seed.SeedDays(c);
            _seed.Snapshot(c, Day(0).AddMinutes(1), Day(0), "Sales", 1, 9000, 5, "Adhoc", "select 1 from dbo.Orders", viaDimension: false);

            /* An interval stored with one text and then with another: the first text has no executions left. */
            _seed.Snapshot(c, Day(2).AddHours(8).AddMinutes(5), Day(2).AddHours(8), "Sales", 30, 9001, 5, "Adhoc", "select 1 from dbo.Replaced", viaDimension: false);
            _seed.Snapshot(c, Day(2).AddHours(8).AddMinutes(35), Day(2).AddHours(8), "Sales", 30, 9001, 7, "Adhoc", "select 1 from dbo.Newer", viaDimension: false);
            ObjectUsageDaySumsTests.Run(c, "COMMIT");
        });
        await _seed.ArchiveAsync(DateTime.UtcNow.Date.AddDays(-4).AddHours(1), hotDataHours: 5 * 24);
        if (!keepDayRows)
        {
            Store.ArchiveListingForTests = _ => throw new IOException("not listed");
        }

        _builder = new ObjectUsageDayBuilder(Store, Store.ArchivePath, logger: null);
        _service = new LocalDataService(Store);
        Assert.Equal(ClosedDays, await PassAsync());
    }

    private async Task<int> PassAsync() =>
        (await _builder!.RunAsync(_seed.Today.AddHours(12), TimeSpan.FromHours(1), TestContext.Current.CancellationToken)).Built;

    private ObjectUsageDayFiles.Listing Files() => ObjectUsageDayFiles.ListServer(Store.ArchivePath, ServerId);

    private string PathOf(int daysAgo) => Files().Days.Values.Single(f => f.Day == DateOnly.FromDateTime(Day(daysAgo))).Path;

    /// <summary>Reads the window, asserts that the reply is the one of a read of every row, and returns how many days came from files.</summary>
    private async Task<int?> AssertSameReplyAsync(string database, DateTime start, Func<Task>? afterPlan = null)
    {
        var scanned = await _service!.GetObjectExecutionsAsync(ServerId, database, start, null, ObjectUsageDayPlan.None);
        var scannedReferences = await _service.GetObjectReferencesAsync(ServerId, database, start, scanned, null, null, ObjectUsageDayPlan.None);
        var (executions, references) = await _service.ReadObjectUsageStatementsAsync(ServerId, database, start, afterPlan: afterPlan);
        Assert.Equal(ObjectUsageDaySumsTests.Canon(scanned), ObjectUsageDaySumsTests.Canon(executions));
        Assert.Equal(ObjectUsageDaySumsTests.Canon(scannedReferences), ObjectUsageDaySumsTests.Canon(references));
        return executions.DaySums;
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ClosedDaysComeFromTheirFiles_AndTheReplyIsThatOfEveryRow(bool keepDayRows)
    {
        await OpenAsync(keepDayRows);
        foreach (var database in new[] { "Sales", "Other", "Reports", "Nomatch" })
        {
            Assert.Equal(ClosedDays, await AssertSameReplyAsync(database, Day(ClosedDays)));

            /* The window starts inside the sixth day, so that day is read from its rows. */
            Assert.Equal(5, await AssertSameReplyAsync(database, Day(6).AddHours(12)));
        }
    }

    [Fact]
    public async Task ALateRowOfASummedDay_IsInTheReplyBeforeTheNextPass()
    {
        await OpenAsync();
        var start = Day(ClosedDays);
        var before = await _service!.ReadObjectUsageStatementsAsync(ServerId, "Sales", start);
        Write(c => _seed.Snapshot(c, Day(3).AddHours(10), Day(3).AddHours(9), "Sales", 2, 9002, 1000, "dbo.OrderProc", "exec dbo.OrderProc", viaDimension: false));

        Assert.Equal(ClosedDays - 1, await AssertSameReplyAsync("Sales", start));
        var after = await _service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start);
        Assert.Equal(before.Executions.Modules.Sum(m => m.Executions) + 1000, after.Executions.Modules.Sum(m => m.Executions));

        Assert.Equal(1, await PassAsync());
        Assert.Equal(ClosedDays, await AssertSameReplyAsync("Sales", start));
    }

    [Fact]
    public async Task ADamagedDayFile_GivesTheReplyOfEveryRow_AndOnlyThatDayIsBuiltAgain()
    {
        await OpenAsync();
        var damaged = PathOf(3);
        await File.WriteAllBytesAsync(damaged, new byte[4096], TestContext.Current.CancellationToken);

        Assert.Equal(0, await AssertSameReplyAsync("Sales", Day(ClosedDays)));

        Assert.False(File.Exists(damaged));
        Assert.Equal(ClosedDays - 1, Files().Days.Count);
        Assert.Equal(1, await PassAsync());
        Assert.Equal(ClosedDays, await AssertSameReplyAsync("Sales", Day(ClosedDays)));
    }

    [Fact]
    public async Task ADeletedTextFile_GivesTheReplyOfEveryRow_AndTheDaysThatNameItsTextsAreBuiltAgain()
    {
        await OpenAsync();
        foreach (var text in Files().Texts)
        {
            File.Delete(text.Path);
        }

        Assert.Equal(0, await AssertSameReplyAsync("Sales", Day(ClosedDays)));

        Assert.Empty(Files().Days);
        Assert.Equal(ClosedDays, await PassAsync());
        Assert.Equal(ClosedDays, await AssertSameReplyAsync("Sales", Day(ClosedDays)));
    }

    [Theory]
    [InlineData(1, ClosedDays - 1)] /* the second split read plans without the day */
    [InlineData(3, 0)] /* both split reads and the one-transaction read lose a day */
    public async Task ADayFileDeletedAfterThePlan_GivesTheReplyOfEveryRow_AndTheNextPassBuildsIt(int deletions, int daysFromFiles)
    {
        await OpenAsync();
        var deleted = 0;
        var days = await AssertSameReplyAsync("Sales", Day(ClosedDays), afterPlan: () =>
        {
            if (deleted < deletions)
            {
                File.Delete(PathOf(++deleted));
            }

            return Task.CompletedTask;
        });

        Assert.Equal((deletions, daysFromFiles), (deleted, days));
        Assert.Equal(ClosedDays - deletions, Files().Days.Count);
        Assert.Equal(deletions, await PassAsync());
        Assert.Equal(ClosedDays, await AssertSameReplyAsync("Sales", Day(ClosedDays)));
    }

    [Fact]
    public async Task AnErrorThatNoFileCaused_ReachesTheCaller_AndDeletesNothing()
    {
        await OpenAsync();
        var before = Files();
        _service!.InObjectUsageHoldForTests = (_, _) => throw new InvalidDataException("not a file");

        await Assert.ThrowsAsync<InvalidDataException>(() => _service.ReadObjectUsageStatementsAsync(ServerId, "Sales", Day(ClosedDays)));

        Assert.Equal(before.Days.Values.OrderBy(f => f.Day), Files().Days.Values.OrderBy(f => f.Day));
        Assert.Equal(before.Texts.Count, Files().Texts.Count);
    }
}
