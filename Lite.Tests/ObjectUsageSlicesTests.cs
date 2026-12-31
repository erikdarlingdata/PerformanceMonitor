/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12739: the Query Store reads of <c>get_object_usage</c> run in slices with a read-lock hold each. The answer is the one of a single
/// slice, a waiting writer gets in between two slices, a slice opens only its own files, and a write between two slices starts the read again.
/// </summary>
/* The lock is process wide and its polling-writer counts are static, so the class runs with no other class beside it. */
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public sealed class ObjectUsageSlicesTests : IDisposable
{
    private const int ServerId = 4270;
    private const string Executions = LocalDataService.ObjectUsageExecutionsReadName;
    private const string Statements = LocalDataService.ObjectUsageStatementsReadName;
    private static readonly TimeSpan Hang = TimeSpan.FromSeconds(30);
    private static readonly DateTime March = new(2026, 3, 1);
    private static readonly DateTime WindowStart = Day(9);

    private readonly string _root = Path.Combine(Path.GetTempPath(), "pm-slices-" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _store;
    private readonly LocalDataService _service;
    private long _nextId = 1;

    public ObjectUsageSlicesTests()
    {
        Directory.CreateDirectory(_root);
        _store = new DuckDbInitializer(Path.Combine(_root, "monitor.duckdb"));
        _store.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        Directory.CreateDirectory(_store.ArchivePath);
        _service = new LocalDataService(_store);
    }

    public void Dispose()
    {
        _store.Dispose();
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { /* temp */ }
    }

    private static DateTime Day(int day, int hour = 0, int minute = 0) => March.AddDays(day - 1).AddHours(hour).AddMinutes(minute);

    private static string At(DateTime? at) => at is { } t ? "TIMESTAMP '" + t.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'" : "NULL";

    private void Run(params string[] statements)
    {
        using var held = _store.AcquireReadLock();
        using var connection = _store.CreateConnection();
        connection.Open();
        foreach (var sql in statements)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }
    }

    private string Row(DateTime at, DateTime? start, DateTime? first, string database, long? queryId, long interval, long executions, string module, string? text) =>
        "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,"
        + " module_name, execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text) VALUES ("
        + string.Create(CultureInfo.InvariantCulture, $"{_nextId++}, {At(at)}, {ServerId}, 'S', '{database}', {queryId?.ToString(CultureInfo.InvariantCulture) ?? "NULL"}, 1, 'Regular', '{module}', ")
        + string.Create(CultureInfo.InvariantCulture, $"{executions}, {At(at)}, {interval}, {At(start)}, {At(first)}, {(text is null ? "NULL" : "'" + text + "'")})");

    /// <summary>A snapshot 20 minutes into an interval of one hour.</summary>
    private string Simple(DateTime start, string database, long? queryId, long interval, long executions, string module, string? text) =>
        Row(start.AddMinutes(20), start, start.AddMinutes(5), database, queryId, interval, executions, module, text);

    private string PathOf(DateTime before) => Path.Combine(_store.ArchivePath, before.ToString("yyyyMMdd", CultureInfo.InvariantCulture) + "_0100_query_store_stats.parquet");

    /// <summary>Moves the hot rows collected before <paramref name="before"/> into an archive file of their own.</summary>
    private void Archive(DateTime before) => Run(
        $"COPY (SELECT * FROM query_store_stats WHERE collection_time < {At(before)}) TO '{PathOf(before).Replace("\\", "/")}' (FORMAT parquet)",
        $"DELETE FROM query_store_stats WHERE collection_time < {At(before)}");

    private async Task WarmAsync() =>
        Assert.True(await _store.WarmArchiveDayRowsAsync(TestContext.Current.CancellationToken, new ArchiveReadLimiter(1)) > 0);

    /// <summary>One statement of its own per day, each day in an archive file of its own, and one in the hot table.</summary>
    private async Task SeedDaysApartAsync(bool warm = true)
    {
        foreach (var day in new[] { 10, 12, 14 })
        {
            Run(Simple(Day(day, 6), "Sales", day, day, day, "dbo.P" + day, "select 1 from dbo.T" + day));
            Archive(Day(day + 1));
        }

        Run(Simple(Day(16, 6), "Sales", 16, 16, 16, "dbo.P16", "select 1 from dbo.T16"));
        await _store.CreateArchiveViewsAsync();
        if (warm)
        {
            await WarmAsync();
        }
    }

    private static string[] Modules(ObjectExecutionWindow window) =>
        window.Modules.Select(m => m.ModuleName + " " + m.Executions.ToString(CultureInfo.InvariantCulture)).Order(StringComparer.Ordinal).ToArray();

    private static string[] Names(ObjectReferenceWindow window) =>
        window.References.Select(r => r.ObjectName + " " + r.Executions.ToString(CultureInfo.InvariantCulture)).Order(StringComparer.Ordinal).ToArray();

    private static string CanonNode(JsonNode? node) => node switch
    {
        null => "null",
        JsonArray a => "[" + string.Join(",", a.Select(CanonNode).OrderBy(s => s, StringComparer.Ordinal)) + "]",
        JsonObject o => "{" + string.Join(",", o.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => "\"" + p.Key + "\":" + CanonNode(p.Value))) + "}",
        _ => node.ToJsonString(),
    };

    private static string Canon<T>(T value) => CanonNode(JsonSerializer.SerializeToNode(value, typeof(T)));

    /// <summary>
    /// The store holds what a cut can break: an interval with two starts on two days, one with a snapshot without a start, one without a
    /// first execution time on two days, an id with two texts and a snapshot without text, a text without an id, and another database's
    /// texts that mention the name in one slice only. Day 15 comes from its sums, between days read raw.
    /// </summary>
    [Fact]
    public async Task TheAnswerInSlicesOfOneDay_IsTheAnswerOfOneSlice()
    {
        Run(
            Row(Day(10, 23, 50), Day(10, 23), Day(10, 23, 5), "Sales", 1, 101, 20, "dbo.A", "select 1 from dbo.TA"),
            Row(Day(11, 0, 20), Day(11), Day(10, 23, 5), "Sales", 1, 101, 31, "dbo.A", "select 1 from dbo.TA"),
            Row(Day(10, 5, 20), Day(10, 5), Day(10, 5), "Sales", 2, 102, 5, "dbo.B", "select 1 from dbo.TB"),
            Row(Day(11, 5, 10), null, Day(10, 5), "Sales", 2, 102, 8, "dbo.B", "select 1 from dbo.TB"),
            Row(Day(10, 6, 10), Day(10, 6), null, "Sales", 3, 103, 2, "dbo.C", "select 1 from dbo.TC"),
            Row(Day(12, 6, 10), Day(12, 6), null, "Sales", 3, 103, 4, "dbo.C", "select 1 from dbo.TC"),
            Row(Day(12, 7, 10), Day(12, 7), null, "Sales", 3, 104, 3, "dbo.C", "select 1 from dbo.TC"),
            Simple(Day(10, 7), "Sales", 4, 105, 10, "dbo.D", "select 1 from dbo.TD1"),
            Simple(Day(12, 8), "Sales", 4, 106, 100, "dbo.D", "select 1 from dbo.TD2"),
            Simple(Day(12, 9), "Sales", 4, 107, 1000, "dbo.D", null),
            Simple(Day(15, 7), "Sales", 4, 108, 5, "dbo.D", "select 1 from dbo.TD1"),
            Simple(Day(14, 3), "Sales", 7, 109, 1, "dbo.G", "select 1 from dbo.TG"),
            Simple(Day(15, 3), "Sales", 7, 110, 10, "dbo.G", "select 1 from dbo.TG"),
            Simple(Day(16, 3), "Sales", 7, 111, 100, "dbo.G", "select 1 from dbo.TG"),
            Simple(Day(10, 9), "Sales", null, 112, 2, "Adhoc", null),
            Simple(Day(14, 9), "Sales", null, 113, 3, "Adhoc", null),
            Simple(Day(10, 10), "Other", 5, 114, 7, "Adhoc", "select 1 from Sales.dbo.TE"),
            Simple(Day(12, 10), "Other", 5, 115, 70, "Adhoc", "select 1 from dbo.Elsewhere"),
            Simple(Day(15, 10), "Other", 5, 116, 3, "Adhoc", "select 1 from Sales.dbo.TE"),
            Simple(Day(10, 11), "Other", 6, 117, 1, "Adhoc", "select 1 from Sales.dbo.TF"),
            Simple(Day(12, 11), "Other", 6, 118, 2, "Adhoc", null));
        Archive(Day(12));
        Archive(Day(16));
        await _store.CreateArchiveViewsAsync();
        await ObjectUsageDaySums.BuildAsync(_store, logger: null, maxDays: 100, nowUtc: Day(17, 12), cancellationToken: TestContext.Current.CancellationToken);
        Run(
            "UPDATE object_usage_day_catalog SET usable = false WHERE day <> DATE '2026-03-15'",
            "DELETE FROM object_usage_day_statements WHERE day <> DATE '2026-03-15'",
            "DELETE FROM object_usage_day_modules WHERE day <> DATE '2026-03-15'",
            "DELETE FROM object_usage_day_texts WHERE day <> DATE '2026-03-15'");
        var plan = await _service.PlanObjectUsageDaysAsync(ServerId, WindowStart);
        Assert.Equal(new DateOnly(2026, 3, 15), Assert.Single(plan.SummedDays));

        var holds = 0;
        _service.InObjectUsageHoldForTests = (read, _) => holds += read == Statements ? 1 : 0;
        async Task<(ObjectExecutionWindow Executions, ObjectReferenceWindow References, int Holds)> ReadAsync(string database, LockedConnection? open = null, DateTime? through = null)
        {
            holds = 0;
            var executions = await _service.GetObjectExecutionsAsync(ServerId, database, WindowStart, null, plan, open, through);
            var references = await _service.GetObjectReferencesAsync(ServerId, database, WindowStart, executions, null, null, plan, open, through);
            return (executions, references, holds);
        }

        /* With no kept day rows the cuts are the midnights of the window: days 9 to 14 and 16, and the summed day. */
        var salesByCalendar = await ReadAsync("Sales", through: Day(16, 3, 20));
        var otherByCalendar = await ReadAsync("Other", through: Day(16, 3, 20));
        Assert.Equal(8, salesByCalendar.Holds);

        await WarmAsync();
        var sales = await ReadAsync("Sales");
        var other = await ReadAsync("Other");
        /* Days 10, 11, 12 and 14 of the archive, the hot day with the last of them, and the summed day. */
        Assert.Equal(5, sales.Holds);
        Assert.Equal(["dbo.A 31", "dbo.B 8", "dbo.C 7", "dbo.D 1115", "dbo.G 111"], Modules(sales.Executions));
        Assert.Equal(["TA 31", "TB 8", "TC 7", "TD1 15", "TD2 100", "TE 10", "TF 3", "TG 111"], Names(sales.References));
        Assert.Equal((8L, 2L), (sales.References.Statements, sales.References.StatementsWithoutText));
        Assert.Equal(["Elsewhere 70"], Names(other.References));
        Assert.Equal((3L, 0L), (other.References.Statements, other.References.StatementsWithoutText));

        /* On a caller's connection the read takes the calendar days too, over the archive view. */
        var held = _store.AcquireReadLock();
        var connection = _store.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var open = new LockedConnection(connection, held);
        foreach (var (database, sliced) in new[] { ("Sales", sales), ("Other", other), ("Sales", salesByCalendar), ("Other", otherByCalendar) })
        {
            var onOne = await ReadAsync(database, open, Day(16, 3, 20));
            Assert.Equal(8, onOne.Holds);
            Assert.Equal(Canon(onOne.Executions), Canon(sliced.Executions));
            Assert.Equal(Canon(onOne.References), Canon(sliced.References));
        }
    }

    /// <summary>A writer that finds the lock taken by the first slice has had it when the next hold of the read opens.</summary>
    [Theory]
    [InlineData(Executions, 1)]
    [InlineData(Statements, 0)]
    public async Task AWriterThatWaitsDuringTheFirstSlice_HasTheLockBeforeTheSecondSliceOpens(string slicedRead, int firstSlice)
    {
        await SeedDaysApartAsync();
        _ = await ReadWithAWriterInTheFirstSliceAsync(slicedRead, firstSlice, async () =>
        {
            var executions = await _service.GetObjectExecutionsAsync(ServerId, "Sales", WindowStart);
            return (executions, await _service.GetObjectReferencesAsync(ServerId, "Sales", WindowStart, executions));
        });
    }

    /// <summary>#14220: while the fill of the day rows cannot finish, the read is cut at the midnights of its window, so a writer gets in between.</summary>
    [Theory]
    [InlineData(Executions, 1, 10)]
    [InlineData(Statements, 0, 8)]
    public async Task WithoutDayRows_TheReadIsCutAtMidnights_AndAWriterGetsInBetween(string slicedRead, int firstSlice, int expectedHolds)
    {
        await SeedDaysApartAsync(warm: false);
        var limiter = new ArchiveReadLimiter(1);
        _service.ArchiveReadLimiterForTests = limiter;
        _service.ObjectUsageDayRowsWaitForTests = TimeSpan.FromMilliseconds(50);
        var phases = new ReadPhaseSplit();
        (ObjectExecutionWindow Executions, ObjectReferenceWindow References, int Holds) cold;
        using (await limiter.EnterAsync(TestContext.Current.CancellationToken))
        {
            cold = await ReadWithAWriterInTheFirstSliceAsync(
                slicedRead, firstSlice, () => _service.ReadObjectUsageStatementsAsync(ServerId, "Sales", WindowStart, phases));
        }

        Assert.Equal(expectedHolds, cold.Holds);
        Assert.Matches(@"longest hold \d+ ms", phases.Describe(phases.Total));

        _service.InObjectUsageHoldForTests = null;
        _ = await _store.WarmArchiveDayRowsAsync(TestContext.Current.CancellationToken, limiter);
        Assert.NotNull(_store.ArchiveDayRowsNow());
        var warm = await _service.ReadObjectUsageStatementsAsync(ServerId, "Sales", WindowStart);
        Assert.Equal(Canon(warm.Executions), Canon(cold.Executions));
        Assert.Equal(Canon(warm.References), Canon(cold.References));
    }

    /// <summary>#14220: a call that comes during the fill of the day rows waits for it with no lock held, then reads the slices of the kept rows.</summary>
    [Fact]
    public async Task ACallDuringTheFill_WaitsWithNoLockHeld_ThenReadsWithTheKeptRows()
    {
        await SeedDaysApartAsync(warm: false);
        var limiter = new ArchiveReadLimiter(1);
        _service.ArchiveReadLimiterForTests = limiter;
        _service.ObjectUsageDayRowsWaitForTests = Hang;
        /* The fill lists the files with no lock held, right before it waits for its slot. */
        using var listed = new ManualResetEventSlim(false);
        _store.ArchiveListingForTests = table =>
        {
            listed.Set();
            return _store.ArchiveParquetFiles(table);
        };
        var released = false;
        var holdsBeforeRelease = 0;
        var statementHolds = 0;
        _service.InObjectUsageHoldForTests = (read, _) =>
        {
            holdsBeforeRelease += Volatile.Read(ref released) ? 0 : 1;
            statementHolds += read == Statements ? 1 : 0;
        };

        Task<(ObjectExecutionWindow Executions, ObjectReferenceWindow References)> call;
        using (await limiter.EnterAsync(TestContext.Current.CancellationToken))
        {
            call = Task.Run(() => _service.ReadObjectUsageStatementsAsync(ServerId, "Sales", WindowStart), TestContext.Current.CancellationToken);
            await TestWait.UntilAsync(() => listed.IsSet, "the fill to list the archive", Hang, TestContext.Current.CancellationToken);
            using (_store.AcquireWriteLock(Hang))
            {
                Volatile.Write(ref released, true);
            }
        }

        var (executions, references) = await call.WaitAsync(Hang, TestContext.Current.CancellationToken);
        Assert.Equal(0, holdsBeforeRelease);
        Assert.Equal(3, statementHolds);
        Assert.Equal(["dbo.P10 10", "dbo.P12 12", "dbo.P14 14", "dbo.P16 16"], Modules(executions));
        Assert.Equal(["T10 10", "T12 12", "T14 14", "T16 16"], Names(references));
    }

    /// <summary>Runs <paramref name="readAsync"/> with a writer that asks for the lock during the sliced read's first slice, and checks that it had
    /// the lock before the second one. Holds is the number of the sliced read's holds.</summary>
    private async Task<(ObjectExecutionWindow Executions, ObjectReferenceWindow References, int Holds)> ReadWithAWriterInTheFirstSliceAsync(
        string slicedRead, int firstSlice, Func<Task<(ObjectExecutionWindow, ObjectReferenceWindow)>> readAsync)
    {
        _store.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        _store.NotesNoMeasuredReadHoldForTests = true;
        using var writerHeld = new ManualResetEventSlim(false);
        Exception? writerFailure = null;
        Thread? writer = null;
        bool? heldBeforeSecondSlice = null;
        var holds = 0;
        ObjectExecutionWindow executions;
        ObjectReferenceWindow references;
        _service.InObjectUsageHoldForTests = (read, hold) =>
        {
            holds += read == slicedRead ? 1 : 0;
            if (read == slicedRead && hold == firstSlice)
            {
                writer = new Thread(() =>
                {
                    try
                    {
                        using (_store.AcquireWriteLock(Hang))
                        {
                            writerHeld.Set();
                        }
                    }
                    catch (Exception ex)
                    {
                        writerFailure = ex;
                    }
                }) { IsBackground = true };
                writer.Start();
                Assert.True(SpinWait.SpinUntil(() => _store.PollingWriterCountForTests > 0, Hang), "the writer never asked for the lock");
            }
            else if (read == slicedRead && hold == firstSlice + 1)
            {
                heldBeforeSecondSlice = writerHeld.IsSet;
            }
        };

        var shippedBound = DuckDbInitializer.PollingWriterYieldBoundForTests;
        DuckDbInitializer.PollingWriterYieldBoundForTests = Hang;
        try
        {
            (executions, references) = await readAsync();
            Assert.Equal(["T10 10", "T12 12", "T14 14", "T16 16"], Names(references));
        }
        finally
        {
            DuckDbInitializer.PollingWriterYieldBoundForTests = shippedBound;
            writer?.Join(Hang);
        }

        Assert.Null(writerFailure);
        Assert.True(heldBeforeSecondSlice, "the second slice opened before the waiting writer had the lock");
        return (executions, references, holds);
    }

    /// <summary>During each slice the files of the other days are locked, so a slice that opens one of them fails.</summary>
    [Fact]
    public async Task ASlice_OpensOnlyTheFilesThatCanHoldItsRows()
    {
        await SeedDaysApartAsync();
        var files = new[] { PathOf(Day(11)), PathOf(Day(13)), PathOf(Day(15)) };
        var locked = new List<FileStream>();
        void Unlock()
        {
            locked.ForEach(f => f.Dispose());
            locked.Clear();
        }

        var slicesRead = 0;
        _service.InObjectUsageHoldForTests = (read, hold) =>
        {
            Unlock();
            var slice = read == Executions ? hold - 1 : hold;
            if (slice >= 0 && slice < files.Length)
            {
                slicesRead++;
                locked.AddRange(files.Where((_, i) => i != slice).Select(f => new FileStream(f, FileMode.Open, FileAccess.Read, FileShare.None)));
            }
        };
        try
        {
            var executions = await _service.GetObjectExecutionsAsync(ServerId, "Sales", WindowStart);
            var references = await _service.GetObjectReferencesAsync(ServerId, "Sales", WindowStart, executions);

            Assert.Equal(2 * files.Length, slicesRead);
            Assert.Equal(["dbo.P10 10", "dbo.P12 12", "dbo.P14 14", "dbo.P16 16"], Modules(executions));
            Assert.Equal(["T10 10", "T12 12", "T14 14", "T16 16"], Names(references));
        }
        finally
        {
            Unlock();
        }
    }

    /// <summary>A write that lands after the first slice, in that slice's day, ends the try before the second slice, and the next try has its row once.</summary>
    [Theory]
    [InlineData(Executions, 1)]
    [InlineData(Statements, 0)]
    public async Task AWriteBetweenTwoSlices_StartsTheReadAgain_AndTheAnswerHoldsItOnce(string slicedRead, int firstSlice)
    {
        await SeedDaysApartAsync();
        var opened = new List<int>();
        var landed = false;
        _service.InObjectUsageHoldForTests = (read, hold) =>
        {
            if (read == slicedRead)
            {
                opened.Add(hold);
            }
        };
        _service.BeforeObjectUsageHoldForTests = (read, hold) =>
        {
            if (!landed && read == slicedRead && hold == firstSlice + 1)
            {
                landed = true;
                using (_store.QueryStoreRuns.BeginWrite(ServerId))
                {
                    Run(Simple(Day(10, 8), "Sales", 20, 20, 3, "dbo.Landed", "select 1 from dbo.TLanded"));
                }
            }

            return Task.CompletedTask;
        };

        var (executions, references) = await _service.ReadObjectUsageStatementsAsync(ServerId, "Sales", WindowStart);

        Assert.True(landed);
        /* The first try stops at the write, and the second runs every hold. */
        Assert.Equal(Enumerable.Range(0, firstSlice + 1), opened.Take(firstSlice + 1));
        Assert.Equal(Enumerable.Range(0, opened.Count - firstSlice - 1), opened.Skip(firstSlice + 1));
        Assert.True(opened.Count > firstSlice + 3, "the second try read only " + opened.Count + " holds");
        Assert.Equal(["dbo.Landed 3", "dbo.P10 10", "dbo.P12 12", "dbo.P14 14", "dbo.P16 16"], Modules(executions));
        Assert.Equal(["T10 10", "T12 12", "T14 14", "T16 16", "TLanded 3"], Names(references));
    }
}
