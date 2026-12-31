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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12953: the reads under <c>get_object_usage</c> take what they need of the Query Store archive from kept rows (one per file, server,
/// database and day) and open only the files that hold a day they read raw. Each test holds their answers to those of the statements over
/// the archive view, for every window, bound and database.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class ObjectUsageArchiveDayRowsTests : IDisposable
{
    private const int ServerId = 4250;
    private const int OtherServerId = 4251;

    /* The real day: a read without an end is cut at every midnight up to now, so old dates would give hundreds of slices. */
    private static readonly DateTime Today = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified);

    private static readonly string OldFile = FileOf(Today.AddDays(-6), "0100");
    private static readonly string MiddleFile = FileOf(Today.AddDays(-2), "0100");
    private static readonly string NewFile = FileOf(Today.AddDays(-1), "0100");
    private static readonly string NoStartFile = FileOf(Today.AddDays(-1), "0200");

    private static string FileOf(DateTime day, string time) =>
        day.ToString("yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture) + "_" + time + "_query_store_stats.parquet";

    /* The old file ends inside day -6 and the middle file inside day -3, so day -6 is over two files and day -3 is partly hot. */
    private static readonly DateTime OldFileEnd = Today.AddDays(-6).AddHours(8);
    private static readonly DateTime MiddleFileEnd = Today.AddDays(-3).AddHours(8);

    private readonly string _root = Path.Combine(Path.GetTempPath(), "pm-dayrows-" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _store;
    private readonly LocalDataService _service;
    private long _nextId = 1;

    public ObjectUsageArchiveDayRowsTests()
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

    private string PathOf(string file) => Path.Combine(_store.ArchivePath, file);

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

    private static string At(DateTime at) => "TIMESTAMP '" + at.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + "'";

    private string RowSql(int serverId, DateTime at, DateTime? start, string database, long queryId, long? executions, string module) =>
        "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,"
        + " module_name, execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text) VALUES ("
        + $"{_nextId++}, {At(at)}, {serverId}, 'S', '{database}', {queryId}, 1, 'Regular', '{module}', {executions?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "NULL"}, {At(at)}, "
        + $"{(start is { } s ? (long)(s - Today.AddYears(-1)).TotalHours : 0)}, {(start is { } i ? At(i) : "NULL")}, {At(start ?? at)}, 'select {queryId} from Sales.dbo.T{queryId}')";

    /// <summary>Nine days of rows of two servers, some of them collected on the day after their interval started.</summary>
    private void Seed()
    {
        var rows = new List<string>();
        foreach (var server in new[] { ServerId, OtherServerId })
        {
            for (var d = 1; d <= 9; d++)
            {
                var day = Today.AddDays(-d);
                foreach (var hour in new[] { 2, 6, 10, 18, 23 })
                {
                    var start = day.AddHours(hour);
                    rows.Add(RowSql(server, start.AddMinutes(20), start, "Sales", hour, (d * 10) + hour, "dbo.Proc" + hour));
                    rows.Add(RowSql(server, start.AddMinutes(70), start, "Sales", hour, hour == 10 ? null : (d * 10) + hour + 1, "dbo.Proc" + hour));
                }

                rows.Add(RowSql(server, day.AddHours(12), day.AddHours(11), "Other", 40, d, "Adhoc"));
            }
        }

        Run([.. rows]);
    }

    /// <summary>Moves the hot rows collected before <paramref name="before"/> into <paramref name="file"/>.</summary>
    private void Archive(string file, DateTime before) => Run(
        $"COPY (SELECT * FROM query_store_stats WHERE collection_time < {At(before)}) TO '{PathOf(file).Replace("\\", "/")}' (FORMAT parquet)",
        $"DELETE FROM query_store_stats WHERE collection_time < {At(before)}");

    private async Task BuildSumsAsync()
    {
        await _store.CreateArchiveViewsAsync();
        await ObjectUsageDayBuilderTests.BuildAllAsync(_store, Today.AddHours(12));
    }

    /// <summary>The seed over two files and the hot table, the sums built, and day -4 changed since, so it is read raw between summed days.</summary>
    private async Task OpenAsync()
    {
        Seed();
        Archive(OldFile, OldFileEnd);
        Archive(MiddleFile, MiddleFileEnd);
        await BuildSumsAsync();
        Run(RowSql(ServerId, Today.AddDays(-4).AddHours(20), Today.AddDays(-4).AddHours(18), "Sales", 18, 999, "dbo.Proc18"));
    }

    private Task<int> WarmAsync() => _store.WarmArchiveDayRowsAsync(TestContext.Current.CancellationToken, new ArchiveReadLimiter(1));

    private bool HasKeptRows()
    {
        using var held = _store.AcquireReadLock();
        return _store.ArchiveDayRowsNow() is not null;
    }

    private async Task<LockedConnection> OpenLockedAsync()
    {
        var held = _store.AcquireReadLock();
        var connection = _store.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        return new LockedConnection(connection, held);
    }

    private static string CanonNode(JsonNode? node) => node switch
    {
        null => "null",
        JsonArray a => "[" + string.Join(",", a.Select(CanonNode).OrderBy(s => s, StringComparer.Ordinal)) + "]",
        JsonObject o => "{" + string.Join(",", o.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => "\"" + p.Key + "\":" + CanonNode(p.Value))) + "}",
        _ => node.ToJsonString(),
    };

    /// <summary>The value as text with every list in one order: the engine picks the order of the rows.</summary>
    private static string Canon<T>(T value) => CanonNode(JsonSerializer.SerializeToNode(value, typeof(T)));

    /// <summary>One window's executions and references with its plan. On a caller's connection (<paramref name="open"/>) the statements stay over the view.</summary>
    private async Task<string> AnswerAsync(ObjectUsageDayPlan plan, int serverId, string database, DateTime start, DateTime? through, LockedConnection? open)
    {
        var executions = await _service.GetObjectExecutionsAsync(serverId, database, start, null, plan, open, through);
        var references = await _service.GetObjectReferencesAsync(serverId, database, start, executions, null, null, plan, open, through);
        /* The plan holds its summed days in the order the engine returned them. */
        var days = string.Join(",", plan.SummedDays.Order().Select(d => d.ToString("O", System.Globalization.CultureInfo.InvariantCulture)));
        var raw = string.Join(",", plan.RawRanges.Select(r => $"{r.Item1:O}/{r.Item2:O}"));
        return $"{plan.WindowDays} [{days}] [{raw}] " + Canon(executions) + Canon(references);
    }

    /// <summary>One server and database from every day's midnight and from inside every day. <paramref name="widely"/> adds window ends, another database and another server.</summary>
    private static IEnumerable<(int ServerId, string Database, DateTime Start, DateTime? Through)> Windows(bool widely)
    {
        for (var d = 1; d <= 10; d++)
        {
            foreach (var start in new[] { Today.AddDays(-d), Today.AddDays(-d).AddHours(9).AddTicks(7) })
            {
                yield return (ServerId, "Sales", start, null);
                if (!widely)
                {
                    continue;
                }

                yield return (ServerId, "Sales", start, Today);
                yield return (ServerId, "Sales", start, MiddleFileEnd.AddDays(-1));
                yield return (ServerId, "Sales", start, DateTime.MinValue);
                yield return (ServerId, "Other", start, null);
                yield return (ServerId, "Nomatch", start, null);
                yield return (OtherServerId, "Sales", start, null);
            }
        }
    }

    /// <summary>Compares the answers over the view with the service's own. With <paramref name="fromKept"/> the view is dropped before the second ones,
    /// so a statement that falls back to it fails. A plan with <paramref name="tiedDays"/> reads the view itself, so there it goes after the plans.</summary>
    private async Task AssertSameAnswersAsync(bool widely = false, bool fromKept = true, bool tiedDays = false)
    {
        var windows = Windows(widely).ToList();
        var expected = new List<string>();
        foreach (var (serverId, database, start, through) in windows)
        {
            using var open = await OpenLockedAsync();
            expected.Add(await AnswerAsync(await _service.PlanObjectUsageDaysAsync(serverId, start, open), serverId, database, start, through, open));
        }

        if (fromKept && !tiedDays)
        {
            Run("DROP VIEW v_query_store_stats");
        }

        var plans = new List<ObjectUsageDayPlan>();
        foreach (var (serverId, _, start, _) in windows)
        {
            plans.Add(await _service.PlanObjectUsageDaysAsync(serverId, start));
        }

        Assert.Contains(plans, p => p.UsesSums);

        if (fromKept && tiedDays)
        {
            Run("DROP VIEW v_query_store_stats");
        }

        for (var i = 0; i < windows.Count; i++)
        {
            var (serverId, database, start, through) = windows[i];
            var actual = await AnswerAsync(plans[i], serverId, database, start, through, open: null);
            Assert.True(expected[i] == actual, $"server {serverId}, {database}, from {start:o}, through {through:o}:\n{expected[i]}\n{actual}");
        }
    }

    [Fact]
    public async Task WithEveryFileKept_TheAnswersAreTheViews()
    {
        await OpenAsync();
        Assert.False(HasKeptRows());
        Assert.Equal(2, await WarmAsync());
        Assert.True(HasKeptRows());

        var plan = await _service.PlanObjectUsageDaysAsync(ServerId, Today.AddDays(-9));
        Assert.True(plan.UsesSums, "some days must come from the sums, or no file is left out");
        Assert.DoesNotContain(DateOnly.FromDateTime(Today.AddDays(-4)), plan.SummedDays);
        await AssertSameAnswersAsync(widely: true);
    }

    [Fact]
    public async Task ANewFile_SendsTheReadToTheView_UntilTheNextWarmReadsThatFileAlone()
    {
        await OpenAsync();
        await WarmAsync();
        Archive(NewFile, Today.AddDays(-2));
        await _store.CreateArchiveViewsAsync();

        Assert.False(HasKeptRows());
        await AssertSameAnswersAsync(fromKept: false);

        Assert.Equal(1, await WarmAsync());
        Assert.True(HasKeptRows());
        await AssertSameAnswersAsync();
        Assert.Equal(0, await WarmAsync());
    }

    /// <summary>#12993: a fill lists the files again once it has its slot. When that listing fails, the kept rows stay.</summary>
    [Fact]
    public async Task ASecondListingThatFails_KeepsTheRows_AndTheNextWarmReadsTheNewFileAlone()
    {
        await OpenAsync();
        Assert.Equal(2, await WarmAsync());
        Archive(NewFile, Today.AddDays(-2));
        await _store.CreateArchiveViewsAsync();

        var limiter = new ArchiveReadLimiter(1);
        Task<int> fill;
        using (await limiter.EnterAsync(TestContext.Current.CancellationToken))
        {
            /* The fill runs on this thread through its first listing, up to the wait for the held slot. */
            fill = _store.WarmArchiveDayRowsAsync(TestContext.Current.CancellationToken, limiter);
            Assert.False(fill.IsCompleted);
            _store.ArchiveListingForTests = _ => throw new IOException("the folder cannot be listed");
        }

        Assert.Equal(0, await fill);
        _store.ArchiveListingForTests = null;

        Assert.Equal(1, await WarmAsync());
        Assert.True(HasKeptRows());
        await AssertSameAnswersAsync();
    }

    /// <summary>#14220: the fill reads a few files per hold, so a writer that waits during the first hold gets in before the last file is read.</summary>
    [Fact]
    public async Task AWriterThatWaitsDuringTheFill_HasTheLockBeforeEveryFileIsRead()
    {
        var hang = TimeSpan.FromSeconds(60);
        Seed();
        for (var day = Today.AddDays(-9); day < Today; day = day.AddDays(1))
        {
            Archive(FileOf(day, "1200"), day.AddHours(12));
            Archive(FileOf(day, "2359"), day.AddDays(1));
        }

        await BuildSumsAsync();
        _store.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        _store.NotesNoMeasuredReadHoldForTests = true;
        var listings = 0;
        bool? everyFileKept = null;
        Exception? writerFailure = null;
        Thread? writer = null;
        _store.ArchiveListingForTests = table =>
        {
            /* The fill's second listing is the first one under its read lock. */
            if (++listings == 2)
            {
                writer = new Thread(() =>
                {
                    try
                    {
                        using (_store.AcquireWriteLock(hang))
                        {
                            everyFileKept = _store.ArchiveDayRowsNow() is not null;
                        }
                    }
                    catch (Exception ex)
                    {
                        writerFailure = ex;
                    }
                }) { IsBackground = true };
                writer.Start();
                Assert.True(SpinWait.SpinUntil(() => _store.PollingWriterCountForTests > 0, hang), "the writer never asked for the lock");
            }

            return _store.ArchiveParquetFiles(table);
        };

        var shippedBound = DuckDbInitializer.PollingWriterYieldBoundForTests;
        DuckDbInitializer.PollingWriterYieldBoundForTests = hang;
        int read;
        try
        {
            read = await WarmAsync();
            Assert.True(writer!.Join(hang), "the writer never ended");
        }
        finally
        {
            DuckDbInitializer.PollingWriterYieldBoundForTests = shippedBound;
        }

        Assert.Null(writerFailure);
        Assert.Equal(18, read);
        Assert.False(everyFileKept);
        _store.ArchiveListingForTests = null;
        Assert.True(HasKeptRows());
        await AssertSameAnswersAsync();
    }

    [Fact]
    public async Task ARemovedFile_LeavesTheAnswers()
    {
        await OpenAsync();
        await WarmAsync();
        File.Delete(PathOf(OldFile));

        Assert.True(HasKeptRows());
        await AssertSameAnswersAsync();
    }

    [Fact]
    public async Task ARewrittenFileOfTheSameName_IsReadAgain()
    {
        await OpenAsync();
        await WarmAsync();
        var path = PathOf(OldFile).Replace("\\", "/");
        Run($"COPY (SELECT * FROM read_parquet('{path}') WHERE query_id <> 6) TO '{path}.new' (FORMAT parquet)");
        File.Move(path + ".new", path, overwrite: true);
        await _store.CreateArchiveViewsAsync();

        Assert.False(HasKeptRows());
        Assert.Equal(1, await WarmAsync());
        Assert.True(HasKeptRows());
        await AssertSameAnswersAsync();
    }

    [Fact]
    public async Task RowsWithoutAStart_AreInTheAnswers()
    {
        await OpenAsync();
        var hot = Today.AddDays(-3).AddHours(9);
        Run(
            RowSql(ServerId, hot.AddDays(-2), null, "Sales", 70, 5, "dbo.Legacy"),
            RowSql(ServerId, hot.AddDays(-2).AddMinutes(5), null, "Sales", 70, 6, "dbo.Legacy"));
        Archive(NoStartFile, MiddleFileEnd);
        await BuildSumsAsync();
        await WarmAsync();

        Assert.True(HasKeptRows());
        await AssertSameAnswersAsync(tiedDays: true);
    }

    /// <summary>A repaired file can hold the counts as DOUBLE (#5653), which makes them DOUBLE in the read of every file.</summary>
    [Fact]
    public async Task AFileWithDoubleCounts_IsKeptLikeTheOthers()
    {
        await OpenAsync();
        var path = PathOf(OldFile).Replace("\\", "/");
        Run($"COPY (SELECT * REPLACE (CAST(execution_count AS DOUBLE) AS execution_count) FROM read_parquet('{path}')) TO '{path}.new' (FORMAT parquet)");
        File.Move(path + ".new", path, overwrite: true);
        await _store.CreateArchiveViewsAsync();

        Assert.Equal(2, await WarmAsync());
        Assert.True(HasKeptRows());
        await AssertSameAnswersAsync();
    }

    [Fact]
    public async Task WithNoArchive_TheHotTableAnswers()
    {
        Seed();
        await BuildSumsAsync();

        Assert.True(HasKeptRows());
        await AssertSameAnswersAsync();
    }

    [Fact]
    public async Task WithAnEmptyHotTable_TheArchiveAnswers()
    {
        Seed();
        Archive(OldFile, OldFileEnd);
        Archive(MiddleFile, Today.AddDays(1));
        await BuildSumsAsync();
        await WarmAsync();

        Assert.True(HasKeptRows());
        await AssertSameAnswersAsync();
    }

    [Fact]
    public async Task ARowInAFileAndInTheHotTable_CountsAsItDoesInTheView()
    {
        await OpenAsync();
        Run($"INSERT INTO query_store_stats BY NAME SELECT * FROM read_parquet('{PathOf(MiddleFile).Replace("\\", "/")}')");
        await WarmAsync();

        Assert.True(HasKeptRows());
        await AssertSameAnswersAsync();
    }

    [Fact]
    public async Task AFileGoneAfterTheListing_SendsTheReadToTheView()
    {
        await OpenAsync();
        await WarmAsync();
        var listed = _store.ArchiveParquetFiles("query_store_stats");
        _store.ArchiveListingForTests = _ => listed;
        File.Delete(PathOf(MiddleFile));

        Assert.True(HasKeptRows());
        /* The kept rows still tell of the gone file, so only the statements that open it can see that it is gone. */
        var start = Today.AddDays(-5).AddHours(9);
        var expected = await AnswerWithoutPlanAsync(start, overTheView: true);
        Assert.Equal(expected, await AnswerWithoutPlanAsync(start, overTheView: false));
    }

    private async Task<string> AnswerWithoutPlanAsync(DateTime start, bool overTheView)
    {
        using var open = overTheView ? await OpenLockedAsync() : null;
        var executions = await _service.GetObjectExecutionsAsync(ServerId, "Sales", start, null, null, open);
        var references = await _service.GetObjectReferencesAsync(ServerId, "Sales", start, executions, null, null, null, open);
        return Canon(executions) + Canon(references);
    }

    [Fact]
    public async Task AFileTheViewLeavesOut_KeepsTheReadOnTheView()
    {
        await OpenAsync();
        await WarmAsync();
        await File.WriteAllTextAsync(PathOf(NewFile), "not a parquet file", TestContext.Current.CancellationToken);
        await _store.CreateArchiveViewsAsync();

        Assert.Equal(0, await WarmAsync());
        Assert.False(HasKeptRows());
        await AssertSameAnswersAsync(fromKept: false);
    }

    [Fact]
    public async Task MoreRowsThanTheLimit_KeepNone_AndTheViewAnswers()
    {
        await OpenAsync();

        Assert.Equal(0, await _store.WarmArchiveDayRowsAsync(TestContext.Current.CancellationToken, new ArchiveReadLimiter(1), maxRows: 3));
        Assert.False(HasKeptRows());
        await AssertSameAnswersAsync(fromKept: false);
    }

    /// <summary>The old file holds no day of the window, and an exclusive handle on it fails any statement that opens it.</summary>
    [Fact]
    public async Task AFileThatHoldsNoDayOfTheWindow_IsNotOpened()
    {
        await OpenAsync();
        var start = Today.AddDays(-5).AddHours(9);
        await new ArchiveService(_store, _store.ArchivePath).WarmArchiveReadsAsync(TestContext.Current.CancellationToken);
        /* The newest stored time is read over the whole archive once per archive change, so the first read keeps it. */
        var expected = await _service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start);

        using var exclusive = new FileStream(PathOf(OldFile), FileMode.Open, FileAccess.Read, FileShare.None);
        var actual = await _service.ReadObjectUsageStatementsAsync(ServerId, "Sales", start);

        Assert.NotEmpty(actual.Executions.Modules);
        Assert.Equal(Canon(expected.Executions), Canon(actual.Executions));
        Assert.Equal(Canon(expected.References), Canon(actual.References));
    }
}
