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
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11757: the Query Store by Duration grid answer is kept and served again when nothing the read reads has changed. The store is a real temporary
/// DuckDB store with an archive file and hot rows, the clock is moved by hand, and a counter on the grid read says whether it ran. A change is made to
/// exactly one thing the read reads: a hot row, a picked archive file, an interval start at the window's edge, the key, the archive view generation, the
/// hot row count or the query tag state.
/// </summary>
public sealed class QueryStoreKeptAnswerTests : IDisposable
{
    private const int ServerId = 11757;
    private static readonly DateTime Day = new(2026, 11, 12, 0, 0, 0);

    /// <summary>The first read's window end: 30 seconds past the hour, so a window slid by minutes crosses no interval start of an hourly interval.</summary>
    private static readonly DateTime Start = new(2026, 11, 13, 12, 0, 30);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "QsKept_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly List<string> _hotRows = [];
    private DuckDbInitializer? _duckDb;
    private DateTime _now = Start;
    private int _reads;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private static string Ts(DateTime t) => string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'");

    private const string InsertHead =
        "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, " +
        "first_execution_time, last_execution_time, interval_start_time_utc, interval_end_time_utc, runtime_stats_interval_id, query_text, query_hash, " +
        "execution_count, avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, query_plan_hash, is_forced_plan, force_failure_count) VALUES ";

    /// <summary>One row: the id is also the query id, so a returned query id names the row it came from.</summary>
    private static string Row(long id, DateTime intervalStart, DateTime collected) => string.Create(CultureInfo.InvariantCulture,
        $"({id}, {Ts(collected)}, {ServerId}, 'S', 'Sales', {id}, {id}, 'Regular', {Ts(intervalStart.AddMinutes(5))}, {Ts(collected)}, {Ts(intervalStart)}, " +
        $"{Ts(intervalStart.AddHours(1))}, {id}, 'text {id}', '0xH{id}', 10, 1000, {2000 + id}, 10, '0xP{id}', false, 0)");

    private void Exec(string sql)
    {
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private string FilePath(string name) => Path.Combine(_duckDb!.ArchivePath, name + "_query_store_stats.parquet").Replace('\\', '/');

    /// <summary>Writes one archive file named <paramref name="name"/> holding the given rows. The hot rows of the test stand as they were.</summary>
    private void WriteFile(string name, params string[] rows)
    {
        Exec("DELETE FROM query_store_stats");
        Exec(InsertHead + string.Join(", ", rows));
        Exec($"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_stats")}) TO '{FilePath(name)}' ({ParquetCompaction.ArchiveCopyOptions})");
        Exec("DELETE FROM query_store_stats");
        if (_hotRows.Count > 0)
        {
            Exec(InsertHead + string.Join(", ", _hotRows));
        }
    }

    private void Hot(params string[] rows)
    {
        _hotRows.AddRange(rows);
        Exec(InsertHead + string.Join(", ", rows));
    }

    /// <summary>
    /// A store whose window (the 24 hours before <see cref="Start"/>) holds five queries: three in an archive file (intervals at 12:30, 15:00 and 20:00 of the
    /// 12th) and two in the hot table (02:00 and 11:00 of the 13th). The interval at 12:30 sits just inside the window's start.
    /// </summary>
    private async Task SeedAsync()
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "store.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        Directory.CreateDirectory(_duckDb.ArchivePath);

        WriteFile("20261112_2300",
            Row(1, Day.AddHours(15), Day.AddHours(15.5)),
            Row(2, Day.AddHours(20), Day.AddHours(20.5)),
            Row(5, Day.AddHours(12.5), Day.AddHours(12.8)));
        Hot(
            Row(3, Day.AddHours(26), Day.AddHours(26.5)),
            Row(4, Day.AddHours(35), Day.AddHours(35.5)));
        await _duckDb.CreateArchiveViewsAsync();
    }

    private static QueryStoreGridKey KeyFor(int hoursBack = 24, string? tagChoice = null, IReadOnlyList<string>? databases = null, int top = 50) =>
        QueryStoreGridKey.For(ServerId, hoursBack, null, null, tagChoice, databases, top);

    /// <summary>One Refresh's grid read through the keeper, over the clock the test holds. <see cref="_reads"/> counts the reads that ran.</summary>
    private async Task<List<QueryStoreRow>> RefreshAsync(QueryStoreKeptAnswer keeper, QueryStoreGridKey key, IReadOnlyList<string>? databases = null)
    {
        var data = new LocalDataService(_duckDb!);
        var answer = await keeper.ReadAsync(data, key, async asOf =>
        {
            _reads++;
            return await data.GetQueryStoreTopQueriesAsync(ServerId, key.HoursBack, key.Top, key.From, key.To, databases, asOfUtc: asOf, ct: TestContext.Current.CancellationToken);
        }, TestContext.Current.CancellationToken);
        return answer.Rows;
    }

    private static List<string> Shape(List<QueryStoreRow> rows) => rows
        .Select(r => string.Create(CultureInfo.InvariantCulture,
            $"{r.DatabaseName}|{r.QueryId}|{r.PlanId}|{r.QueryHash}|{r.QueryText}|{r.TotalExecutions}|{r.AvgDurationMs}|{r.AvgCpuTimeMs}|{r.LastExecutionTime:O}|{r.FirstExecutionTime:O}"))
        .OrderBy(s => s, StringComparer.Ordinal)
        .ToList();

    [Fact]
    public async Task UnchangedProbes_KeepTheAnswerAtEverySlidWindow_AndItEqualsAFreshReadThere()
    {
        await SeedAsync();
        var keeper = new QueryStoreKeptAnswer(() => _now);
        var key = KeyFor();

        var first = await RefreshAsync(keeper, key);
        Assert.Equal(5, first.Count);
        Assert.Equal(1, _reads);

        foreach (var minutes in new[] { 2, 4, 6 })
        {
            _now = Start.AddMinutes(minutes);
            var kept = await RefreshAsync(keeper, key);
            var fresh = await new LocalDataService(_duckDb!).GetQueryStoreTopQueriesAsync(ServerId, 24, 50, asOfUtc: _now, ct: TestContext.Current.CancellationToken);

            Assert.Equal(1, _reads);
            Assert.Equal(Shape(fresh), Shape(kept));
        }
    }

    [Theory]
    [InlineData("NewHotRow")]
    [InlineData("PickedFileTouched")]
    [InlineData("PickedFileAdded")]
    [InlineData("IntervalStartLeavesTheWindow")]
    [InlineData("DatabaseFilter")]
    [InlineData("WindowWidth")]
    [InlineData("TagChoice")]
    [InlineData("PageSize")]
    [InlineData("HotRowDeleted")]
    [InlineData("ArchiveViewsRebuilt")]
    [InlineData("TagRulesChanged")]
    [InlineData("TagMapBuilt")]
    public async Task AnyOneChangeOfWhatTheReadReads_ReadsAgain(string change)
    {
        await SeedAsync();
        var keeper = new QueryStoreKeptAnswer(() => _now);
        var key = KeyFor();
        await RefreshAsync(keeper, key);

        /* Control: the answer is kept before the change, so a re-read below is the change's doing and not a keeper that kept nothing. */
        _now = Start.AddMinutes(1);
        await RefreshAsync(keeper, key);
        Assert.Equal(1, _reads);

        var nextKey = key;
        IReadOnlyList<string>? databases = null;
        var slide = 2;
        switch (change)
        {
            case "NewHotRow":
                Hot(Row(6, Day.AddHours(36), Day.AddHours(36.002)));
                break;
            case "PickedFileTouched":
                File.SetLastWriteTimeUtc(FilePath("20261112_2300"), DateTime.UtcNow.AddHours(1));
                break;
            case "PickedFileAdded":
                WriteFile("20261113_0100", Row(7, Day.AddHours(30), Day.AddHours(30.5)));
                break;
            case "IntervalStartLeavesTheWindow":
                /* The window's start moves from 12:00:30 to 13:01:30 of the 12th and leaves the interval that started at 12:30. */
                slide = 61;
                break;
            case "DatabaseFilter":
                databases = ["Other"];
                nextKey = KeyFor(databases: databases);
                break;
            case "WindowWidth":
                nextKey = KeyFor(hoursBack: 12);
                break;
            case "TagChoice":
                nextKey = KeyFor(tagChoice: "Billing");
                break;
            case "PageSize":
                nextKey = KeyFor(top: 25);
                break;
            case "HotRowDeleted":
                /* Not the newest hot row: the newest id and time stand, and the row count drops. */
                Exec("DELETE FROM query_store_stats WHERE collection_id = 3");
                break;
            case "ArchiveViewsRebuilt":
                /* What an archive pass and a retention cleanup end with: the generation goes up and no file or hot row of this read changed. */
                await _duckDb!.CreateArchiveViewsAsync();
                break;
            case "TagRulesChanged":
                Exec("INSERT INTO query_tag_state (id) VALUES (1) ON CONFLICT DO NOTHING");
                Exec("UPDATE query_tag_state SET rules_version = rules_version + 1 WHERE id = 1");
                break;
            case "TagMapBuilt":
                Exec("INSERT INTO query_tag_state (id) VALUES (1) ON CONFLICT DO NOTHING");
                Exec("UPDATE query_tag_state SET built_version = built_version + 1 WHERE id = 1");
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(change), change, null);
        }

        _now = Start.AddMinutes(slide);
        await RefreshAsync(keeper, nextKey, databases);

        Assert.Equal(2, _reads);
    }

    /// <summary>
    /// #11796: the window's end edge. A row whose interval starts after the first read's window end (a server whose clock runs ahead, #10959) is stored
    /// before the first Refresh, so the hot probe stands for the whole test. A Refresh whose end stays short of that start keeps the answer, and one whose
    /// end passes it brings the row into the window, so the read runs again although the hot probe, the files and the view generation did not change.
    /// </summary>
    [Fact]
    public async Task IntervalStartEntersTheWindowAtItsEnd_ReadsAgain()
    {
        await SeedAsync();
        /* Collected at 12:00:00 of the 13th, so the row is inside the collection floor and below the first read's end, and its interval starts 90 seconds
           after that end (12:00:30). */
        Hot(Row(6, Start.AddSeconds(90), Start.AddSeconds(-30)));
        var keeper = new QueryStoreKeptAnswer(() => _now);
        var key = KeyFor();
        await RefreshAsync(keeper, key);
        Assert.Equal(1, _reads);

        /* Control: the end moves to 12:01:30, still short of the row's start at 12:02:00, so the answer is kept. */
        _now = Start.AddMinutes(1);
        await RefreshAsync(keeper, key);
        Assert.Equal(1, _reads);

        /* The end moves to 12:02:30 and passes the row's start. */
        _now = Start.AddMinutes(2);
        var entered = await RefreshAsync(keeper, key);

        Assert.Equal(2, _reads);
        Assert.Contains(entered, r => r.QueryId == 6);
    }

    [Fact]
    public async Task ARefreshWithUnchangedProbes_DoesNotCallTheGridRead_AndItsLoadLineHasTheKeptPart()
    {
        await SeedAsync();
        var keeper = new QueryStoreKeptAnswer(() => _now);
        var key = KeyFor();
        var lines = new List<string>();
        var tab = new TabFirstLoad(lines.Add);
        const string loadKey = "tab 2/4";

        async Task<int> LoadAsync() => await tab.RunAsync(loadKey, "Queries > Query Store by Duration", async () =>
        {
            await RefreshAsync(keeper, key);
            TabFirstLoad.RowsHanded();
            return 0;
        });

        await LoadAsync();
        Assert.Equal(1, _reads);
        Assert.DoesNotContain(TabFirstLoad.AnswerKeptPart, Assert.Single(lines), StringComparison.Ordinal);

        tab.Pick(loadKey, LoadStarter.Refresh);
        _now = Start.AddMinutes(2);
        await LoadAsync();

        Assert.Equal(1, _reads);
        Assert.Equal(2, lines.Count);
        Assert.Contains(TabFirstLoad.AnswerKeptPart, lines[1], StringComparison.Ordinal);
    }
}
