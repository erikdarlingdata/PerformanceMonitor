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
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11672: a compare's cost read looks up its candidates' query text by id, and reads the archive files whose Parquet footer range of
/// <c>collection_id</c> can hold one of the ids. The file pick is checked on ranges alone, and the read on a real store with hot rows and
/// two archive files: the file the candidates' texts are in, and a file whose ids lie far from every one the candidates use.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class PlanRegressionTextsByIdTests : IDisposable
{
    private const int ServerId = 11672;
    private const string ServerName = "texts-by-id";
    private const string Table = "query_store_stats";

    private static readonly DateTime Now = Whole(DateTime.UtcNow);

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 1_100_000_000_000;
    private long _nextInterval = 1;

    public PlanRegressionTextsByIdTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static DateTime Whole(DateTime t) =>
        DateTime.SpecifyKind(new DateTime(t.Ticks - (t.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private static AnalysisContext Window(DateTime end, CancellationToken token) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = end.AddHours(-1),
        TimeRangeEnd = end,
        CancellationToken = token,
    };

    private async Task SeedPlanAsync(long queryId, long planId, string planHash, long cpuUs, long executions, DateTime lastExecution)
    {
        var id = _nextId++;
        var interval = _nextInterval++;
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $@"INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
     query_plan_hash, is_forced_plan, force_failure_count,
     runtime_stats_interval_id, interval_start_time_utc, replica_role, query_text, avg_rowcount)
VALUES ({id}, {Ts(lastExecution)}, {ServerId}, '{ServerName}', 'Db1', {queryId}, {planId}, 'Regular',
        {Ts(lastExecution.AddMinutes(-30))}, {Ts(lastExecution)}, '0xQH{queryId}', {executions}, {cpuUs}, 2000,
        '{planHash}', false, 0, {interval}, {Ts(lastExecution.AddMinutes(-30))}, NULL, 'SELECT {queryId}', NULL)";
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>
    /// Three queries with two plans each: a cheap plan that ran ten days back and a costly plan that is the latest. The costly plan of two
    /// queries ran nine days back, so its rows (and its text) are in the archive file the pass writes, and the third's ran half an hour back,
    /// so its text is in the hot table. Each of the two also ran its costly plan once half an hour back, in the second window. That row is written
    /// first: a text is read from the plan's highest collection_id, which stays the archived row's.
    /// A second archive file holds the same rows with ids a trillion lower, whose range holds no id a
    /// candidate uses and whose name bounds nothing, so the name cut keeps it.
    /// </summary>
    private async Task SeedAndArchiveAsync()
    {
        var token = TestContext.Current.CancellationToken;
        foreach (var queryId in new[] { 301L, 302L })
        {
            await SeedPlanAsync(queryId, queryId * 10 + 2, "0xCOSTLY" + queryId, 50_000, 1, Now.AddMinutes(-30));
        }

        foreach (var (queryId, costlyAt) in new[] { (301L, Now.AddDays(-9)), (302L, Now.AddDays(-9).AddHours(1)), (303L, Now.AddMinutes(-30)) })
        {
            await SeedPlanAsync(queryId, queryId * 10 + 1, "0xCHEAP" + queryId, 1_000, 50, Now.AddDays(-10));
            await SeedPlanAsync(queryId, queryId * 10 + 2, "0xCOSTLY" + queryId, 50_000, 900, costlyAt);
        }

        var archiver = new ArchiveService(_duckDb, _archiveDir);
        Assert.True(await archiver.ArchiveOldDataAsync(hotDataDays: 7), "the archive pass did not run");
        var real = Assert.Single(_duckDb.ArchiveParquetFiles(Table));

        var lower = Path.Combine(_archiveDir, "imported_" + Table + ".parquet").Replace('\\', '/');
        using (var readLock = _duckDb.AcquireReadLock(token))
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(token);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = $"COPY (SELECT * REPLACE (collection_id - 1000000000000 AS collection_id) FROM read_parquet('{real.Path}')) TO '{lower}' (FORMAT PARQUET)";
            await cmd.ExecuteNonQueryAsync(token);
        }

        Assert.Equal(2, _duckDb.ArchiveParquetFiles(Table).Count);
        await _duckDb.CreateArchiveViewsAsync();
    }

    private sealed record Scans(
        AnalysisContext Context, DuckDbFactCollector.PlanRegressionCostWindow Both,
        DuckDbFactCollector.PlanRegressionCostWindow First, DuckDbFactCollector.PlanRegressionCostWindow Second);

    /// <summary>A compare of the last three hours against the last one: the two windows' scans and the second window's context.</summary>
    private static Scans ScansOf(CancellationToken token)
    {
        var first = DuckDbFactCollector.PlanRegressionCostWindow.Exact(Window(Now.AddHours(-3), token));
        var secondContext = Window(Now, token);
        var second = DuckDbFactCollector.PlanRegressionCostWindow.Exact(secondContext);
        return new Scans(secondContext, new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd), first, second);
    }

    private Task<ArchiveReadPlan> PlanAsync(Scans scans) =>
        _duckDb.PlanArchiveReadAsync(TestContext.Current.CancellationToken, new ArchiveWindow(Table, "last_execution_time", scans.Both.ScanStart, PruneFiles: true));

    private static Task<List<DuckDbFactCollector.WindowedPlanRegression>> ReadAsync(
        DuckDBConnection connection, Scans scans, ArchiveReadPlan plan, PlanRegressionTextLookup? lookup) =>
        DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(
            connection, scans.Context, plan, null, scans.Both, scans.First, scans.Second, textLookup: lookup);

    private static long TempTables(DuckDBConnection connection)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT count(*) FROM duckdb_tables() WHERE temporary";
        return Convert.ToInt64(cmd.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static ArchiveFileStamp Stamp(string name) => new(name, "/archive/" + name, 1, 1);

    [Fact]
    public void TheFilesKept_AreExactlyThoseWithARowGroupHoldingAnId()
    {
        var files = new List<ArchiveFileStamp> { Stamp("below"), Stamp("holds"), Stamp("second-group"), Stamp("between"), Stamp("above") };
        var ranges = new Dictionary<string, IReadOnlyList<IdRange?>>
        {
            ["below"] = new IdRange?[] { new IdRange(1, 99) },
            ["holds"] = new IdRange?[] { new IdRange(100, 199) },
            ["second-group"] = new IdRange?[] { new IdRange(300, 400), new IdRange(500, 500) },
            ["between"] = new IdRange?[] { new IdRange(200, 299), new IdRange(401, 499) },
            ["above"] = new IdRange?[] { new IdRange(501, 700) },
        };

        var kept = ArchiveIdBounds.FilesHoldingAny(files, new long[] { 150, 500 }, f => ranges[f.Name]);

        Assert.Equal(new[] { Stamp("holds"), Stamp("second-group") }, kept);
    }

    [Fact]
    public void AFileWithARowGroupLackingStatistics_OrWithNoRangesKept_IsKept()
    {
        var files = new List<ArchiveFileStamp> { Stamp("one-group-unknown"), Stamp("no-groups"), Stamp("not-read"), Stamp("out-of-range") };
        var ranges = new Dictionary<string, IReadOnlyList<IdRange?>?>
        {
            ["one-group-unknown"] = new IdRange?[] { new IdRange(1, 9), null },
            ["no-groups"] = Array.Empty<IdRange?>(),
            ["not-read"] = null,
            ["out-of-range"] = new IdRange?[] { new IdRange(1, 9) },
        };

        var kept = ArchiveIdBounds.FilesHoldingAny(files, new long[] { 500 }, f => ranges[f.Name]);

        Assert.Equal(new[] { Stamp("one-group-unknown"), Stamp("no-groups"), Stamp("not-read") }, kept);
        Assert.Null(ArchiveIdBounds.Parse("12", null));
        Assert.Null(ArchiveIdBounds.Parse("12", "not a number"));
        Assert.Equal(new IdRange(12, 34), ArchiveIdBounds.Parse("12", "34"));
    }

    [Fact]
    public void NoIds_KeepNoFile()
    {
        var files = new List<ArchiveFileStamp> { Stamp("one-group-unknown"), Stamp("no-groups"), Stamp("not-read"), Stamp("holds") };
        var ranges = new Dictionary<string, IReadOnlyList<IdRange?>?>
        {
            ["one-group-unknown"] = new IdRange?[] { null },
            ["no-groups"] = Array.Empty<IdRange?>(),
            ["not-read"] = null,
            ["holds"] = new IdRange?[] { new IdRange(1, 1_000) },
        };

        Assert.Empty(ArchiveIdBounds.FilesHoldingAny(files, Array.Empty<long>(), f => ranges[f.Name]));
    }

    [Fact]
    public async Task TheTextStepReadsOnlyTheFileHoldingTheCandidatesIds_AndTheRowsAreTheStatementsOwn()
    {
        var token = TestContext.Current.CancellationToken;
        await SeedAndArchiveAsync();
        var scans = ScansOf(token);
        var plan = await PlanAsync(scans);
        var files = plan.CutFilesFor(Table, scans.Both.ScanStart);
        Assert.NotNull(files);
        Assert.Equal(2, files.Count);
        await ArchiveIdBounds.ReadMissingAsync(_duckDb, files, token);
        Assert.All(files, f => Assert.True(ArchiveIdBounds.IsKept(f), f.Name + " has no footer ranges kept"));

        var lookup = new PlanRegressionTextLookup();
        List<DuckDbFactCollector.WindowedPlanRegression> plain, byId;
        long tempBefore, tempAfter;
        using (var readLock = _duckDb.AcquireReadLock(token))
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(token);
            tempBefore = TempTables(connection);
            plain = await ReadAsync(connection, scans, plan, null);
            byId = await ReadAsync(connection, scans, plan, lookup);
            tempAfter = TempTables(connection);
        }

        Assert.NotEmpty(plain);
        Assert.Equal(plain, byId);
        Assert.All(plain, r => Assert.StartsWith("SELECT ", r.Row.Candidate.QueryText));
        Assert.Equal(1, lookup.Holds);
        Assert.Equal(2, lookup.FilesKept);
        Assert.Equal(1, lookup.FilesRead);
        Assert.Equal(plain.Select(r => r.Row.Candidate.QueryId).Distinct().Count(), lookup.Ids);
        Assert.Equal(tempBefore, tempAfter);
    }

    /// <summary>
    /// With the read profile on, the two-step read profiles both of its statements: the candidates step, which does the cost read's
    /// work, under the cost read's name, and the texts tail under its own. Profiling is off again on the connection afterwards.
    /// </summary>
    [Fact]
    public async Task WithTheReadProfileOn_BothStepsOfTheTwoStepReadAreProfiled_EachUnderItsOwnName()
    {
        var token = TestContext.Current.CancellationToken;
        await SeedAndArchiveAsync();
        var scans = ScansOf(token);
        var plan = await PlanAsync(scans);
        await ArchiveIdBounds.ReadMissingAsync(_duckDb, plan.CutFilesFor(Table, scans.Both.ScanStart)!, token);

        var profiles = Path.Combine(_tempDir, "profiles");
        var lookup = new PlanRegressionTextLookup();
        List<DuckDbFactCollector.WindowedPlanRegression> byId;
        using var trail = DuckDbProfileTrail.Begin();
        using (DuckDbReadProfile.ScopeForTests(on: true, profiles))
        using (var readLock = _duckDb.AcquireReadLock(token))
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(token);
            byId = await ReadAsync(connection, scans, plan, lookup);
        }

        Assert.NotEmpty(byId);
        Assert.Equal(1, lookup.Holds);
        var candidates = Assert.Single(Directory.GetFiles(profiles, DuckDbFactCollector.PlanRegressionCostReadName + "-*.json"));
        var texts = Assert.Single(Directory.GetFiles(profiles, DuckDbFactCollector.PlanRegressionTextsReadName + "-*.json"));
        /* The two profiles and the settings file (#11909) are all that is there. */
        Assert.Equal(3, Directory.GetFiles(profiles).Length);
        Assert.True(File.Exists(Path.Combine(profiles, DuckDbReadProfile.SettingsFileName)));
        var named = trail.Describe();
        Assert.Contains(Path.GetFileName(candidates), named);
        Assert.Contains(Path.GetFileName(texts), named);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheTempTable_IsGoneAfterAHoldWhoseTextStepThrowsOrIsCancelled(bool cancelled)
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        await SeedAndArchiveAsync();
        var scans = ScansOf(cts.Token);
        var plan = await PlanAsync(scans);
        await ArchiveIdBounds.ReadMissingAsync(_duckDb, plan.CutFilesFor(Table, scans.Both.ScanStart)!, TestContext.Current.CancellationToken);

        long tempBefore = -1, tempDuring = -1;
        var lookup = new PlanRegressionTextLookup
        {
            AfterCandidatesForTests = held =>
            {
                tempDuring = TempTables(held);
                if (cancelled) cts.Cancel();
                else throw new InvalidOperationException("the text step fails");
            },
        };

        using var readLock = _duckDb.AcquireReadLock(TestContext.Current.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        tempBefore = TempTables(connection);

        var thrown = await Assert.ThrowsAnyAsync<Exception>(() => ReadAsync(connection, scans, plan, lookup));

        Assert.Equal(tempBefore + 1, tempDuring);
        if (!cancelled) Assert.IsType<InvalidOperationException>(thrown);
        Assert.Equal(tempBefore, TempTables(connection));
    }
}
