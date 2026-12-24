using System;
using System.Collections.Generic;
using System.Globalization;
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
/// #11246: the plan handle lookup of one bad actor reads the newest hour of collected data first, then the window, then the whole history, each only
/// when the one before found nothing, and answers the row the unbounded lookup answers. The store has three daily archive files and a hot table, on
/// fixed dates so the newest hour never crosses a day.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class PlanHandleLookupTiersTests : IDisposable
{
    private const int ServerId = -112_465;
    private const string ServerName = "plan-handle-tiers";

    /* The newest collected row. Day files: the three days before it. */
    private static readonly DateTime Newest = new(2026, 6, 15, 12, 0, 0, DateTimeKind.Unspecified);

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 1;

    public PlanHandleLookupTiersTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); } catch { /* Best-effort cleanup */ }
    }

    private async Task ExecAsync(string sql, params object[] values)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        foreach (var v in values) cmd.Parameters.Add(new DuckDBParameter { Value = v });
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private Task RowAsync(string hash, string? handle, int? start, int? end, DateTime at) => ExecAsync(@"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle,
     statement_start_offset, statement_end_offset, creation_time, max_dop, delta_execution_count, delta_worker_time,
     delta_elapsed_time, delta_logical_reads, delta_spills, query_text)
VALUES ($1, $2, $3, $4, 'Db', $5, $6, $7, $8, $9, $10, 4, 10, 500000, 1000000, 1000, 0, 'SELECT 1')",
        -_nextId++, at, ServerId, ServerName, hash, hash + "P", (object?)handle ?? DBNull.Value, (object?)start ?? DBNull.Value, (object?)end ?? DBNull.Value, at.AddDays(-30));

    private async Task SeedAsync()
    {
        await _duckDb.InitializeFromTemplateAsync();

        /* A: an old handle three days back, and the newest hour's. B: a handle a day back only, the newest hour's row has none. C: a handle three days
           back only, outside the window. */
        await RowAsync("0xA", "A_OLD", 1, 2, Newest.AddDays(-3));
        await RowAsync("0xB", "B_DAY", 3, 4, Newest.AddDays(-1));
        await RowAsync("0xC", "C_OLD", 5, 6, Newest.AddDays(-3));
        await RowAsync("0xA", "A_NEW", 9, 10, Newest.AddMinutes(-20));
        await RowAsync("0xB", null, null, null, Newest.AddMinutes(-10));
        await RowAsync("0xC", null, null, null, Newest.AddMinutes(-5));

        /* D: a handle only 2 h 30 min before the newest row, which is in the last hour of a window that ends 2 h before it (#11246). */
        await RowAsync("0xD", "D_WIN", 7, 8, Newest.AddHours(-2).AddMinutes(-30));

        /* Each of the three days before the newest row becomes a day file, then leaves the hot table. */
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            for (var d = 3; d >= 1; d--)
            {
                var day = Newest.Date.AddDays(-d);
                var path = Path.Combine(_archiveDir, day.ToString("yyyyMMdd", CultureInfo.InvariantCulture) + "_query_stats.parquet").Replace("\\", "/");
                using var cmd = connection.CreateCommand();
                cmd.CommandText = $"COPY (SELECT * FROM query_stats WHERE collection_time >= TIMESTAMP '{day:yyyy-MM-dd}' AND collection_time < TIMESTAMP '{day.AddDays(1):yyyy-MM-dd}') TO '{path}' ({ParquetCompaction.ArchiveCopyOptions})";
                await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            }
        }

        await ExecAsync($"DELETE FROM query_stats WHERE collection_time < TIMESTAMP '{Newest.Date:yyyy-MM-dd}'");
        await _duckDb.CreateArchiveViewsAsync();
    }

    private const string EmptyPlan =
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4215.2\"><BatchSequence><Batch><Statements/></Batch></BatchSequence></ShowPlanXML>";

    private sealed class RecordingFetcher : IPlanFetcher
    {
        public List<string> Calls { get; } = [];

        public Task<string?> FetchPlanXmlAsync(int serverId, string planHandle, CancellationToken cancellationToken)
        {
            lock (Calls) Calls.Add($"batch {planHandle}");
            return Task.FromResult<string?>(EmptyPlan);
        }

        public Task<string?> FetchStatementPlanXmlAsync(int serverId, string planHandle, int statementStartOffset, int statementEndOffset, CancellationToken cancellationToken)
        {
            lock (Calls) Calls.Add($"statement {planHandle} {statementStartOffset} {statementEndOffset}");
            return Task.FromResult<string?>(EmptyPlan);
        }
    }

    /// <summary>What the lookup of one hash fetched, and the archive files each of its reads opened (a read of the view opens the files its text does not list, so it counts as all of them).</summary>
    private async Task<(string Fetch, List<int> FilesPerRead)> LookUpAsync(string hash, DateTime windowStart, DateTime windowEnd)
    {
        var totalFiles = _duckDb.ArchiveParquetFiles("query_stats").Count;
        var fetcher = new RecordingFetcher();
        var reads = new List<int>();
        var collector = new DrillDownCollector(_duckDb, fetcher)
        {
            OneBadActorReadPerHashForTests = true,
            StatementObserver = (key, sql) =>
            {
                if (key != "plan_handle_lookup") return;
                var listed = System.Text.RegularExpressions.Regex.Matches(sql, @"\.parquet'").Count;
                lock (reads) reads.Add(listed > 0 ? listed : sql.Contains("FROM v_query_stats", StringComparison.Ordinal) ? totalFiles : 0);
            },
        };
        var finding = new AnalysisFinding
        {
            RootFactKey = "BAD_ACTOR_" + hash,
            StoryPath = "BAD_ACTOR_" + hash,
            PathKeys = ["BAD_ACTOR_" + hash],
            Severity = 1.0,
            DatabaseName = "",
        };
        await collector.EnrichFindingsAsync([finding], new AnalysisContext
        {
            ServerId = ServerId, ServerName = ServerName, TimeRangeStart = windowStart, TimeRangeEnd = windowEnd, FamilyParallelism = 4,
        });
        return (fetcher.Calls.SingleOrDefault() ?? "none", reads);
    }

    [Fact]
    public async Task AHashWithAHandleInTheNewestHour_IsAnsweredByTheFirstRead_FromFewerFilesThanTheWindowReads()
    {
        await SeedAsync();
        var window = (Start: Newest.AddHours(-60), End: Newest);

        /* A has an older handle in the oldest day file and its newest in the hot table. The lookup answers the newest. */
        var a = await LookUpAsync("0xA", window.Start, window.End);
        Assert.Equal("statement A_NEW 9 10", a.Fetch);
        Assert.Single(a.FilesPerRead);
        Assert.True(a.FilesPerRead[0] < _duckDb.ArchiveParquetFiles("query_stats").Count, "the first read opened every archive file");

        /* The window reaches all three day files. The first read opens fewer of them. */
        var b = await LookUpAsync("0xB", window.Start, window.End);
        Assert.Equal("statement B_DAY 3 4", b.Fetch);
        Assert.Equal(2, b.FilesPerRead.Count);
        Assert.True(b.FilesPerRead[0] < b.FilesPerRead[1], $"first read {b.FilesPerRead[0]} files, window read {b.FilesPerRead[1]}");
        Assert.Equal(a.FilesPerRead[0], b.FilesPerRead[0]);
    }

    [Fact]
    public async Task AHashWithNoHandleInTheWindow_FallsBackToTheWholeHistory_AndFindsTheSameRowAsBefore()
    {
        await SeedAsync();

        var c = await LookUpAsync("0xC", Newest.AddHours(-30), Newest);
        Assert.Equal("statement C_OLD 5 6", c.Fetch);
        Assert.Equal(3, c.FilesPerRead.Count);

        /* A hash the store never saw has no handle anywhere: three reads, no fetch. */
        var none = await LookUpAsync("0xZ", Newest.AddHours(-30), Newest);
        Assert.Equal("none", none.Fetch);
        Assert.Equal(3, none.FilesPerRead.Count);
    }

    [Fact]
    public async Task AWindowAnchoredInThePast_StillGetsTheNewestHandleOverall()
    {
        await SeedAsync();

        /* as_of: the window ended three days ago, before A's newest row. The plan is fetched live, so the lookup wants the newest handle of all. */
        var a = await LookUpAsync("0xA", Newest.AddDays(-4), Newest.AddDays(-3).AddHours(1));
        Assert.Equal("statement A_NEW 9 10", a.Fetch);
        Assert.Single(a.FilesPerRead);
    }

    /// <summary>
    /// #11246: a window that ends 2 h before the store's newest row, and a hash with a handle only in the window's last hour. The first read starts an
    /// hour before the window end, so it answers. Starting an hour before the store's newest time, it found nothing and the window read ran next.
    /// </summary>
    [Fact]
    public async Task AWindowEndingBeforeTheNewestData_IsAnsweredByTheFirstRead()
    {
        await SeedAsync();

        var d = await LookUpAsync("0xD", Newest.AddHours(-60), Newest.AddHours(-2));
        Assert.Equal("statement D_WIN 7 8", d.Fetch);
        Assert.Single(d.FilesPerRead);
    }

    /// <summary>#11246: a window that ends at the newest data, or after it, reads as before: the first read misses the older handle and the window read finds it.</summary>
    [Fact]
    public async Task AWindowEndingAtTheNewestData_ReadsTheNewestHourFirst_ThenTheWindow()
    {
        await SeedAsync();

        var atNewest = await LookUpAsync("0xD", Newest.AddHours(-60), Newest);
        Assert.Equal("statement D_WIN 7 8", atNewest.Fetch);
        Assert.Equal(2, atNewest.FilesPerRead.Count);

        var afterNewest = await LookUpAsync("0xD", Newest.AddHours(-60), Newest.AddHours(1));
        Assert.Equal("statement D_WIN 7 8", afterNewest.Fetch);
        Assert.Equal(2, afterNewest.FilesPerRead.Count);
    }
}
