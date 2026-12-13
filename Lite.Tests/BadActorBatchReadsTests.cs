using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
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
/// #11246: a pass reads the window of the query statistics once for all its bad actors, not twice for each, and every bad actor is told what its
/// own reads told it: the same detail, the same newest plan handle with the offsets of the same row. The store is the field shape: older rows
/// archived to Parquet, the window's rows partly archived and partly hot, a hash that runs in two databases, and hashes with no handle in the window.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class BadActorBatchReadsTests : IDisposable
{
    private const int ServerId = -112_464;
    private const string ServerName = "bad-actor-batch";

    private static readonly DateTime WindowEnd = DateTime.SpecifyKind(
        new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly ArchiveService _archiver;
    private long _nextId = 1;

    public BadActorBatchReadsTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        var archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _archiver = new ArchiveService(_duckDb, archiveDir);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); } catch { /* Best-effort cleanup */ }
    }

    private static AnalysisContext Context() => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = WindowEnd.AddHours(-4),
        TimeRangeEnd = WindowEnd,
        FamilyParallelism = 4,
    };

    private static AnalysisFinding BadActor(string hash, string database) => new()
    {
        RootFactKey = "BAD_ACTOR_" + hash,
        StoryPath = "BAD_ACTOR_" + hash,
        PathKeys = ["BAD_ACTOR_" + hash],
        Severity = 1.0,
        DatabaseName = database,
    };

    private async Task SeedStoreAsync()
    {
        await _duckDb.InitializeFromTemplateAsync();

        /* Archived: A in DbX and C inside the window, B's only handle ten days back. */
        await SeedAsync("0xA", "DbX", "AX0", 10, 20, WindowEnd.AddHours(-3), 500_000);
        await SeedAsync("0xC", "Db", "C0", 30, 40, WindowEnd.AddHours(-3), 500_000);
        await SeedAsync("0xB", "Db", "B0", 50, 60, WindowEnd.AddDays(-10), 500_000);
        Assert.True(await _archiver.ArchiveAllAndResetAsync(), "the reset did not run");

        /* Hot: A's newer rows in both databases (DbY spends more CPU), B's window row carries no handle, D and E, and A's row after the window end. */
        await SeedAsync("0xA", "DbX", "AX1", 11, 21, WindowEnd.AddHours(-1), 500_000);
        await SeedAsync("0xA", "DbY", "AY1", 12, 22, WindowEnd.AddMinutes(-50), 1_500_000);
        await SeedAsync("0xA", "DbX", "AX2", 13, 23, WindowEnd.AddMinutes(30), 500_000);
        await SeedAsync("0xB", "Db", null, null, null, WindowEnd.AddMinutes(-30), 500_000);
        await SeedAsync("0xD", "Db", "D1", 70, 80, WindowEnd.AddMinutes(-20), 500_000);
        await SeedAsync("0xE", "Db", "E1", null, null, WindowEnd.AddMinutes(-10), 500_000);
    }

    private async Task SeedAsync(string hash, string database, string? planHandle, int? start, int? end, DateTime collectionTime, long workerTime)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle,
     statement_start_offset, statement_end_offset, creation_time, max_dop, delta_execution_count, delta_worker_time,
     delta_elapsed_time, delta_logical_reads, delta_spills, query_text)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 4, 10, $12, 1000000, 1000, 0, 'SELECT 1')";
        cmd.Parameters.Add(new DuckDBParameter { Value = -_nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = database });
        cmd.Parameters.Add(new DuckDBParameter { Value = hash });
        cmd.Parameters.Add(new DuckDBParameter { Value = hash + database + "P" });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)planHandle ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)start ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)end ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime.AddDays(-1) });
        cmd.Parameters.Add(new DuckDBParameter { Value = workerTime });
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private const string EmptyPlan =
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4215.2\"><BatchSequence><Batch><Statements/></Batch></BatchSequence></ShowPlanXML>";

    private sealed class RecordingFetcher : IPlanFetcher
    {
        private readonly List<string> _calls = [];
        public List<string> Calls { get { lock (_calls) return _calls.OrderBy(c => c, StringComparer.Ordinal).ToList(); } }

        public Task<string?> FetchPlanXmlAsync(int serverId, string planHandle, CancellationToken cancellationToken)
        {
            lock (_calls) _calls.Add($"batch {planHandle}");
            return Task.FromResult<string?>(EmptyPlan);
        }

        public Task<string?> FetchStatementPlanXmlAsync(int serverId, string planHandle, int statementStartOffset, int statementEndOffset, CancellationToken cancellationToken)
        {
            lock (_calls) _calls.Add($"statement {planHandle} {statementStartOffset} {statementEndOffset}");
            return Task.FromResult<string?>(EmptyPlan);
        }
    }

    private sealed record PassResult(List<string> Details, List<string> Fetches, int DetailStatements, int HandleStatements);

    private async Task<PassResult> RunAsync(int bad, bool perHash, (string, string)[]? pairs = null)
    {
        var all = pairs ?? new[] { ("0xA", "DbX"), ("0xB", "Db"), ("0xC", "Db"), ("0xA", ""), ("0xD", "Db"), ("0xE", "Db") };
        var findings = all.Take(bad).Select(p => BadActor(p.Item1, p.Item2)).ToList();
        var fetcher = new RecordingFetcher();
        var statements = new List<string>();
        var collector = new DrillDownCollector(_duckDb, fetcher)
        {
            StatementObserver = (key, sql) => { lock (statements) statements.Add(key); },
            OneBadActorReadPerHashForTests = perHash,
        };

        await collector.EnrichFindingsAsync(findings, Context());

        var details = findings.Select(f => f.DrillDown is { } d && d.TryGetValue("bad_actor_query", out var q) ? JsonSerializer.Serialize(q) : "none").ToList();
        return new PassResult(details, fetcher.Calls, statements.Count(s => s == "bad_actor_query"), statements.Count(s => s == "plan_handle_lookup"));
    }

    [Fact]
    public async Task TheBadActorsOfAPass_ReadTheWindowOnce_AndEachGetsWhatItsOwnReadsGave()
    {
        await SeedStoreAsync();

        var alone = await RunAsync(6, perHash: true);
        var together = await RunAsync(6, perHash: false);

        /* Each bad actor's detail, and the plan handle with the offsets of the same row, are what its own reads said: A in DbX with its newest row
           past the window's end, A in any database (its detail is the busier DbY's, its handle the newest of either database), B's, which has no handle
           in the window, from ten days back, C's from the archive, and E's, a handle without offsets, fetched as a batch. */
        Assert.Equal(alone.Details, together.Details);
        Assert.Equal(alone.Fetches, together.Fetches);
        Assert.Equal(
            new[] { "batch E1", "statement AX2 13 23", "statement AX2 13 23", "statement B0 50 60", "statement C0 30 40", "statement D1 70 80" }.OrderBy(c => c, StringComparer.Ordinal),
            together.Fetches);
        Assert.Contains("DbY", together.Details[3], StringComparison.Ordinal);

        /* The reads of the window are the same count for six bad actors as for three, and for the per-hash reads they grow with the number. */
        var three = await RunAsync(3, perHash: false);
        Assert.Equal(1, together.DetailStatements);
        Assert.Equal(three.DetailStatements, together.DetailStatements);
        Assert.Equal(three.HandleStatements, together.HandleStatements);
        Assert.True(alone.DetailStatements + alone.HandleStatements > together.DetailStatements + together.HandleStatements + 6);
    }

    [Fact]
    public async Task ARowsTie_IsBrokenTheSameWayEveryRun_ByTheHandleWithinADatabase_AndByTheDatabaseAcrossThem()
    {
        await _duckDb.InitializeFromTemplateAsync();

        /* One collection holds two plans of one hash in DbP and one in DbQ, all at the same time. The larger handle of DbP goes in first, so the
           scan order alone would choose it. The pick is the smaller handle, and with no database named the database that sorts first. */
        var tie = WindowEnd.AddMinutes(-40);
        await SeedAsync("0xT", "DbP", "TP2", 3, 4, tie, 500_000);
        await SeedAsync("0xT", "DbP", "TP1", 1, 2, tie, 500_000);
        await SeedAsync("0xT", "DbQ", "TQ1", 5, 6, tie, 500_000);

        var pairs = new[] { ("0xT", "DbP"), ("0xT", ""), ("0xT", "DbQ") };
        var alone = await RunAsync(3, perHash: false, pairs);

        Assert.Equal(["statement TP1 1 2", "statement TP1 1 2", "statement TQ1 5 6"], alone.Fetches);
        Assert.Equal(1, alone.DetailStatements);

        /* A hash the pass did not read looks its handle up for itself, and a tie takes the same row there (#11246). */
        var fallback = await RunAsync(3, perHash: true, pairs);
        Assert.Equal(alone.Fetches, fallback.Fetches);
    }
}
