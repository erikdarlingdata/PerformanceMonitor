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
/// #11246: an on-demand pass starts the drill-down's one bad actor read as soon as the fact pass has its BAD_ACTOR facts, so the drill-down finds
/// it done. The findings and their drill-downs stay what the pass gave when it read after the fact pass: the early read names the facts' hashes,
/// the whole-history handle lookup stays with the hashes a finding names, and a hash the early read missed, or a read that failed, reads as before.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class BadActorEarlyReadTests : IDisposable
{
    private const int ServerId = -112_466;
    private const string ServerName = "bad-actor-early";

    private static readonly DateTime WindowEnd = DateTime.SpecifyKind(
        new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 1;

    public BadActorEarlyReadTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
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

    /// <summary>A has a handle in the window and DbY is its busier database, B has none there (only one ten days back), C and D have, and E has a handle without offsets.</summary>
    private async Task SeedStoreAsync()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedAsync("0xA", "DbX", "AX1", 11, 21, WindowEnd.AddHours(-1));
        await SeedAsync("0xA", "DbY", "AY1", 12, 22, WindowEnd.AddMinutes(-50), 1_500_000);
        await SeedAsync("0xB", "Db", "B0", 50, 60, WindowEnd.AddDays(-10));
        await SeedAsync("0xB", "Db", null, null, null, WindowEnd.AddMinutes(-30));
        await SeedAsync("0xC", "Db", "C1", 30, 40, WindowEnd.AddHours(-2));
        await SeedAsync("0xD", "Db", "D1", 70, 80, WindowEnd.AddMinutes(-20));
        await SeedAsync("0xE", "Db", "E1", null, null, WindowEnd.AddMinutes(-10));
    }

    private async Task SeedAsync(string hash, string database, string? planHandle, int? start, int? end, DateTime collectionTime, long workerTime = 500_000)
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

    private sealed record PassResult(List<string> Details, List<string> Fetches, List<string> Statements);

    /// <summary>One drill-down of <paramref name="findings"/>. A non-null <paramref name="early"/> starts the early read for those fact pairs first, as the fact pass does.</summary>
    private async Task<PassResult> RunAsync((string, string)[] findings, (string, string)[]? early, Action<string>? onStatement = null)
    {
        var list = findings.Select(p => BadActor(p.Item1, p.Item2)).ToList();
        var fetcher = new RecordingFetcher();
        var statements = new List<string>();
        var collector = new DrillDownCollector(_duckDb, fetcher)
        {
            StatementObserver = (key, sql) =>
            {
                lock (statements) statements.Add(key);
                onStatement?.Invoke(key);
            },
        };
        var context = Context();
        if (early is not null)
            collector.StartBadActorReadEarly(context, early);

        try
        {
            await collector.EnrichFindingsAsync(list, context);
        }
        finally
        {
            await collector.EndBadActorReadEarlyAsync(context);
        }

        var details = list.Select(f => f.DrillDown is { } d && d.TryGetValue("bad_actor_query", out var q) ? JsonSerializer.Serialize(q) : "none").ToList();
        lock (statements)
            return new PassResult(details, fetcher.Calls, statements.ToList());
    }

    private static readonly (string, string)[] AllFacts = [("0xA", "DbX"), ("0xB", "Db"), ("0xC", "Db"), ("0xD", "Db"), ("0xE", "Db")];

    [Fact]
    public async Task EarlyRead_GivesTheFindingsWhatTheLateReadGave_AndLooksUpOnlyTheHashesAFindingNames()
    {
        await SeedStoreAsync();

        /* The facts name five hashes and the findings three. B has no handle in the window and no finding names it, so the early read must not
           look its whole history up. */
        (string, string)[] named = [("0xA", "DbX"), ("0xC", "Db"), ("0xA", "")];
        var late = await RunAsync(named, early: null);
        var early = await RunAsync(named, AllFacts);

        Assert.Equal(late.Details, early.Details);
        Assert.Equal(late.Fetches, early.Fetches);
        Assert.Equal(1, early.Statements.Count(s => s == "bad_actor_query"));
        Assert.Equal(0, early.Statements.Count(s => s == "plan_handle_lookup"));

        /* A finding for B reads its whole-history handle in the drill-down, once, and the fetch is the late read's. */
        (string, string)[] withB = [("0xA", "DbX"), ("0xB", "Db"), ("0xE", "Db")];
        var lateB = await RunAsync(withB, early: null);
        var earlyB = await RunAsync(withB, AllFacts);
        Assert.Equal(lateB.Details, earlyB.Details);
        Assert.Equal(lateB.Fetches, earlyB.Fetches);
        Assert.Contains("statement B0 50 60", earlyB.Fetches);
        Assert.Equal(1, earlyB.Statements.Count(s => s == "bad_actor_query"));
        Assert.Equal(1, earlyB.Statements.Count(s => s == "plan_handle_lookup"));
    }

    [Fact]
    public async Task AFindingWhoseHashTheEarlyReadMissed_ReadsAsItDidBefore()
    {
        await SeedStoreAsync();

        (string, string)[] named = [("0xA", "DbX"), ("0xE", "Db")];
        var late = await RunAsync(named, early: null);
        var early = await RunAsync(named, [("0xA", "DbX"), ("0xC", "Db")]);

        Assert.Equal(late.Details, early.Details);
        Assert.Equal(late.Fetches, early.Fetches);
        Assert.Equal(2, early.Statements.Count(s => s == "bad_actor_query"));
    }

    [Fact]
    public async Task AnEarlyReadThatFailed_LeavesTheDrillDownToReadForItself()
    {
        await SeedStoreAsync();

        (string, string)[] named = [("0xA", "DbX"), ("0xC", "Db")];
        var late = await RunAsync(named, early: null);

        var failedOnce = 0;
        var early = await RunAsync(named, AllFacts, key =>
        {
            if (key == "bad_actor_query" && Interlocked.Increment(ref failedOnce) == 1)
                throw new InvalidOperationException("the early read fails once");
        });

        Assert.Equal(late.Details, early.Details);
        Assert.Equal(late.Fetches, early.Fetches);
        Assert.Equal(2, early.Statements.Count(s => s == "bad_actor_query"));
    }

    [Fact]
    public async Task APassThatEndsWithoutADrillDown_WaitsForTheEarlyReadAndStopsIt()
    {
        await SeedStoreAsync();

        using var reading = new ManualResetEventSlim(false);
        using var release = new ManualResetEventSlim(false);
        var statements = new List<string>();
        var collector = new DrillDownCollector(_duckDb, new RecordingFetcher())
        {
            StatementObserver = (key, sql) =>
            {
                lock (statements) statements.Add(key);
                reading.Set();
                release.Wait();
            },
        };
        var context = Context();
        collector.StartBadActorReadEarly(context, AllFacts);
        reading.Wait();

        /* The pass ends here with no findings. The read is inside its first statement, so ending the pass waits for it. */
        var ending = collector.EndBadActorReadEarlyAsync(context);
        await Task.Delay(100, TestContext.Current.CancellationToken);
        Assert.False(ending.IsCompleted, "the pass ended while its read was still running");

        release.Set();
        await ending;

        /* The read was cancelled before the pass's next statement. */
        lock (statements)
            Assert.Equal(["bad_actor_query"], statements);
    }
}

/// <summary>
/// #11246: the fact collector tells an on-demand pass the hashes of its BAD_ACTOR facts while other families are still running, and tells the
/// scheduled pass nothing.
/// </summary>
public sealed class BadActorFactsFoundTests : IClassFixture<SharedDuckDbFixture>
{
    private readonly DuckDbInitializer _duckDb;

    public BadActorFactsFoundTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    private static AnalysisContext Window(int familyParallelism) => new()
    {
        ServerId = TestDataSeeder.TestServerId,
        ServerName = TestDataSeeder.TestServerName,
        TimeRangeStart = TestDataSeeder.TestPeriodStart,
        TimeRangeEnd = TestDataSeeder.TestPeriodEnd,
        AsOfUtc = TestDataSeeder.TestPeriodEnd,
        WindowEndsAtClock = false,
        FamilyParallelism = familyParallelism,
    };

    [Fact(Timeout = 300_000)]
    public async Task AnOnDemandPass_NamesItsBadActorsBeforePlanRegressionEnds()
    {
        using (var seeder = new TestDataSeeder(_duckDb))
            await seeder.SeedEverythingOnFireServerAsync();

        var context = Window(DuckDbFactCollector.MaxFamilyParallelism);
        var named = new List<(string Hash, string Database)>();
        using var told = new ManualResetEventSlim(false);
        context.BadActorFactsFound = pairs =>
        {
            lock (named) named.AddRange(pairs);
            told.Set();
        };
        var collector = new DuckDbFactCollector(_duckDb)
        {
            /* Plan regression is held until the bad actors are named, so a pass that names them after its families end waits here for good. */
            CollectorStartedForTests = (_, name) =>
            {
                if (name == "CollectPlanRegressionFactsAsync")
                    told.Wait(TestContext.Current.CancellationToken);
            },
        };

        var facts = await collector.CollectFactsAsync(context);
        var badActors = facts.Where(f => f.Source == "bad_actor").ToList();
        Assert.NotEmpty(badActors);
        lock (named)
            Assert.Equal(
                badActors.Select(f => (f.Key["BAD_ACTOR_".Length..], f.DatabaseName ?? "")).OrderBy(p => p.Item1, StringComparer.Ordinal).ToList(),
                named.OrderBy(p => p.Hash, StringComparer.Ordinal).ToList());
    }

    [Fact]
    public async Task TheSerialPass_NamesNothing()
    {
        using (var seeder = new TestDataSeeder(_duckDb))
            await seeder.SeedEverythingOnFireServerAsync();

        var context = Window(1);
        var called = 0;
        context.BadActorFactsFound = _ => Interlocked.Increment(ref called);

        var facts = await new DuckDbFactCollector(_duckDb).CollectFactsAsync(context);

        Assert.Contains(facts, f => f.Source == "bad_actor");
        Assert.Equal(0, called);
    }
}

/// <summary>
/// #11246: a whole on-demand pass over a seeded store gives the same findings and drill-downs with the early read as without it. With
/// PM_TIMING_HARNESS=1 it also times the two, alternating, and writes the medians to the test output. No assertion reads a time.
/// </summary>
[Collection("timing")]
public sealed class BadActorEarlyReadPassTests : IClassFixture<SharedDuckDbFixture>
{
    private readonly DuckDbInitializer _duckDb;

    public BadActorEarlyReadPassTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    private async Task<string> PassAsync(bool early)
    {
        var service = new AnalysisService(_duckDb, new PlanFetcherStub()) { MinimumDataHours = 0, BadActorReadEarly = early };
        var hours = (int)Math.Ceiling((TestDataSeeder.TestPeriodEnd - TestDataSeeder.TestPeriodStart).TotalHours);
        var findings = await service.AnalyzeAsync(
            TestDataSeeder.TestServerId, TestDataSeeder.TestServerName, hours, TestContext.Current.CancellationToken,
            TestDataSeeder.TestPeriodEnd, onDemand: true);
        return string.Join("\n", findings.OrderBy(f => f.RootFactKey, StringComparer.Ordinal).Select(f => f.RootFactKey + "|" + f.Severity.ToString("R", System.Globalization.CultureInfo.InvariantCulture) + "|" +
            /* The drill-down's keys in order, and the bad actor's block whole. The other blocks hold times read from the clock. */
            string.Join(",", (IEnumerable<string>?)f.DrillDown?.Keys ?? []) + "|" +
            (f.DrillDown is { } d && d.TryGetValue("bad_actor_query", out var q) ? JsonSerializer.Serialize(q) : "none")));
    }

    private sealed class PlanFetcherStub : IPlanFetcher
    {
        public Task<string?> FetchPlanXmlAsync(int serverId, string planHandle, CancellationToken cancellationToken) => Task.FromResult<string?>(null);

        public Task<string?> FetchStatementPlanXmlAsync(int serverId, string planHandle, int statementStartOffset, int statementEndOffset, CancellationToken cancellationToken) =>
            Task.FromResult<string?>(null);
    }

    [Fact(Timeout = 600_000)]
    public async Task AnOnDemandPass_AnswersTheSameWithTheEarlyRead_AsWithout()
    {
        TestContext.Current.CancellationToken.ThrowIfCancellationRequested();
        using (var seeder = new TestDataSeeder(_duckDb))
            await seeder.SeedEverythingOnFireServerAsync();

        /* Six hashes that each ran a few hundred times at two seconds of CPU a run, so the pass has bad actors a finding names. */
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle,
     statement_start_offset, statement_end_offset, creation_time, max_dop, delta_execution_count, delta_worker_time,
     delta_elapsed_time, delta_logical_reads, delta_spills, query_text)
SELECT -900000000 - (h * 100 + m), $1 - to_minutes(m * 10 + 5), $2, $3, 'Db' || (h % 2), '0xH' || h, '0xP' || h,
       CASE WHEN h < 4 THEN '0xHANDLE' || h END, 0, 100, $1 - to_days(3), 4, 100, 200000000 + h * 20000000, 300000000, 900000, 0, 'SELECT ' || h
FROM range(0, 6) AS hh(h) CROSS JOIN range(0, 12) AS mm(m)";
            cmd.Parameters.Add(new DuckDBParameter { Value = TestDataSeeder.TestPeriodEnd });
            cmd.Parameters.Add(new DuckDBParameter { Value = TestDataSeeder.TestServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = TestDataSeeder.TestServerName });
            await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        var without = await PassAsync(early: false);
        var with = await PassAsync(early: true);

        Assert.Contains("bad_actor_query", without, StringComparison.Ordinal);
        Assert.Equal(without, with);

        if (Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") != "1")
            return;

        var old = new List<double>();
        var now = new List<double>();
        for (var i = 0; i < 9; i++)
        {
            var t = System.Diagnostics.Stopwatch.GetTimestamp();
            await PassAsync(early: false);
            old.Add(System.Diagnostics.Stopwatch.GetElapsedTime(t).TotalMilliseconds);
            t = System.Diagnostics.Stopwatch.GetTimestamp();
            await PassAsync(early: true);
            now.Add(System.Diagnostics.Stopwatch.GetElapsedTime(t).TotalMilliseconds);
        }

        old.Sort();
        now.Sort();
        var line = $"BAD_ACTOR_EARLY_TIMING old median {old[4]:F0} ms (range {old[0]:F0}-{old[^1]:F0}), early median {now[4]:F0} ms (range {now[0]:F0}-{now[^1]:F0})";
        TestContext.Current.SendDiagnosticMessage(line);
        Console.WriteLine("KEEP: " + line);
    }
}
