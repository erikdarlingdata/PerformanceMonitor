/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #9994: an interactive compare runs its two-window plan regression cost read and its two windows' fact passes at the same time, and a plan
/// pair's two fetches together. Every test holds a step on a gate and waits for the step that must not wait for it, or holds the reply and
/// the facts against the same compare with the steps run one after another. Nothing is timed: each wait's limit is a hang guard only.
/// </summary>
public sealed class CompareOverlapTests : IDisposable
{
    private const string ServerName = "TestServer";
    private const int HoursBack = 4;
    private const int BaselineHoursBack = 28;
    private const string FirstCollector = "CollectObservedCoverageAsync";
    private const string PlanRegressionCollector = "CollectPlanRegressionFactsAsync";
    private const string CollectorAfterPlanRegression = "CollectBadActorFactsAsync";
    private const string LastCollector = "CollectPlanAdvisoryFactsAsync";

    /// <summary>How long a wait may take before the test fails instead of hanging. No test passes or fails by how fast a step is.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(120);

    /// <summary>
    /// The plan fetch allowance a compare in these tests gets. The product's 3 s wall clock would make the number of fetches depend on how
    /// fast the machine runs the steps between a compare's first and its last fetch, and a test that counts fetches must not (#10077).
    /// </summary>
    private static InteractivePlanFetchAllowance Allowance() => new(total: HangGuard);

    /// <summary>
    /// A collector whose plan fetch limits are the hang guard: the product's 5 s for one fetch and 15 s for a pass would end a fetch
    /// a test holds while it checks the fetches started, and count its pair unverified, whenever the machine takes that long to run the
    /// steps between the fetch's start and its release. A fetch's time is a limit of the product and no test passes or fails by it (#10592).
    /// The same holds for a test that compares the fetches started: a latest-plan fetch the limit ended starts no best-plan fetch when the
    /// pair's fetches run in turn, and does when they run together, so the two runs start different plans (#10603).
    /// </summary>
    private static DuckDbFactCollector WithHangGuardFetchLimits(DuckDbFactCollector collector)
    {
        collector.PlanInputFetchTimeoutForTests = HangGuard;
        collector.PlanInputTotalTimeoutForTests = HangGuard;
        return collector;
    }

    /// <summary>The end of the comparison window: the start of the last whole hour before one read of the clock, so every window is anchored and nothing is stored after it.</summary>
    private static readonly DateTime Anchor = HourAgo(DateTime.UtcNow.Ticks);

    /// <summary>The start of the hour before the one <paramref name="nowTicks"/> falls in.</summary>
    private static DateTime HourAgo(long nowTicks) =>
        new DateTime(nowTicks - (nowTicks % TimeSpan.TicksPerHour), DateTimeKind.Unspecified).AddHours(-1);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_9994c_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _duckDb;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private long _nextId = 1;

    public CompareOverlapTests()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        var configDir = Path.Combine(_tempDir, "config");
        Directory.CreateDirectory(configDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);

        /* Windows auth, so AddServer never touches the credential store. The id is the one the MCP tool resolves the name to. */
        _serverManager = new ServerManager(configDir);
        var server = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); } catch { /* best effort */ }
    }

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private string Row(string database, long query, long plan, string hash, long interval, DateTime collected, DateTime lastExec, long execs, double cpu) =>
        $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
     avg_duration_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, interval_start_time_utc, avg_rowcount)
VALUES ({_nextId++}, {Ts(collected)}, {_serverId}, '{ServerName}', '{database}', {query}, {plan}, 'Regular', {Ts(lastExec.AddHours(-1))}, {Ts(lastExec)},
     'SELECT {query} FROM dbo.t{query}', '0xQ{query}', {execs}, {cpu}, {cpu + 20000}, '{hash}', false, 0, {interval}, {Ts(lastExec.AddHours(-1))}, 10)";

    /// <summary>Two intervals of one plan, each collected twice (the newer snapshot holds more executions), starting at <paramref name="from"/>.</summary>
    private IEnumerable<string> Plan(string database, long query, long plan, string hash, long firstInterval, DateTime from, double cpu)
    {
        for (var interval = 0; interval < 2; interval++)
        {
            var lastExec = from.AddMinutes(interval * 10);
            yield return Row(database, query, plan, hash, firstInterval + interval, lastExec.AddMinutes(1), lastExec, 30, cpu);
            yield return Row(database, query, plan, hash, firstInterval + interval, lastExec.AddMinutes(2), lastExec, 60, cpu);
        }
    }

    /// <summary>
    /// Seeds <paramref name="queries"/> queries over three databases, each with a cheap plan five days back and a costly plan that runs
    /// in the baseline window and again in the comparison window, so both windows hold every query as a candidate.
    /// With <paramref name="mixed"/> every second query's costly plan runs in the comparison window only.
    /// </summary>
    private void Seed(int queries, bool mixed = false)
    {
        var statements = new List<string>();
        for (var q = 1; q <= queries; q++)
        {
            var database = "Db" + (q % 3 + 1);
            var cheap = q * 10 + 1;
            var costly = q * 10 + 2;
            statements.AddRange(Plan(database, q, cheap, "0xCHEAP" + cheap, 1, Anchor.AddDays(-5), 20_000));
            if (!mixed || q % 2 != 0) statements.AddRange(Plan(database, q, costly, "0xCOSTLY" + costly, 11, Anchor.AddHours(-27), 200_000 + q * 1_000));
            statements.AddRange(Plan(database, q, costly, "0xCOSTLY" + costly, 21, Anchor.AddHours(-2), 200_000 + q * 1_000));
        }

        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    private static DateTime ComparisonStart => Anchor.AddHours(-HoursBack);
    private static DateTime BaselineStart => Anchor.AddHours(-BaselineHoursBack);
    private static DateTime BaselineEnd => Anchor.AddHours(-BaselineHoursBack + HoursBack);

    private static bool IsBaseline(AnalysisContext context) => context.TimeRangeEnd == BaselineEnd;

    private AnalysisContext ComparisonWindow(InteractivePlanFetchAllowance? allowance) => new()
    {
        ServerId = _serverId,
        ServerName = ServerName,
        TimeRangeStart = ComparisonStart,
        TimeRangeEnd = Anchor,
        InteractiveRead = allowance is not null,
        InteractiveFetches = allowance,
    };

    /// <summary>The two windows' facts of one compare, read as <c>compare_analysis</c> reads them.</summary>
    private async Task<(List<Fact> BaselineFacts, List<Fact> ComparisonFacts)> CompareAsync(AnalysisService service)
    {
        var compared = await service.ComparePeriodsAsync(
            _serverId, ServerName, BaselineStart, BaselineEnd, ComparisonStart, Anchor,
            TestContext.Current.CancellationToken, interactive: true);
        return (compared.BaselineFacts, compared.ComparisonFacts);
    }

    /// <summary>Every figure of every fact in the order the pass returned them, so two lists that print alike are the same facts in the same order.</summary>
    private static List<string> Describe(IEnumerable<Fact> facts) => facts
        .Select(f => string.Create(CultureInfo.InvariantCulture,
            $"{f.Source}/{f.Key} = {f.Value:R}, severity {f.Severity:R}, object {f.ObjectName}, [{string.Join(", ", f.Metadata.OrderBy(m => m.Key, StringComparer.Ordinal).Select(m => string.Create(CultureInfo.InvariantCulture, $"{m.Key}={m.Value:R}")))}]"))
        .ToList();

    private static int? Offenders(IEnumerable<Fact> facts) =>
        (int?)facts.FirstOrDefault(f => f.Key == "PLAN_REGRESSION")?.Metadata["offender_count"];

    /// <summary>
    /// Waits for the work a test started on a thread of its own, so a test that failed while it held a step does not leave that work
    /// reading a store the fixture is disposing. What the work threw is not the test's result: the test's own assertion is.
    /// </summary>
    private static async Task EndAsync(Task running)
    {
        try { await running.WaitAsync(HangGuard); } catch { /* the assertion that failed first is the test's result */ }
    }

    /// <summary>Both caches of the store emptied, so two compares a test holds against each other start from the same state.</summary>
    private void ForgetEarlierReads()
    {
        PlanRegressionCostKeep.For(_duckDb).Clear();
        PlanInputOutcomeCache.For(_duckDb).Clear();
    }

    /// <summary>
    /// A plan source whose every fetch ends after it has returned its task, as a fetch over the network does, so a pair's two fetches can
    /// run together. Every plan is the same plan, one parameter compiled for one value, so every pair compares as the same inputs and stays.
    /// </summary>
    private sealed class GatedPlans : IPlanFetcher, IQueryStorePlanSource
    {
        private const int Watched = 64;
        private readonly TaskCompletionSource[] _started = Enumerable.Range(0, Watched)
            .Select(_ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).ToArray();
        private int _starts;

        /// <summary>The plan ids in the order their fetches started.</summary>
        public ConcurrentQueue<long> Started { get; } = new();

        public int Starts => Volatile.Read(ref _starts);

        /// <summary>When set, each fetch waits for the task it returns for the fetch's number (1 for the first to start).</summary>
        public Func<int, Task>? Hold { get; set; }

        /// <summary>When set, the source has no plan for a fetch whose number it returns true for.</summary>
        public Func<int, bool>? NoPlan { get; set; }

        /// <summary>Ends when the fetch with this number has started.</summary>
        public Task WhenStarted(int number) => _started[number - 1].Task;

        public Task<string?> FetchPlanXmlAsync(int serverId, string planHandle, CancellationToken cancellationToken) =>
            Task.FromResult<string?>(null);

        public Task<string?> FetchStatementPlanXmlAsync(
            int serverId, string planHandle, int statementStartOffset, int statementEndOffset, CancellationToken cancellationToken) =>
            Task.FromResult<string?>(null);

        public async Task<string?> FetchQueryStorePlanXmlAsync(int serverId, string databaseName, long planId, CancellationToken cancellationToken)
        {
            Started.Enqueue(planId);
            var number = Interlocked.Increment(ref _starts);
            if (number <= Watched) _started[number - 1].TrySetResult();
            await Task.Yield();
            if (Hold is not null) await Hold(number).WaitAsync(cancellationToken);
            if (NoPlan?.Invoke(number) == true) return null;
            return "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.1000.6\">"
                + "<BatchSequence><Batch><Statements><StmtSimple StatementText=\"SELECT 1\" StatementType=\"SELECT\"><QueryPlan CachedPlanSize=\"16\">"
                + "<OptimizerStatsUsage><StatisticsInfo Database=\"[Db]\" Schema=\"[dbo]\" Table=\"[t]\" Statistics=\"[ix]\" ModificationCount=\"5\" SamplingPercent=\"100\" LastUpdate=\"2026-01-01T00:00:00.00\" /></OptimizerStatsUsage>"
                + "<ParameterList><ColumnReference Column=\"@p\" ParameterDataType=\"int\" ParameterCompiledValue=\"(1)\" /></ParameterList>"
                + "</QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>";
        }
    }

    [Fact]
    public async Task WithThePairReadHeld_EveryOtherCollectorOfBothWindowsEnds_AndBothWindowsTakeTheirRowsFromTheOneScan()
    {
        Seed(queries: 6);
        var token = TestContext.Current.CancellationToken;
        var keep = PlanRegressionCostKeep.For(_duckDb);
        var service = new AnalysisService(_duckDb);
        var collector = service.CollectorForTests;

        using var pairReadHeld = new ManualResetEventSlim();
        using var open = new ManualResetEventSlim();
        var holds = 0;
        collector.ComparePairReadInFlightForTests = () =>
        {
            if (Interlocked.Increment(ref holds) != 1) return;
            /* A writer gets in while the read is held, as one from a parallel test class can (#10066). Under a store read lock this throws. */
            using (_duckDb.AcquireWriteLock(HangGuard)) { }
            pairReadHeld.Set();
            if (!open.Wait(HangGuard)) throw new TimeoutException("the test never opened the pair read");
        };

        var finished = new ConcurrentQueue<(bool Baseline, string Name)>();
        var lastOfBaseline = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var lastOfComparison = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        collector.CollectorFinishedForTests = (context, name) =>
        {
            finished.Enqueue((IsBaseline(context), name));
            if (name == LastCollector) (IsBaseline(context) ? lastOfBaseline : lastOfComparison).TrySetResult();
        };

        var compare = Task.Run(() => CompareAsync(service), token);
        try
        {
            /* Both windows reach their last collector while the pair read is held before its first statement, holding no store lock. */
            await Task.WhenAll(lastOfBaseline.Task, lastOfComparison.Task).WaitAsync(HangGuard, token);
            Assert.True(pairReadHeld.Wait(HangGuard, token), "the pair read never started");
            Assert.False(compare.IsCompleted);
            Assert.DoesNotContain(finished, f => f.Name == PlanRegressionCollector);
            Assert.Contains((true, CollectorAfterPlanRegression), finished);
            Assert.Contains((false, CollectorAfterPlanRegression), finished);

            open.Set();
            var (baselineFacts, comparisonFacts) = await compare.WaitAsync(HangGuard, token);

            /* One scan served both windows: neither ran a statement of its own while the pair read was in flight or after it. */
            Assert.Equal(6, Offenders(baselineFacts));
            Assert.Equal(6, Offenders(comparisonFacts));
            Assert.Equal(1, service.PlanRegressionCostStatementRunsForTests);
            Assert.Equal(1, keep.StatementRuns);
            Assert.Contains((true, PlanRegressionCollector), finished);
            Assert.Contains((false, PlanRegressionCollector), finished);
        }
        finally
        {
            open.Set();
            await EndAsync(compare);
        }
    }

    [Fact]
    public async Task WithTheBaselineWindowHeld_TheComparisonWindowsOtherCollectorsEnd_AndTheFactsAreThoseOfTheStepsInTurn()
    {
        Seed(queries: 6);
        var token = TestContext.Current.CancellationToken;
        var service = new AnalysisService(_duckDb);

        using var baselineHeld = new ManualResetEventSlim();
        using var open = new ManualResetEventSlim();
        var finished = new ConcurrentQueue<(bool Baseline, string Name)>();
        var lastOfComparison = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        service.CollectorForTests.CollectorFinishedForTests = (context, name) =>
        {
            finished.Enqueue((IsBaseline(context), name));
            if (IsBaseline(context) && name == FirstCollector)
            {
                baselineHeld.Set();
                if (!open.Wait(HangGuard)) throw new TimeoutException("the test never let the baseline window go on");
            }

            if (!IsBaseline(context) && name == LastCollector) lastOfComparison.TrySetResult();
        };

        var compare = Task.Run(() => CompareAsync(service), token);
        (List<Fact> BaselineFacts, List<Fact> ComparisonFacts) overlapped;
        try
        {
            await lastOfComparison.Task.WaitAsync(HangGuard, token);
            Assert.True(baselineHeld.Wait(HangGuard, token), "the baseline window never started");
            Assert.False(compare.IsCompleted);
            Assert.Single(finished, f => f.Baseline);
            /* The comparison window's plan check is the one collector that waits: it follows the baseline window's. */
            Assert.DoesNotContain((false, PlanRegressionCollector), finished);

            open.Set();
            overlapped = await compare.WaitAsync(HangGuard, token);
        }
        finally
        {
            open.Set();
            await EndAsync(compare);
        }

        ForgetEarlierReads();
        var inTurn = await CompareAsync(new AnalysisService(_duckDb) { OverlapsCompareSteps = false });
        Assert.Equal(Describe(inTurn.BaselineFacts), Describe(overlapped.BaselineFacts));
        Assert.Equal(Describe(inTurn.ComparisonFacts), Describe(overlapped.ComparisonFacts));
        Assert.Equal(6, Offenders(overlapped.ComparisonFacts));
    }

    [Fact]
    public async Task WithAPairsLatestPlanFetchHeld_ItsBestPlanFetchStarts_AndTheAllowanceIsWhatFetchesInTurnLeave()
    {
        Seed(queries: 6);
        var token = TestContext.Current.CancellationToken;

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var plans = new GatedPlans { Hold = number => number == 1 ? release.Task : Task.CompletedTask };
        var together = WithHangGuardFetchLimits(
            new DuckDbFactCollector(_duckDb, null, plans, new PlanInputOutcomeCache()) { CostKeep = new PlanRegressionCostKeep() });
        var allowance = Allowance();
        var facts = new List<Fact>();
        var pass = Task.Run(() => together.CollectPlanRegressionFactsAsync(ComparisonWindow(allowance), facts), token);
        try
        {
            /* The first pair's second fetch starts while its first is held. The next pair waits for this one, so two is all that started. */
            await plans.WhenStarted(2).WaitAsync(HangGuard, token);
            Assert.False(pass.IsCompleted);
            Assert.Equal(2, plans.Starts);
            release.TrySetResult();
            await pass.WaitAsync(HangGuard, token);
        }
        finally
        {
            release.TrySetResult();
            await EndAsync(pass);
        }

        var plansInTurn = new GatedPlans();
        var inTurn = WithHangGuardFetchLimits(new DuckDbFactCollector(_duckDb, null, plansInTurn, new PlanInputOutcomeCache())
        {
            CostKeep = new PlanRegressionCostKeep(),
            FetchesPlanPairsInTurnForTests = true,
        });
        var allowanceInTurn = Allowance();
        var factsInTurn = new List<Fact>();
        await inTurn.CollectPlanRegressionFactsAsync(ComparisonWindow(allowanceInTurn), factsInTurn);

        /* Three fetches: the first pair's two, and the second pair's latest plan, whose best plan the allowance no longer reaches. */
        Assert.Equal(3, allowance.Fetches);
        Assert.Equal(0, allowance.Left);
        Assert.Equal((allowanceInTurn.Fetches, allowanceInTurn.Left), (allowance.Fetches, allowance.Left));
        Assert.Equal(plansInTurn.Started.ToArray(), plans.Started.ToArray());
        Assert.Equal(Describe(factsInTurn), Describe(facts));
        Assert.Equal(6, Offenders(facts));
    }

    [Fact]
    public async Task APairWhoseLatestPlanTheSourceDoesNotHave_HasSpentItsBestPlansTurnToo_AndTheCallStillMakesThreeFetches()
    {
        Seed(queries: 6);

        async Task<(int Fetches, int Left, int Asked, double Unverified)> RunAsync(bool inTurn)
        {
            var plans = new GatedPlans { NoPlan = number => number == 1 };
            var collector = WithHangGuardFetchLimits(new DuckDbFactCollector(_duckDb, null, plans, new PlanInputOutcomeCache())
            {
                CostKeep = new PlanRegressionCostKeep(),
                FetchesPlanPairsInTurnForTests = inTurn,
            });
            var allowance = Allowance();
            var facts = new List<Fact>();
            await collector.CollectPlanRegressionFactsAsync(ComparisonWindow(allowance), facts);
            return (allowance.Fetches, allowance.Left, plans.Starts, facts.Single(f => f.Key == "PLAN_REGRESSION").Metadata["inputs_unverified_count"]);
        }

        /* In turn the first pair asks for one plan, so the second pair has two turns and is judged: five of six stay unverified.
           Together the first pair has asked for both of its plans when the source answers, so the second pair has one turn and
           stays unverified on this call: six of six. Either way the call makes its three fetches and no more. */
        Assert.Equal((3, 0, 3, 5d), await RunAsync(inTurn: true));
        Assert.Equal((3, 0, 3, 6d), await RunAsync(inTurn: false));
    }

    [Fact]
    public async Task APassesFetchBudget_IsSpentAsFetchesInTurnSpendIt()
    {
        /* Twelve candidates want 24 plans, and a pass that is not interactive fetches 20: ten pairs are judged and two are not reached. */
        Seed(queries: 12);

        async Task<(long[] Fetched, List<string> Facts)> RunAsync(bool inTurn)
        {
            var plans = new GatedPlans();
            var collector = WithHangGuardFetchLimits(new DuckDbFactCollector(_duckDb, null, plans, new PlanInputOutcomeCache())
            {
                CostKeep = new PlanRegressionCostKeep(),
                FetchesPlanPairsInTurnForTests = inTurn,
            });
            var facts = new List<Fact>();
            await collector.CollectPlanRegressionFactsAsync(ComparisonWindow(allowance: null), facts);
            return (plans.Started.ToArray(), Describe(facts));
        }

        var together = await RunAsync(inTurn: false);
        var reference = await RunAsync(inTurn: true);

        Assert.Equal(DuckDbFactCollector.MaxPlanInputFetches, together.Fetched.Length);
        Assert.Equal(reference.Fetched, together.Fetched);
        Assert.Equal(reference.Facts, together.Facts);
    }

    [Fact]
    public async Task TheSecondWindowsPlanCheck_WaitsForTheFirstWindows_AndFetchesNoPlanTheFirstFetched()
    {
        Seed(queries: 6);
        var token = TestContext.Current.CancellationToken;

        /* Every fetch is held, so the first window's check stops with its first pair's two fetches in flight and one fetch of the
           call's three left. A second window that did not wait would take it for the pair the first window is already judging. */
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var plans = new GatedPlans { Hold = _ => release.Task };
        var service = new AnalysisService(_duckDb, plans) { InteractivePlanFetchTime = HangGuard };
        WithHangGuardFetchLimits(service.CollectorForTests);
        var secondWaits = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        service.CollectorForTests.SecondWindowWaitsForFirstPlanCheckForTests = () => secondWaits.TrySetResult();

        var compare = Task.Run(() => CompareAsync(service), token);
        (List<Fact> BaselineFacts, List<Fact> ComparisonFacts) overlapped;
        try
        {
            var first = await Task.WhenAny(secondWaits.Task, plans.WhenStarted(3)).WaitAsync(HangGuard, token);
            Assert.Same(secondWaits.Task, first);
            await plans.WhenStarted(2).WaitAsync(HangGuard, token);
            Assert.Equal(2, plans.Starts);

            release.TrySetResult();
            overlapped = await compare.WaitAsync(HangGuard, token);
        }
        finally
        {
            release.TrySetResult();
            await EndAsync(compare);
        }

        var fetched = plans.Started.ToArray();
        Assert.Equal(3, fetched.Length);
        Assert.Equal(fetched.Length, fetched.Distinct().Count());

        /* The second window answered the first pair from what the first window judged: the same facts as the steps in turn. */
        ForgetEarlierReads();
        var plansInTurn = new GatedPlans();
        var serviceInTurn = new AnalysisService(_duckDb, plansInTurn) { OverlapsCompareSteps = false, InteractivePlanFetchTime = HangGuard };
        WithHangGuardFetchLimits(serviceInTurn.CollectorForTests).FetchesPlanPairsInTurnForTests = true;
        var inTurn = await CompareAsync(serviceInTurn);
        Assert.Equal(plansInTurn.Started.ToArray(), fetched);
        Assert.Equal(Describe(inTurn.BaselineFacts), Describe(overlapped.BaselineFacts));
        Assert.Equal(Describe(inTurn.ComparisonFacts), Describe(overlapped.ComparisonFacts));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task TheReplyAndTheFacts_AreThoseOfTheStepsRunOneAfterAnother(bool midHour, bool mixed)
    {
        Seed(queries: 8, mixed);
        var token = TestContext.Current.CancellationToken;
        var end = midHour ? Anchor.AddMinutes(-30) : Anchor;
        var asOf = DateTime.SpecifyKind(end, DateTimeKind.Utc).ToString("o");

        async Task<(string Reply, List<string> Baseline, List<string> Comparison, long[] Fetched)> RunAsync(bool overlap)
        {
            var plans = new GatedPlans();
            AnalysisService NewService()
            {
                ForgetEarlierReads();
                var service = new AnalysisService(_duckDb, plans) { OverlapsCompareSteps = overlap, InteractivePlanFetchTime = HangGuard };
                WithHangGuardFetchLimits(service.CollectorForTests).FetchesPlanPairsInTurnForTests = !overlap;
                return service;
            }

            var reply = await McpAnalysisTools.CompareAnalysis(NewService(), _serverManager, null, HoursBack, BaselineHoursBack, asOf, token);
            var compared = await NewService().ComparePeriodsAsync(
                _serverId, ServerName, end.AddHours(-BaselineHoursBack), end.AddHours(-BaselineHoursBack + HoursBack), end.AddHours(-HoursBack), end,
                token, interactive: true);
            return (reply, Describe(compared.BaselineFacts), Describe(compared.ComparisonFacts), plans.Started.ToArray());
        }

        var overlapped = await RunAsync(overlap: true);
        var inTurn = await RunAsync(overlap: false);

        Assert.Equal(inTurn.Reply, overlapped.Reply);
        Assert.Equal(inTurn.Baseline, overlapped.Baseline);
        Assert.Equal(inTurn.Comparison, overlapped.Comparison);
        /* The plan ids as one string, so a failure prints every fetch of both compares: the collection diff stops at the fifth (#10603). */
        Assert.Equal(string.Join(", ", inTurn.Fetched), string.Join(", ", overlapped.Fetched));
        Assert.Contains(overlapped.Comparison, f => f.Contains("PLAN_REGRESSION", StringComparison.Ordinal));
        /* Two compares, three fetches each: the fetches are part of what is compared. */
        Assert.Equal(6, overlapped.Fetched.Length);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AWindowWhosePlanRegressionReadFails_LosesThatFactOnly_AsWithTheStepsInTurn(bool baselineFails)
    {
        Seed(queries: 6);
        var token = TestContext.Current.CancellationToken;
        var asOf = DateTime.SpecifyKind(Anchor, DateTimeKind.Utc).ToString("o");

        async Task<(string Reply, List<string> Baseline, List<string> Comparison)> RunAsync(bool overlap)
        {
            AnalysisService NewService()
            {
                ForgetEarlierReads();
                var service = new AnalysisService(_duckDb) { OverlapsCompareSteps = overlap };
                service.CollectorForTests.BeforePlanRegressionCostReadForTests = context =>
                {
                    if (IsBaseline(context) == baselineFails) throw new InvalidOperationException("a seeded failure of one window's read");
                };
                return service;
            }

            var reply = await McpAnalysisTools.CompareAnalysis(NewService(), _serverManager, null, HoursBack, BaselineHoursBack, asOf, token);
            var compared = await CompareAsync(NewService());
            return (reply, Describe(compared.BaselineFacts), Describe(compared.ComparisonFacts));
        }

        var overlapped = await RunAsync(overlap: true);
        var inTurn = await RunAsync(overlap: false);

        Assert.Equal(inTurn.Reply, overlapped.Reply);
        Assert.Equal(inTurn.Baseline, overlapped.Baseline);
        Assert.Equal(inTurn.Comparison, overlapped.Comparison);
        var failed = baselineFails ? overlapped.Baseline : overlapped.Comparison;
        var read = baselineFails ? overlapped.Comparison : overlapped.Baseline;
        Assert.DoesNotContain(failed, f => f.Contains("PLAN_REGRESSION", StringComparison.Ordinal));
        Assert.Contains(read, f => f.Contains("PLAN_REGRESSION", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ACompareCancelledInOneWindow_IsCancelled_AsWithTheStepsInTurn(bool inBaseline)
    {
        Seed(queries: 6);
        var asOf = DateTime.SpecifyKind(Anchor, DateTimeKind.Utc).ToString("o");

        async Task<string> RunAsync(bool overlap)
        {
            ForgetEarlierReads();
            using var cancel = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            var service = new AnalysisService(_duckDb) { OverlapsCompareSteps = overlap };
            service.CollectorForTests.CollectorFinishedForTests = (context, name) =>
            {
                if (IsBaseline(context) == inBaseline && name == FirstCollector) cancel.Cancel();
            };

            var run = McpAnalysisTools.CompareAnalysis(service, _serverManager, null, HoursBack, BaselineHoursBack, asOf, cancel.Token)
                .WaitAsync(HangGuard, TestContext.Current.CancellationToken);
            var thrown = await Record.ExceptionAsync(() => run);
            return thrown is OperationCanceledException ? "cancelled" : await run;
        }

        var overlapped = await RunAsync(overlap: true);
        var inTurn = await RunAsync(overlap: false);

        Assert.Equal("cancelled", inTurn);
        Assert.Equal(inTurn, overlapped);
    }
}
