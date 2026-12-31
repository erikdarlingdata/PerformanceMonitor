/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10977: the Viewer's PerfCast read carries the plan risks <c>get_headroom_projection</c>'s plan_risk section lists, for the same server
/// at the same as-of over one scratch store, and it parses the plans off the caller's synchronization context (the dispatcher, in the
/// Viewer).
/// </summary>
[Collection("live-postgres")]
public sealed class PerfCastTabPlanRiskLiveTests
{
    private static int BoxId => HeadroomCeilingsReadLiveTests.BoxId;
    private const string BoxServer = HeadroomCeilingsReadLiveTests.BoxServer;
    private static DateTime AsOf => HeadroomCeilingsReadLiveTests.AsOf;
    private const int LookbackDays = 21;

    /// <summary>A Wednesday inside the 21-day lookback, where the candidate rows are collected.</summary>
    private static readonly DateTime Matched = new(2026, 11, 25, 14, 0, 0, DateTimeKind.Utc);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The store: migrated, the server registered, the whole lookback's CPU, and two queries whose stored plan crosses at 1.3x.</summary>
    private static async Task SeedAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        await using (var probe = new NpgsqlCommand("SELECT to_regclass('collect." + TimescaleSupport.PerfmonIntervalBaselineView + "') IS NULL", c))
        {
            if (await probe.ExecuteScalarAsync(ct) is true)
            {
                await DarlingMcpTestData.ExecAsync(c, ct, TimescaleSupport.CreateBaselineFallbackViewSql(TimescaleSupport.PerfmonIntervalBaselineView, TimescaleSupport.CreatePerfmonIntervalBaselineSql));
            }
        }

        await DarlingMcpTestData.RegisterServerAsync(c, BoxId, BoxServer, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", BoxId, BoxServer);
        await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds, query_plan_xml, max_grant_kb)
VALUES (1, $3, $1, $2, 'db', '0xE01', '0xE01', 50000000, 50000000, 10, 3600, $4, 2048),
       (2, $3, $1, $2, 'db', '0xE02', '0xE02', 40000000, 40000000, 10, 3600, $4, 2048)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(Matched.AddMinutes(30)), HeadroomPlanRiskTestData.CrossingPlanXml);
    }

    private static ViewerPerfCastQuery Query() =>
        new(new DarlingServer(BoxId, BoxServer, BoxServer, true, null), AsOf, LookbackDays, 28, 1.0, LevelShiftChoice.Unresolved);

    private static async Task WithStoreAsync(Func<NpgsqlDataSource, ViewerDataService, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the PerfCast plan risk live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await SeedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            await body(postgres, viewer, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task APlanRiskLaterRead_AnswersWhilePlanRiskIsHeld_AndCancelStillReachesIt()
    {
        await WithStoreAsync(async (_, viewer, ct) =>
        {
            var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            viewer.PlanRiskBeforePlansReadOverride = token => held.Task.WaitAsync(token);

            var read = await viewer.ReadPerfCastCpuAsync(Query() with { PlanRiskLater = true }, ct).WaitAsync(TimeSpan.FromSeconds(20), ct);
            Assert.Equal(ViewerPerfCastRead.Data, read.Status);
            Assert.NotNull(read.PendingPlanRisk);
            Assert.False(read.PendingPlanRisk.IsCompleted);
            held.SetResult();
            Assert.Equal(PlanRiskEngine.StatePlanRisk, (await read.PendingPlanRisk).State);

            using var pick = CancellationTokenSource.CreateLinkedTokenSource(ct);
            held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var stopped = await viewer.ReadPerfCastCpuAsync(Query() with { PlanRiskLater = true }, pick.Token);
            await pick.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stopped.PendingPlanRisk!.WaitAsync(TimeSpan.FromSeconds(20), ct));
        });
    }

    [Fact]
    public async Task TheTabsRead_ListsTheQueriesTheToolsPlanRiskSectionLists()
    {
        await WithStoreAsync(async (postgres, viewer, ct) =>
        {
            var tool = JsonDocument.Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(
                    postgres, BoxServer, lookback_days: LookbackDays, as_of: HeadroomCeilingsReadLiveTests.AsOfText, cancellationToken: ct))
                .RootElement.GetProperty("plan_risk");
            Assert.Equal(PlanRiskEngine.StatePlanRisk, tool.GetProperty("state").GetString());
            var toolHashes = tool.GetProperty("queries").EnumerateArray().Select(q => q.GetProperty("query_hash").GetString()!).ToList();
            Assert.Equal(["0xE01", "0xE02"], toolHashes);

            var read = await viewer.ReadPerfCastCpuAsync(Query(), ct);
            Assert.Equal(ViewerPerfCastRead.Data, read.Status);
            Assert.NotNull(read.PlanRisk);
            Assert.Equal(PlanRiskEngine.StatePlanRisk, read.PlanRisk.State);
            var result = Assert.IsType<PlanRiskResult>(read.PlanRisk.Result);
            Assert.Equal(toolHashes, result.Queries.Select(q => q.QueryHash).ToList());
            Assert.Equal(tool.GetProperty("queries").EnumerateArray().Select(q => q.GetProperty("crossing_multiplier").GetDecimal()).ToList(),
                result.Queries.Select(q => q.CrossingMultiplier).ToList());
        });
    }

    /// <summary>#13751: five flagged queries pass the plan risk section's share of an MCP answer. The web page's route lists them all.</summary>
    [Fact]
    public async Task ThePagesRoute_ListsEveryFlaggedQuery_TheToolsAnswerCuts()
    {
        await WithStoreAsync(async (postgres, _, ct) =>
        {
            await using (var connection = await postgres.OpenConnectionAsync(ct))
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds, query_plan_xml, max_grant_kb)
SELECT n, $3, $1, $2, 'db', '0xE0' || n, '0xE0' || n, 30000000 - n, 30000000, 10, 3600, $4, 2048 FROM generate_series(3, 5) AS n",
                    BoxId, BoxServer, DarlingMcpTestData.Naive(Matched.AddMinutes(30)), HeadroomPlanRiskTestData.CrossingPlanXml);
            }

            var tool = JsonDocument.Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(
                    postgres, BoxServer, lookback_days: LookbackDays, include_hours: true, as_of: HeadroomCeilingsReadLiveTests.AsOfText, cancellationToken: ct))
                .RootElement.GetProperty("plan_risk");
            Assert.True(tool.GetProperty("queries_left_off").GetInt32() > 0, "the seed no longer passes the section's share");

            var (status, body) = await FinOpsWebReadParityLiveTests.GetAsync(postgres,
                $"/api/read/get_headroom_projection?server={BoxServer}&lookback_days={LookbackDays}&include_hours=true&as_of={HeadroomCeilingsReadLiveTests.AsOfText}", ct);
            Assert.Equal(200, status);
            var page = JsonDocument.Parse(body).RootElement.GetProperty("plan_risk");
            Assert.Equal(5, page.GetProperty("queries").GetArrayLength());
            Assert.Equal(0, page.GetProperty("queries_left_off").GetInt32());
        });
    }

    [Fact]
    public async Task TheTabsRead_ParsesThePlansOffTheCallersSynchronizationContext()
    {
        await WithStoreAsync(async (_, viewer, ct) =>
        {
            /* The caller's context stands in for the dispatcher: every continuation posted to it runs with it current. A parse that ran
               inline after an await on it would see it current at the seam just before the plans are parsed. */
            var callers = new MarkedContext();
            bool? onCallersContext = null;
            viewer.PlanRiskBeforePlanParseOverride = _ =>
            {
                onCallersContext = SynchronizationContext.Current is MarkedContext;
                return Task.CompletedTask;
            };

            var previous = SynchronizationContext.Current;
            Task<ViewerPerfCastRead> pending;
            SynchronizationContext.SetSynchronizationContext(callers);
            try
            {
                pending = viewer.ReadPerfCastCpuAsync(Query(), ct);
            }
            finally
            {
                SynchronizationContext.SetSynchronizationContext(previous);
            }

            var read = await pending;
            Assert.Equal(PlanRiskEngine.StatePlanRisk, read.PlanRisk?.State);
            Assert.True(callers.Posts > 0, "the read posted no continuation to the caller's context, so the test shows nothing");
            Assert.False(onCallersContext ?? true, "the plan risk read parsed its plans on the caller's synchronization context");
        });
    }

    [Fact]
    public async Task TheTabsPlanRiskRead_RunsBesideTheGuardrailRead_NotAfterIt()
    {
        await WithStoreAsync(async (postgres, viewer, ct) =>
        {
            /* #11075: the guardrail read is held until the plan risk read reaches its plan parse. Read side by side, the plan risk read gets
               there while the guardrail is held, and the guardrail then answers from the store. Read one after the other, the plan risk read
               starts only once the guardrail has answered, so the held guardrail times out and the answer carries no guardrail. */
            var planRiskReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            viewer.PlanRiskBeforePlanParseOverride = _ =>
            {
                planRiskReached.TrySetResult();
                return Task.CompletedTask;
            };
            viewer.GuardrailReadOverride = async (serverId, asOf, token) =>
            {
                await planRiskReached.Task.WaitAsync(TimeSpan.FromSeconds(20), token);
                return await PerfCastGuardrailRead.ReadAsync(postgres, serverId, asOf, PerfCastProjectionCheckRules.DefaultToleranceCpuPoints, 15, token);
            };

            var read = await viewer.ReadPerfCastCpuAsync(Query(), ct);
            Assert.Equal(ViewerPerfCastRead.Data, read.Status);
            Assert.True(planRiskReached.Task.IsCompleted, "the plan risk read never reached its plan parse");
            Assert.DoesNotContain(read.ReadAssumptions ?? [], a => a.Key == ViewerDataService.GuardrailUnavailableKey);
            Assert.NotNull(read.Guardrail);
            Assert.Equal(PlanRiskEngine.StatePlanRisk, read.PlanRisk?.State);
        });
    }

    [Fact]
    public async Task TheTabsCpuAndPlanRiskReads_BothStartBeforeEitherIsReleased_AndThePickEndsAtTheLast()
    {
        await WithStoreAsync(async (_, viewer, ct) =>
        {
            /* #11075: the CPU read is held at its start and the plan risk read before its plan read. Side by side, both reach their hold
               while the other is still held. Released CPU first, the pick's other reads, its engine and its limits judge end on the
               pick's clock, and the pick is still out until the plan risk read is released, and then it answers with both. Read one after
               the other, the plan risk read never starts while the CPU read is held, and a pick that did not wait for the plan risk read
               would end once its other reads were in. */
            var timer = new ViewerLoadTimer();
            var cpuReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var planRiskReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var cpuHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var planRiskHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            viewer.CpuReadBeforeOverride = token =>
            {
                cpuReached.TrySetResult();
                return cpuHeld.Task.WaitAsync(token);
            };
            viewer.PlanRiskBeforePlansReadOverride = token =>
            {
                planRiskReached.TrySetResult();
                return planRiskHeld.Task.WaitAsync(token);
            };

            var pending = viewer.ReadPerfCastCpuAsync(Query() with { Timer = timer }, ct);
            try
            {
                await Task.WhenAll(cpuReached.Task, planRiskReached.Task).WaitAsync(TimeSpan.FromSeconds(20), ct);
            }
            catch (TimeoutException)
            {
                /* The asserts below name the read that never reached its hold. */
            }

            try
            {
                Assert.True(cpuReached.Task.IsCompleted, "the CPU read never started");
                Assert.True(planRiskReached.Task.IsCompleted, "the plan risk read did not start while the CPU read was held");
                Assert.False(pending.IsCompleted);

                cpuHeld.SetResult();
                Assert.True(await PhasesBookedAsync(timer, ["perfcast limits judge", "perfcast server clock read"]),
                    "the pick's limits judge and server clock read did not end while its plan risk read was held: " + string.Join(", ", timer.PhaseNames));

                /* Nothing but the plan risk read is left, so a pick that did not wait for it ends within these turns. */
                for (var turn = 0; turn < 200 && !pending.IsCompleted; turn++)
                {
                    await Task.Yield();
                }

                Assert.False(pending.IsCompleted, "the pick ended while its plan risk read was held");
            }
            finally
            {
                /* A failed assert above still lets the pick end, so no read outlives the test. */
                cpuHeld.TrySetResult();
                planRiskHeld.TrySetResult();
            }

            var read = await pending.WaitAsync(TimeSpan.FromSeconds(20), ct);
            Assert.Equal(ViewerPerfCastRead.Data, read.Status);
            Assert.Equal(PlanRiskEngine.StatePlanRisk, read.PlanRisk?.State);
        });
    }

    /// <summary>Waits until every one of <paramref name="phases"/> is booked on <paramref name="timer"/> (each read is booked once it has
    /// ended), false when they are not all booked within 20 s (a bound on store reads, not a measure).</summary>
    private static async Task<bool> PhasesBookedAsync(ViewerLoadTimer timer, string[] phases)
    {
        for (var check = 0; check < 400; check++)
        {
            var booked = timer.PhaseNames;
            if (phases.All(booked.Contains))
            {
                return true;
            }

            await Task.Delay(50, TestContext.Current.CancellationToken);
        }

        return false;
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task OnAPoolOfN_TheCpuReadOpensNoMoreStatementsThanItHoldsPermitsFor_AndThePickAnswers(int poolSize)
    {
        /* #11404: the CPU read runs hours, counts, properties and load statements, each on a pooled connection. It takes as many gate
           permits as it runs statements at once, the pool's size below 4, so the gate counts every connection it opens. Its first
           statement is held until the four have asked for a slot, and at that moment as many are open as the pool allows, and
           never more through the whole pick. At a pool of 1 the statements run one after another. */
        await WithStoreAsync(async (_, viewer, ct) =>
        {
            viewer.PerfCastPoolSizeOverride = poolSize;
            var counter = new HeadroomSlotCounter(asked: 4, open: poolSize);
            var gaveUp = false;
            DarlingHeadroomReader.TestOnlyStatementPhase.Value = counter.On;
            DarlingHeadroomReader.TestOnlyBeforeRead.Value = async (sql, token) =>
            {
                if (string.Equals(sql, DarlingHeadroomReader.CpuHoursSql, StringComparison.Ordinal))
                {
                    try
                    {
                        await counter.Reached.Task.WaitAsync(TimeSpan.FromSeconds(20), token);
                    }
                    catch (TimeoutException)
                    {
                        gaveUp = true;
                    }
                }
            };

            ViewerPerfCastRead read;
            try
            {
                read = await viewer.ReadPerfCastCpuAsync(Query(), ct);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyStatementPhase.Value = null;
                DarlingHeadroomReader.TestOnlyBeforeRead.Value = null;
            }

            Assert.False(gaveUp, "the CPU read's four statements did not all ask for a slot while its first was held");
            Assert.Equal(ViewerPerfCastRead.Data, read.Status);
            Assert.Equal(poolSize, counter.OpenAtReached);
            Assert.True(counter.MaxOpen <= poolSize, $"{counter.MaxOpen} CPU read statements were open at once on a pool of {poolSize}");
        });
    }

    [Fact]
    public async Task APoolOfTwo_RunsAtMostTwoOfThePicksReadsAtOnce_AndThePickCompletes()
    {
        await WithStoreAsync(async (_, viewer, ct) =>
        {
            /* #11075: the pick's gate is sized for a pool of 2 connections (the seam stands in for the data source's pool, since a viewer
               built on a 2-connection string would publish that pool size to every other test). Every read that gets its permits is held
               on the hook, so when the pick has started its reads, only as many as the pool allows are past the gate: the CPU read, which
               holds both permits for the two statements it runs at once (#11404). Released, the pick runs all five and completes. */
            viewer.PerfCastPoolSizeOverride = 2;
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var permitted = new System.Collections.Concurrent.ConcurrentQueue<string>();
            viewer.PerfCastReadPermittedOverride = (name, token) =>
            {
                permitted.Enqueue(name);
                return release.Task.WaitAsync(token);
            };

            var pending = viewer.ReadPerfCastCpuAsync(Query(), ct);
            Assert.Equal(["perfcast cpu read"], permitted.ToArray());

            release.SetResult();
            var read = await pending;
            Assert.Equal(ViewerPerfCastRead.Data, read.Status);
            Assert.Equal(5, permitted.Count);
            Assert.NotNull(read.Guardrail);
            Assert.Equal(PlanRiskEngine.StatePlanRisk, read.PlanRisk?.State);
        });
    }

    [Fact]
    public async Task OnAPoolOfTwo_AQueuedReadsPhaseStartsAtItsPermit_AndItsWaitIsBookedApart()
    {
        await WithStoreAsync(async (_, viewer, ct) =>
        {
            /* #11075: the CPU read holds the gate's two permits on the hook (#11404: the two statements it runs at once). While it is held,
               only it is on the clock: the queued reads' phases have not started. Released, the queued reads book their gate wait as its
               own phase. */
            viewer.PerfCastPoolSizeOverride = 2;
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            viewer.PerfCastReadPermittedOverride = (_, token) => release.Task.WaitAsync(token);
            var timer = new ViewerLoadTimer(0);

            var pending = viewer.ReadPerfCastCpuAsync(Query() with { Timer = timer }, ct);
            Assert.Equal(["perfcast cpu read"], timer.TrackedNames);

            release.SetResult();
            var read = await pending;
            Assert.Equal(ViewerPerfCastRead.Data, read.Status);
            var line = timer.Finish("PerfCast");
            Assert.NotNull(line);
            Assert.Contains("perfcast sql limits read pool wait ", line, StringComparison.Ordinal);
            Assert.Contains("perfcast server clock read pool wait ", line, StringComparison.Ordinal);
            Assert.DoesNotContain("perfcast cpu read pool wait", line, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task OnAPoolOfOne_ThePlanRiskReadReadsItsSpillsBeforeItsPlans_AndTheSpillsAnswer()
    {
        await WithStoreAsync(async (_, viewer, ct) =>
        {
            /* #11075: with one permit the plan risk read holds one connection, so its spills read runs before its plan read. The spills
               read waits at its start for the plan read to begin, up to 2 s, well inside its own deadline: side by side the plan read
               begins at once, one after the other it cannot begin until the spills are read. */
            viewer.PerfCastPoolSizeOverride = 1;
            var plansBegan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            bool? plansBeganWhileSpillsHeld = null;
            viewer.PlanRiskBeforePlansReadOverride = _ =>
            {
                plansBegan.TrySetResult();
                return Task.CompletedTask;
            };
            viewer.PlanRiskBeforeSpillsReadOverride = async token =>
            {
                try
                {
                    await plansBegan.Task.WaitAsync(TimeSpan.FromSeconds(2), token);
                    plansBeganWhileSpillsHeld = true;
                }
                catch (TimeoutException)
                {
                    plansBeganWhileSpillsHeld = false;
                }
            };

            var read = await viewer.ReadPerfCastCpuAsync(Query(), ct);
            Assert.Equal(ViewerPerfCastRead.Data, read.Status);
            Assert.False(plansBeganWhileSpillsHeld ?? true, "the plan read began while the spills read was held, or the spills read never ran");
            var result = Assert.IsType<PlanRiskResult>(read.PlanRisk?.Result);
            Assert.True(result.SpillsRead);
            Assert.Equal(PlanRiskEngine.StatePlanRisk, read.PlanRisk?.State);
        });
    }

    [Fact]
    public async Task TwoOverlappingPicksOnAPoolOfTwo_RunAtMostTwoReadsAtOnce_AndBothComplete()
    {
        await WithStoreAsync(async (_, viewer, ct) =>
        {
            /* #11075: the gate is the data service's, so a second pick started while the first holds both permits gets none. The first pick's
               CPU read holds both for its two statements (#11404), so it is the only read past the gate. */
            viewer.PerfCastPoolSizeOverride = 2;
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var permitted = new System.Collections.Concurrent.ConcurrentQueue<string>();
            viewer.PerfCastReadPermittedOverride = (name, token) =>
            {
                permitted.Enqueue(name);
                return release.Task.WaitAsync(token);
            };

            var first = viewer.ReadPerfCastCpuAsync(Query(), ct);
            var second = viewer.ReadPerfCastCpuAsync(Query(), ct);
            Assert.Equal(["perfcast cpu read"], permitted.ToArray());

            release.SetResult();
            var reads = await Task.WhenAll(first, second);
            Assert.All(reads, r => Assert.Equal(ViewerPerfCastRead.Data, r.Status));
            Assert.Equal(10, permitted.Count);
        });
    }

    [Fact]
    public async Task TheTabsRead_BooksEachReadTheEngineAndTheLimitsJudge_OnTheQuerysClock()
    {
        await WithStoreAsync(async (_, viewer, ct) =>
        {
            /* #11075: the tab hands its load clock in with the query. The line a slow pick writes names the five store reads, the projection
               engine and the limits judge. The threshold is 0 ms, so the line is written whatever the reads took. */
            var timer = new ViewerLoadTimer(0);
            var read = await viewer.ReadPerfCastCpuAsync(Query() with { Timer = timer }, ct);
            Assert.Equal(ViewerPerfCastRead.Data, read.Status);

            var line = timer.Finish("PerfCast");
            Assert.NotNull(line);
            foreach (var name in new[]
                     {
                         "perfcast cpu read", "perfcast guardrail read", "perfcast sql limits read", "perfcast plan risk read",
                         "perfcast server clock read", "perfcast projection engine", "perfcast limits judge",
                     })
            {
                Assert.Contains(name + " ", line, StringComparison.Ordinal);
            }
        });
    }

    [Fact]
    public async Task TheTabsSpillsRead_TakesHalfTheTabsOwnDeadline_AndPastItKeepsThePlanRisks()
    {
        await WithStoreAsync(async (_, viewer, ct) =>
        {
            /* #11039: the spills read is held until its own token trips. The tab's plan risk deadline is 15 s (no fan-out declared), so the
               spills read's own deadline, half of it rounded up to 8 s, trips first and the assumption names the deadline it took. */
            Assert.Equal(ViewerCommandDeadlines.InteractiveReadSeconds, ViewerCommandDeadlines.CurrentInteractiveReadSeconds);
            var ended = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            viewer.PlanRiskBeforeSpillsReadOverride = async token =>
            {
                try
                {
                    await Task.Delay(Timeout.Infinite, token);
                }
                finally
                {
                    ended.TrySetResult(token.IsCancellationRequested);
                }
            };

            var read = await viewer.ReadPerfCastCpuAsync(Query(), ct);
            Assert.True(ended.Task.IsCompleted, "the held spills read had not ended when the read answered");
            Assert.True(await ended.Task, "the held spills read ended without its token tripping");
            Assert.Equal(PlanRiskEngine.StatePlanRisk, read.PlanRisk?.State);
            var result = Assert.IsType<PlanRiskResult>(read.PlanRisk!.Result);
            Assert.False(result.SpillsRead);
            Assert.Equal(["0xE01", "0xE02"], result.Queries.Select(q => q.QueryHash).ToList());
            var assumption = Assert.Single(result.Assumptions, a => a.Key == "spills_not_read");
            Assert.Equal("The spill read did not finish within its 8 s, so no query's spills are shown and no query is judged on its spills.",
                assumption.Sentence);
        });
    }

    /// <summary>A synchronization context that runs each posted callback on the thread pool with itself current, as a dispatcher runs its
    /// queue with its own context current.</summary>
    private sealed class MarkedContext : SynchronizationContext
    {
        private int _posts;

        public int Posts => Volatile.Read(ref _posts);

        public override void Post(SendOrPostCallback d, object? state)
        {
            Interlocked.Increment(ref _posts);
            ThreadPool.QueueUserWorkItem(_ =>
            {
                var prior = Current;
                SetSynchronizationContext(this);
                try
                {
                    d(state);
                }
                finally
                {
                    SetSynchronizationContext(prior);
                }
            });
        }

        public override void Send(SendOrPostCallback d, object? state) => d(state);

        public override SynchronizationContext CreateCopy() => this;
    }
}
