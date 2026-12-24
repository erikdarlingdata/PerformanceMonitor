/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11777: <c>backtest_custom_alert_rule</c> reads a server's steps in sets (one round trip per set of up to
/// <see cref="CustomAlertBacktest.MaxSetSteps"/> steps) instead of one round trip per step. The pure half: the loop's caps and its fallback to the
/// single reads. The live half: the same answer as the single reads on a seeded store, in far fewer statements.
/// </summary>
/* #1776 own-store: the live test mints its own scratch store database through ScratchPostgres. */
public sealed class CustomAlertBacktestSetTests
{
    private const string DefinitionJson =
        "{\"metric\":{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"hours\":0.25}," +
        "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":25,\"criticalThreshold\":40}," +
        "\"hysteresis\":{\"breachSamples\":2,\"clearSamples\":3}," +
        "\"scope\":{\"mode\":\"all\"}}";

    private static readonly DateTime End = new(2026, 10, 1, 12, 0, 0, DateTimeKind.Utc);

    private static CustomAlertRuleDefinition Definition()
    {
        var (definition, error) = CustomAlertRuleDefinition.TryParse(DefinitionJson);
        Assert.True(definition is not null, error);
        return definition!;
    }

    private static CustomAlertBacktest.ServerReplay[] Servers(params string[] names) =>
        names.Select((name, i) => new CustomAlertBacktest.ServerReplay(
            Definition(), new CustomAlertBacktest.Target(i + 1, name, name), TimeSpan.FromMinutes(5),
            CustomAlertBacktest.StepTimes(End, TimeSpan.FromHours(24), TimeSpan.FromMinutes(5)))).ToArray();

    // A value that rises and falls with the step, and is absent every seventh step, so the replay fires, clears and freezes.
    private static double? ValueAt(DateTime at)
    {
        var n = (int)((End - at).TotalMinutes / 5);
        return n % 7 == 0 ? null : (n / 20) % 2 == 0 ? 10 : 45;
    }

    private static readonly CustomAlertBacktest.SampleSet AnswerEverything = (_, steps, _, _) =>
        Task.FromResult<IReadOnlyDictionary<int, double?>>(Enumerable.Range(0, steps.Count).ToDictionary(i => i, i => ValueAt(steps[i])));

    private static string Fingerprint(CustomAlertBacktest.Run run) =>
        DarlingMcpCustomAlertTools.FormatBacktest(Definition(), null, null, TimeSpan.FromHours(24), End, run, Array.Empty<string>())
            .Replace("\"elapsed_ms\":" + run.ElapsedMilliseconds.ToString(CultureInfo.InvariantCulture), "\"elapsed_ms\":0", StringComparison.Ordinal);

    [Fact]
    public async Task TheSets_ReadEveryStepInFarFewerRoundTrips_AndGiveTheSingleReadsAnswer()
    {
        var ct = TestContext.Current.CancellationToken;
        var singles = 0;
        var reference = await CustomAlertBacktest.ReplayAsync(
            Servers("a", "b", "c"), (_, at, _) => { singles++; return Task.FromResult(ValueAt(at)); },
            CustomAlertBacktest.MaxQueries, CustomAlertBacktest.MaxElapsed, ct);
        Assert.Equal(3 * 288, singles);

        var setCalls = 0;
        var fallbackSingles = 0;
        var batched = await CustomAlertBacktest.ReplayAsync(
            Servers("a", "b", "c"), (_, at, _) => { fallbackSingles++; return Task.FromResult(ValueAt(at)); },
            CustomAlertBacktest.MaxQueries, CustomAlertBacktest.MaxElapsed, ct,
            (target, steps, remaining, token) => { setCalls++; return AnswerEverything(target, steps, remaining, token); });

        Assert.Equal(0, fallbackSingles);
        // A cheap rule reaches the full set at once: each server reads 8, then five sets of 48, then the last 40 (seven sets).
        Assert.Equal(3 * 7, setCalls);
        Assert.Equal(reference.QueriesRun, batched.QueriesRun);
        Assert.Equal(Fingerprint(reference), Fingerprint(batched));
        Assert.All(batched.Servers, s => Assert.True(s.Fires.Count > 0 && s.Clears.Count > 0 && s.NoDataSteps > 0));
    }

    [Fact]
    public async Task AStepTheSetDidNotAnswer_IsReadOnItsOwn_AndAFailedSetEndsTheServerAtTheSameStepAsTheSingleReads()
    {
        var ct = TestContext.Current.CancellationToken;
        var failAt = Servers("b")[0].Steps[100];

        Task<double?> Single(CustomAlertBacktest.Target target, DateTime at, CancellationToken _) =>
            target.StorageName == "b" && at >= failAt ? throw new InvalidOperationException("canceling statement due to statement timeout") : Task.FromResult(ValueAt(at));

        var reference = await CustomAlertBacktest.ReplayAsync(
            Servers("a", "b", "c"), Single, CustomAlertBacktest.MaxQueries, CustomAlertBacktest.MaxElapsed, ct);

        // Server a's sets leave every third step out, server b's sets throw (the set times out as a whole), server c's are whole.
        var fallbackReads = 0;
        var batched = await CustomAlertBacktest.ReplayAsync(
            Servers("a", "b", "c"), (target, at, token) => { fallbackReads++; return Single(target, at, token); },
            CustomAlertBacktest.MaxQueries, CustomAlertBacktest.MaxElapsed, ct,
            (target, steps, remaining, token) =>
            {
                if (target.StorageName == "b")
                {
                    throw new InvalidOperationException("canceling statement due to statement timeout");
                }

                return target.StorageName == "a"
                    ? Task.FromResult<IReadOnlyDictionary<int, double?>>(
                        Enumerable.Range(0, steps.Count).Where(i => i % 3 != 0).ToDictionary(i => i, i => ValueAt(steps[i])))
                    : AnswerEverything(target, steps, remaining, token);
            });

        var failed = batched.Servers.Single(s => s.Failed);
        Assert.Equal("b", failed.Target.StorageName);
        Assert.Equal(100, failed.StepsRun);
        Assert.Equal(failAt, failed.FailedAtUtc);
        Assert.Equal(reference.QueriesRun, batched.QueriesRun);
        Assert.Equal(Fingerprint(reference), Fingerprint(batched));
        // b: 101 single reads (100 values and the failed one). a: one in three of each set's steps, whose sets are 8, five of 48 and 40.
        Assert.Equal(101 + 3 + 5 * 16 + 14, fallbackReads);
    }

    [Fact]
    public async Task TheQueryCap_CountsEveryStepOfASet()
    {
        var ct = TestContext.Current.CancellationToken;
        var batched = await CustomAlertBacktest.ReplayAsync(
            Servers("a", "b"), (_, at, _) => Task.FromResult(ValueAt(at)), maxQueries: 100, CustomAlertBacktest.MaxElapsed, ct, AnswerEverything);
        var reference = await CustomAlertBacktest.ReplayAsync(
            Servers("a", "b"), (_, at, _) => Task.FromResult(ValueAt(at)), maxQueries: 100, CustomAlertBacktest.MaxElapsed, ct);

        Assert.Equal(CustomAlertBacktest.StopCap.Queries, batched.StoppedBy);
        Assert.Equal(100, batched.QueriesRun);
        Assert.Equal(100, batched.Servers.Sum(s => s.StepsRun));
        Assert.Equal(reference.StoppedBy, batched.StoppedBy);
        Assert.Equal(reference.QueriesRun, batched.QueriesRun);
    }

    // A set whose cost is steps * perStep, as a statement that runs that long: it ends at its own deadline (the composed query deadline,
    // bounded by the time left on the cap) with a timeout, and the cap's own cancellation ends it by the token.
    private static CustomAlertBacktest.SampleSet SetCosting(TimeSpan perStep, int composedSeconds) =>
        async (_, steps, remaining, token) =>
        {
            var cost = perStep * steps.Count;
            var deadline = TimeSpan.FromSeconds(CustomAlertBacktest.SetDeadlineSeconds(composedSeconds, remaining));
            if (cost > deadline)
            {
                await Task.Delay(deadline, token);
                throw new TimeoutException("the set ran past its command deadline");
            }

            await Task.Delay(cost, token);
            return Enumerable.Range(0, steps.Count).ToDictionary(i => i, i => ValueAt(steps[i]));
        };

    [Fact]
    public async Task AHeavyRule_UnderASmallCap_StillReturnsAboutWhatTheSingleReadsReturn()
    {
        var ct = TestContext.Current.CancellationToken;
        var perStep = TimeSpan.FromMilliseconds(50);
        var cap = TimeSpan.FromSeconds(2);

        // Each read moves the replay's clock by its cost, so a loaded machine changes nothing (#12217).
        var singlesClock = new SteppedClock();
        var reference = await CustomAlertBacktest.ReplayAsync(
            Servers("a"), (_, at, _) => { singlesClock.Advance(perStep); return Task.FromResult(ValueAt(at)); },
            CustomAlertBacktest.MaxQueries, cap, ct, clock: singlesClock);

        // The first set of 48 steps would cost 2.4 s against the 2 s cap and return nothing. The sets are sized by their measured cost.
        var biggest = 0;
        var setsClock = new SteppedClock();
        var batched = await CustomAlertBacktest.ReplayAsync(
            Servers("a"), (_, at, _) => { setsClock.Advance(perStep); return Task.FromResult(ValueAt(at)); },
            CustomAlertBacktest.MaxQueries, cap, ct,
            (_, steps, remaining, _) =>
            {
                biggest = Math.Max(biggest, steps.Count);
                var cost = perStep * steps.Count;
                var deadline = TimeSpan.FromSeconds(CustomAlertBacktest.SetDeadlineSeconds(60, remaining));
                setsClock.Advance(cost > deadline ? deadline : cost);
                return cost > deadline
                    ? Task.FromException<IReadOnlyDictionary<int, double?>>(new TimeoutException("the set ran past its command deadline"))
                    : Task.FromResult<IReadOnlyDictionary<int, double?>>(Enumerable.Range(0, steps.Count).ToDictionary(i => i, i => ValueAt(steps[i])));
            },
            setsClock);

        Assert.Equal(CustomAlertBacktest.StopCap.Time, reference.StoppedBy);
        Assert.Equal(CustomAlertBacktest.StopCap.Time, batched.StoppedBy);
        Assert.Equal(40, reference.QueriesRun); // 2 s of 50 ms reads
        Assert.True(batched.QueriesRun >= reference.QueriesRun * 7 / 10, $"sets {batched.QueriesRun} against singles {reference.QueriesRun}");
        Assert.InRange(biggest, 8, 40); // the first set is 8 and none bets the remaining time
        Assert.InRange(batched.ElapsedMilliseconds, 2_000, 2_500);
    }

    /// <summary>A clock that moves only when a read says what it cost. The replay's cancellation still runs on real time.</summary>
    private sealed class SteppedClock : TimeProvider
    {
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => _ticks;

        public void Advance(TimeSpan by) => _ticks += by.Ticks;
    }

    [Fact]
    public async Task ASetThatRunsPastItsOwnDeadline_IsReadStepByStep_AndTheCapIsNotWhatStoppedIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var singles = 0;
        // Server a's set statement hangs, so it ends at its own deadline, the 2 seconds the 3 second cap leaves less the margin.
        var run = await CustomAlertBacktest.ReplayAsync(
            Servers("a", "b"), (_, at, _) => { singles++; return Task.FromResult(ValueAt(at)); },
            CustomAlertBacktest.MaxQueries, TimeSpan.FromSeconds(3), ct,
            (target, steps, remaining, token) => target.StorageName == "a"
                ? SetCosting(TimeSpan.FromMinutes(1), composedSeconds: 60)(target, steps, remaining, token)
                : AnswerEverything(target, steps, remaining, token));

        Assert.Equal(CustomAlertBacktest.StopCap.None, run.StoppedBy);
        Assert.Equal(2 * 288, run.QueriesRun);
        Assert.Equal(288, singles); // all of a's steps, none of b's
        Assert.All(run.Servers, s => Assert.False(s.Failed));
        Assert.True(run.ElapsedMilliseconds < 3_000, run.ElapsedMilliseconds.ToString(CultureInfo.InvariantCulture));
    }

    [Fact]
    public async Task AServerThatCannotSet_DoesNotLetTheOthersRunAWholeSetAhead()
    {
        var ct = TestContext.Current.CancellationToken;
        // Server b's sets fail, so it reads one step per visit. The query cap stops the replay in the middle.
        var run = await CustomAlertBacktest.ReplayAsync(
            Servers("a", "b"), (_, at, _) => Task.FromResult(ValueAt(at)), maxQueries: 300, CustomAlertBacktest.MaxElapsed, ct,
            (target, steps, remaining, token) => target.StorageName == "b"
                ? throw new InvalidOperationException("canceling statement due to statement timeout")
                : AnswerEverything(target, steps, remaining, token));

        Assert.Equal(CustomAlertBacktest.StopCap.Queries, run.StoppedBy);
        Assert.Equal(300, run.QueriesRun);
        var steps = run.Servers.Select(s => s.StepsRun).ToArray();
        Assert.True(Math.Abs(steps[0] - steps[1]) <= CustomAlertBacktest.MaxSetSteps, string.Join(",", steps));
    }

    [Fact]
    public void TheNextSetIsSizedByWhatTheLastOneCost_AndItsDeadlineIsBoundedByTheCap()
    {
        var cap = TimeSpan.FromSeconds(60);
        Assert.Equal(CustomAlertBacktest.MaxSetSteps, CustomAlertBacktest.NextSetSteps(TimeSpan.Zero, cap));
        Assert.Equal(CustomAlertBacktest.MaxSetSteps, CustomAlertBacktest.NextSetSteps(TimeSpan.FromMilliseconds(20), cap));
        Assert.Equal(19, CustomAlertBacktest.NextSetSteps(TimeSpan.FromSeconds(1.3), TimeSpan.FromSeconds(49.6)));
        Assert.Equal(1, CustomAlertBacktest.NextSetSteps(TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(10)));
        Assert.Equal(1, CustomAlertBacktest.NextSetSteps(TimeSpan.FromSeconds(1), TimeSpan.Zero));

        Assert.Equal(59, CustomAlertBacktest.SetDeadlineSeconds(60, cap));
        Assert.Equal(60, CustomAlertBacktest.SetDeadlineSeconds(60, TimeSpan.FromMinutes(5)));
        Assert.Equal(30, CustomAlertBacktest.SetDeadlineSeconds(30, cap));
        Assert.Equal(1, CustomAlertBacktest.SetDeadlineSeconds(60, TimeSpan.FromMilliseconds(300)));
    }

    [Fact]
    public async Task TheTimeCap_StillBoundsTheReplay_WhenASetNeverEnds()
    {
        var ct = TestContext.Current.CancellationToken;
        // A set statement that outlasts everything is cut by the cap's own cancellation, and nothing of it is counted as run.
        var run = await CustomAlertBacktest.ReplayAsync(
            Servers("a", "b"), (_, at, _) => Task.FromResult(ValueAt(at)), CustomAlertBacktest.MaxQueries, TimeSpan.FromMilliseconds(200), ct,
            async (_, _, _, token) =>
            {
                await Task.Delay(TimeSpan.FromMinutes(1), token);
                return new Dictionary<int, double?>();
            });

        Assert.Equal(CustomAlertBacktest.StopCap.Time, run.StoppedBy);
        Assert.Equal(0, run.QueriesRun);
        Assert.True(run.ElapsedMilliseconds < 10_000, run.ElapsedMilliseconds.ToString(CultureInfo.InvariantCulture));
    }

    // ---- Live: the same answer from a seeded store, in far fewer statements ------------------------------------

    [Fact]
    public async Task OnASeededStore_TheSetsGiveTheSingleReadsAnswer_InFarFewerStatements()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live backtest set test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var end = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-1), DateTimeKind.Utc);
        var names = new[] { "bt_set_ash", "bt_set_birch", "bt_set_cedar", "bt_set_dogwood", "bt_set_elm" };
        for (var i = 0; i < names.Length; i++)
        {
            await using (var insert = source.CreateCommand("INSERT INTO servers (server_id, server_name, display_name) VALUES ($1, $2, $2)"))
            {
                insert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 7000 + i });
                insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = names[i] });
                await insert.ExecuteNonQueryAsync(ct);
            }

            if (i == 4)
            {
                continue; // the fifth server has no samples: it answers unavailable on either path
            }

            // CPU alternates 40 and 10 every 40 minutes, with a gap of six hours in the middle of the third server's history.
            await using var seed = source.CreateCommand(
                "INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, "
                + "sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time_utc) "
                + "SELECT g, t, $1, $2, t, CASE WHEN (g / 8) % 2 = 0 THEN 40 ELSE 10 END, 0, t "
                + "FROM generate_series(1, 700) AS g, LATERAL (SELECT $3::timestamp - make_interval(mins => 5 * (g - 1)) AS t) AS s "
                + "WHERE NOT ($4 AND g BETWEEN 100 AND 172)");
            seed.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 7000 + i });
            seed.Parameters.Add(new NpgsqlParameter<string> { TypedValue = names[i] });
            seed.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
            seed.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = i == 2 });
            await seed.ExecuteNonQueryAsync(ct);
        }

        var definition =
            "{\"metric\":{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"hours\":0.25}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":25}," +
            "\"hysteresis\":{\"breachSamples\":1,\"clearSamples\":1}," +
            "\"scope\":{\"mode\":\"all\"}}";
        var asOf = end.ToString("yyyy-MM-ddTHH:mm:ss", CultureInfo.InvariantCulture);
        var serverList = string.Join(",", names);

        // The set itself answers every step it is given, with the single read's value (a failed set is silent in the replay, which reads on).
        var (parsed, parseError) = CustomAlertRuleDefinition.TryParse(definition);
        Assert.True(parsed is not null, parseError);
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
        var composedSeconds = await McpCommandDeadlines.ResolveComposedQuerySecondsAsync(source, ct);
        var probe = CustomAlertBacktest.StepTimes(end, TimeSpan.FromHours(24), TimeSpan.FromMinutes(5)).Take(CustomAlertBacktest.MaxSetSteps).ToArray();
        var ids = await ComposeServerScope.ResolveServerIdsAsync(source, new[] { names[0] }, ct, null);
        var answers = await CustomAlertEvaluator.EvaluateScalarSetAsync(
            source, parsed!, names[0], probe, rollups, coverage, composedSeconds, Array.Empty<string>(), ids, ct);
        Assert.Equal(probe.Length, answers.Count);
        for (var i = 0; i < probe.Length; i++)
        {
            Assert.Equal(
                await CustomAlertEvaluator.EvaluateScalarNowAsync(source, parsed!, names[0], probe[i], rollups, coverage, composedSeconds, null, ct, Array.Empty<string>(), ids),
                answers[i]);
        }

        string singleReads;
        long singleStatements;
        using (var counter = new NpgsqlCommandCounter(scratch.DatabaseName, "cpu_utilization_stats"))
        {
            singleReads = await DarlingMcpCustomAlertTools.BacktestCore(
                source, null, definition, serverList, null, asOf, null, batchSteps: false, ct);
            singleStatements = counter.Count;
        }

        string sets;
        long setStatements;
        using (var counter = new NpgsqlCommandCounter(scratch.DatabaseName, "cpu_utilization_stats"))
        {
            sets = await DarlingMcpCustomAlertTools.BacktestCore(
                source, null, definition, serverList, null, asOf, null, batchSteps: true, ct);
            setStatements = counter.Count;
        }

        // The control: the counter sees the single reads, one per step of each of the five servers.
        Assert.True(singleStatements >= 5 * 288, singleStatements.ToString(CultureInfo.InvariantCulture));
        Assert.True(setStatements <= 5 * 7 + 20, setStatements.ToString(CultureInfo.InvariantCulture));

        var expected = (JsonObject)JsonNode.Parse(singleReads)!;
        var actual = (JsonObject)JsonNode.Parse(sets)!;
        Assert.Equal(5, ((JsonArray)expected["servers"]!).Count);
        Assert.Equal(5 * 288, (int)expected["queries_run"]!);
        Assert.Equal((int)expected["queries_run"]!, (int)actual["queries_run"]!);
        expected.Remove("elapsed_ms");
        actual.Remove("elapsed_ms");
        Assert.Equal(expected.ToJsonString(), actual.ToJsonString());
        var served = (JsonArray)actual["servers"]!;
        Assert.True((int)served[0]!["fire_count"]! > 0);
        Assert.True((int)served[2]!["steps_run"]! == 288 && (int)served[2]!["fire_count"]! > 0, "the gap in the third server freezes the streak and the replay goes on");
        Assert.Equal("unavailable", (string?)served[4]!["status"]);
    }
}
