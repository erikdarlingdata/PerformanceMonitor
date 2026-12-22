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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #9879: what a reply says when the pass left out a read no stage owns because its last instant fired. No store is read
/// here: the record is built by hand and given to the reply helper.
/// </summary>
public sealed class AnalyzeServerReadBoundTests
{
    [Fact]
    public void TheReplyHelper_NamesTheReadsLeftOut_AfterTheStages()
    {
        var options = new JsonSerializerOptions();
        var payload = new { status = "ok" };
        var cuts = new StageTimeCuts(["io"], TimeSpan.FromSeconds(3), ["BAD_ACTOR"], TimeSpan.FromSeconds(4.5))
        {
            Reads = [StageTimeBudget.ConfigChangeCheck, StageTimeBudget.RecurrenceLabels],
            ReadBudget = StageTimeBudget.OnDemandPassEnd
        };

        var reply = Assert.IsType<JsonObject>(StageTimeBudget.Attach(payload, cuts, options));
        Assert.Equal(
            new[] { "status", "detectors_left_out", "drill_downs_left_out", "reads_left_out" },
            reply.Select(field => field.Key));
        var entries = reply["reads_left_out"]!.AsArray().Select(entry => entry!.AsObject()).ToList();
        Assert.Equal(
            new[] { StageTimeBudget.ConfigChangeCheck, StageTimeBudget.RecurrenceLabels },
            entries.Select(entry => entry["read"]!.GetValue<string>()));
        foreach (var entry in entries)
        {
            Assert.Equal(StageTimeBudget.Reason, entry["reason"]!.GetValue<string>());
            Assert.Equal(StageTimeBudget.OnDemandPassEnd.TotalSeconds, entry["budget_seconds"]!.GetValue<double>());
        }
        Assert.Equal(StageTimeBudget.ConfigChangeCheckReadItWith, entries[0]["read_it_with"]!.GetValue<string>());
        Assert.Contains("the same call again", entries[1]["read_it_with"]!.GetValue<string>(), StringComparison.Ordinal);

        /* The caveat has one sentence for each read, and neither of these two ends the answer. */
        var sentence = StageTimeBudget.Describe(cuts)!;
        Assert.Contains("The configuration change check was left out for time", sentence, StringComparison.Ordinal);
        Assert.Contains(StageTimeBudget.ConfigChangeCheckReadItWith, sentence, StringComparison.Ordinal);
        Assert.Contains("The recurrence labels were left out for time", sentence, StringComparison.Ordinal);
        Assert.False(cuts.EndedWithoutAnAnswer);
        Assert.True(cuts.Any);

        /* A read left out is the only cut: its field is the only one added. */
        var readsOnly = cuts with { Detectors = [], DrillDowns = [] };
        var only = Assert.IsType<JsonObject>(StageTimeBudget.Attach(payload, readsOnly, options));
        Assert.Equal(new[] { "status", "reads_left_out" }, only.Select(field => field.Key));
        Assert.True(readsOnly.Any);

        /* A pass that finished every read keeps its payload and says nothing. */
        Assert.Same(payload, StageTimeBudget.Attach(payload, StageTimeCuts.None, options));
        Assert.Null(StageTimeBudget.Describe(StageTimeCuts.None));
        Assert.False(StageTimeCuts.None.EndedWithoutAnAnswer);
    }

    [Fact]
    public void APassWithoutItsOpeningReadsOrItsMuteRules_HasNoAnswer_AndSaysItIsNoAllClear()
    {
        var opening = new StageTimeCuts([], null, [], null) { Reads = [StageTimeBudget.OpeningReads], ReadBudget = TimeSpan.FromSeconds(2) };
        Assert.True(opening.EndedWithoutAnAnswer);
        var openingSentence = StageTimeBudget.Describe(opening)!;
        Assert.Contains("This call ended before its opening reads finished", openingSentence, StringComparison.Ordinal);
        Assert.Contains("it gives them 2 s from its start", openingSentence, StringComparison.Ordinal);
        Assert.Contains("not an all-clear", openingSentence, StringComparison.Ordinal);

        var muted = new StageTimeCuts([], null, [], null)
        {
            Reads = [StageTimeBudget.RecurrenceLabels, StageTimeBudget.MuteFilter],
            ReadBudget = StageTimeBudget.OnDemandPassEnd
        };
        Assert.True(muted.EndedWithoutAnAnswer);
        var mutedSentence = StageTimeBudget.Describe(muted)!;
        Assert.Contains("This call ended before it could read the mute rules", mutedSentence, StringComparison.Ordinal);
        Assert.Contains("not an all-clear", mutedSentence, StringComparison.Ordinal);

        /* The user reads these sentences, so they carry no em dash and no semicolon. */
        foreach (var text in new[] { openingSentence, mutedSentence, StageTimeBudget.ConfigChangeCheckReadItWith })
        {
            Assert.DoesNotContain("\u2014", text, StringComparison.Ordinal);
            Assert.DoesNotContain(";", text, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void ThePassEnd_IsTheDrillDownInstantPlusTheReplyTail()
    {
        Assert.True(StageTimeBudget.OnDemandReplyTail > TimeSpan.Zero);
        Assert.Equal(StageTimeBudget.OnDemandDrillDowns + StageTimeBudget.OnDemandReplyTail, StageTimeBudget.OnDemandPassEnd);
        Assert.True(StageTimeBudget.OnDemandPassEnd > StageTimeBudget.OnDemandDrillDowns);
    }
}

/// <summary>
/// #9879: every store read of an on-demand pass ends at an instant, against a real store, on a SQL Server target. Each
/// test holds one read with a table lock another session takes, so the read never finishes by itself. The test fires the
/// deadline by hand once the store shows a read waiting for the lock, and the lock is still held when the waiter is gone,
/// so it is the deadline that ended the read. Nothing here waits on a clock.
/// </summary>
[Collection("live-postgres")]
public sealed class AnalyzeServerReadBoundLiveTests
{
    private const int ServerId = -987968;
    private const string ServerName = "read-bound-9879";
    private const string Maxdop = "max degree of parallelism";
    private const string WaitFinding = "ANOMALY_WAIT_PROFILE";
    private const string CpuTable = "collect.cpu_utilization_stats";
    private const string WaitTable = "wait_stats";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    private static readonly string[] AllDetectors =
        ["cpu", "wait", "blocking", "io", "batch_request", "session", "query_duration", "memory", "object_stats"];

    private static TaskCompletionSource Hook() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>How many sessions of this database wait for a lock.</summary>
    private static async Task<long> ReadsWaitingForALockAsync(NpgsqlConnection watcher, CancellationToken ct)
    {
        using var waiting = new NpgsqlCommand(
            "SELECT COUNT(*) FROM pg_locks WHERE NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database())", watcher);
        return (long)(await waiting.ExecuteScalarAsync(ct))!;
    }

    /// <summary>Returns once at least <paramref name="atLeast"/> sessions wait for a lock, or, with zero, once none does.</summary>
    private static async Task WaitForWaitersAsync(NpgsqlConnection watcher, int atLeast, CancellationToken ct)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
        limit.CancelAfter(Limit);
        while (true)
        {
            var waiters = await ReadsWaitingForALockAsync(watcher, limit.Token);
            if (atLeast == 0 ? waiters == 0 : waiters >= atLeast)
                return;
            await Task.Delay(TimeSpan.FromMilliseconds(20), limit.Token);
        }
    }

    /// <summary>A table another session holds an exclusive lock on, from <see cref="LockAsync"/> until it is disposed.</summary>
    private sealed class HeldTable(string connectionString, string table) : IAsyncDisposable
    {
        private NpgsqlConnection? _locker;
        private NpgsqlTransaction? _held;

        public async Task LockAsync()
        {
            _locker = new NpgsqlConnection(connectionString);
            await _locker.OpenAsync();
            _held = await _locker.BeginTransactionAsync();
            using var lockTable = new NpgsqlCommand("LOCK TABLE " + table + " IN ACCESS EXCLUSIVE MODE", _locker, _held);
            await lockTable.ExecuteNonQueryAsync();
        }

        public async ValueTask DisposeAsync()
        {
            if (_held is not null)
            {
                await _held.RollbackAsync();
                await _held.DisposeAsync();
                _held = null;
            }

            if (_locker is not null)
            {
                await _locker.DisposeAsync();
                _locker = null;
            }
        }
    }

    /// <summary>
    /// Stands in front of the real fact collector and runs a step the test gives it once, before or after the next
    /// collection, so a lock can be taken at a known point of the pass.
    /// </summary>
    private sealed class CollectionSteps(IFactCollector inner) : IFactCollector
    {
        /// <summary>Runs once, before the next collection starts.</summary>
        public Func<Task>? Before { get; set; }

        /// <summary>Runs once, after the next collection has returned.</summary>
        public Func<Task>? After { get; set; }

        public async Task<List<Fact>> CollectFactsAsync(AnalysisContext context)
        {
            var before = Before;
            Before = null;
            if (before is not null)
                await before();

            var facts = await inner.CollectFactsAsync(context);

            var after = After;
            After = null;
            if (after is not null)
                await after();
            return facts;
        }
    }

    private static async Task PlantWaitAsync(NpgsqlConnection connection, DateTime at, long waitMs, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms)
VALUES ($1, $2, $3, $4, 'FB9879E_TEST_WAIT', 50, $5)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(waitMs);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantServerConfigAsync(NpgsqlConnection connection, DateTime captureTime, long value, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO server_config
    (config_id, capture_time, server_id, server_name, configuration_name,
     value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1, $2, $3, $4, $5, $6, $6, TRUE, TRUE)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(captureTime);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(Maxdop);
        command.Parameters.AddWithValue(value);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// A registered SQL Server target with more than a day of wait history in one hour-of-day and day-of-week bucket and
    /// three heavy collections a week later at the same hour (one ANOMALY_WAIT_PROFILE finding). With
    /// <paramref name="configChange"/>, max degree of parallelism is captured as 0 in the history and as 8 twelve minutes
    /// into the incident's hour. Returns the start of that hour.
    /// </summary>
    private static async Task<DateTime> PlantAsync(NpgsqlConnection connection, bool configChange, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        using (var register = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 15, $3, $3)", connection))
        {
            register.Parameters.AddWithValue(ServerId);
            register.Parameters.AddWithValue(ServerName);
            register.Parameters.AddWithValue(Naive(DateTime.UtcNow));
            await register.ExecuteNonQueryAsync(ct);
        }

        var day = DateTime.UtcNow.Date.AddDays(-8);
        while (day.DayOfWeek != DayOfWeek.Monday) day = day.AddDays(-1);
        var historyStart = Naive(day.AddHours(10));
        for (var i = 0; i < 12; i++)
            await PlantWaitAsync(connection, historyStart.AddMinutes(5 * i), (i == 5 || i == 6) ? 0L : 60_000L, ct);
        var incidentStart = historyStart.AddDays(7);
        for (var minutes = 5; minutes <= 15; minutes += 5)
            await PlantWaitAsync(connection, incidentStart.AddMinutes(minutes), 200_000L, ct);

        if (configChange)
        {
            await PlantServerConfigAsync(connection, historyStart, 0, ct);
            await PlantServerConfigAsync(connection, incidentStart.AddMinutes(12), 8, ct);
        }

        await TimescaleSupport.EnsureBaselineFallbackViewsAsync(connection, null, ct);
        return incidentStart;
    }

    /// <summary>How many finding rows the store holds for the server.</summary>
    private static async Task<long> StoredFindingCountAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand("SELECT COUNT(*) FROM analysis_findings WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(ServerId);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>A current pass (no as_of) over the incident's hour, with no deadline.</summary>
    private static AnalysisContext Pass(DateTime incidentStart, CancellationToken passToken) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = incidentStart,
        TimeRangeEnd = incidentStart.AddHours(1),
        ServerUtcOffset = TimeSpan.Zero,
        CancellationToken = passToken
    };

    [Fact]
    public async Task AFamilyAndTheDetectorGate_HeldOnTheirStoreReads_StopAtTheirDeadlines_AndAreNamed()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live family and detector gate read bound test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var incidentStart = await PlantAsync(connection, configChange: false, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var service = new DarlingAnalysisService(postgres, logger: new CapturingTestLogger());

        /* The CPU family is not one of the four heavy families, and the detector's gate read is no detector. Both read
           the CPU table, which another session locks before the pass starts. The families overlap, as an on-demand
           call's do, so the detector starts beside them. */
        using var stageDeadline = new CancellationTokenSource();
        var cut = Pass(incidentStart, ct);
        cut.FamilyParallelism = PgFactCollector.MaxFamilyParallelism;
        cut.FamilyDeadline = stageDeadline.Token;
        cut.FamilyBudget = FamilyTimeBudget.OnDemand;
        cut.DetectorDeadline = stageDeadline.Token;
        cut.DetectorBudget = StageTimeBudget.OnDemandDetectors;
        var held = new HeldTable(scratch.ConnectionString, CpuTable);
        await using (held)
        {
            await held.LockAsync();
            var cutRun = service.AnalyzeAsync(cut);
            await WaitForWaitersAsync(connection, atLeast: 2, ct);
            Assert.False(cutRun.IsCompleted);
            stageDeadline.Cancel();

            /* The lock is still held: it is the deadline that ends the wait of the family's read and of the gate read. */
            await WaitForWaitersAsync(connection, atLeast: 0, ct);
            await held.DisposeAsync();
            var cutFindings = await cutRun.WaitAsync(Limit, ct);

            Assert.Contains(CollectionFailure.FamilyOf("CollectCpuUtilizationFactsAsync"), cut.FamiliesLeftOutForTime);
            Assert.Equal(cut.FamiliesLeftOutForTime.Distinct(), cut.FamiliesLeftOutForTime);
            Assert.Equal(AllDetectors.Order(), cut.DetectorsLeftOutForTime.Order());
            Assert.Empty(cut.ReadsLeftOutForTime);
            Assert.DoesNotContain(cutFindings, finding => finding.RootFactKey == WaitFinding);

            /* A read the deadline stopped is not a failed read and not a failed pass, and the pass stores nothing. */
            Assert.Empty(service.LastCollectionFailures);
            Assert.Null(service.EndedEarlyAs);
            Assert.True(cut.LeftOutForTime);
            Assert.False(cut.StoresFindings);
            Assert.True(service.LastPassLeftOutForTime);
            Assert.Equal(0, await StoredFindingCountAsync(connection, ct));
        }

        /* Nothing held and no deadline: the same pass reads every family, runs every detector and has the finding. */
        var whole = Pass(incidentStart, ct);
        var wholeFindings = await service.AnalyzeAsync(whole).WaitAsync(Limit, ct);
        Assert.Empty(whole.FamiliesLeftOutForTime);
        Assert.Empty(whole.DetectorsLeftOutForTime);
        Assert.False(whole.LeftOutForTime);
        Assert.Contains(wholeFindings, finding => finding.RootFactKey == WaitFinding);
    }

    [Fact]
    public async Task TheOpeningReads_HeldOnTheirStoreRead_StopAtThePassEnd_AndThePassHasNoAnswer()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live opening read bound test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var incidentStart = await PlantAsync(connection, configChange: false, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        CollectionSteps? collector = null;
        var service = new DarlingAnalysisService(
            postgres, logger: new CapturingTestLogger(), sqlServerCollectorWrapper: inner => collector = new CollectionSteps(inner));

        /* Twice: the lock is taken before the pass starts, so the service's history span read waits, and then as the
           collection starts, so the collector's coverage read waits. */
        foreach (var lockAsTheCollectionStarts in new[] { false, true })
        {
            using var passEnd = new CancellationTokenSource();
            var cut = Pass(incidentStart, ct);
            cut.PassEndDeadline = passEnd.Token;
            cut.PassEndBudget = StageTimeBudget.OnDemandPassEnd;
            var held = new HeldTable(scratch.ConnectionString, WaitTable);
            await using (held)
            {
                if (lockAsTheCollectionStarts)
                    collector!.Before = held.LockAsync;
                else
                    await held.LockAsync();

                var cutRun = service.AnalyzeAsync(cut);
                await WaitForWaitersAsync(connection, atLeast: 1, ct);
                Assert.False(cutRun.IsCompleted);
                passEnd.Cancel();

                /* The pass returns with the lock still held, and no read is left waiting behind it. */
                var cutFindings = await cutRun.WaitAsync(Limit, ct);
                await WaitForWaitersAsync(connection, atLeast: 0, ct);

                Assert.Empty(cutFindings);
                Assert.Equal(new[] { StageTimeBudget.OpeningReads }, cut.ReadsLeftOutForTime);
                Assert.Equal(new[] { StageTimeBudget.OpeningReads }, service.LastStageCuts.Reads);
                Assert.Equal(StageTimeBudget.OnDemandPassEnd, service.LastStageCuts.ReadBudget);
                Assert.True(service.LastStageCuts.EndedWithoutAnAnswer);

                /* It is not an abandoned pass, not a short history and not an empty window, and it stores nothing. */
                Assert.Null(service.EndedEarlyAs);
                Assert.Null(service.InsufficientDataMessage);
                Assert.Null(service.WindowEmptyMessage);
                Assert.Empty(cut.FamiliesLeftOutForTime);
                Assert.Empty(cut.DetectorsLeftOutForTime);
                Assert.True(cut.LeftOutForTime);
                Assert.False(cut.StoresFindings);
                Assert.True(service.LastPassLeftOutForTime);
            }

            Assert.Equal(0, await StoredFindingCountAsync(connection, ct));
        }

        /* Nothing held and no deadline: the same pass has the finding and leaves nothing out. */
        var whole = Pass(incidentStart, ct);
        var wholeFindings = await service.AnalyzeAsync(whole).WaitAsync(Limit, ct);
        Assert.Contains(wholeFindings, finding => finding.RootFactKey == WaitFinding);
        Assert.Empty(whole.ReadsLeftOutForTime);
        Assert.False(service.LastStageCuts.Any);
        Assert.False(whole.LeftOutForTime);
    }

    [Fact]
    public async Task TheReadsAfterTheCollection_HeldOnTheirStoreRead_StopAtThePassEnd_AndTheScheduledPassWaitsForThem()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live after-collection read bound test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var incidentStart = await PlantAsync(connection, configChange: true, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        CollectionSteps? collector = null;
        var service = new DarlingAnalysisService(
            postgres, logger: new CapturingTestLogger(), sqlServerCollectorWrapper: inner => collector = new CollectionSteps(inner));

        /* Nothing held and no deadline: the pass has the wait finding and the configuration change, and stores them. */
        var whole = Pass(incidentStart, ct);
        var wholeFindings = await service.AnalyzeAsync(whole).WaitAsync(Limit, ct);
        Assert.Contains(wholeFindings, finding => finding.RootFactKey == WaitFinding);
        Assert.Contains(wholeFindings, finding => finding.RootFactKey == ConfigChangeAttribution.FactKey);
        Assert.Empty(whole.ReadsLeftOutForTime);
        Assert.False(whole.LeftOutForTime);
        var storedByTheWholePass = await StoredFindingCountAsync(connection, ct);
        Assert.True(storedByTheWholePass > 0);

        /* The configuration table is locked as the pass's own collection returns, so the first read of it after the collection waits.
           #12014: the prior weeks' findings and the mute rules are read from the start of the pass, so their tables are locked
           before it. A configuration check held at the pass end leaves the mute rules read answered, so the findings stay. */
        var cases = new (string Table, string[] LeftOut, bool LockBeforeThePass, bool ShowsFindings)[]
        {
            ("server_config", [StageTimeBudget.ConfigChangeCheck], false, true),
            ("analysis_findings", [StageTimeBudget.RecurrenceLabels], true, true),
            ("analysis_muted", [StageTimeBudget.MuteFilter], true, false)
        };
        foreach (var (table, leftOut, lockBeforeThePass, showsFindings) in cases)
        {
            using var passEnd = new CancellationTokenSource();
            var cut = Pass(incidentStart, ct);
            cut.PassEndDeadline = passEnd.Token;
            cut.PassEndBudget = StageTimeBudget.OnDemandPassEnd;
            cut.ReadTimeline = new ReadTimeline(AnalysisPassClock.Start().StartTimestamp);
            var held = new HeldTable(scratch.ConnectionString, table);
            await using (held)
            {
                /* #11734: the on-demand pass starts the attribution beside the collection, so the seam holds its first read until the collection has returned and the table is locked. */
                var locked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                if (lockBeforeThePass)
                {
                    await held.LockAsync();
                    service.ConfigChangeAttributionStartedForTests = null;
                }
                else
                {
                    collector!.After = async () => { await held.LockAsync(); locked.TrySetResult(); };
                    service.ConfigChangeAttributionStartedForTests = token => locked.Task.WaitAsync(token);
                }

                var phases = new AnalysisPhaseSplit();
                var cutRun = service.AnalyzeAsync(cut, false, phases);
                await WaitForWaitersAsync(connection, atLeast: 1, ct);
                if (lockBeforeThePass)
                    await AnalyzeServerEndReadsBesideGateLiveTests.WaitForPhaseAsync(phases, table == "analysis_findings" ? "graph" : "prior occurrences", ct);

                /* The pass end stops any of the two reads started with the pass that is still out, so each one this case does not hold ends first. */
                if (table != "analysis_findings")
                    await AnalyzeServerEndReadsBesideGateLiveTests.WaitUntilReadEndedAsync(service, "prior occurrences", ct);
                if (table != "analysis_muted")
                    await AnalyzeServerEndReadsBesideGateLiveTests.WaitUntilReadEndedAsync(service, "mute rules", ct);
                Assert.False(cutRun.IsCompleted);
                passEnd.Cancel();

                /* The pass returns with the lock still held, and no read is left waiting behind it. */
                var cutFindings = await cutRun.WaitAsync(Limit, ct);
                await WaitForWaitersAsync(connection, atLeast: 0, ct);

                Assert.Equal(leftOut, cut.ReadsLeftOutForTime);
                Assert.Equal(leftOut, service.LastStageCuts.Reads);
                Assert.Equal(StageTimeBudget.OnDemandPassEnd, service.LastStageCuts.ReadBudget);

                /* A pass that could not read the mute rules shows no finding, says it has no answer and stores nothing. A pass that
                   left out something else shows what it has and stores nothing. */
                Assert.Equal(showsFindings, cutFindings.Count > 0);
                Assert.Equal(!showsFindings, service.LastStageCuts.EndedWithoutAnAnswer);
                Assert.Empty(cut.FamiliesLeftOutForTime);
                Assert.Empty(cut.DetectorsLeftOutForTime);
                Assert.Null(service.EndedEarlyAs);
                Assert.True(cut.LeftOutForTime);
                Assert.False(cut.StoresFindings);
                Assert.True(service.LastPassLeftOutForTime);
            }

            Assert.Equal(storedByTheWholePass, await StoredFindingCountAsync(connection, ct));
        }

        /* The scheduled pass has no pass end: with the mute rules held it waits, and once they are let go it has its
           findings and stores them. */
        service.ConfigChangeAttributionStartedForTests = null;
        var scheduled = Pass(incidentStart, ct);
        var heldForTheScheduledPass = new HeldTable(scratch.ConnectionString, "analysis_muted");
        List<AnalysisFinding> scheduledFindings;
        await using (heldForTheScheduledPass)
        {
            collector!.After = heldForTheScheduledPass.LockAsync;
            var scheduledRun = service.AnalyzeAsync(scheduled, persistCollectionCaveats: true);
            await WaitForWaitersAsync(connection, atLeast: 1, ct);
            Assert.False(scheduledRun.IsCompleted);
            await heldForTheScheduledPass.DisposeAsync();
            scheduledFindings = await scheduledRun.WaitAsync(Limit, ct);
        }

        Assert.Contains(scheduledFindings, finding => finding.RootFactKey == WaitFinding);
        Assert.Contains(scheduledFindings, finding => finding.RootFactKey == ConfigChangeAttribution.FactKey);
        Assert.Empty(scheduled.ReadsLeftOutForTime);
        Assert.False(service.LastStageCuts.Any);
        Assert.False(service.LastPassLeftOutForTime);
        Assert.True(scheduled.StoresFindings);
        Assert.True(await StoredFindingCountAsync(connection, ct) > storedByTheWholePass);
    }

    [Fact]
    public async Task ABaselineComputeKeptPastTheDetectorDeadline_DoesNotHoldTheReply()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live kept-baseline reply test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var incidentStart = await PlantAsync(connection, configChange: false, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var shared = new BaselineCache();
        PgBaselineProvider? baselines = null;
        var service = new DarlingAnalysisService(postgres, baselineCache: shared, sqlServerDetectorWrapper: inner =>
        {
            baselines = ((PgAnomalyDetector)inner).Baselines;
            return inner;
        });

        /* The wait detector's baseline compute is held by the provider's own hook, on the compute's own token. */
        var (started, release) = (Hook(), Hook());
        baselines!.BeforeCompute = async (metric, token) =>
        {
            if (metric != MetricNames.WaitMsPerSec)
                return;
            started.TrySetResult();
            await release.Task.WaitAsync(token);
        };

        /* An on-demand pass anchored on the incident's hour, one detector at a time. Only the detector deadline fires:
           the later instants of the pass never do, so a pass that waited for the compute would not return. */
        using var detectorDeadline = new CancellationTokenSource();
        using var laterInstants = new CancellationTokenSource();
        var cut = Pass(incidentStart, ct);
        cut.AsOfUtc = incidentStart.AddHours(1);
        cut.DetectorParallelism = 1;
        cut.FamilyDeadline = laterInstants.Token;
        cut.FamilyBudget = FamilyTimeBudget.OnDemand;
        cut.DetectorDeadline = detectorDeadline.Token;
        cut.DetectorBudget = StageTimeBudget.OnDemandDetectors;
        cut.ConfigCompareDeadline = laterInstants.Token;
        cut.ConfigCompareBudget = StageTimeBudget.OnDemandConfigCompare;
        cut.DrillDownDeadline = laterInstants.Token;
        cut.DrillDownBudget = StageTimeBudget.OnDemandDrillDowns;
        cut.PassEndDeadline = laterInstants.Token;
        cut.PassEndBudget = StageTimeBudget.OnDemandPassEnd;

        try
        {
            var run = service.AnalyzeAsync(cut);
            await started.Task.WaitAsync(Limit, ct);
            Assert.False(run.IsCompleted);
            detectorDeadline.Cancel();
            var findings = await run.WaitAsync(Limit, ct);

            /* The pass has answered while the compute it started is still held and still running. */
            Assert.False(release.Task.IsCompleted);
            Assert.True(shared.KeptComputes.InFlight >= 1);
            var running = shared.KeptComputes.Running();
            Assert.Contains(running, compute => !compute.IsCompleted);
            Assert.Contains("wait", cut.DetectorsLeftOutForTime);
            Assert.DoesNotContain(findings, finding => finding.RootFactKey == WaitFinding);
            Assert.Empty(cut.ReadsLeftOutForTime);
            Assert.Empty(cut.FamiliesLeftOutForTime);
            Assert.Null(service.EndedEarlyAs);

            /* Let go, the compute ends by itself. */
            release.SetResult();
            await Task.WhenAll(running).WaitAsync(Limit, ct);
            Assert.Equal(0, shared.KeptComputes.InFlight);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    /// <summary>Whether any string anywhere in <paramref name="element"/> contains <paramref name="text"/>.</summary>
    private static bool AnyStringContains(JsonElement element, string text) => element.ValueKind switch
    {
        JsonValueKind.String => element.GetString()!.Contains(text, StringComparison.Ordinal),
        JsonValueKind.Object => element.EnumerateObject().Any(property => AnyStringContains(property.Value, text)),
        JsonValueKind.Array => element.EnumerateArray().Any(item => AnyStringContains(item, text)),
        _ => false
    };

    /// <summary>The reply's entries under <paramref name="field"/>, from the top level or from <c>hints</c>, and none when the reply has no such field.</summary>
    private static List<JsonElement> LeftOut(JsonElement reply, string field)
    {
        if (reply.TryGetProperty(field, out var top))
            return top.EnumerateArray().ToList();
        if (reply.TryGetProperty("hints", out var hints) && hints.ValueKind == JsonValueKind.Object
            && hints.TryGetProperty(field, out var nested))
            return nested.EnumerateArray().ToList();
        return [];
    }

    [Fact]
    public async Task AnEndedPassEnd_AnswersTimedOut_NamesTheOpeningReads_AndTheScheduledPassHasNoPassEnd()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live read bound reply test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var incidentStart = await PlantAsync(connection, configChange: false, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var asOf = incidentStart.AddHours(1).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

        /* The pass end has fired before the pass starts, so its opening reads are not started. The stages have no
           budget: they are not what this test cuts. */
        var service = new DarlingAnalysisService(postgres)
        {
            OnDemandFamilyBudget = null,
            OnDemandDetectorBudget = null,
            OnDemandDrillDownBudget = null,
            OnDemandConfigCompareBudget = null,
            OnDemandPassEndBudget = TimeSpan.Zero
        };

        var cut = await DarlingMcpTools.AnalyzeServer(service, postgres, ServerName, 1, asOf);
        using (var doc = JsonDocument.Parse(cut))
        {
            Assert.Equal("timed_out", doc.RootElement.GetProperty("status").GetString());
            var entry = Assert.Single(LeftOut(doc.RootElement, "reads_left_out"));
            Assert.Equal(StageTimeBudget.OpeningReads, entry.GetProperty("read").GetString());
            Assert.Equal(StageTimeBudget.Reason, entry.GetProperty("reason").GetString());
            Assert.Equal(0.0, entry.GetProperty("budget_seconds").GetDouble());
            Assert.Contains("the same call again", entry.GetProperty("read_it_with").GetString()!, StringComparison.Ordinal);
            Assert.Empty(LeftOut(doc.RootElement, "families_left_out"));
            Assert.Empty(LeftOut(doc.RootElement, "detectors_left_out"));
            Assert.Empty(LeftOut(doc.RootElement, "drill_downs_left_out"));

            /* The message is the caveat sentence, which says this is no all-clear. */
            var sentence = StageTimeBudget.Describe(
                new StageTimeCuts([], null, [], null) { Reads = [StageTimeBudget.OpeningReads], ReadBudget = TimeSpan.Zero })!;
            Assert.Contains(sentence, doc.RootElement.GetProperty("message").GetString()!, StringComparison.Ordinal);
            Assert.Contains("not an all-clear", sentence, StringComparison.Ordinal);
            Assert.False(AnyStringContains(doc.RootElement, WaitFinding), cut);
        }
        Assert.Equal(new[] { StageTimeBudget.OpeningReads }, service.LastStageCuts.Reads);
        Assert.Equal(TimeSpan.Zero, service.LastStageCuts.ReadBudget);
        Assert.True(service.LastPassLeftOutForTime);

        /* The scheduled pass of the same service has no pass end, whatever the on-demand one is set to. */
        var scheduledFindings = await service.AnalyzeAsync(
            ServerId, ServerName, 1, ct, asOfUtc: DateTime.SpecifyKind(incidentStart.AddHours(1), DateTimeKind.Utc), persistCollectionCaveats: true);
        Assert.Contains(scheduledFindings, finding => finding.RootFactKey == WaitFinding);
        Assert.Empty(service.LastStageCuts.Reads);
        Assert.Null(service.LastStageCuts.ReadBudget);
        Assert.False(service.LastPassLeftOutForTime);

        /* An on-demand call with no pass end reads to its end, and its reply has the finding and no such field. */
        service.OnDemandPassEndBudget = null;
        var whole = await DarlingMcpTools.AnalyzeServer(service, postgres, ServerName, 1, asOf);
        using (var doc = JsonDocument.Parse(whole))
        {
            Assert.NotEqual("timed_out", doc.RootElement.GetProperty("status").GetString());
            Assert.Empty(LeftOut(doc.RootElement, "reads_left_out"));
            Assert.True(AnyStringContains(doc.RootElement, WaitFinding), whole);
        }
        Assert.Empty(service.LastStageCuts.Reads);
    }
}
