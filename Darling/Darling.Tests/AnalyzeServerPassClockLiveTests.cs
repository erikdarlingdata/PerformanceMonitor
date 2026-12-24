/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each test mints its own scratch database through
   ScratchPostgres. The class sits in the timing collection because the late call asserts its pass and reply finished
   inside the pass budget, a wall-clock judgment that a parallel class could push past the bound. */

/// <summary>
/// #10446, against a real store: an on-demand <c>analyze_server</c> call counts its pass instants from the tool's entry,
/// and the read the reply makes after the drill-downs ends at the pass's last instant. The first test holds the call up
/// ahead of the pass with the tool's test step. The second holds the reply's read with a table lock another session takes
/// and fires the instant by hand once the store shows the read waiting, so it is the instant that ended the read.
/// </summary>
[Collection("timing")]
public sealed class AnalyzeServerPassClockLiveTests
{
    private const string ServerName = "pass-clock-10446";
    private const int ServerId = -1044601;
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using (var register = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 15, $3, $3)", connection))
        {
            register.Parameters.AddWithValue(ServerId);
            register.Parameters.AddWithValue(ServerName);
            register.Parameters.AddWithValue(Naive(DateTime.UtcNow));
            await register.ExecuteNonQueryAsync(ct);
        }

        /* More than a day of history and a reading every fifteen minutes over the default window, so the pass gets past its
           history gate and reads an observed window. */
        var now = DateTime.UtcNow;
        var times = new List<DateTime> { now.AddHours(-30) };
        for (var minutesAgo = 240; minutesAgo >= 0; minutesAgo -= 15)
            times.Add(now.AddMinutes(-minutesAgo));
        foreach (var at in times)
        {
            using var plant = new NpgsqlCommand(@"
INSERT INTO wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms)
VALUES ($1, $2, $3, $4, 'PC10446_BENIGN_WAIT', 50, 100)", connection);
            plant.Parameters.AddWithValue(CollectionIdGenerator.Next());
            plant.Parameters.AddWithValue(Naive(at));
            plant.Parameters.AddWithValue(ServerId);
            plant.Parameters.AddWithValue(ServerName);
            await plant.ExecuteNonQueryAsync(ct);
        }
    }

    private static DarlingAnalysisService ServiceWithBudgets(NpgsqlDataSource postgres, TimeSpan drillDowns) =>
        new(postgres)
        {
            OnDemandFamilyBudget = drillDowns,
            OnDemandDetectorBudget = drillDowns,
            OnDemandConfigCompareBudget = drillDowns,
            OnDemandDrillDownBudget = drillDowns,
            OnDemandPassEndBudget = drillDowns + TimeSpan.FromSeconds(0.25)
        };

    [Fact]
    public async Task ADelayAheadOfThePass_CountsAgainstThePassEnd_AndTheOpeningReadsAreNamedAsCut()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live pass clock test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await SeedAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* Every stage instant is three seconds from the call's entry and the pass end a quarter second later. On this
           store a pass that starts at once finishes every stage in far less. */
        var budget = TimeSpan.FromSeconds(3);
        var service = ServiceWithBudgets(postgres, budget);

        /* A first call in a process pays for loading the engine's code, which would use up a stage's three seconds and
           make the control below say something about the runner. A call with no budgets warms it first. */
        await DarlingMcpTools.AnalyzeServer(new DarlingAnalysisService(postgres).WithNoStageBudgets(), postgres, ServerName).WaitAsync(Limit, ct);

        var whole = await DarlingMcpTools.AnalyzeServer(service, postgres, ServerName).WaitAsync(Limit, ct);
        using (var doc = JsonDocument.Parse(whole))
        {
            Assert.True(doc.RootElement.GetProperty("status").GetString() != "timed_out", whole);
            Assert.False(doc.RootElement.TryGetProperty("reads_left_out", out _), whole);
            Assert.False(doc.RootElement.TryGetProperty("families_left_out", out _), whole);
        }

        /* The same call held up ahead of the pass for longer than the pass end: every instant has passed when the pass
           starts, so its opening reads are cut and the reply says so. */
        var heldFor = budget + TimeSpan.FromSeconds(0.75);
        long afterTheHold = 0;
        DarlingMcpTools.BeforeThePassForTests.Value = async () =>
        {
            await Task.Delay(heldFor, ct);
            afterTheHold = System.Diagnostics.Stopwatch.GetTimestamp();
        };
        string late;
        TimeSpan passAndReply;
        try
        {
            late = await DarlingMcpTools.AnalyzeServer(service, postgres, ServerName).WaitAsync(Limit, ct);
            passAndReply = System.Diagnostics.Stopwatch.GetElapsedTime(afterTheHold);
        }
        finally
        {
            DarlingMcpTools.BeforeThePassForTests.Value = null;
        }

        using var lateDoc = JsonDocument.Parse(late);
        Assert.True(lateDoc.RootElement.GetProperty("status").GetString() == "timed_out", late);
        var reads = lateDoc.RootElement.GetProperty("hints").GetProperty("reads_left_out").EnumerateArray()
            .Select(entry => entry.GetProperty("read").GetString()).ToList();
        Assert.Contains(StageTimeBudget.OpeningReads, reads);

        /* Nothing is left of the pass to run: the work after the hold is the cut and the reply, well inside the time the
           pass gives itself. */
        Assert.True(
            passAndReply < budget,
            $"the pass and the reply after a held entry took {passAndReply.TotalMilliseconds:0} ms, the pass gives itself {budget.TotalMilliseconds:0} ms in all");
    }

    private static async Task<long> WaitersAsync(NpgsqlConnection watcher, CancellationToken ct)
    {
        using var waiting = new NpgsqlCommand(
            "SELECT COUNT(*) FROM pg_locks WHERE NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database())", watcher);
        return (long)(await waiting.ExecuteScalarAsync(ct))!;
    }

    private static async Task WaitForWaitersAsync(NpgsqlConnection watcher, bool anyWaiting, CancellationToken ct)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
        limit.CancelAfter(Limit);
        while (true)
        {
            var waiters = await WaitersAsync(watcher, limit.Token);
            if (anyWaiting ? waiters >= 1 : waiters == 0)
                return;
            await Task.Delay(TimeSpan.FromMilliseconds(20), limit.Token);
        }
    }

    private static List<AnalysisFinding> ForcePlanFindings() =>
    [
        new AnalysisFinding
        {
            ServerId = ServerId,
            ServerName = ServerName,
            RootFactKey = "PLAN_REGRESSION",
            Remediation = new RemediationAction("PLAN_REGRESSION", "force", new[] { new ForcePlanTarget("SalesDb", 11, 22) })
        }
    ];

    /// <summary>The read is two statements. When the instant ends the second one, the forced-plan captures (#13012), what the first one read stays.</summary>
    [Theory]
    [InlineData("plan_correction", false)]
    [InlineData("query_store_forced_plans", true)]
    public async Task TheForcePlanStateRead_HeldOnItsTable_StopsAtThePassEnd_AndIsNamedAsLeftOut(string heldTable, bool keepsStates)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live force-plan state read bound test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var watcher = new NpgsqlConnection(scratch.ConnectionString);
        await watcher.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var findings = ForcePlanFindings();

        /* Nothing held and the instant not fired: the read finishes, and it was not cut. */
        using var neverFires = new CancellationTokenSource();
        var free = await DarlingForcePlanTargetStateReader.TryReadByAsync(postgres, ServerId, findings, 120, neverFires.Token)
            .WaitAsync(Limit, ct);
        Assert.NotNull(free.States);
        Assert.False(free.LeftOutForTime);

        /* The table the read joins is locked by another session. A command timeout far past the test's limit means only
           the instant can end the read. */
        using var instant = new CancellationTokenSource();
        using var locker = new NpgsqlConnection(scratch.ConnectionString);
        await locker.OpenAsync(ct);
        await using var held = await locker.BeginTransactionAsync(ct);
        using (var lockTable = new NpgsqlCommand($"LOCK TABLE {heldTable} IN ACCESS EXCLUSIVE MODE", locker, held))
            await lockTable.ExecuteNonQueryAsync(ct);

        try
        {
            var read = DarlingForcePlanTargetStateReader.TryReadByAsync(postgres, ServerId, findings, 120, instant.Token);
            await WaitForWaitersAsync(watcher, anyWaiting: true, ct);
            Assert.False(read.IsCompleted);
            instant.Cancel();

            /* The lock is still held: it is the instant that ends the wait. */
            await WaitForWaitersAsync(watcher, anyWaiting: false, ct);
            var cut = await read.WaitAsync(Limit, ct);
            Assert.True(cut.LeftOutForTime);
            Assert.Equal(keepsStates, cut.States is not null);
            Assert.Equal(DarlingForcePlanTargetStateReader.LeftOutForTimeReason, cut.UnavailableReason);
        }
        finally
        {
            await held.RollbackAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task AnalyzeServer_WithTheForcePlanStateTableHeld_ReturnsAtThePassEnd_AndNamesTheReadAsLeftOut()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live analyze_server force-plan state wiring test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await SeedAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            /* The drill-down stages end three seconds from the call's entry and the pass a quarter second later. The pass finds
               nothing of its own on the seeded benign wait, so the test hands the reply a finding with a force-plan target in
               its place, and the read the reply makes for it is the one under test. */
            var budget = TimeSpan.FromSeconds(3);
            var service = ServiceWithBudgets(postgres, budget);
            await DarlingMcpTools.AnalyzeServer(new DarlingAnalysisService(postgres).WithNoStageBudgets(), postgres, ServerName).WaitAsync(Limit, ct);

            using var locker = new NpgsqlConnection(scratch.ConnectionString);
            await locker.OpenAsync(ct);
            await using var held = await locker.BeginTransactionAsync(ct);
            DarlingMcpTools.FindingsForTests.Value = async () =>
            {
                /* The lock goes on once the pass is over, so only the reply's read waits on it. The store read's command
                   timeout is 75 seconds and the lock is held for the whole call, so only the pass end can end the read. */
                using var lockTable = new NpgsqlCommand("LOCK TABLE plan_correction IN ACCESS EXCLUSIVE MODE", locker, held);
                await lockTable.ExecuteNonQueryAsync(ct);
                return ForcePlanFindings();
            };

            string reply;
            TimeSpan took;
            var started = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                reply = await DarlingMcpTools.AnalyzeServer(service, postgres, ServerName).WaitAsync(Limit, ct);
                took = System.Diagnostics.Stopwatch.GetElapsedTime(started);
            }
            finally
            {
                DarlingMcpTools.FindingsForTests.Value = null;
                await held.RollbackAsync(CancellationToken.None);
            }

            using var doc = JsonDocument.Parse(reply);
            Assert.Equal("findings", doc.RootElement.GetProperty("status").GetString());
            var reads = doc.RootElement.GetProperty("reads_left_out").EnumerateArray()
                .Select(entry => entry.GetProperty("read").GetString()).ToList();
            Assert.Contains(StageTimeBudget.ForcePlanState, reads);
            Assert.Contains("state read was left out for time", doc.RootElement.GetProperty("caveat").GetString(), StringComparison.Ordinal);

            /* The call came back with the lock still held, at the pass end and nowhere near the read's own 75 seconds. */
            Assert.True(
                took < budget + TimeSpan.FromSeconds(6),
                $"the call took {took.TotalMilliseconds:0} ms with the pass end at {(budget + TimeSpan.FromSeconds(0.25)).TotalMilliseconds:0} ms");
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #11246: the slow-call line's tail phases start when the pass returns. The tool's test step holds the call for longer than the slow-call
    /// threshold ahead of the pass, so the time belongs to the pass, and the reply's force-plan state read after it is quick on this store.
    /// Before the fix the tail's clock started with the call, so its first phase held the hold as well.
    /// </summary>
    [Fact]
    public async Task AnalyzeServer_SlowCallLine_DoesNotCountThePassInTheRemediationStateRead()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live analyze_server slow-call line test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await SeedAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            var service = new DarlingAnalysisService(postgres).WithNoStageBudgets();
            await DarlingMcpTools.AnalyzeServer(service, postgres, ServerName).WaitAsync(Limit, ct);

            var hold = TimeSpan.FromSeconds(2.5);
            var logger = new CapturingTestLogger();
            DarlingMcpTools.BeforeThePassForTests.Value = () => Task.Delay(hold, ct);
            DarlingMcpTools.FindingsForTests.Value = () => Task.FromResult(ForcePlanFindings());
            try
            {
                await DarlingMcpTools.AnalyzeServer(service, postgres, ServerName, logger: logger).WaitAsync(Limit, ct);
            }
            finally
            {
                DarlingMcpTools.BeforeThePassForTests.Value = null;
                DarlingMcpTools.FindingsForTests.Value = null;
            }

            var match = System.Text.RegularExpressions.Regex.Match(logger.Joined, @"remediation state read (\d+) ms");
            Assert.True(match.Success, logger.Joined);
            var stateReadMs = long.Parse(match.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture);
            Assert.True(
                stateReadMs < hold.TotalMilliseconds / 2,
                $"the remediation state read took {stateReadMs} ms after a pass held for {hold.TotalMilliseconds:0} ms: {logger.Joined}");
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AReadThatFailsForItsOwnReason_AsThePassEndFires_IsNotLabelledLeftOutForTime()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live force-plan state failure label test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        /* An empty store has no plan_correction table, so the read fails for its own reason. */
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            /* The pass end fires the moment the failure is logged: the read has failed already, and the token is cancelled by
               the time the reader decides what to call it. */
            using var instant = new CancellationTokenSource();
            var logger = new FiresOnLog(instant);
            var read = await DarlingForcePlanTargetStateReader.TryReadByAsync(postgres, ServerId, ForcePlanFindings(), 120, instant.Token, logger)
                .WaitAsync(Limit, ct);

            Assert.True(instant.IsCancellationRequested);
            Assert.True(logger.Warned);
            Assert.False(read.LeftOutForTime);
            Assert.Null(read.States);
            Assert.NotEqual(DarlingForcePlanTargetStateReader.LeftOutForTimeReason, read.UnavailableReason);
            Assert.Contains("state read failed", read.UnavailableReason, StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private sealed class FiresOnLog(CancellationTokenSource instant) : Microsoft.Extensions.Logging.ILogger
    {
        public bool Warned { get; private set; }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == Microsoft.Extensions.Logging.LogLevel.Warning)
                Warned = true;
            instant.Cancel();
        }
    }
}

/// <summary>#10446: what a reply says when the pass's last instant ended the force-plan state read. No store is read.</summary>
public sealed class AnalyzeServerPassClockReplyTests
{
    [Fact]
    public void ALeftOutForcePlanStateRead_IsNamedInTheReply_WithoutSayingThePassStoredNothing()
    {
        var cuts = new StageTimeCuts([], null, [], null)
        {
            Reads = [StageTimeBudget.ForcePlanState],
            ReadBudget = StageTimeBudget.OnDemandPassEnd
        };

        var reply = Assert.IsType<System.Text.Json.Nodes.JsonObject>(
            StageTimeBudget.Attach(new { status = "findings" }, cuts, new JsonSerializerOptions()));
        var entry = Assert.Single(reply["reads_left_out"]!.AsArray())!.AsObject();
        Assert.Equal(StageTimeBudget.ForcePlanState, entry["read"]!.GetValue<string>());
        Assert.Equal(StageTimeBudget.Reason, entry["reason"]!.GetValue<string>());
        Assert.Equal(StageTimeBudget.OnDemandPassEnd.TotalSeconds, entry["budget_seconds"]!.GetValue<double>());
        Assert.Equal(StageTimeBudget.ForcePlanStateReadItWith, entry["read_it_with"]!.GetValue<string>());

        /* The findings are whole and were stored or not by the pass itself, so the read's sentence does not say they were not. */
        var sentence = StageTimeBudget.Describe(cuts)!;
        Assert.Contains("state read was left out for time", sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("not stored", sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("—", sentence, StringComparison.Ordinal);
        Assert.DoesNotContain(";", sentence, StringComparison.Ordinal);
        Assert.False(cuts.EndedWithoutAnAnswer);
        Assert.True(cuts.Any);
    }
}
