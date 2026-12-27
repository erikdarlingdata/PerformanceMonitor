/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4732: a custom alert rule waits on two times that are stamped ahead of the clock and compared to it raw. The per-rule
/// cadence (<c>NextDueAt</c>, saved with the rule's state, so it survives a restart) is <c>now + interval</c> when a pass
/// runs; the failed-send retry is <c>now + delay</c>, never more than <c>FailedSendRetryCap</c>. A wall clock that steps
/// backwards after either is stamped leaves it further ahead than it was ever written, and left raw it skipped the rule
/// (or held the alert back) until the clock caught up. Each now counts as due when it is more than the longest lead its
/// writer stamps ahead of the clock, and is honoured up to that lead. These run on a clock the test owns; the cadence
/// decision is driven through <see cref="CustomAlertEvaluator.CadenceIsWaiting"/> and the retry through the
/// evaluator's decision half (<see cref="CustomAlertEvaluator.ApplyValueAsync"/>), so no store is read or written.
/// </summary>
[Collection("live-postgres")]
public sealed class CustomAlertClockStepTests
{
    private const int ServerId = 7;
    private const long RuleId = 4732;
    private const string DisplayName = "alpha-01";

    private static readonly TimeSpan Cap = TimeSpan.FromMinutes(15);

    // Warning at >= 25, fires on the first breach and resolves on the first clear.
    private const string DefinitionJson =
        "{\"metric\":{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"hours\":0.25}," +
        "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":25,\"criticalThreshold\":40}," +
        "\"hysteresis\":{\"breachSamples\":1,\"clearSamples\":1}," +
        "\"scope\":{\"mode\":\"servers\",\"servers\":[\"alpha-01\"]}}";

    private static readonly DateTime Now = new(2026, 9, 29, 12, 0, 0, DateTimeKind.Utc);
    private static readonly TimeSpan Minute = TimeSpan.FromSeconds(60);

    // ---- The per-rule cadence -------------------------------------------------------------------------------

    [Fact]
    public void ARuleThatHasNeverRun_IsNotWaiting()
    {
        Assert.False(CustomAlertEvaluator.CadenceIsWaiting(null, Now, Minute));
    }

    [Fact]
    public void ARuleStampedDueAnHourAhead_OnASixtySecondCadence_EvaluatesNow_AndOneDueInThirtySecondsWaits()
    {
        // The clock stepped back: the saved due time is an hour ahead, though it was written as now + 60 seconds.
        Assert.False(CustomAlertEvaluator.CadenceIsWaiting(Now.AddHours(1), Now, Minute), "a rule stamped an hour ahead must evaluate now");

        // The normal wait: 30 of the 60 seconds are left.
        Assert.True(CustomAlertEvaluator.CadenceIsWaiting(Now.AddSeconds(30), Now, Minute), "a rule with 30 seconds left still waits");
    }

    [Fact]
    public void TheClampIsStrictlyMoreThanOneInterval_SoAFullIntervalAheadStillWaits()
    {
        // now + interval is what a pass writes, so that exact lead is a normal wait...
        Assert.True(CustomAlertEvaluator.CadenceIsWaiting(Now + Minute, Now, Minute));

        // ...and one tick more can only be a step backwards.
        Assert.False(CustomAlertEvaluator.CadenceIsWaiting(Now + Minute + TimeSpan.FromTicks(1), Now, Minute));
    }

    [Theory]
    [InlineData(60, 0, false)]      // due this instant
    [InlineData(60, -1, false)]     // due a second ago
    [InlineData(60, -3600, false)]  // overdue by an hour (the service was stopped)
    [InlineData(60, 1, true)]
    [InlineData(60, 59, true)]
    [InlineData(300, 299, true)]    // a slower rule waits out its own, longer interval
    [InlineData(300, 3600, false)]
    [InlineData(1, 3600, false)]
    public void TheDecisionIsMadeAgainstTheRulesOwnInterval(int intervalSeconds, int dueInSeconds, bool waiting)
    {
        Assert.Equal(
            waiting,
            CustomAlertEvaluator.CadenceIsWaiting(Now.AddSeconds(dueInSeconds), Now, TimeSpan.FromSeconds(intervalSeconds)));
    }


    // ---- The failed-send retry -------------------------------------------------------------------------------

    [Fact]
    public async Task ARetryStampedFarPastTheCap_IsDueNow_AndAnAlertIsNotHeldUntilTheClockCatchesUp()
    {
        await using var rig = new Rig();
        rig.Deliverer.Report = _ => FailedByWebhook();

        // The rising edge fails: the retry is stamped a minute ahead.
        await rig.PassAsync(Now, 30);
        Assert.Single(rig.Deliverer.Outcomes);

        // The clock steps back an hour: the stamp is now 61 minutes ahead of it, far past the 15 minute cap.
        await rig.PassAsync(Now.AddHours(-1), 30);
        Assert.Equal(2, rig.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task ARetryInsideTheCap_StillWaits_UpToTheCapExactly()
    {
        await using var rig = new Rig();
        rig.Deliverer.Report = _ => FailedByWebhook();
        await rig.PassAsync(Now, 30);
        Assert.Single(rig.Deliverer.Outcomes);

        // 11 minutes ahead (the stamp is at Now + 1 minute): inside the cap, so it is a wait, not a step.
        await rig.PassAsync(Now.AddMinutes(-10), 30);
        Assert.Single(rig.Deliverer.Outcomes);

        // Exactly the cap ahead: still the longest wait the writer can record, and it still waits.
        await rig.PassAsync(Now.AddMinutes(1) - Cap, 30);
        Assert.Single(rig.Deliverer.Outcomes);
    }

    [Fact]
    public async Task ARetryOneSecondPastTheCapAhead_IsDueNow()
    {
        await using var rig = new Rig();
        rig.Deliverer.Report = _ => FailedByWebhook();
        await rig.PassAsync(Now, 30);
        Assert.Single(rig.Deliverer.Outcomes);

        await rig.PassAsync(Now.AddMinutes(1) - Cap - TimeSpan.FromSeconds(1), 30);
        Assert.Equal(2, rig.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task AFullCapWait_IsNotCutShort_WhenTheStreakHasReachedTheCap()
    {
        await using var rig = new Rig();
        rig.Deliverer.Report = _ => FailedByWebhook();
        await rig.PassAsync(Now, 30);

        // 1, 2, 4, 8 minutes, then the 15 minute cap: each retry goes out when it is due.
        var at = Now;
        var sent = 1;
        foreach (var minutes in new[] { 1, 2, 4, 8, 15 })
        {
            at = at.AddMinutes(minutes);
            await rig.PassAsync(at, 30);
            Assert.Equal(++sent, rig.Deliverer.Outcomes.Count);
        }

        // The last stamp is a full cap ahead. A pass just short of it is a legitimate wait and sends nothing.
        await rig.PassAsync(at.AddMinutes(14).AddSeconds(59), 30);
        Assert.Equal(sent, rig.Deliverer.Outcomes.Count);
        await rig.PassAsync(at.AddMinutes(15), 30);
        Assert.Equal(sent + 1, rig.Deliverer.Outcomes.Count);
    }

    private sealed class StagedDeliverer : IAlertDeliverer
    {
        public List<AlertOutcome> Outcomes { get; } = new();

        /// <summary>What the channels did with a delivery: the answer <see cref="DeliverAndReportAsync"/> gives.</summary>
        public Func<AlertOutcome, AlertDelivery?>? Report { get; set; }

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            Outcomes.Add(outcome);
            return Task.CompletedTask;
        }

        public async Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            await DeliverAsync(outcome, cancellationToken);
            return Report?.Invoke(outcome);
        }
    }

    [Fact]
    public async Task AClockThatSteppedBack_StillRefreshesTheRuleCache()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (owner/superuser) to run the rule cache live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var rules = new CustomAlertRuleStore(dataSource, StorageCommandDeadlines.McpReadSeconds);
        var evaluator = new CustomAlertEvaluator(
            rules, new CustomAlertStateStore(dataSource, StorageCommandDeadlines.McpReadSeconds), dataSource, new StagedDeliverer(),
            isAlertMuted: _ => false, alertsEnabled: static () => true,
            new PgAlertHistoryStore(dataSource, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds),
            defaultIntervalSeconds: 60, cacheTtl: TimeSpan.FromSeconds(30), new CapturingTestLogger());
        var monitored = new[] { (1, "PROD01") };
        Assert.Empty((await evaluator.BuildHealthReportAsync(monitored, ct))!.NeverFiringRules);

        /* The clock steps back an hour after that refresh, so the refresh time is an hour ahead of now. */
        typeof(CustomAlertEvaluator).GetField("_cacheRefreshedUtc", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
            .SetValue(evaluator, DateTime.UtcNow.AddHours(1));
        Assert.IsType<CustomAlertRuleResult.Ok>(await rules.CreateAsync(
            "added after the step", null,
            "{\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"hours\":0.25},"
            + "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1},\"scope\":{\"mode\":\"servers\",\"servers\":[\"NOT_MONITORED\"]}}",
            true, "test", ct));

        Assert.Single((await evaluator.BuildHealthReportAsync(monitored, ct))!.NeverFiringRules);
    }

    /// <summary>#13492: a rule saved with a display name runs for the one server that has it. A display name two servers share runs for none.</summary>
    [Fact]
    public async Task ARuleSavedWithADisplayName_AppliesToTheOneServerThatHasIt()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (owner/superuser) to run the display name scope live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var insert = dataSource.CreateCommand(
            "INSERT INTO servers (server_id, server_name, display_name) VALUES (1, 'host-a', 'Sales'), (2, 'host-b', 'Twin'), (3, 'host-c', 'Twin')"))
        {
            await insert.ExecuteNonQueryAsync(ct);
        }

        static string Scoped(string server) =>
            "{\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"hours\":0.25},"
            + "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1},\"scope\":{\"mode\":\"servers\",\"servers\":[\"" + server + "\"]}}";
        var rules = new CustomAlertRuleStore(dataSource, StorageCommandDeadlines.McpReadSeconds);
        Assert.IsType<CustomAlertRuleResult.Ok>(await rules.CreateAsync("one server", null, Scoped("Sales"), true, "test", ct));
        var shared = Assert.IsType<CustomAlertRuleResult.Ok>(await rules.CreateAsync("two servers", null, Scoped("Twin"), true, "test", ct)).Rule!;
        var evaluator = new CustomAlertEvaluator(
            rules, new CustomAlertStateStore(dataSource, StorageCommandDeadlines.McpReadSeconds), dataSource, new StagedDeliverer(),
            isAlertMuted: _ => false, alertsEnabled: static () => true,
            new PgAlertHistoryStore(dataSource, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds),
            defaultIntervalSeconds: 60, cacheTtl: TimeSpan.FromSeconds(30), new CapturingTestLogger());

        var report = await evaluator.BuildHealthReportAsync(new[] { (1, "host-a"), (2, "host-b"), (3, "host-c") }, ct);

        Assert.Equal(shared.Id, Assert.Single(report!.NeverFiringRules).RuleId);
        var test = JsonNode.Parse(await DarlingMcpCustomAlertTools.TestCustomAlertRule(dataSource, definition: Scoped("Sales")))!;
        Assert.Single(test["results"]!.AsArray());
    }

    /// <summary>One evaluator over a deliverer we control, plus the (rule, server) state carried from pass to pass the way
    /// the store would carry it. The data source is never opened by a fire.</summary>
    private sealed class Rig : IAsyncDisposable
    {
        private readonly NpgsqlDataSource _dataSource =
            NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=x;Password=x;Database=x;Timeout=1");

        public StagedDeliverer Deliverer { get; } = new();
        public CapturingTestLogger Log { get; } = new();
        public CustomAlertRule Row { get; } = new(RuleId, "clock step rule", DefinitionJson, null, true, 1, Now, Now, null);
        public CustomAlertRuleDefinition Definition { get; }
        public CustomAlertEvaluator Evaluator { get; }
        public CustomAlertRuleState State { get; set; } = CustomAlertRuleState.Fresh(1);

        public Rig()
        {
            var (definition, error) = CustomAlertRuleDefinition.TryParse(DefinitionJson);
            Assert.True(definition is not null, error);
            Definition = definition!;

            Evaluator = new CustomAlertEvaluator(
                new CustomAlertRuleStore(_dataSource, StorageCommandDeadlines.McpReadSeconds), new CustomAlertStateStore(_dataSource, StorageCommandDeadlines.McpReadSeconds), _dataSource, Deliverer,
                isAlertMuted: _ => false, alertsEnabled: static () => true, new PgAlertHistoryStore(_dataSource, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds),
                defaultIntervalSeconds: 0, cacheTtl: TimeSpan.Zero, Log);
        }

        /// <summary>One sweep of the rule against this server: the value observed at <paramref name="at"/>.</summary>
        public async Task PassAsync(DateTime at, double value) =>
            State = await Evaluator.ApplyValueAsync(
                Row, Definition, ServerId, DisplayName, at, at.AddSeconds(30), value, State,
                TestContext.Current.CancellationToken);

        public ValueTask DisposeAsync() => _dataSource.DisposeAsync();
    }

    private static AlertDelivery FailedByWebhook() => AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.NotAttempted, SendError: null,
            WebhookOutcome: AlertChannelOutcome.Failed, WebhookSendError: "Slack: 429 Too Many Requests", AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);
}
