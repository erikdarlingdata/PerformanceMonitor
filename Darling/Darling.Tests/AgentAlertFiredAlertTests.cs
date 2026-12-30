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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>#14043: which firings the counts show, what the message says and what the Agent alerts check calls covered.</summary>
public sealed class AgentAlertFiredTests
{
    private static readonly DateTime Start = new(2026, 9, 10, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly AgentAlertIdentity Alert = new("srv", 1, "Read retry");

    /// <summary>One capture of <see cref="Alert"/>, <paramref name="quarter"/> collections after the start.</summary>
    private static AgentAlertCount At(int quarter, int? count, int? earlier = null, bool? enabled = true, DateTime? reset = null, DateTime? earlierReset = null) =>
        new(Start.AddMinutes(15 * quarter), Alert, enabled, 825, 0, null, Start, count, reset, earlier, earlierReset);

    private static long Firings(params AgentAlertCount[] captures) =>
        AgentAlertFirings.Judge(captures, static _ => null).Sum(f => f.Firings);

    [Fact]
    public void OnlyARise_IsAFiring()
    {
        Assert.Equal(3, Firings(At(1, 5, earlier: 2)));
        Assert.Equal(0, Firings(At(1, 5, earlier: 5)));
        Assert.Equal(0, Firings(At(1, 2, earlier: 5)));
    }

    [Fact]
    public void TheFirstCountOfAnAlert_IsTheStart_AndTheNextRiseCounts()
    {
        Assert.Equal(0, Firings(At(1, 7)));
        Assert.Equal(1, Firings(At(1, 7), At(2, 8)));
    }

    [Fact]
    public void AfterAFall_OnlyTheRisesFromTheNewStartCount()
    {
        var firing = Assert.Single(AgentAlertFirings.Judge(
            [At(1, 3, earlier: 10, earlierReset: Start.AddDays(-9)), At(2, 4), At(3, null), At(4, 6)], static _ => null));

        Assert.Equal(3, firing.Firings);
        Assert.Equal(6, firing.Newest.OccurrenceCount);
        Assert.False(firing.AtLeast);
    }

    [Fact]
    public void ARiseAcrossAReset_IsAtLeastThatMany()
    {
        var firing = Assert.Single(AgentAlertFirings.Judge([At(1, 5, earlier: 2, reset: Start)], static _ => null));

        Assert.True(firing.AtLeast);
        Assert.Contains("at least 3 new firings", AgentAlertFiredCard.Summary(firing), StringComparison.Ordinal);
    }

    [Fact]
    public void ARiseCounts_OnlyWhileTheAlertIsOnInThatCapture()
    {
        Assert.Equal(0, Firings(At(1, 5, earlier: 2, enabled: false)));
        Assert.Equal(1, Firings(At(1, 5, earlier: 2, enabled: false), At(2, 6)));
        Assert.Equal(3, Firings(At(1, 5, earlier: 2), At(2, 5, enabled: false)));
        Assert.Equal(3, Firings(At(1, 5, earlier: 2, enabled: null)));
    }

    [Fact]
    public void WhatWasAlreadySent_IsNotCountedAgain_AndStaysTheBaseline()
    {
        var firing = Assert.Single(AgentAlertFirings.Judge([At(1, 5, earlier: 2), At(2, 6)], static _ => Start.AddMinutes(15)));

        Assert.Equal(1, firing.Firings);
    }

    [Fact]
    public void ACaptureWithNoAlert_AndAnotherAlertWithTheSameId_ChangeNothing()
    {
        var none = new AgentAlertCount(Start.AddMinutes(15), null, null, null, null, null, null, null, null, null, null);
        var other = At(2, 50) with { Alert = Alert with { AlertName = "Another alert" } };

        Assert.Equal(0, Firings(none, other));
    }

    [Theory]
    [InlineData(825, 0, AlertSeverityLevel.Warning)]
    [InlineData(823, 0, AlertSeverityLevel.Critical)]
    [InlineData(824, 0, AlertSeverityLevel.Critical)]
    [InlineData(0, 21, AlertSeverityLevel.Warning)]
    [InlineData(0, 22, AlertSeverityLevel.Critical)]
    [InlineData(null, null, AlertSeverityLevel.Warning)]
    public void TheSeverity_IsTheOneSevereErrorGivesTheSameError(int? error, int? severity, AlertSeverityLevel expected) =>
        Assert.Equal(expected, AgentAlertFiredCard.Severity(new AgentAlertFiring(Alert, At(1, 5) with { MessageId = error, Severity = severity }, 1, false)));

    [Fact]
    public void TwoServersWithOneDisplayName_AndNamesThatDifferByCase_AreSeparateIncidents()
    {
        static string Key(int serverId, string name) => Assert.Single(AgentAlertFiredCard.BuildContext(
            "srv", serverId, new AgentAlertFiring(Alert with { AlertName = name }, At(1, 5), 1, false), static s => s).Incidents!).DedupKey;

        Assert.Equal(3, new[] { Key(1, "Read retry"), Key(2, "Read retry"), Key(1, "READ RETRY") }.Distinct().Count());
        Assert.Equal(Key(1, "Read retry"), Key(1, "Read retry"));
    }

    private static AgentAlertFact Fact(string name, int severity, int error, bool? enabled = true, int operators = 1, bool? fired = null) =>
        new(1, name, enabled, null, error, severity, null, null, null, null, null, null, 1, null, operators, operators, null, fired);

    private static List<AgentAlertFact> RequiredExcept(int error) =>
        [.. AgentAlertStatus.RequiredSeverities.Select(s => Fact($"Severity {s}", s, 0)),
            .. AgentAlertStatus.RequiredErrors.Where(e => e != error).Select(e => Fact($"Error {e}", 0, e))];

    private static readonly AgentAlertCoverage Reports = new(SevereErrorSources.None, true);

    [Fact]
    public void AnEnabledAlertWithoutAnOperator_IsCovered_WhileTheFiredAlertReports()
    {
        List<AgentAlertFact> alerts = [.. RequiredExcept(825), Fact("Error 825", 0, 825, operators: 0, fired: true)];

        var off = AgentAlertStatus.Evaluate(alerts);
        Assert.Equal([AgentAlertStatus.AlertWithoutOperator, AgentAlertStatus.FiredUnnotified], off.Gaps.Select(g => g.Code));
        Assert.Empty(off.CoveredAlertsWithoutOperator);

        var on = AgentAlertStatus.Evaluate(alerts, Reports);
        Assert.Equal(AgentAlertStatus.Ok, on.Word);
        Assert.Equal(["Error 825"], on.CoveredAlertsWithoutOperator);
        Assert.Equal(["Error 825"], on.CoveredFiredUnnotified);
        Assert.Equal("The Agent Alert Fired alert reports new firings of alerts without an operator: Error 825.", ViewerAgentAlertsText.CoveredLine(on));
        Assert.Equal(ViewerAgentAlertsText.NoGapsBesideFiredAlert, ViewerAgentAlertsText.GapsEmptyText(new ViewerAgentAlertsRead(on.Word, null, on, null)));
    }

    [Fact]
    public void AMissingAlert_AndADisabledOne_StayGaps_WhileTheFiredAlertReports()
    {
        var missing = AgentAlertStatus.Evaluate(RequiredExcept(825), Reports);
        Assert.Equal([825], Assert.Single(missing.Gaps).Missing);

        var disabled = AgentAlertStatus.Evaluate([.. RequiredExcept(825), Fact("Error 825", 0, 825, enabled: false, operators: 0, fired: true)], Reports);
        Assert.Equal([AgentAlertStatus.AlertDisabled, AgentAlertStatus.FiredUnnotified], disabled.Gaps.Select(g => g.Code));
        Assert.Empty(disabled.CoveredFiredUnnotified);
    }
}

/// <summary>#14043: the alert's pass over a live store, through the sweep the service runs.</summary>
[Collection("live-postgres")]
public sealed class AgentAlertFiredLiveTests
{
    private const int ServerId = 414043;
    private const string Name = "AGENT-FIRED-SRV";
    private const string Metric = "Agent Alert Fired";
    private static readonly DateTime Start = new(2026, 9, 10, 12, 0, 0, DateTimeKind.Utc);

    /// <summary>A store with one registered server, and the evaluator under test on a clock the test moves.</summary>
    private sealed class Rig(NpgsqlDataSource postgres, string connectionString, CancellationToken ct)
    {
        public NpgsqlDataSource Postgres => postgres;
        public string ConnectionString => connectionString;
        public CancellationToken Ct => ct;
        public DarlingSelfAlertTests.Harness H { get; } = new() { AgentAlertFiredEnabled = true, Now = Start };
        public DarlingSelfAlertEvaluator Evaluator { get; private set; } = null!;

        public List<AlertOutcome> Sent => H.Deliverer.Outcomes.Where(o => o.MetricName == Metric).ToList();

        /// <summary>A new evaluator over the same store, as after a service restart.</summary>
        public void Restart() => Evaluator = H.Build();

        public async Task Exec(string sql, params object?[] values)
        {
            await using var connection = await postgres.OpenConnectionAsync(ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, sql, values);
        }

        /// <summary>Stores one capture of the given alerts, all at the clock's time.</summary>
        public async Task Capture(params (string Name, int Count, int Operators, bool Enabled)[] alerts)
        {
            foreach (var (alert, index) in alerts.Select((a, i) => (a, i)))
            {
                await Exec(@"INSERT INTO collect.agent_alerts
(collection_id, collection_time, server_id, server_name, alert_id, alert_name, enabled, message_id, severity, last_occurrence, occurrence_count, has_notification, operator_count)
VALUES ($1,$2,$3,$4,$5,$6,$7,825,0,$2,$8,$9,$9)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(H.Now), ServerId, Name, index + 1, alert.Name, alert.Enabled, alert.Count, alert.Operators);
            }
        }

        public Task Capture(int count) => Capture(("Read retry", count, 0, true));

        public Task Sweep(bool connected = true, CollectorTargetEngine engine = CollectorTargetEngine.SqlServer) =>
            Evaluator.EvaluateStoreAlertsAsync(postgres, ServerId, Name, connected, ct, engine);

        /// <summary>The next collection: a quarter of an hour later, one capture, one sweep.</summary>
        public async Task Next(int count)
        {
            H.Now = H.Now.AddMinutes(15);
            await Capture(count);
            await Sweep();
        }

        public async Task<DateTime?> Mark()
        {
            await using var command = postgres.CreateCommand("SELECT alerted_at FROM collect.agent_alert_marks WHERE server_id = $1 AND mark_key = 'agent_alert_fired'");
            command.Parameters.AddWithValue(ServerId);
            return await command.ExecuteScalarAsync(ct) as DateTime?;
        }
    }

    private static async Task WithStoreAsync(Func<Rig, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Agent Alert Fired tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, Name, ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rig = new Rig(postgres, scratch.ConnectionString, ct);
        rig.Restart();
        await body(rig);
    }

    /// <summary>Answers a muted send as muted, and every other send with one report, until the test changes it.</summary>
    private sealed class Answering : IAlertDeliverer
    {
        public AlertDelivery? Answer { get; set; }

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
            Task.FromResult(outcome.Muted ? MutedReport : Answer);

        private static readonly AlertDelivery MutedReport = AlertDelivery.FromFanout(
            new EmailFanoutResult(AlertChannelOutcome.NotAttempted, null, AlertChannelOutcome.NotAttempted, null, AnyChannelConfigured: true),
            muted: true, trayChannelPresent: false);
    }

    [Fact]
    public Task TheFirstCaptureSaysNothing_ThenEachRiseIsOneMessage_AndAnEqualOrLowerCountIsNone() => WithStoreAsync(async rig =>
    {
        await rig.Next(5);
        Assert.Empty(rig.Sent);

        await rig.Next(5);
        Assert.Empty(rig.Sent);

        await rig.Next(7);
        var sent = Assert.Single(rig.Sent);
        Assert.Equal(AlertSeverityLevel.Warning, sent.Severity);
        Assert.Equal(2, sent.NumericCurrentValue);
        Assert.Contains("Read retry", sent.ShortMessage, StringComparison.Ordinal);

        await rig.Sweep();
        Assert.Single(rig.Sent);

        await rig.Next(1);
        Assert.Single(rig.Sent);
        await rig.Next(2);
        Assert.Equal(2, rig.Sent.Count);
    });

    [Fact]
    public Task EachEnabledAlertThatRose_HasItsOwnMessage_WithOrWithoutAnOperator() => WithStoreAsync(async rig =>
    {
        await rig.Capture(("With operator", 1, 1, true), ("Without operator", 1, 0, true), ("Off", 1, 0, false));
        await rig.Sweep();
        rig.H.Now = rig.H.Now.AddMinutes(15);
        await rig.Capture(("With operator", 2, 1, true), ("Without operator", 2, 0, true), ("Off", 2, 0, false), ("New", 9, 0, true));
        await rig.Sweep();

        Assert.Equal(2, rig.Sent.Count);
        Assert.Contains(rig.Sent, o => o.ShortMessage!.Contains("With operator", StringComparison.Ordinal));
        Assert.Contains(rig.Sent, o => o.ShortMessage!.Contains("Without operator", StringComparison.Ordinal));
    });

    [Fact]
    public Task AfterMissedCaptures_AndARestart_TheCountIsComparedWithTheLastStoredOne() => WithStoreAsync(async rig =>
    {
        await rig.Next(5);
        rig.Restart();
        rig.H.Now = rig.H.Now.AddDays(3);
        await rig.Next(9);

        Assert.Equal(4, Assert.Single(rig.Sent).NumericCurrentValue);

        rig.Restart();
        await rig.Sweep();
        Assert.Single(rig.Sent);
    });

    [Fact]
    public Task AFiringCapturedMoreThanADayAgo_IsNotAnnounced_AndIsStillTheBaseline() => WithStoreAsync(async rig =>
    {
        await rig.Next(5);
        rig.H.Now = rig.H.Now.AddMinutes(15);
        await rig.Capture(6);
        rig.H.Now = rig.H.Now.AddDays(2);
        await rig.Next(8);

        Assert.Equal(2, Assert.Single(rig.Sent).NumericCurrentValue);
    });

    [Fact]
    public Task AServerThatWentDown_StillReportsWhatWasCaptured() => WithStoreAsync(async rig =>
    {
        await rig.Next(5);
        rig.H.Now = rig.H.Now.AddMinutes(15);
        await rig.Capture(6);
        await rig.Sweep(connected: false);

        Assert.Single(rig.Sent);
    });

    [Theory]
    [InlineData(false, true, false)]
    [InlineData(true, false, false)]
    [InlineData(false, false, true)]
    public Task WhatFiredWhileTheAlertWasOff_IsNotAnnounced(bool masterOff, bool connected, bool restart) => WithStoreAsync(async rig =>
    {
        await rig.Next(5);
        Assert.NotNull(await rig.Mark());
        if (masterOff)
        {
            rig.H.Settings.AlertsEnabled = false;
        }
        else
        {
            rig.H.AgentAlertFiredEnabled = false;
        }

        if (restart)
        {
            rig.Restart();
        }

        await rig.Sweep(connected);
        Assert.Null(await rig.Mark());
        rig.H.Now = rig.H.Now.AddMinutes(15);
        await rig.Capture(6);

        rig.H.Settings.AlertsEnabled = true;
        rig.H.AgentAlertFiredEnabled = true;
        await rig.Sweep();
        Assert.Empty(rig.Sent);
        await rig.Next(7);
        Assert.Single(rig.Sent);
    });

    private static AlertDelivery Webhook(AlertChannelOutcome outcome) => AlertDelivery.FromFanout(
        new EmailFanoutResult(AlertChannelOutcome.NotAttempted, null, outcome, outcome == AlertChannelOutcome.Failed ? "500" : null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    [Theory]
    [InlineData(AlertChannelOutcome.Failed)]
    [InlineData(AlertChannelOutcome.Throttled)]
    [InlineData(AlertChannelOutcome.Folded)]
    public Task ASendThatReachedNobody_IsTriedAgain_AlsoAfterARestart(AlertChannelOutcome outcome) => WithStoreAsync(async rig =>
    {
        var answering = new Answering { Answer = Webhook(outcome) };
        rig.H.Deliverer.Inner = answering;
        await rig.Next(5);
        var start = await rig.Mark();
        await rig.Next(6);
        Assert.Single(rig.Sent);
        Assert.Equal(start, await rig.Mark());

        /* Not on every sweep. */
        rig.H.Now = rig.H.Now.AddSeconds(30);
        await rig.Sweep();
        Assert.Single(rig.Sent);

        rig.H.Now = rig.H.Now.AddMinutes(6);
        await rig.Sweep();
        Assert.Equal(2, rig.Sent.Count);

        answering.Answer = Webhook(AlertChannelOutcome.Delivered);
        rig.Restart();
        await rig.Sweep();
        Assert.Equal(3, rig.Sent.Count);
        Assert.True(await rig.Mark() > start);

        rig.H.Now = rig.H.Now.AddMinutes(30);
        await rig.Sweep();
        Assert.Equal(3, rig.Sent.Count);
    });

    /// <summary>A channel in Summary mode on the test's clock, with the real repeat budget, where every server was announced before.</summary>
    private sealed class Budgeted(Func<DateTime> now) : IAlertDeliverer
    {
        private readonly RepeatDeliveryBudget _budget = new();

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
            Task.FromResult<AlertDelivery?>(Send(outcome.ServerName, outcome.Context!.Incidents!.Select(static i => i.DedupKey).ToArray()));

        /// <summary>How many folded pairs the last message that went out carried.</summary>
        public int Carried { get; private set; }

        public AlertDelivery Send(string serverName, params string[] dedupKeys)
        {
            var decision = _budget.Evaluate(
                Metric, serverName,
                new IncidentCooldown.Decision(true, dedupKeys.Select(static k => "webhook:" + k).ToList(), now(), dedupKeys, false),
                TimeSpan.FromMinutes(20), aggregateRepeats: true);
            if (decision.ShouldSend)
            {
                Carried = decision.RosterEntryCount;
                _budget.Commit(decision);
                return Webhook(AlertChannelOutcome.Delivered);
            }

            return AlertDelivery.FromFanout(
                new EmailFanoutResult(AlertChannelOutcome.NotAttempted, null, AlertChannelOutcome.Folded, null, AnyChannelConfigured: true)
                {
                    WebhookTickets = decision.FoldedTickets
                },
                muted: false, trayChannelPresent: false);
        }
    }

    [Fact]
    public Task AFoldedFiring_ThatAnotherServersMessageNamed_IsNotTriedAgain() => WithStoreAsync(async rig =>
    {
        var channel = new Budgeted(() => rig.H.Now);
        rig.H.Deliverer.Inner = channel;
        await rig.Next(5);
        var start = await rig.Mark();
        Assert.True(channel.Send("OTHER-SRV", "other-key").Sent);
        await rig.Next(6);
        Assert.Single(rig.Sent);
        Assert.Equal(start, await rig.Mark());

        rig.H.Now = rig.H.Now.AddMinutes(6);
        Assert.True(channel.Send("OTHER-SRV", "other-key").Sent);
        await rig.Sweep();
        Assert.Single(rig.Sent);
        Assert.True(await rig.Mark() > start);

        rig.H.Now = rig.H.Now.AddMinutes(6);
        await rig.Sweep();
        Assert.Single(rig.Sent);

        await rig.Next(8);
        Assert.Equal(2, rig.Sent.Count);
        Assert.Equal(2, rig.Sent[^1].NumericCurrentValue);
    });

    [Fact]
    public Task OfTwoAlertsOnOneServer_AMessageForOne_NamesTheOtherOnlyOnceItWasFolded() => WithStoreAsync(async rig =>
    {
        var channel = new Budgeted(() => rig.H.Now);
        rig.H.Deliverer.Inner = channel;
        rig.H.Now = rig.H.Now.AddMinutes(15);
        await rig.Capture(("Read retry", 5, 0, true), ("Disk error", 5, 0, true));
        await rig.Sweep();
        var start = await rig.Mark();

        rig.H.Now = rig.H.Now.AddMinutes(15);
        await rig.Capture(("Read retry", 6, 0, true), ("Disk error", 6, 0, true));
        await rig.Sweep();
        Assert.Equal(2, rig.Sent.Count);
        Assert.Equal(0, channel.Carried);
        Assert.Equal(start, await rig.Mark());
        var keys = rig.Sent.Select(static o => Assert.Single(o.Context!.Incidents!).DedupKey).ToList();
        Assert.NotEqual(keys[0], keys[1]);

        rig.H.Now = rig.H.Now.AddMinutes(21);
        Assert.True(channel.Send(Name, keys[0]).Sent);
        Assert.Equal(1, channel.Carried);
        await rig.Sweep();
        Assert.Equal(2, rig.Sent.Count);
        Assert.True(await rig.Mark() > start);
    });

    [Fact]
    public Task AFiringCapturedAfterTheNamedOne_IsStillReported_AndTriedAgainWhileNoMessageNamesIt() => WithStoreAsync(async rig =>
    {
        var channel = new Budgeted(() => rig.H.Now);
        rig.H.Deliverer.Inner = channel;
        await rig.Next(5);
        var start = await rig.Mark();
        Assert.True(channel.Send("OTHER-SRV", "other-key").Sent);
        await rig.Next(6);
        Assert.Single(rig.Sent);

        rig.H.Now = rig.H.Now.AddMinutes(6);
        Assert.True(channel.Send("OTHER-SRV", "other-key").Sent);
        await rig.Capture(9);
        await rig.Sweep();
        Assert.Equal(2, rig.Sent.Count);
        Assert.Equal(3, rig.Sent[^1].NumericCurrentValue);
        Assert.Equal(start, await rig.Mark());

        rig.H.Now = rig.H.Now.AddMinutes(6);
        await rig.Sweep();
        Assert.Equal(3, rig.Sent.Count);
        Assert.Equal(3, rig.Sent[^1].NumericCurrentValue);
    });

    [Fact]
    public Task WhileOneAlertWaits_TheOthersAreNotSentAgain() => WithStoreAsync(async rig =>
    {
        await rig.Capture(("First", 1, 0, true), ("Second", 1, 0, true));
        await rig.Sweep();
        rig.H.Now = rig.H.Now.AddMinutes(15);
        await rig.Capture(("First", 2, 0, true), ("Second", 1, 0, true));
        await rig.Sweep();

        /* The next capture falls inside the first alert's cooldown, and only the second alert may be sent. */
        rig.H.Settings.CooldownMinutes = 60;
        rig.H.Now = rig.H.Now.AddMinutes(15);
        await rig.Capture(("First", 4, 0, true), ("Second", 2, 0, true));
        await rig.Sweep();
        await rig.Sweep();
        Assert.Equal(2, rig.Sent.Count);

        rig.H.Now = rig.H.Now.AddMinutes(60);
        await rig.Sweep();
        Assert.Equal(3, rig.Sent.Count);
        Assert.Contains("First", rig.Sent[^1].ShortMessage, StringComparison.Ordinal);
        Assert.Equal(2, rig.Sent[^1].NumericCurrentValue);
    });

    [Fact]
    public Task AMutedFiring_IsRecordedOnce_AndIsNotSentWhenTheMuteEnds() => WithStoreAsync(async rig =>
    {
        await rig.Next(5);
        rig.H.Muted = true;
        await rig.Next(6);
        Assert.True(Assert.Single(rig.Sent).Muted);

        rig.H.Muted = false;
        rig.H.Now = rig.H.Now.AddMinutes(30);
        await rig.Sweep();
        Assert.Single(rig.Sent);
    });

    [Fact]
    public Task EveryFiringUnderAMute_IsMuted_AlsoInsideTheCooldown() => WithStoreAsync(async rig =>
    {
        rig.H.Deliverer.Inner = new Answering { Answer = Webhook(AlertChannelOutcome.Delivered) };
        rig.H.Settings.CooldownMinutes = 60;
        await rig.Next(5);
        rig.H.Muted = true;
        await rig.Next(6);
        await rig.Next(7);

        rig.H.Muted = false;
        rig.H.Now = rig.H.Now.AddMinutes(90);
        await rig.Sweep();
        Assert.Equal(2, rig.Sent.Count);
        Assert.All(rig.Sent, o => Assert.True(o.Muted));
    });

    [Fact]
    public Task AFiringUnderAMute_InsideTheCooldownOfAnEarlierSend_IsNotSentAfterTheMute() => WithStoreAsync(async rig =>
    {
        rig.H.Deliverer.Inner = new Answering { Answer = Webhook(AlertChannelOutcome.Delivered) };
        rig.H.Settings.CooldownMinutes = 60;
        await rig.Next(5);
        await rig.Next(6);
        rig.H.Muted = true;
        await rig.Next(7);

        rig.H.Muted = false;
        rig.H.Now = rig.H.Now.AddMinutes(90);
        await rig.Sweep();
        Assert.Equal([false, true], rig.Sent.Select(o => o.Muted));
    });

    [Fact]
    public Task AFiringAfterAMute_StillWaitsForTheCooldownOfTheSendBeforeIt() => WithStoreAsync(async rig =>
    {
        rig.H.Deliverer.Inner = new Answering { Answer = Webhook(AlertChannelOutcome.Delivered) };
        rig.H.Settings.CooldownMinutes = 60;
        await rig.Next(5);
        await rig.Next(6);
        rig.H.Muted = true;
        await rig.Next(7);

        rig.H.Muted = false;
        await rig.Next(9);
        Assert.Equal([false, true], rig.Sent.Select(o => o.Muted));

        rig.H.Now = rig.H.Now.AddMinutes(30);
        await rig.Sweep();
        Assert.Equal([false, true, false], rig.Sent.Select(o => o.Muted));
        Assert.Equal(2, rig.Sent[^1].NumericCurrentValue);
    });

    [Fact]
    public Task AClockThatStepsBackALittle_DoesNotRepeatTheLastFiring() => WithStoreAsync(async rig =>
    {
        await rig.Next(5);
        await rig.Next(6);
        Assert.Single(rig.Sent);

        var sentAt = rig.H.Now;
        rig.H.Now = sentAt.AddMinutes(-2);
        await rig.Sweep();
        rig.H.Now = sentAt.AddMinutes(60);
        await rig.Sweep();
        Assert.Single(rig.Sent);
    });

    [Fact]
    public Task TheAlertIsOffByDefault() => WithStoreAsync(async rig =>
    {
        rig.H.AgentAlertFiredEnabled = new DarlingConfig().Alerts.AgentAlertFiredEnabled;
        await rig.Next(5);
        await rig.Next(6);

        Assert.Empty(rig.Sent);
        await using var command = rig.Postgres.CreateCommand("INSERT INTO config.config_alert_settings (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET id = 1 RETURNING agent_alert_fired_enabled");
        Assert.Equal(false, await command.ExecuteScalarAsync(rig.Ct));
    });

    [Fact]
    public Task TheCheckCallsAnAlertCovered_OnlyWhileTheFiredAlertWouldReport() => WithStoreAsync(async rig =>
    {
        await rig.Exec("INSERT INTO config.config_alert_settings (id) VALUES (1) ON CONFLICT (id) DO NOTHING");
        async Task<AgentAlertCoverage> Coverage() =>
            await SevereErrorCoverage.ReadAgentAlertCoverageForServerAsync(rig.Postgres, ServerId, DateTime.UtcNow, cancellationToken: rig.Ct);

        Assert.False((await Coverage()).FiredAlert);
        await rig.Exec("UPDATE config.config_alert_settings SET agent_alert_fired_enabled = TRUE WHERE id = 1");
        Assert.Equal(new AgentAlertCoverage(SevereErrorSources.None, true), await Coverage());

        /* Each of these stops the alert, so each one takes the coverage away until it is undone. */
        foreach (var (stop, undo) in new[]
        {
            ("UPDATE config.config_alert_settings SET enabled = FALSE WHERE id = 1", "UPDATE config.config_alert_settings SET enabled = TRUE WHERE id = 1"),
            ("UPDATE servers SET is_enabled = FALSE", "UPDATE servers SET is_enabled = TRUE"),
            ("UPDATE servers SET sql_engine_edition = 8", "UPDATE servers SET sql_engine_edition = 3"),
            ("UPDATE servers SET is_aws_rds = TRUE", "UPDATE servers SET is_aws_rds = FALSE"),
            ($"INSERT INTO config.config_collector_schedules (collector_name, server_id, enabled) VALUES ('agent_alerts', {ServerId}, FALSE)",
                "DELETE FROM config.config_collector_schedules"),
            ($"INSERT INTO config_mute_rules (id, enabled, created_at_utc, server_id, metric_name, reason, action) VALUES ('m', TRUE, now() AT TIME ZONE 'utc', {ServerId}, '{Metric}', 'test', 'mute')",
                "DELETE FROM config_mute_rules"),
        })
        {
            await rig.Exec(stop);
            Assert.False((await Coverage()).FiredAlert, stop);
            await rig.Exec(undo);
            Assert.True((await Coverage()).FiredAlert, undo);
        }

        /* The alert names no database, so a rule for one database does not mute it. */
        await rig.Exec("INSERT INTO config_mute_rules (id, enabled, created_at_utc, server_id, metric_name, database_pattern, reason, action) VALUES ('d', TRUE, now() AT TIME ZONE 'utc', $1, $2, 'Sales', 'test', 'mute')", ServerId, Metric);
        Assert.True((await Coverage()).FiredAlert);

        /* A store an older service has not migrated: the Severe Error alert still covers. */
        await rig.Exec("UPDATE config.config_alert_settings SET severe_error_enabled = TRUE WHERE id = 1");
        await rig.Exec("ALTER TABLE config.config_alert_settings DROP COLUMN agent_alert_fired_enabled");
        Assert.Equal(new AgentAlertCoverage(SevereErrorSources.SystemHealth, false), await Coverage());
    });

    [Fact]
    public Task EverySurface_ShowsTheAlertWithoutAnOperatorAsCovered() => WithStoreAsync(async rig =>
    {
        rig.H.Now = DateTime.UtcNow.AddMinutes(-20);
        await rig.Capture(1);
        rig.H.Now = DateTime.UtcNow.AddMinutes(-5);
        await rig.Capture(2);
        await rig.Exec("INSERT INTO config.config_alert_settings (id) VALUES (1) ON CONFLICT (id) DO NOTHING");
        await using var viewer = new ViewerDataService(rig.ConnectionString);

        async Task<string[]> CodesEverywhereAsync()
        {
            using var tool = JsonDocument.Parse(await DarlingMcpAgentAlertTools.GetAgentAlerts(rig.Postgres, Name, cancellationToken: rig.Ct));
            var codes = tool.RootElement.GetProperty("gaps").EnumerateArray().Select(g => g.GetProperty("code").GetString()!).ToArray();
            var read = await viewer.ReadAgentAlertsAsync(new DarlingServer(ServerId, Name, Name, true, 16, engineKind: MonitoredEngineKind.SqlServer), DateTime.UtcNow, cancellationToken: rig.Ct);
            Assert.Equal(codes, read.InstanceStatus!.Gaps.Select(g => g.Code));
            Assert.Equal(tool.RootElement.GetProperty("covered_alerts_without_operator").EnumerateArray().Select(a => a.GetString()), read.InstanceStatus.CoveredAlertsWithoutOperator);
            Assert.Equal(tool.RootElement.GetProperty("covered_fired_unnotified").EnumerateArray().Select(a => a.GetString()), read.InstanceStatus.CoveredFiredUnnotified);
            var chip = await viewer.GetAgentAlertGapsAsync(ServerId, DateTime.UtcNow, rig.Ct);
            Assert.Equal((await viewer.GetAgentAlertGapsFleetAsync([ServerId], DateTime.UtcNow, rig.Ct))[ServerId].Select(g => g.Code), chip.Select(g => g.Code));
            Assert.Equal((await DarlingFleetReader.ReadAgentAlertGapsAsync(rig.Postgres, DateTime.UtcNow, rig.Ct))[ServerId].Select(g => g.Code).Contains("alert_without_operator"),
                chip.Any(g => g.Code == "alert_without_operator"));
            return codes;
        }

        var off = await CodesEverywhereAsync();
        Assert.Contains("alert_without_operator", off);
        Assert.Contains("fired_unnotified", off);

        await rig.Exec("UPDATE config.config_alert_settings SET agent_alert_fired_enabled = TRUE WHERE id = 1");
        Assert.Equal(off.Except(["alert_without_operator", "fired_unnotified"]), await CodesEverywhereAsync());

        /* The Agent Alert Gaps alert reads the same coverage. */
        rig.H.AgentAlertSetupEnabled = true;
        rig.H.Now = DateTime.UtcNow;
        await rig.Sweep();
        var gaps = Assert.Single(rig.H.Deliverer.Outcomes, o => o.MetricName == "Agent Alert Gaps");
        Assert.DoesNotContain("alert_without_operator", gaps.ShortMessage, StringComparison.Ordinal);
    });

    [Fact]
    public Task AStoreAtV421_GainsTheSwitchOff_AndTheViewerWritesItOnlyThere() => WithStoreAsync(async rig =>
    {
        await rig.Exec("INSERT INTO config.config_alert_settings (id) VALUES (1) ON CONFLICT (id) DO NOTHING");
        await rig.Exec("ALTER TABLE config.config_alert_settings DROP COLUMN agent_alert_fired_enabled");
        await rig.Exec("DELETE FROM darling_schema_version WHERE version >= 422");

        await using (var old = new ViewerDataService(rig.ConnectionString))
        {
            Assert.False(await old.StoreHasAgentAlertFiredSwitchAsync(rig.Ct));
            var row = await old.GetAlertSettingsAsync(rig.Ct);
            Assert.False(row!.AgentAlertFiredEnabled);
            await old.UpsertAlertSettingsAsync(row, rig.Ct);
        }

        await using (var connection = await rig.Postgres.OpenConnectionAsync(rig.Ct))
        {
            Assert.Equal(LadderCounts.Above(421), await PgMigrations.MigrateAsync(connection, rig.Ct));
        }

        await using var viewer = new ViewerDataService(rig.ConnectionString);
        var opened = await viewer.GetAlertSettingsAsync(rig.Ct);
        Assert.False(opened!.AgentAlertFiredEnabled);
        var edited = await viewer.GetAlertSettingsAsync(rig.Ct);
        edited!.AgentAlertFiredEnabled = true;
        await viewer.SaveAlertSettingsAsync(opened, edited, rig.Ct);
        Assert.True((await viewer.GetAlertSettingsAsync(rig.Ct))!.AgentAlertFiredEnabled);
    });
}
