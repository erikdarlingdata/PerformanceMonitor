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
using System.Threading.Tasks;
using CsCheck;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5469: property tests for the webhook cooldown under PagerDuty auto-resolve. PR 5368 shipped a delivered resolve that
/// cleared only the firing alert's cooldown entry. The recovery stamped its own entry on its first send and nothing cleared
/// it, so a server that went down, came back, went down and came back inside the cooldown had its second resolve
/// throttled and the second PagerDuty incident stayed open. The example-based tests that followed pin the hand-picked
/// down, up, down, up flap. These generate sequences of down and up events over four subjects (two servers and two
/// replicas of one availability group), each with a random gap and a random PagerDuty success or failure, run them through
/// the real <see cref="WebhookAlertService"/> fan-out event by event, and check the cooldown's promises after every one.
/// <para>
/// The cooldown reads the real clock, so a gap is modelled by the window the event is sent with. A short gap is an event
/// sent with a 60 minute window straight after the one before (every entry still inside it). A long gap is an event sent
/// with a zero window, which expires every entry the way waiting out the window would. The service reads the window from
/// its settings on every call, so one service carries its cooldown entries across the whole sequence.
/// </para>
/// <para>
/// The model the properties share is what the code states. A delivered send stamps its own cooldown entry. A delivered
/// recovery forgets the firing's entry and a delivered firing forgets the recovery's entry (the re-arm), so the next
/// edge of the pair is a first notice. A failed send stamps and clears nothing. A long gap expires every entry.
/// </para>
/// </summary>
public sealed class WebhookCooldownAutoResolvePropertyTests
{
    private const int Iterations = 200;

    private static readonly AlertBranding Branding = new("Performance Monitor", null);

    private sealed record Subject(string ServerId, string Firing, string Recovery, string? Replica)
    {
        public AlertContext? Context => Replica is null ? null : AgAlertContexts.ForReplica("OrdersAG", Replica);

        // The incident's PagerDuty dedup key: the firing's, which the recovery's resolve closes.
        public string IncidentKey => Replica is null ? $"{ServerId}:{Firing}" : $"{ServerId}:{Firing}:OrdersAG:{Replica}";
    }

    private static readonly Subject[] Subjects =
    {
        new("261742202", "Server Unreachable", "Server Restored", null),
        new("261742203", "Server Unreachable", "Server Restored", null),
        new("261742204", "AG Replica Disconnected", "AG Replica Reconnected", "REPLICA-A"),
        new("261742204", "AG Replica Disconnected", "AG Replica Reconnected", "REPLICA-B"),
    };

    private sealed record Ev(int SubjectIndex, bool Up, bool LongGap, bool EndpointOk)
    {
        public Subject Subject => Subjects[SubjectIndex];
        public string Metric => Up ? Subject.Recovery : Subject.Firing;

        public string Describe() =>
            $"{Subject.ServerId}{(Subject.Replica is null ? "" : "/" + Subject.Replica)} {(Up ? "up" : "down")}" +
            $"{(LongGap ? " after-long-gap" : "")}{(EndpointOk ? "" : " endpoint-fails")}";
    }

    private sealed record Case(bool WithHistory, IReadOnlyList<Ev> Events)
    {
        public string Describe() => (WithHistory ? "history store: " : "no history store: ") + string.Join(" | ", Events.Select(e => e.Describe()));
    }

    private sealed record Post(string Action, string Key);

    private sealed record Pass(
        int Index, Ev Event, AlertChannelOutcome Outcome, IReadOnlyList<Post> Posts,
        bool EntryStampedBefore, bool IncidentOpenBefore, bool IncidentOpenAfter)
    {
        public string Describe() =>
            $"event {Index} ({Event.Describe()}) outcome {Outcome}, posts [{string.Join(", ", Posts.Select(p => p.Action + " " + p.Key))}], " +
            $"entry stamped before {EntryStampedBefore}, incident open {IncidentOpenBefore}->{IncidentOpenAfter}";
    }

    // Mostly short gaps and mostly working endpoints, so the down, up, down, up flap the defect needs turns up often.
    private static readonly Gen<Ev> Events = Gen.Select(
        Gen.Int[0, Subjects.Length - 1], Gen.Bool, Gen.Int[0, 3], Gen.Int[0, 3],
        (subject, up, gap, endpoint) => new Ev(subject, up, LongGap: gap == 0, EndpointOk: endpoint != 0));

    private static readonly Gen<Case> Cases = Gen.Select(Gen.Bool, Events.List[1, 30], (history, events) => new Case(history, events));

    // ---- The properties ------------------------------------------------------------------------------------

    [Fact]
    public async Task AnIncidentThatAnOutageOpened_IsResolved_ByTheNextRecoveryTheEndpointTakes()
    {
        await Cases.SampleAsync(
            async c =>
            {
                var final = await WalkAsync(c, pass =>
                {
                    if (pass.Event.Up && pass.Event.EndpointOk && pass.IncidentOpenBefore)
                    {
                        Assert.True(
                            pass.Outcome == AlertChannelOutcome.Delivered
                                && pass.Posts.Contains(new Post("resolve", pass.Event.Subject.IncidentKey)),
                            "a recovery the endpoint takes must resolve the incident an earlier delivered outage opened: " + pass.Describe());
                    }
                });

                // A sequence that ends with a recovery the endpoint took leaves no incident open for that subject.
                foreach (var (subject, last) in final.LastEventBySubject)
                {
                    if (last.Up && last.EndpointOk)
                    {
                        Assert.True(
                            !final.OpenKeys.Contains(Subjects[subject].IncidentKey),
                            $"the sequence ends with a delivered-capable recovery for {Subjects[subject].IncidentKey} but its incident is still open");
                    }
                }
            },
            iter: Iterations, print: c => c.Describe());
    }

    [Fact]
    public async Task ARepeatOfADeliveredAlert_InsideTheCooldown_WithNoStateChangeBetween_IsNotSentAgain()
    {
        await Cases.SampleAsync(
            async c => await WalkAsync(c, pass =>
            {
                if (pass.EntryStampedBefore)
                {
                    Assert.True(
                        pass.Outcome != AlertChannelOutcome.Delivered && pass.Posts.Count == 0,
                        "the alert was delivered and nothing re-armed its entry or let the window lapse, so it must not post again: " + pass.Describe());
                }
            }),
            iter: Iterations, print: c => c.Describe());
    }

    [Fact]
    public async Task AnAlertWhoseEntryIsNotStamped_IsDelivered_WhenTheEndpointTakesIt()
    {
        await Cases.SampleAsync(
            async c => await WalkAsync(c, pass =>
            {
                if (!pass.EntryStampedBefore && pass.Event.EndpointOk)
                {
                    Assert.True(
                        pass.Outcome == AlertChannelOutcome.Delivered && pass.Posts.Count == 1,
                        "a first notice (never delivered, re-armed by the other edge, or past the window) the endpoint takes must post: " + pass.Describe());
                }
                else if (!pass.Event.EndpointOk)
                {
                    Assert.True(pass.Outcome != AlertChannelOutcome.Delivered, "an endpoint that refuses cannot deliver: " + pass.Describe());
                }
            }),
            iter: Iterations, print: c => c.Describe());
    }

    // ---- The walk --------------------------------------------------------------------------------------------

    private sealed record Final(HashSet<string> OpenKeys, Dictionary<int, Ev> LastEventBySubject);

    /// <summary>Sends the case's events through one service, so its cooldown entries carry from event to event. Tracks the
    /// cooldown model and the open PagerDuty incidents from what the endpoint saw, and hands each event to
    /// <paramref name="check"/>.</summary>
    private static async Task<Final> WalkAsync(Case c, Action<Pass> check)
    {
        var posted = new List<Post>();
        var settings = new WebhookSettings();
        var history = c.WithHistory ? new FakeHistoryStore() : null;
        var endpointOk = true;
        var service = new WebhookAlertService(settings, Branding, NullLogger<WebhookAlertService>.Instance, historyStore: history);
        service.PostPagerDutyAsyncOverride = (_, payload) =>
        {
            if (!endpointOk)
            {
                return Task.FromResult<string?>("HTTP 500");
            }

            var root = JsonDocument.Parse(payload).RootElement;
            posted.Add(new Post(root.GetProperty("event_action").GetString()!, root.GetProperty("dedup_key").GetString()!));
            return Task.FromResult<string?>(null);
        };

        var open = new HashSet<string>(StringComparer.Ordinal);
        var stamped = new HashSet<(int Subject, bool Up)>();
        var last = new Dictionary<int, Ev>();

        for (var i = 0; i < c.Events.Count; i++)
        {
            var ev = c.Events[i];
            endpointOk = ev.EndpointOk;
            settings.EmailCooldownMinutes = ev.LongGap ? 0 : 60;
            if (ev.LongGap)
            {
                stamped.Clear();
                history?.AgeEveryRow(TimeSpan.FromHours(24));
            }

            var stampedBefore = stamped.Contains((ev.SubjectIndex, ev.Up));
            var openBefore = open.Contains(ev.Subject.IncidentKey);
            var postsBefore = posted.Count;

            var result = await service.TrySendWebhookAlertsAsync(
                ev.Metric, "SRV1", "current", "threshold", ev.Subject.ServerId, ev.Subject.Context);

            var posts = posted.Skip(postsBefore).ToList();
            foreach (var post in posts)
            {
                if (post.Action == "trigger")
                {
                    open.Add(post.Key);
                }
                else if (post.Action == "resolve")
                {
                    open.Remove(post.Key);
                }
            }

            if (result.Outcome == AlertChannelOutcome.Delivered)
            {
                stamped.Add((ev.SubjectIndex, ev.Up));
                stamped.Remove((ev.SubjectIndex, !ev.Up));
                history?.SentRow(ev.Metric, ev.Subject.ServerId, DateTime.UtcNow);
            }

            last[ev.SubjectIndex] = ev;
            check(new Pass(i, ev, result.Outcome, posts, stampedBefore, openBefore, open.Contains(ev.Subject.IncidentKey)));
        }

        return new Final(open, last);
    }

    /// <summary>The history store the deliverers write: the last WEBHOOK send time per (server, metric), set by
    /// <see cref="SentRow"/> after a delivered send, which is what the cooldown's seed reads on a key it has no entry for.</summary>
    private sealed class FakeHistoryStore : IAlertHistoryStore
    {
        private readonly List<(string Metric, string ServerId, DateTime AtUtc)> _sentRows = new();

        public void SentRow(string metricName, string serverId, DateTime atUtc) => _sentRows.Add((metricName, serverId, atUtc));

        /// <summary>A long gap is the real clock standing still, so the rows the gap would have aged are moved back instead.</summary>
        public void AgeEveryRow(TimeSpan age)
        {
            for (var i = 0; i < _sentRows.Count; i++)
            {
                var row = _sentRows[i];
                _sentRows[i] = (row.Metric, row.ServerId, row.AtUtc - age);
            }
        }

        public Task<DateTime?> GetLastWebhookSentUtcAsync(string serverId, string metricName, string? dedupKey = null)
        {
            DateTime? max = null;
            foreach (var row in _sentRows)
            {
                if (row.Metric == metricName && row.ServerId == serverId && (max is null || row.AtUtc > max.Value))
                {
                    max = row.AtUtc;
                }
            }

            return Task.FromResult(max);
        }

        public Task RecordAlertAsync(AlertHistoryRecord record) => Task.CompletedTask;
        public Task<DateTime?> GetLastEmailSentUtcAsync(string serverId, string metricName, string? dedupKey = null) => Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastAlertTimeAsync(string serverId, string metricName, string? dedupKey = null) => Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName) => Task.FromResult<DateTime?>(null);
    }

    /// <summary>Only PagerDuty is set up, with auto-resolve on. The cooldown window is the one setting the walk changes.</summary>
    private sealed class WebhookSettings : IAlertSettings
    {
        public int EmailCooldownMinutes { get; set; } = 60;

        public string PagerDutyRoutingKey => "rk-test";
        public bool PagerDutyAutoResolve => true;
        public bool PagerDutyEnabled => true;
        public bool PagerDutyUseEuRegion => false;
        string IAlertSettings.PagerDutyProxyAddress => "";

        public bool TeamsWebhookEnabled => false;
        public string TeamsWebhookUrl => "";
        public string TeamsProxyAddress => "";
        public bool SlackWebhookEnabled => false;
        public string SlackWebhookUrl => "";
        public string SlackProxyAddress => "";
        public bool GenericWebhookEnabled => false;
        public string GenericWebhookUrl => "";
        public string GenericWebhookHeadersJson => "";
        public string GenericWebhookBodyTemplate => "";
        public string GenericWebhookProxyAddress => "";
        public bool SmtpEnabled => false;
        public string SmtpServer => "";
        public int SmtpPort => 25;
        public bool SmtpUseSsl => false;
        public string SmtpUsername => "";
        public string SmtpFromAddress => "";
        public string SmtpRecipients => "";
        public string? GetSmtpPassword() => null;
        public string EmailSmtpHost => "";
        public int EmailSmtpPort => 25;
        public bool EmailSmtpUseSsl => false;
        public string EmailSmtpUsername => "";
        public string EmailSmtpPassword => "";
        public string EmailFromAddress => "";
        public string EmailRecipients => "";
        public int AnalysisPageCap => 10;
        public string TriageBaseUrl => "";
        public double AnalysisNotifySeverity => 0;
        public int AnalysisNotifyCooldownMinutes => 0;
        public int UncorroboratedFindingPageCap => 0;
        public string UncorroboratedFindingRoute => "";
        public IReadOnlyList<NotificationRoute> NotificationRoutes => Array.Empty<NotificationRoute>();
    }
}
