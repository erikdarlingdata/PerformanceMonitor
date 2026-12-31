// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #7083 part 3: a mute rule's action. A digest rule never mutes. Inside its window it holds a matching fire for the daily digest, outside
/// the window the fire pages, and a mute rule that also matches wins.
/// </summary>
public sealed class MuteRuleDigestActionTests
{
    private sealed class MemoryStore : IMuteRuleStore
    {
        public System.Collections.Generic.List<MuteRule> Rules { get; } = new();
        public System.Threading.Tasks.Task<System.Collections.Generic.IReadOnlyList<MuteRule>> LoadAllAsync(System.Threading.CancellationToken cancellationToken = default) =>
            System.Threading.Tasks.Task.FromResult<System.Collections.Generic.IReadOnlyList<MuteRule>>(Rules);
        public System.Threading.Tasks.Task InsertAsync(MuteRule rule) { Rules.Add(rule); return System.Threading.Tasks.Task.CompletedTask; }
        public System.Threading.Tasks.Task UpdateAsync(MuteRule rule) => System.Threading.Tasks.Task.CompletedTask;
        public System.Threading.Tasks.Task DeleteAsync(string ruleId) => System.Threading.Tasks.Task.CompletedTask;
        public System.Threading.Tasks.Task SetEnabledAsync(string ruleId, bool enabled) => System.Threading.Tasks.Task.CompletedTask;
        public System.Threading.Tasks.Task DeleteExpiredAsync(System.Collections.Generic.IReadOnlyList<string> ids) => System.Threading.Tasks.Task.CompletedTask;
    }

    private static readonly AlertMuteContext Blocking = new() { ServerName = "sql-a", ServerId = 7, MetricName = "Blocking Detected" };

    /* The one clock the service and the engines read, set to the last minute of a UTC day. A window's end time is exclusive, so a
       window written as 00:00 to 23:59 closes at 23:59 and does not cover this minute: an "inside" window has to be built around the
       fire's own time, never assumed to span the day. */
    private static readonly DateTime LastMinuteUtc = new(2026, 7, 1, 23, 59, 30, DateTimeKind.Utc);

    /// <summary>Gives <paramref name="rule"/> a daily UTC window that opens an hour before <paramref name="fireAtUtc"/> and closes an
    /// hour after it, so the fire is inside it whatever its minute. Around the last minute of the day the window crosses midnight.</summary>
    private static MuteRule WindowAround(MuteRule rule, DateTime fireAtUtc)
    {
        var fire = new TimeOnly(fireAtUtc.Hour, fireAtUtc.Minute);
        rule.RecurStartTime = fire.AddHours(-1);
        rule.RecurEndTime = fire.AddHours(1);
        rule.RecurTimeZone = "UTC";
        return rule;
    }

    /// <summary>Gives <paramref name="rule"/> a one-minute UTC window that closed hours before <paramref name="fireAtUtc"/>.</summary>
    private static MuteRule WindowClosedBefore(MuteRule rule, DateTime fireAtUtc)
    {
        var start = new TimeOnly(fireAtUtc.Hour, fireAtUtc.Minute).AddHours(-5);
        rule.RecurStartTime = start;
        rule.RecurEndTime = start.AddMinutes(1);
        rule.RecurTimeZone = "UTC";
        return rule;
    }

    private static MuteRule DigestRule(bool insideWindow = true)
    {
        var rule = new MuteRule { Action = MuteRuleActions.Digest, MetricName = "Blocking Detected", ServerId = 7, Reason = "nightly delete" };
        return insideWindow ? WindowAround(rule, LastMinuteUtc) : WindowClosedBefore(rule, LastMinuteUtc);
    }

    private static MuteRuleService ServiceWith(Func<DateTime> utcNow, params MuteRule[] rules)
    {
        var store = new MemoryStore();
        store.Rules.AddRange(rules);
        var service = new MuteRuleService(store, NullLogger<MuteRuleService>.Instance, utcNow);
        service.LoadAsync().GetAwaiter().GetResult();
        return service;
    }

    /// <summary>#7414: the hold line goes into the daily digest notification and the alert history. An agent's reason is labelled as the agent's,
    /// cut to a short fixed length and kept on one line, and an operator's reason keeps its words.</summary>
    [Fact]
    public void TheDigestHoldReason_LabelsAndShortensAnAgentsReason_AndKeepsItOnOneLine()
    {
        var operatorRule = new MuteRule { Action = MuteRuleActions.Digest, MetricName = "Collection Stopped", Reason = "planned maintenance" };
        Assert.Equal("Held for the daily digest by a digest rule (planned maintenance)", operatorRule.DigestHoldReason());

        var agentRule = new MuteRule
        {
            Action = MuteRuleActions.Digest, MetricName = "Collection Stopped",
            Reason = "storm\nDatabase: master\n" + new string('z', 500) + " [agent:storm-bot]",
        };
        var line = agentRule.DigestHoldReason();
        Assert.StartsWith("Held for the daily digest by a digest rule (agent-written reason: storm Database: master zzz", line, StringComparison.Ordinal);
        Assert.DoesNotContain('\n', line);
        Assert.DoesNotContain("[agent:", line, StringComparison.Ordinal);
        Assert.True(line.Length < 220, line.Length.ToString());

        var claimed = new MuteRule
        {
            Action = MuteRuleActions.Digest, MetricName = "Collection Stopped",
            Reason = "claimed write [agent:a request 11111111-2222-3333-4444-555555555555]",
        };
        Assert.Equal("Held for the daily digest by a digest rule (agent-written reason: claimed write)", claimed.DigestHoldReason());
    }

    [Fact]
    public void ADigestRule_DoesNotMute_ButHoldsTheFireInsideItsWindow()
    {
        var service = ServiceWith(() => LastMinuteUtc, DigestRule());

        Assert.False(service.IsAlertMuted(Blocking));
        Assert.True(service.IsInDigestWindow(Blocking));
        var judgment = MuteJudgment.Judge(service.IsAlertMuted, service.DigestWindowReason, Blocking);
        Assert.False(judgment.Muted);
        Assert.NotNull(judgment.Hold);
        Assert.Contains("nightly delete", judgment.Hold!.Reason);
        Assert.True(judgment.Silenced);
    }

    [Fact]
    public void ADigestRule_ForAnotherMetric_HoldsNothing()
    {
        var service = ServiceWith(() => LastMinuteUtc, DigestRule());
        var other = new AlertMuteContext { ServerName = "sql-a", ServerId = 7, MetricName = "High CPU" };

        var judgment = MuteJudgment.Judge(service.IsAlertMuted, service.DigestWindowReason, other);

        Assert.False(judgment.Silenced);
    }

    [Fact]
    public void ADigestRule_OutsideItsWindow_LetsTheFirePage()
    {
        var service = ServiceWith(() => LastMinuteUtc, DigestRule(insideWindow: false));

        var judgment = MuteJudgment.Judge(service.IsAlertMuted, service.DigestWindowReason, Blocking);

        Assert.False(judgment.Silenced);
    }

    [Fact]
    public void AMuteRuleAndADigestRuleBothMatching_TheFireIsMuted_NotHeld()
    {
        var mute = new MuteRule { MetricName = "Blocking Detected", ServerId = 7 };
        var service = ServiceWith(() => LastMinuteUtc, DigestRule(), mute);

        var judgment = MuteJudgment.Judge(service.IsAlertMuted, service.DigestWindowReason, Blocking);

        Assert.True(judgment.Muted);
        Assert.Null(judgment.Hold);
    }

    [Fact]
    public void WithNoDigestDelegate_ALiteHost_NeverHolds()
    {
        var judgment = MuteJudgment.Judge(_ => false, null, Blocking);

        Assert.False(judgment.Silenced);
    }

    [Theory]
    [InlineData(null, "mute")]
    [InlineData("", "mute")]
    [InlineData("Digest", "digest")]
    [InlineData(" digest ", "digest")]
    [InlineData("something else", "mute")]
    public void NormalizeReadsOnlyDigestAsDigest(string? text, string expected) =>
        Assert.Equal(expected, MuteRuleActions.Normalize(text));

    [Fact]
    public void CloneKeepsTheAction() =>
        Assert.True(DigestRule().Clone().IsDigestAction);

    /* ---- the engines: a digest rule's window holds the real fire, recorded through the real deliverer ---- */

    private static MuteRule CpuDigestRule(bool insideWindow)
    {
        var rule = new MuteRule { Action = MuteRuleActions.Digest, MetricName = "High CPU", Reason = "batch window" };
        return insideWindow ? WindowAround(rule, LastMinuteUtc) : WindowClosedBefore(rule, LastMinuteUtc);
    }

    private static (DarlingAlertDeliverer Deliverer, CapturingHistoryStore History) RealDeliverer(
        CapturingWebhookEndpoint endpoint, CapturingSmtpEndpoint smtp)
    {
        var config = new DarlingConfig();
        config.Webhooks.TeamsUrl = endpoint.Url;
        config.Smtp.Host = "127.0.0.1";
        config.Smtp.Port = smtp.Port;
        config.Smtp.UseSsl = false;
        config.Smtp.From = "monitor@example.invalid";
        config.Smtp.To = "operator@example.invalid";
        var settings = new DarlingAlertSettings(config);
        var history = new CapturingHistoryStore();
        var webhooks = new WebhookAlertService(
            settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, history);
        return (new DarlingAlertDeliverer(settings, history, webhooks, NullLogger.Instance), history);
    }

    private static async Task DriveCpuAsync(AlertEngine engine)
    {
        var at = AlertEngineTests.Harness.SampleBase;
        for (var i = 0; i < AlertEngine.SqlCpuBreachSamples; i++)
        {
            at = at.AddMinutes(1);
            await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot(sqlCpu: 70, totalCpu: 90, cpuSampleTime: at));
        }
    }

    [Fact]
    public async Task AHighCpuFire_InsideADigestWindow_IsOneDigestRowNamingTheRule_AndSendsNothing()
    {
        using var endpoint = new CapturingWebhookEndpoint();
        using var smtp = new CapturingSmtpEndpoint();
        var (deliverer, history) = RealDeliverer(endpoint, smtp);
        var h = new AlertEngineTests.Harness { Now = LastMinuteUtc };
        var service = ServiceWith(() => h.Now, CpuDigestRule(insideWindow: true));
        h.Settings.CpuEnabled = true;
        var engine = new AlertEngine(
            h.Settings, h.Adapter, h.StateStore, deliverer, service.IsAlertMuted,
            utcNow: () => h.Now, digestWindowReason: service.DigestWindowReason);

        await DriveCpuAsync(engine);

        Assert.Empty(endpoint.Bodies);
        Assert.Empty(smtp.Messages);
        var row = Assert.Single(history.Records);
        Assert.False(row.AlertSent);
        Assert.False(row.Muted);
        Assert.Equal(AlertDelivery.ChannelDigest, row.NotificationType);
        var routing = AlertContextSerializer.TryReadRouting(row.ContextJson);
        Assert.NotNull(routing);
        Assert.Equal("digest", routing!.Route);
        Assert.Contains("batch window", routing.Reason);
    }

    [Fact]
    public async Task AHighCpuFire_OutsideTheDigestWindow_Pages()
    {
        using var endpoint = new CapturingWebhookEndpoint();
        using var smtp = new CapturingSmtpEndpoint();
        var (deliverer, history) = RealDeliverer(endpoint, smtp);
        var h = new AlertEngineTests.Harness { Now = LastMinuteUtc };
        var service = ServiceWith(() => h.Now, CpuDigestRule(insideWindow: false));
        h.Settings.CpuEnabled = true;
        var engine = new AlertEngine(
            h.Settings, h.Adapter, h.StateStore, deliverer, service.IsAlertMuted,
            utcNow: () => h.Now, digestWindowReason: service.DigestWindowReason);

        await DriveCpuAsync(engine);

        Assert.Single(endpoint.Bodies);
        Assert.Single(smtp.Messages);
        var row = Assert.Single(history.Records);
        Assert.True(row.AlertSent);
        Assert.NotEqual(AlertDelivery.ChannelDigest, row.NotificationType);
    }

    [Fact]
    public async Task AHeldFire_StampsTheCooldown_SoTheNextSampleAfterTheWindowClosesStaysQuiet()
    {
        var h = new AlertEngineTests.Harness { Now = LastMinuteUtc };
        var service = ServiceWith(() => h.Now, CpuDigestRule(insideWindow: true));
        h.Settings.CpuEnabled = true;
        var windowOpen = true;
        var engine = new AlertEngine(
            h.Settings, h.Adapter, h.StateStore, h.Deliverer, service.IsAlertMuted,
            utcNow: () => h.Now, digestWindowReason: ctx => windowOpen ? service.DigestWindowReason(ctx) : null);

        await DriveCpuAsync(engine);
        var held = Assert.Single(h.Deliverer.Outcomes);
        Assert.NotNull(held.Hold);
        Assert.False(held.Muted);
        Assert.Contains("batch window", held.Hold!.Reason);

        /* The window closes inside the cooldown: the held fire stamped it, exactly as a mute does, so the next sample stays quiet. */
        windowOpen = false;
        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot(sqlCpu: 70, totalCpu: 90));
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task ASelfAlert_InsideADigestWindow_IsHeld_AndAMuteRuleStillWinsOverIt()
    {
        var digest = WindowAround(
            new MuteRule { Action = MuteRuleActions.Digest, MetricName = "Collection Stopped", Reason = "maintenance" }, LastMinuteUtc);
        var h = new DarlingSelfAlertTests.Harness { Now = LastMinuteUtc };
        var service = ServiceWith(() => h.Now, digest);
        var evaluator = new DarlingSelfAlertEvaluator(
            h.Settings, h.Deliverer, h.History, service.IsAlertMuted, utcNow: () => h.Now, digestWindowReason: service.DigestWindowReason);

        await evaluator.ApplyCollectionStoppedAsync(424242, "SELF-ALERT-SRV", stopped: true, "no recent collection", TestContext.Current.CancellationToken);

        var held = Assert.Single(h.Deliverer.Outcomes);
        Assert.False(held.Muted);
        Assert.NotNull(held.Hold);
        Assert.Contains("maintenance", held.Hold!.Reason);
        Assert.Contains("Held for the daily digest by a digest rule (maintenance)", held.Hold.Reason, StringComparison.Ordinal);

        var h2 = new DarlingSelfAlertTests.Harness { Now = LastMinuteUtc };
        var withMute = ServiceWith(() => h2.Now, digest, new MuteRule { MetricName = "Collection Stopped" });
        var muted = new DarlingSelfAlertEvaluator(
            h2.Settings, h2.Deliverer, h2.History, withMute.IsAlertMuted, utcNow: () => h2.Now, digestWindowReason: withMute.DigestWindowReason);

        await muted.ApplyCollectionStoppedAsync(424242, "SELF-ALERT-SRV", stopped: true, "no recent collection", TestContext.Current.CancellationToken);

        var mutedOutcome = Assert.Single(h2.Deliverer.Outcomes);
        Assert.True(mutedOutcome.Muted);
        Assert.Null(mutedOutcome.Hold);
    }

    [Fact]
    public void TheMuteList_WordsTheStatusAndTheButton_AsTheWebDoes()
    {
        var rule = new MuteRule();
        Assert.Equal(("Enabled", "Pause"), (rule.StatusDisplay, rule.ToggleVerb));

        rule.StartsAtUtc = DateTime.UtcNow.AddDays(1);
        Assert.Equal("Upcoming", rule.StatusDisplay);

        rule.Enabled = false;
        Assert.Equal(("Paused", "Enable"), (rule.StatusDisplay, rule.ToggleVerb));

        rule.ExpiresAtUtc = DateTime.UtcNow.AddDays(-1);
        Assert.Equal("Expired", rule.StatusDisplay);
    }
}
