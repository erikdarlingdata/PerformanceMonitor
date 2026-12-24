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
using System.Threading;
using System.Threading.Tasks;
using CsCheck;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3341: property tests for the severity of a custom alert incident that stays open. PR 3289 shipped a rule that fired at
/// Warning and never escalated to Critical while the incident stayed open (the no-gate-outcome arm of
/// <see cref="CustomAlertEvaluator.ApplyValueAsync"/> was empty), and the example-based tests missed it because each one
/// walked a hand-picked value sequence. These generate the rule (warning bar below the critical bar, one to three breach
/// and clear samples), a random value sequence and a random channel success or failure per pass, run them through the
/// evaluator's decision half pass by pass the way a sweep does, and check an invariant after every pass. The clock steps
/// past the longest failed-send wait on each pass, so a retry is always due and what a pass leaves in
/// <c>FiredSeverity</c> depends only on the values and on whether a channel took that pass's send.
/// </summary>
public sealed class CustomAlertSeverityPropertyTests
{
    private const int ServerId = 7;
    private const long RuleId = 3341;
    private const string DisplayName = "alpha-01";

    // One pass later than the failed-send retry cap (15 minutes), so every pass is due.
    private static readonly TimeSpan PassStep = TimeSpan.FromMinutes(16);
    private static readonly DateTime Start = new(2026, 12, 15, 12, 0, 0, DateTimeKind.Utc);

    // Short of the 100 default so each property stays near a second on a CI runner.
    private const int Iterations = 100;

    private sealed record Step(int Value, bool ChannelTakesIt);

    private sealed record Case(int Warn, int Crit, int BreachSamples, int ClearSamples, IReadOnlyList<Step> Steps)
    {
        public string DefinitionJson =>
            $"{{\"metric\":{{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"hours\":0.25}}," +
            $"\"predicate\":{{\"op\":\"ge\",\"warnThreshold\":{Warn},\"criticalThreshold\":{Crit}}}," +
            $"\"hysteresis\":{{\"breachSamples\":{BreachSamples},\"clearSamples\":{ClearSamples}}}," +
            $"\"scope\":{{\"mode\":\"servers\",\"servers\":[\"alpha-01\"]}}}}";

        public string Describe() => 
            $"warn>={Warn} crit>={Crit} breachSamples={BreachSamples} clearSamples={ClearSamples} steps=[" +
            string.Join(", ", Steps.Select(s => $"{s.Value}{(s.ChannelTakesIt ? "" : "/channels-fail")}")) + "]";
    }

    private sealed record Pass(
        int Index, Step Step, bool Breaching, CustomAlertRuleState Before, CustomAlertRuleState After,
        AlertSeverityLevel Expected, int FiresSent, int ResolvesSent)
    {
        public string Describe() => 
            $"pass {Index} value {Step.Value} channelTakesIt={Step.ChannelTakesIt} breaching={Breaching} " +
            $"firing {Before.Persistence.Firing}->{After.Persistence.Firing} " +
            $"FiredSeverity {Before.FiredSeverity ?? "null"}->{After.FiredSeverity ?? "null"} expected band {Expected}";
    }

    // Warning bar 10..40, critical bar 1..30 above it, values across 0..80: the sequence crosses both bars and the clear band.
    private static readonly Gen<Case> Cases = Gen.Select(
        Gen.Int[10, 40], Gen.Int[1, 30], Gen.Int[1, 3], Gen.Int[1, 3],
        Gen.Select(Gen.Int[0, 80], Gen.Bool).List[1, 24],
        (warn, gap, breach, clear, steps) =>
            new Case(warn, warn + gap, breach, clear, steps.Select(s => new Step(s.Item1, s.Item2)).ToList()));

    private static readonly Gen<Case> CasesWhereEveryChannelTakesTheSend = Cases.Select(
        c => c with { Steps = c.Steps.Select(s => s with { ChannelTakesIt = true }).ToList() });

    // ---- The properties ------------------------------------------------------------------------------------

    [Fact]
    public async Task WhenAChannelTakesAPass_AnOpenBreachingIncidentHoldsTheBandOfThatPassesValue()
    {
        await Cases.SampleAsync(
            async c => await WalkAsync(c, pass =>
            {
                if (pass.After.Persistence.Firing && pass.Breaching && pass.Step.ChannelTakesIt)
                {
                    Assert.True(
                        pass.After.FiredSeverity == pass.Expected.ToString(),
                        "an open incident that still breaches, on a pass a channel took, must hold this value's band: " + pass.Describe());
                }
            }),
            iter: Iterations, print: c => c.Describe());
    }

    [Fact]
    public async Task WithEveryChannelWorking_AnOpenBreachingIncidentIsToldEachBandChangeInBothDirections()
    {
        await CasesWhereEveryChannelTakesTheSend.SampleAsync(
            async c =>
            {
                string? told = null;
                await WalkAsync(c, pass =>
                {
                    if (pass.After.Persistence.Firing && pass.Breaching)
                    {
                        Assert.True(
                            pass.After.FiredSeverity == pass.Expected.ToString(),
                            "escalation and de-escalation must both be delivered on the open incident: " + pass.Describe());

                        // A change of the held band is a send the channels saw on this pass, not a state edit.
                        Assert.True(
                            pass.After.FiredSeverity == told || pass.FiresSent > 0,
                            "the band changed without a delivery: " + pass.Describe());
                        told = pass.After.FiredSeverity;
                    }
                    else if (!pass.After.Persistence.Firing)
                    {
                        told = null;
                    }
                });
            },
            iter: Iterations, print: c => c.Describe());
    }

    [Fact]
    public async Task NoBandIsHeld_WhileTheIncidentIsNotFiring()
    {
        await Cases.SampleAsync(
            async c => await WalkAsync(c, pass =>
            {
                Assert.True(
                    pass.After.Persistence.Firing || pass.After.FiredSeverity is null,
                    "a subject that is not firing holds no delivered band: " + pass.Describe());
            }),
            iter: Iterations, print: c => c.Describe());
    }

    [Fact]
    public async Task AResolveIsDelivered_OnlyForAnIncidentWhoseFireWasDelivered()
    {
        await Cases.SampleAsync(
            async c =>
            {
                var delivered = false;
                await WalkAsync(c, pass =>
                {
                    var resolvePass = pass.Before.Persistence.Firing && !pass.After.Persistence.Firing;
                    if (resolvePass)
                    {
                        Assert.True(
                            pass.ResolvesSent == (delivered ? 1 : 0),
                            $"a resolve goes out for an incident exactly when one of its fires was delivered (delivered={delivered}): " + pass.Describe());
                        delivered = false;
                    }
                    else
                    {
                        Assert.True(pass.ResolvesSent == 0, "a resolve went out on a pass that did not close an incident: " + pass.Describe());
                        delivered |= pass.FiresSent > 0 && pass.Step.ChannelTakesIt;
                    }
                });
            },
            iter: Iterations, print: c => c.Describe());
    }

    // ---- The walk --------------------------------------------------------------------------------------------

    /// <summary>Runs the case's values through one evaluator, carrying the (rule, server) state from pass to pass the way
    /// the store would, and hands each pass to <paramref name="check"/>. The data source is never opened: a fire or a
    /// resolve goes to the fake deliverer.</summary>
    private static async Task WalkAsync(Case c, Action<Pass> check)
    {
        var (definition, error) = CustomAlertRuleDefinition.TryParse(c.DefinitionJson);
        Assert.True(definition is not null, error);

        await using var dataSource = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=x;Password=x;Database=x;Timeout=1");
        var deliverer = new ScriptedDeliverer();
        var evaluator = new CustomAlertEvaluator(
            new CustomAlertRuleStore(dataSource, StorageCommandDeadlines.McpReadSeconds),
            new CustomAlertStateStore(dataSource, StorageCommandDeadlines.McpReadSeconds), dataSource, deliverer,
            isAlertMuted: _ => false, alertsEnabled: static () => true,
            new PgAlertHistoryStore(dataSource, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds),
            defaultIntervalSeconds: 0, cacheTtl: TimeSpan.Zero, new CapturingTestLogger());
        var row = new CustomAlertRule(RuleId, "severity property rule", c.DefinitionJson, null, true, 1, Start, Start, null);

        var state = CustomAlertRuleState.Fresh(1);
        for (var i = 0; i < c.Steps.Count; i++)
        {
            var step = c.Steps[i];
            var at = Start + (PassStep * i);
            deliverer.ChannelTakesIt = step.ChannelTakesIt;
            var firesBefore = deliverer.Fires;
            var resolvesBefore = deliverer.Resolves;

            var after = await evaluator.ApplyValueAsync(
                row, definition!, ServerId, DisplayName, at, at.AddSeconds(30), step.Value, state,
                CancellationToken.None);

            check(new Pass(
                i, step, definition!.IsBreaching(step.Value), state, after, definition.SeverityFor(step.Value),
                deliverer.Fires - firesBefore, deliverer.Resolves - resolvesBefore));
            state = after;
        }
    }

    /// <summary>A deliverer whose channels take or refuse each send as the case says, and that counts what reached it.</summary>
    private sealed class ScriptedDeliverer : IAlertDeliverer, IAlertResolutionSender
    {
        public bool ChannelTakesIt { get; set; } = true;
        public int Fires { get; private set; }
        public int Resolves { get; private set; }

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            Fires++;
            return Task.CompletedTask;
        }

        public async Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            await DeliverAsync(outcome, cancellationToken);
            return ChannelTakesIt ? null : FailedByWebhook();
        }

        public Task DeliverResolutionAsync(
            AlertResolution resolution, AlertResolutionSendOptions? options = null, CancellationToken cancellationToken = default)
        {
            Resolves++;
            return Task.CompletedTask;
        }
    }

    private static AlertDelivery FailedByWebhook() => AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.NotAttempted, SendError: null,
            WebhookOutcome: AlertChannelOutcome.Failed, WebhookSendError: "Slack: 429 Too Many Requests", AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);
}
