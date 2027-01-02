/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins for #3570 — "Snoozing an alert in the tray does nothing". The tray toast is the viewer's own alert
/// channel, and until this issue the viewer never applied a mute rule to it: it toasted every polled row the
/// SERVICE had not stamped <c>muted</c>, so a Snooze suppressed the next toast only after the service noticed
/// the reload beacon, re-read its whole config view, refreshed its rule cache, and re-fired the alert through
/// it. Nothing viewer-side observed that chain; when it was slow or broken the rule sat in
/// <c>config_mute_rules</c> while the toasts kept coming.
///
/// <para>The decision logic that closes it — <see cref="AlertToastCoordinator.SelectToasts"/> judging polled
/// rows against the viewer's own rule set — is pinned in <c>ViewerAlertToastCoordinatorTests</c>. This file
/// pins the two ends of the loop that feed it: the rule the Snooze WRITES
/// (<see cref="ViewerDataService.BuildTraySnoozeRule"/>) and the context a row is JUDGED as
/// (<see cref="ViewerAlertRow.ToMuteContext"/>), and that the one matches the other by construction — the
/// spelling question. Plus the honesty of the status line's "within N s", which restates a service constant the
/// viewer cannot reference. The WPF surfaces themselves (the balloon, the status bar) are not unit-testable;
/// everything that decides what they say is.</para>
/// </summary>
public sealed class ViewerTraySnoozeTests
{
    private static readonly DateTime T0 = new(2026, 9, 18, 7, 22, 53, DateTimeKind.Utc);

    private static ViewerAlertRow Row(string serverName, string metric, string? detail = null, bool muted = false, string? contextJson = null) => new()
    {
        AlertTime = T0,
        ServerId = 7,
        ServerName = serverName,
        MetricName = metric,
        CurrentValue = 0,
        ThresholdValue = 0,
        AlertSent = false,
        NotificationType = AlertDelivery.ChannelNoneConfigured,
        Muted = muted,
        DetailText = detail,
        ContextJson = contextJson,
    };

    /* ---------------- the rule the Snooze writes ---------------- */

    [Fact]
    public void BuildTraySnoozeRule_ScopesToTheRowsServerAndMetric_ExpiringAfterTheDuration()
    {
        var rule = ViewerDataService.BuildTraySnoozeRule("sql-prod-01", "Agent Not Running", TimeSpan.FromHours(4), T0);

        Assert.Equal("sql-prod-01", rule.ServerName);
        Assert.Equal("Agent Not Running", rule.MetricName);
        Assert.True(rule.Enabled);
        Assert.Equal(T0, rule.CreatedAtUtc);
        Assert.Equal(T0.AddHours(4), rule.ExpiresAtUtc);
        Assert.Equal("Snoozed from tray (4h)", rule.Reason);

        /* A snooze is "this alert on this server" — never narrower. */
        Assert.Null(rule.DatabasePattern);
        Assert.Null(rule.QueryTextPattern);
        Assert.Null(rule.WaitTypePattern);
        Assert.Null(rule.JobNamePattern);

        /* And never broader: a snooze must not be the blanket rule the Stale Mute Rules self-alert flags CRITICAL. */
        Assert.False(rule.MatchesEveryAlert);
        Assert.False(string.IsNullOrEmpty(rule.Id));
    }

    [Theory]
    [InlineData(15, "15m")]
    [InlineData(60, "1h")]
    [InlineData(240, "4h")]
    public void BuildTraySnoozeRule_ReasonNamesTheButtonThatWroteIt(int minutes, string label)
    {
        var rule = ViewerDataService.BuildTraySnoozeRule("s", "m", TimeSpan.FromMinutes(minutes), T0);

        Assert.Equal($"{ViewerDataService.TraySnoozeReasonPrefix} ({label})", rule.Reason);
        Assert.Equal(label, ViewerDataService.FormatSnoozeDuration(TimeSpan.FromMinutes(minutes)));
    }

    /// <summary>A row with no server name yields a rule for every server — the only honest scope for a row
    /// that did not say — never an empty-string server that would match nothing at all.</summary>
    [Theory]
    [InlineData(null)]
    [InlineData("")]
    public void BuildTraySnoozeRule_EmptyServerName_BecomesEveryServer(string? serverName)
    {
        var rule = ViewerDataService.BuildTraySnoozeRule(serverName, "Agent Not Running", TimeSpan.FromHours(1), T0);

        Assert.Null(rule.ServerName);
        Assert.Equal("Agent Not Running", rule.MetricName);
        Assert.False(rule.MatchesEveryAlert); /* still metric-scoped */
    }

    /* ---------------- the closed loop: the rule the toast writes matches the row the toast came from ---------------- */

    /// <summary>
    /// The spelling question, answered by construction. Alert rows on a Darling store spell <c>server_name</c>
    /// two ways — the self-alert family writes the server's display name, the shared engine writes the name its
    /// snapshot carries — and a mute rule must match the row's OWN spelling to suppress that row's producer. The
    /// toast captures <see cref="ViewerAlertRow.ServerName"/> and <see cref="ViewerAlertRow.MetricName"/> off the
    /// row, the rule is built from exactly those, and the viewer's filter judges the same row through
    /// <see cref="ViewerAlertRow.ToMuteContext"/>: whatever the spelling, the loop closes. Pinned over both
    /// shapes so a future "normalize the server name" on one side but not the other fails here.
    /// </summary>
    [Theory]
    [InlineData("SQL01", "Agent Not Running")]                       /* self-alert family: display name */
    [InlineData("sql01.corp.example.internal", "Failed Agent Job")]  /* engine family: the snapshot's name */
    [InlineData("sql01,1433", "High CPU")]                           /* a display name with a port */
    public void TheRuleASnoozeWrites_MatchesTheRowItWasSnoozedFrom(string serverName, string metric)
    {
        var row = Row(serverName, metric, detail: "  Job Name: Nightly ETL\n");
        var rule = ViewerDataService.BuildTraySnoozeRule(row.ServerName, row.MetricName, TimeSpan.FromHours(4), T0);

        Assert.True(rule.MatchesAt(row.ToMuteContext(), T0.AddMinutes(5)));
        Assert.True(AlertToastCoordinator.IsMutedByViewerRules(row, new[] { rule }, T0.AddMinutes(5)));

        /* And the SAME rule, judged the way the service judges it — a bare server+metric context, no detail
           text — also matches, so the tray and the service's channels agree about this snooze. */
        Assert.True(rule.MatchesAt(new AlertMuteContext { ServerName = serverName, MetricName = metric }, T0.AddMinutes(5)));
    }

    /// <summary>The rule stops matching the instant it expires, on the clock it is judged with — no ambient <c>UtcNow</c>.</summary>
    [Fact]
    public void TheRuleASnoozeWrites_LapsesExactlyAtItsExpiry()
    {
        var row = Row("SQL01", "Agent Not Running");
        var rule = ViewerDataService.BuildTraySnoozeRule(row.ServerName, row.MetricName, TimeSpan.FromMinutes(15), T0);

        Assert.True(rule.MatchesAt(row.ToMuteContext(), T0.AddMinutes(15).AddTicks(-1)));
        Assert.False(rule.MatchesAt(row.ToMuteContext(), T0.AddMinutes(15)));
    }

    /* ---------------- the context a row is judged as ---------------- */

    [Fact]
    public void ToMuteContext_CarriesTheRowsServerAndMetricVerbatim()
    {
        var context = Row("SQL01", "Agent Not Running").ToMuteContext();

        Assert.Equal("SQL01", context.ServerName);
        Assert.Equal("Agent Not Running", context.MetricName);
        Assert.Null(context.DatabaseName);
        Assert.Null(context.WaitType);
        Assert.Null(context.JobName);
        Assert.Null(context.QueryText);
    }

    /// <summary>The pattern dimensions come from the stored detail text, the same way the "Mute This Alert"
    /// pre-fill has always read them — so a rule authored from a row covers that row's toast.</summary>
    [Fact]
    public void ToMuteContext_ParsesThePatternDimensionsOutOfDetailText()
    {
        var detail = "2 job failure(s)\n  Job Name: Nightly ETL\n  Database: SalesDb\n  Wait Type: LCK_M_X\n  Query: SELECT 1";
        var context = Row("SQL01", "Failed Agent Job", detail).ToMuteContext();

        Assert.Equal("Nightly ETL", context.JobName);
        Assert.Equal("SalesDb", context.DatabaseName);
        Assert.Equal("LCK_M_X", context.WaitType);
        Assert.Equal("SELECT 1", context.QueryText);

        var jobRule = new MuteRule { MetricName = "Failed Agent Job", JobNamePattern = "Nightly" };
        Assert.True(jobRule.MatchesAt(context, T0));
    }

    /// <summary>#3309 holds here too: a custom alert's detail text is a user-authored name, never parsed for
    /// labels, so a crafted "Database: master" line cannot pre-fill or match a pattern dimension.</summary>
    [Fact]
    public void ToMuteContext_CustomAlert_DoesNotParseDetailText()
    {
        var context = Row("SQL01", "Custom:42", detail: "Database: master").ToMuteContext();

        Assert.Equal("Custom:42", context.MetricName);
        Assert.Null(context.DatabaseName);
    }

    /* ---------------- the status line's "within N s" is the service's real cadence ---------------- */

    /// <summary>
    /// The snooze status line tells the operator the service's channels stop "within N s (the service's next
    /// sweep)". N is <see cref="ViewerDataService.ServiceReloadTickSeconds"/>, a restatement of
    /// <c>DarlingWorker.s_sweepInterval</c> — the tick at whose top the service polls the reload beacon — which
    /// the viewer cannot reference. Read out of the service's source (the field is private) so the sentence
    /// cannot outlive the cadence it describes.
    /// </summary>
    [Fact]
    public void ServiceReloadTickSeconds_IsTheServicesSweepTick()
    {
        var sweepTick = (int)((TimeSpan)typeof(PerformanceMonitor.Darling.Service.DarlingWorker)
            .GetField("s_sweepInterval", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static)!
            .GetValue(null)!).TotalSeconds;

        Assert.Equal(ViewerDataService.ServiceReloadTickSeconds, sweepTick);
    }

    /* ---------------- the wiring that makes the coordinator's new argument reach it ---------------- */




    /* ---------------- helpers ---------------- */



    [Fact]
    public void ToMuteContext_CarriesTheRowsServerId_AndZeroMapsToNull()
    {
        Assert.Equal(7, Row("SQL01", "Agent Not Running").ToMuteContext().ServerId);

        var fleet = new ViewerAlertRow
        {
            AlertTime = T0, ServerId = 0, ServerName = "SQL01", MetricName = "Agent Not Running",
            CurrentValue = 0, ThresholdValue = 0, AlertSent = false, Muted = false,
            NotificationType = AlertDelivery.ChannelNoneConfigured,
        };
        Assert.Null(fleet.ToMuteContext().ServerId);
    }

    /// <summary>#14614: a mute made from an ended alert's row covers the alert itself, and a mute on the alert covers the row of its end.</summary>
    [Fact]
    public void ToMuteContext_OfAnEndedAlertsRow_NamesTheAlertItEnds()
    {
        var ended = Row("SQL01", "Blocking Cleared", contextJson: "{\"Resolves\":\"Blocking Detected\"}").ToMuteContext();
        var made = new MuteRule { ServerName = ended.ServerName, ServerId = ended.ServerId, MetricName = ended.MetricName };
        var alert = new AlertMuteContext { ServerName = "SQL01", ServerId = 7, MetricName = "Blocking Detected" };

        Assert.True(made.MatchesAt(alert, T0));
        Assert.True(new MuteRule { MetricName = "Blocking Detected" }.MatchesAt(ended, T0));
    }

    /// <summary>#14614: the row of an ended per-database alert names its database only in the context JSON.</summary>
    [Theory]
    [InlineData("Database State", "Sales", "Sales")]
    [InlineData("PostgreSQL Idle In Transaction", "Sales", "Sales")]
    [InlineData("Forced Plan Failing", "forceplan:Sales:2026:41:7", "Sales:2026")]
    [InlineData("Forced Plan Failing", "forceplan:Sales:7", null)]
    public void ToMuteContext_OfAnEndedAlertsRow_KeepsTheDatabaseOfTheAlert(string metric, string subject, string? database)
    {
        var stored = AlertResolutionRecords.BuildResolutionRecord(
            new AlertResolution("7", "SQL01", metric, metric + " Resolved", "SQL01: back to normal", subject));
        var ended = Row("SQL01", stored.MetricName, stored.DetailText, contextJson: stored.ContextJson).ToMuteContext();
        Assert.Equal(database, ended.DatabaseName);
        if (database is null) return;

        var made = new MuteRule { ServerName = ended.ServerName, ServerId = ended.ServerId, MetricName = ended.MetricName, DatabasePattern = ended.DatabaseName };
        AlertMuteContext Fire(string name) => new() { ServerName = "SQL01", ServerId = 7, MetricName = metric, DatabaseName = name };
        Assert.True(made.MatchesAt(Fire(database), T0));
        Assert.False(made.MatchesAt(Fire("Other"), T0));
        Assert.True(made.MatchesAt(ended, T0));
    }

    [Fact]
    public void BuildTraySnoozeRule_WithAServerId_SetsIt_AndWithoutOneLeavesItNull()
    {
        Assert.Equal(7, ViewerDataService.BuildTraySnoozeRule("s", "m", TimeSpan.FromHours(1), T0, 7).ServerId);
        Assert.Null(ViewerDataService.BuildTraySnoozeRule("s", "m", TimeSpan.FromHours(1), T0, 0).ServerId);
        Assert.Null(ViewerDataService.BuildTraySnoozeRule("s", "m", TimeSpan.FromHours(1), T0).ServerId);
    }
}
