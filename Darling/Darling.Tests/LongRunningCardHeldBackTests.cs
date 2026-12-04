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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10433: a Long-Running Query card delivered while the first query's incident was still inside its cooldown dropped
/// that incident's detail item but kept the whole session block, counted the session in its current value, and named
/// no key in the "Still Open" footer. These drive the delivery filter over the contexts the builders produce and read
/// what the email, Teams and Slack builders print. Lite runs the same builders and filter
/// (<c>PerformanceMonitorLite.Tests.LongRunningCardHeldBackTests</c> is the twin).
/// </summary>
public sealed class LongRunningCardHeldBackTests
{
    private const string Server = "SQL2022";
    private static readonly AlertBranding Branding = new("Test Edition", null);

    private static LongRunningQueryInfo Lrq(int sessionId, long elapsedSeconds, string hash, string text) => new()
    {
        SessionId = sessionId,
        ElapsedSeconds = elapsedSeconds,
        DatabaseName = "StackOverflow",
        QueryText = text,
        CpuTimeMs = 1234,
        Reads = 10,
        Writes = 2,
        WaitType = "LCK_M_X",
        QueryHash = hash
    };

    [Fact]
    public void ASecondQuery_WhileTheFirstIsInCooldown_GetsOnlyItsOwnSessionBlock_ItsOwnCount_AndTheFirstKeyInTheFooter()
    {
        var context = AlertContextBuilders.BuildLongRunningQueryContext(Server, new List<LongRunningQueryInfo>
        {
            Lrq(71, 40 * 60, "0x9AAF0129E4E9AD07", "held_back_first_query"),
            Lrq(72, 35 * 60, "0x1111111111111111", "new_second_query")
        })!;
        var keyA = context.Incidents![0].DedupKey;
        var keyB = context.Incidents[1].DedupKey;

        var render = IncidentDeliveryFilter.ForDelivery(context, null, new[] { keyB });

        Assert.DoesNotContain(render.Context!.Details, d => d.Heading.StartsWith("Session #71", StringComparison.Ordinal));
        Assert.Contains(render.Context.Details, d => d.Heading == "Session #72: 35m 0s");
        Assert.Equal("1 new query (2 running over threshold), longest 35m", render.CurrentValue);

        var footer = Assert.Single(render.Context.Details, d => d.Heading == IncidentDeliveryFilter.OtherIncidentsHeading);
        Assert.Contains(footer.Fields, f => f.Value == "1 other incident still open (already reported): " + keyA);

        /* The persisted view is the caller's own context, untouched: the row keeps both sessions. */
        Assert.Contains(context.Details, d => d.Heading.StartsWith("Session #71", StringComparison.Ordinal));

        var current = render.CurrentValue!;
        var teams = WebhookAlertService.BuildTeamsPayload("Long-Running Query", Server, current, "30m", Branding, context: render.Context);
        var slack = WebhookAlertService.BuildSlackPayload("Long-Running Query", Server, current, "30m", Branding, context: render.Context);
        var (html, plain) = EmailTemplateBuilder.BuildAlertEmail(
            "Long-Running Query", Server, current, "30m", 15, Branding, render.Context, render.Prose);

        foreach (var vehicle in new[] { teams, slack, html, plain })
        {
            Assert.Contains("new_second_query", vehicle, StringComparison.Ordinal);
            Assert.DoesNotContain("held_back_first_query", vehicle, StringComparison.Ordinal);
            Assert.DoesNotContain("Session #71", vehicle, StringComparison.Ordinal);
            Assert.Contains(keyA, vehicle, StringComparison.Ordinal);
            Assert.Contains("1 new query (2 running over threshold)", vehicle, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void TheDeliveredCount_IsOfTheSessionsOnTheCard_AndTheLongestIsOfTheDeliveredOnes()
    {
        /* Four over threshold, three shown (the card's cap). The longest is held back, the fourth is never shown. */
        var context = AlertContextBuilders.BuildLongRunningQueryContext(Server, new List<LongRunningQueryInfo>
        {
            Lrq(71, 90 * 60, "0x9AAF0129E4E9AD07", "a"),
            Lrq(72, 35 * 60, "0x1111111111111111", "b"),
            Lrq(73, 31 * 60, "0x2222222222222222", "c"),
            Lrq(74, 30 * 60, "0x3333333333333333", "d")
        })!;

        var render = IncidentDeliveryFilter.ForDelivery(
            context, null, new[] { context.Incidents![1].DedupKey, context.Incidents[2].DedupKey });

        Assert.Equal("2 new queries (4 running over threshold), longest 35m", render.CurrentValue);
    }

    [Fact]
    public void NothingHeldBack_KeepsTheCardAndItsValueAsTheyWere_AndNamesNoKey()
    {
        var context = AlertContextBuilders.BuildLongRunningQueryContext(Server, new List<LongRunningQueryInfo>
        {
            Lrq(71, 40 * 60, "0x9AAF0129E4E9AD07", "a"),
            Lrq(72, 35 * 60, "0x1111111111111111", "b")
        })!;
        var keys = context.Incidents!.Select(i => i.DedupKey).ToArray();

        var all = IncidentDeliveryFilter.ForDelivery(context, null, keys);
        var unscoped = IncidentDeliveryFilter.ForDelivery(context, null, null);

        foreach (var render in new[] { all, unscoped })
        {
            Assert.Same(context, render.Context);
            Assert.Null(render.CurrentValue);
            Assert.DoesNotContain(render.Context!.Details, d => d.Heading == IncidentDeliveryFilter.OtherIncidentsHeading);
        }

        Assert.Equal("2 queries, longest 40m", AlertContextBuilders.FormatLongRunningQueryValue(2, 40));
    }

    [Theory]
    [InlineData(5, "k0, k1, k2, k3, k4")]
    [InlineData(6, "k0, k1, k2, k3, k4 and 1 more")]
    [InlineData(8, "k0, k1, k2, k3, k4 and 3 more")]
    public void TheFooterNamesUpToFiveHeldBackKeys_ThenSaysHowManyMore(int heldBack, string expectedKeys)
    {
        var context = new AlertContext();
        AlertIncidentRenderer.Apply(context,
            Enumerable.Range(0, heldBack).Select(i => new AlertIncident("k" + i, new[] { "Db.dbo.T" + i }))
                .Append(new AlertIncident("fresh", new[] { "Db.dbo.Fresh" })).ToList());

        var render = IncidentDeliveryFilter.ForDelivery(context, null, new[] { "fresh" });

        var footer = Assert.Single(render.Context!.Details, d => d.Heading == IncidentDeliveryFilter.OtherIncidentsHeading);
        Assert.Contains(footer.Fields, f => f.Value ==
            heldBack + " other incidents still open (already reported): " + expectedKeys);
    }

    [Fact]
    public void AFailedJobCard_DropsTheHeldBackJobsItem_NotJustItsIncidentItem()
    {
        var context = AlertContextBuilders.BuildFailedJobContext(Server, new List<FailedJobInfo>
        {
            new() { JobName = "NightlyBackup", JobId = "1", RunDateTime = DateTime.UtcNow, StepId = 1, StepName = "s", Message = "m" },
            new() { JobName = "IndexRebuild", JobId = "2", RunDateTime = DateTime.UtcNow, StepId = 1, StepName = "s", Message = "m" }
        })!;

        var render = IncidentDeliveryFilter.ForDelivery(context, null, new[] { context.Incidents![1].DedupKey });

        Assert.DoesNotContain(render.Context!.Details, d => d.Heading == "NightlyBackup");
        Assert.Contains(render.Context.Details, d => d.Heading == "IndexRebuild");
        Assert.Null(render.CurrentValue);
    }

    [Fact]
    public void ThePostgreSqlLongRunningCard_DropsTheHeldBackSessionsBlock_Too()
    {
        var first = new DarlingPgSessionStatesReader.LongRunningSessionRow(1001, 100, "sales", "appuser", "myapp", "SELECT", 2_400_000);
        var second = new DarlingPgSessionStatesReader.LongRunningSessionRow(1002, 101, "sales", "appuser", "myapp", "SELECT", 2_100_000);
        var context = new AlertContext
        {
            Incidents = new[] { first, second }.Select(DarlingWorker.BuildPgLongRunningQueryIncident).ToList()
        };
        context.Details.AddRange(DarlingWorker.BuildPgLongRunningSessionItems(new[] { first, second }, McpDataDetail.Full));

        var render = IncidentDeliveryFilter.ForDelivery(context, null, new[] { "1002" });

        Assert.DoesNotContain(render.Context!.Details, d => d.Heading.StartsWith("Session pid 100:", StringComparison.Ordinal));
        Assert.Contains(render.Context.Details, d => d.Heading.StartsWith("Session pid 101:", StringComparison.Ordinal));
    }
}
