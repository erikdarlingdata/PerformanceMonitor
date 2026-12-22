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
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12629: what the Teams, Slack and PagerDuty payloads carry on the wire, and what a PagerDuty resolve leaves behind.
/// Each payload is read back from the builder's own JSON. The sender is shared with Lite.
/// </summary>
public sealed class WebhookPayloadDeliveryTests
{
    private const string Server = "SQL01";
    private static readonly Guid RequestId = new("11111111-2222-3333-4444-555555555555");
    private static readonly DateTime At = new(2026, 10, 15, 12, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void TeamsNotices_CarryTheMessageCardMarkers()
    {
        var notice = new ReportNoticeContent(RequestId, "needs_person", Server, "Blocking", "a root cause", [], "https://pm.example.invalid");
        var correction = new ReportCorrectionNoticeContent(RequestId, "needs_person", Server, "Blocking", At, "text", "https://pm.example.invalid");

        foreach (var json in new[]
        {
            WebhookAlertService.BuildReportNoticeTeamsPayload(notice),
            WebhookAlertService.BuildReportCorrectionTeamsPayload(correction),
        })
        {
            var card = JsonDocument.Parse(json).RootElement;
            Assert.Equal("MessageCard", card.GetProperty("@type").GetString());
            Assert.Equal("http://schema.org/extensions", card.GetProperty("@context").GetString());
        }
    }

    [Fact]
    public void PagerDutyDetails_WithOneHeading_AreAllKept()
    {
        var context = Chains(3, database => database);

        var details = CustomDetails(context);

        Assert.Equal("db1", details.GetProperty("Blocking chain — Database").GetString());
        Assert.Equal("db2", details.GetProperty("Blocking chain 2 — Database").GetString());
        Assert.Equal("db3", details.GetProperty("Blocking chain 3 — Database").GetString());
    }

    [Fact]
    public void PagerDutyEvent_OverItsSizeLimit_DropsWholeDetailsAndSaysHowMany()
    {
        var context = Chains(200, database => database + new string('x', 4000));

        var json = PagerDutyJson(context);

        Assert.InRange(Encoding.UTF8.GetByteCount(json), 1, 512 * 1024);
        var details = JsonDocument.Parse(json).RootElement.GetProperty("payload").GetProperty("custom_details");
        var kept = details.EnumerateObject().Count(p => p.Name.EndsWith(" — Database", StringComparison.Ordinal));
        Assert.InRange(kept, 1, 199);
        Assert.StartsWith($"{200 - kept} more details are left out", details.GetProperty("Left out").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public void TeamsCard_OverItsSizeLimit_DropsWholeDetailsAndSaysHowMany()
    {
        /* Non-Latin text is six bytes a character on the wire. */
        var context = Chains(10, database => database + new string('ж', 600));

        var json = WebhookAlertService.BuildTeamsPayload("Blocking Detected", Server, "10", "1", DarlingAlertDeliverer.Branding, context: context);

        Assert.InRange(Encoding.UTF8.GetByteCount(json), 1, 28 * 1024);
        var body = JsonDocument.Parse(json).RootElement.GetProperty("attachments")[0].GetProperty("content").GetProperty("body");
        var texts = body.EnumerateArray()
            .Where(b => b.GetProperty("type").GetString() == "Container" && !b.TryGetProperty("style", out _))
            .Select(b => b.GetProperty("items")[0].GetProperty("text").GetString()!)
            .ToList();
        var kept = texts.Count(t => t == "Blocking chain");
        Assert.InRange(kept, 1, 9);
        Assert.Contains(texts, t => t.StartsWith($"_{10 - kept} more details are left out", StringComparison.Ordinal));
    }

    [Fact]
    public async Task APagerDutyResolve_ClearsItsOwnIncidentsCooldown_AndNoOther()
    {
        const string closed = "db1:closed";
        const string open = "db2:open";
        const string metric = "Blocking Detected";
        var config = new DarlingConfig();
        config.Webhooks.PagerDutyRoutingKey = "rk-test";
        config.Webhooks.PagerDutyAutoResolve = true;
        /* The history row the restart seed reads is a minute old, so the incident starts inside its window. */
        var store = new GenericWebhookStatusDedupTests.HistoryBackedStore { SeededDedupKey = closed, SeededSentUtc = DateTime.UtcNow.AddMinutes(-1) };
        var webhooks = new WebhookAlertService(
            new DarlingAlertSettings(config), DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, store);
        var posted = new List<string>();
        webhooks.PostPagerDutyAsyncOverride = (_, payload) =>
        {
            posted.Add(payload);
            return Task.FromResult<string?>(null);
        };

        async Task<int> Fire(string dedupKey)
        {
            var context = new AlertContext();
            AlertIncidentRenderer.Apply(context, new[] { new AlertIncident(dedupKey, new[] { "dbo.Orders" }) });
            var before = posted.Count;
            await webhooks.TrySendWebhookAlertsAsync(metric, Server, "1", "1", "7", context,
                cancellationToken: TestContext.Current.CancellationToken);
            return posted.Count - before;
        }

        Assert.Equal(1, await Fire(open));
        Assert.Equal(0, await Fire(closed));

        Assert.Null(await webhooks.TrySendPagerDutyResolveAsync(
            "rk-test", closed, metric, Server, "7", "cleared", TestContext.Current.CancellationToken));

        Assert.Equal(1, await Fire(closed));
        Assert.Equal(0, await Fire(open));
    }

    [Fact]
    public void CardTimes_DoNotFollowTheMachinesCulture()
    {
        var previous = CultureInfo.CurrentCulture;
        CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("th-TH");
        try
        {
            foreach (var json in new[]
            {
                WebhookAlertService.BuildTeamsPayload("High CPU", Server, "97%", "90%", DarlingAlertDeliverer.Branding, nowUtc: At),
                WebhookAlertService.BuildSlackPayload("High CPU", Server, "97%", "90%", DarlingAlertDeliverer.Branding, nowUtc: At),
            })
            {
                Assert.Contains("2026-10-15 12:00:00", json, StringComparison.Ordinal);
                Assert.DoesNotContain("2569", json, StringComparison.Ordinal);
            }
        }
        finally
        {
            CultureInfo.CurrentCulture = previous;
        }
    }

    [Fact]
    public void SlackLeadFields_StayInsideSlacksFieldLimit()
    {
        var context = new AlertContext();
        AlertIncidentRenderer.Apply(context, new[]
        {
            new AlertIncident("k", Enumerable.Range(0, 40).Select(i => $"db.dbo.a_long_object_name_to_fill_the_field_{i:000}").ToArray()),
        });

        var json = WebhookAlertService.BuildSlackPayload("Deadlocks Detected", Server, "1", "1", DarlingAlertDeliverer.Branding, context: context);

        var fields = JsonDocument.Parse(json).RootElement.GetProperty("attachments")[0].GetProperty("blocks").EnumerateArray()
            .Where(b => b.TryGetProperty("fields", out _))
            .SelectMany(b => b.GetProperty("fields").EnumerateArray())
            .Select(f => f.GetProperty("text").GetString()!)
            .ToList();
        Assert.Contains(fields, f => f.StartsWith("*Resource:*", StringComparison.Ordinal));
        Assert.All(fields, f => Assert.InRange(f.Length, 1, 2000));
    }

    [Fact]
    public void SlackPayloads_CarryAFallbackNamingTheServer()
    {
        var notice = new ReportNoticeContent(RequestId, "needs_person", Server, "Blocking", null, [], "https://pm.example.invalid");
        var correction = new ReportCorrectionNoticeContent(RequestId, "needs_person", Server, "Blocking", At, "text", "https://pm.example.invalid");

        foreach (var json in new[]
        {
            WebhookAlertService.BuildSlackPayload("High CPU", Server, "97%", "90%", DarlingAlertDeliverer.Branding),
            WebhookAlertService.BuildReportNoticeSlackPayload(notice, DarlingAlertDeliverer.Branding),
            WebhookAlertService.BuildReportCorrectionSlackPayload(correction, DarlingAlertDeliverer.Branding),
        })
        {
            var fallback = JsonDocument.Parse(json).RootElement.GetProperty("attachments")[0].GetProperty("fallback").GetString();
            Assert.Contains(Server, fallback, StringComparison.Ordinal);
        }
    }

    /// <summary>Blocking chains that all have the heading "Blocking chain", as the single-occurrence ones do.</summary>
    private static AlertContext Chains(int count, Func<string, string> database)
    {
        var context = new AlertContext();
        for (var i = 1; i <= count; i++)
        {
            context.Details.Add(new AlertDetailItem
            {
                Heading = "Blocking chain",
                Fields = [("Database", database($"db{i}"))],
            });
        }

        return context;
    }

    private static string PagerDutyJson(AlertContext context) =>
        WebhookAlertService.BuildPagerDutyPayload(
            "Blocking Detected", Server, "3", "1", DarlingAlertDeliverer.Branding, "rk-test", context: context);

    private static JsonElement CustomDetails(AlertContext context) =>
        JsonDocument.Parse(PagerDutyJson(context)).RootElement.GetProperty("payload").GetProperty("custom_details");
}
