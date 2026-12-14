/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #5642: the newest-sample age line on the Darling surfaces. The engine stamps the carrier ONCE at fire time;
/// the deliverer persists it with the history row, and the web pages, the MCP <c>get_alert_history</c> read and
/// the Viewer's alert detail read it back from the persisted context and never measure it again.
/// </summary>
public sealed class AlertSampleAgeSurfaceTests
{
    private const string Line = "Newest CPU sample: 15:43:29 UTC, 5m 20s old";
    private const string LinePrefix = "Newest CPU sample:";

    private const string AlertsJsPath = "Darling/PerformanceMonitor.Darling.Service/wwwroot/js/pages/alerts.js";

    private static AlertNewestSample Sample() =>
        new("CPU", new DateTime(2026, 10, 11, 15, 43, 29, DateTimeKind.Utc), TimeSpan.FromSeconds(320));

    private static int Count(string haystack, string needle)
    {
        var n = 0;
        for (var i = haystack.IndexOf(needle, StringComparison.Ordinal); i >= 0;
             i = haystack.IndexOf(needle, i + needle.Length, StringComparison.Ordinal))
            n++;
        return n;
    }

    private static DarlingAlertReader.AlertHistoryReadRow Row(string? contextJson, string? detailText = null) =>
        new(new DateTime(2026, 10, 11, 15, 48, 49, DateTimeKind.Utc), 1, "SRV1", "High CPU", 97, 90, true, "email",
            null, false, detailText, false, contextJson);

    private static string ContextJsonWith(AlertNewestSample? sample)
    {
        var ctx = new AlertContext { NewestSample = sample };
        var item = new AlertDetailItem { Heading = "Diagnosis" };
        item.Fields.Add(("Wait Type", "LCK_M_X"));
        ctx.Details.Add(item);
        return AlertContextSerializer.Serialize(ctx);
    }

    /* ---------------- the deliverer's history row and its PagerDuty post ---------------- */

    private static async Task<(AlertHistoryRecord Record, List<string> PagerDutyBodies)> DeliverAsync(
        AlertContext context, string? detailText)
    {
        var config = new DarlingConfig();
        config.Webhooks.PagerDutyRoutingKey = "rk-test";
        config.Smtp.Host = "";
        config.Smtp.To = "";

        var bodies = new List<string>();
        var settings = new DarlingAlertSettings(config);
        var history = new CapturingHistoryStore();
        var webhooks = new WebhookAlertService(
            settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, history);
        webhooks.PostPagerDutyAsyncOverride = (_, payload) =>
        {
            bodies.Add(payload);
            return Task.FromResult<string?>(null);
        };
        var deliverer = new DarlingAlertDeliverer(settings, history, webhooks, NullLogger.Instance);

        var outcome = new AlertOutcome(
            "13", "PROD01", "High CPU", "97", "90",
            Context: context, DetailText: detailText, NumericCurrentValue: 97, NumericThresholdValue: 90,
            Muted: false, Severity: AlertSeverityLevel.Critical);
        await deliverer.DeliverAsync(outcome, TestContext.Current.CancellationToken);

        return (Assert.Single(history.Records), bodies);
    }

    [Fact]
    public async Task TheDeliverer_PersistsTheLineOnce_WhenTheEngineBuiltTheTextWithoutIt()
    {
        var (record, bodies) = await DeliverAsync(
            new AlertContext { NewestSample = Sample() }, "CPU is at 97% over three readings.");

        Assert.Equal(1, Count(record.DetailText!, LinePrefix));
        Assert.EndsWith(Line, record.DetailText!, StringComparison.Ordinal);
        Assert.Equal(1, Count(Assert.Single(bodies), LinePrefix));
    }

    [Fact]
    public async Task TheDeliverer_PersistsTheLineOnce_WhenTheEngineBuiltTheTextWithIt()
    {
        var (record, bodies) = await DeliverAsync(
            new AlertContext { NewestSample = Sample() }, "CPU is at 97% over three readings.\n\n" + Line);

        Assert.Equal(1, Count(record.DetailText!, LinePrefix));
        Assert.Equal(1, Count(Assert.Single(bodies), LinePrefix));
    }

    [Fact]
    public async Task TheDeliverer_PersistsTheCarrierInTheHistoryRowsContextJson()
    {
        var (record, _) = await DeliverAsync(new AlertContext { NewestSample = Sample() }, "CPU is at 97%.");

        var read = AlertContextSerializer.TryReadNewestSample(record.ContextJson);
        Assert.Equal(Sample(), read);
    }

    [Fact]
    public async Task TheDeliverer_AddsNoLine_WhenTheCarrierIsNull()
    {
        var (record, bodies) = await DeliverAsync(new AlertContext(), "CPU is at 97%.");

        Assert.Equal("CPU is at 97%.", record.DetailText);
        Assert.DoesNotContain("sample:", Assert.Single(bodies));
        Assert.Null(AlertContextSerializer.TryReadNewestSample(record.ContextJson));
    }

    /* ---------------- the web: notebook and triage rows ---------------- */

    [Fact]
    public void TheNotebookRow_CarriesNewestSample_ReadFromThePersistedContext()
    {
        var node = AlertNotebookEndpoint.AlertRowNode(Row(ContextJsonWith(Sample())), incident: null);

        var sample = Assert.IsType<JsonObject>(node["newest_sample"]);
        Assert.Equal("CPU", (string?)sample["source"]);
        Assert.Equal("2026-10-11T15:43:29.0000000Z", (string?)sample["instant_utc"]);
        Assert.Equal(320d, (double?)sample["age_seconds"]);
    }

    [Fact]
    public void TheTriageRow_CarriesTheSameNewestSample()
    {
        var json = ContextJsonWith(Sample());
        var triage = DarlingTriageEndpoint.AlertRowNode(Row(json));
        var notebook = AlertNotebookEndpoint.AlertRowNode(Row(json), incident: null);

        Assert.Equal(notebook["newest_sample"]!.ToJsonString(), triage["newest_sample"]!.ToJsonString());
    }

    [Fact]
    public void TheWebRows_HaveANullNewestSample_WhenTheRowCarriesNoAge_OrNoContext()
    {
        foreach (var json in new[] { ContextJsonWith(null), null })
        {
            Assert.Null(DarlingTriageEndpoint.AlertRowNode(Row(json))["newest_sample"]);
            Assert.Null(AlertNotebookEndpoint.AlertRowNode(Row(json), incident: null)["newest_sample"]);
        }
    }



    [Fact]
    public async Task TheWebPageAgeLine_MatchesTheNotificationLine_AtEveryUnitBoundary()
    {
        // alerts.js builds the line from the published age_seconds; AlertDetailText.SampleAgeLine builds the notification's.
        // They must agree to the character at the unit boundaries, where a rounded field said "1m 0s" for "59s" (#5642 review).
        var seconds = new[] { 0d, 0.4, 59d, 59.6, 59.9999999, 60d, 119.7, 3599d, 3599.6, 3599.9999999, 3600d, 3661.9, 86399.6, 86400d, 90000.5, 200000.123 };
        var wires = new List<AlertNewestSampleWire>();
        var expected = new List<string>();
        // Both wordings: "Newest CPU sample: ..." and the High CPU alert's "CPU reading: ..." (the breaching reading).
        foreach (var source in new[] { "CPU", "CPU reading" })
        {
            foreach (var s in seconds)
            {
                var sample = new AlertNewestSample(source, new DateTime(2026, 10, 11, 15, 43, 29, DateTimeKind.Utc), TimeSpan.FromTicks((long)(s * TimeSpan.TicksPerSecond)));
                var json = ContextJsonWith(sample);
                wires.Add(AlertNewestSampleWire.FromContextJson(json)!);
                expected.Add(AlertDetailText.SampleAgeLine(AlertContextSerializer.TryReadNewestSample(json))!);
            }
        }
        Assert.StartsWith("Newest CPU sample: ", expected[0], StringComparison.Ordinal);
        Assert.StartsWith("CPU reading: ", expected[seconds.Length], StringComparison.Ordinal);

        // Spot checks that name the failing boundary, not just a diff.
        Assert.EndsWith("59s old", expected[3], StringComparison.Ordinal);
        Assert.EndsWith("59m 59s old", expected[8], StringComparison.Ordinal);

        var js = ReadRepoFile(AlertsJsPath);
        var start = js.IndexOf("function sampleAgeLine(sample) {", StringComparison.Ordinal);
        var end = js.IndexOf("\n}", start, StringComparison.Ordinal) + 2;
        Assert.True(start >= 0 && end > start);
        var script = js[start..end] + "\nconsole.log(JSON.stringify(" + JsonSerializer.Serialize(wires) + ".map(sampleAgeLine)));";

        var psi = new System.Diagnostics.ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add("-e");
        psi.ArgumentList.Add(script);
        System.Diagnostics.Process proc;
        try
        {
            proc = System.Diagnostics.Process.Start(psi)!;
        }
        catch (System.ComponentModel.Win32Exception)
        {
            // CI (GITHUB_ACTIONS is set there) must have Node: a missing Node fails there instead of quietly retiring the
            // only pin that runs the shipped page script against the notification's wording.
            Assert.False(Environment.GetEnvironmentVariable("GITHUB_ACTIONS") == "true", "Node is not installed on this CI runner, so the page-versus-notification age wording cannot be checked.");
            Assert.Skip("Node is not installed, so the shipped page script cannot be run.");
            throw;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            Assert.True(proc.WaitForExit(20000), "node did not finish in 20 s");
            Assert.True(proc.ExitCode == 0, "node failed: " + await error);
            var lines = JsonSerializer.Deserialize<string[]>(output)!;
            Assert.Equal(expected.ToArray(), lines);
        }
    }

    /* ---------------- MCP get_alert_history ---------------- */



    /* ---------------- the Viewer's alert detail ---------------- */



}
