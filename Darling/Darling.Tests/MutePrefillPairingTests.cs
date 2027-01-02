// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using Xunit;
using static Darling.Tests.AlertEngineTests;

namespace Darling.Tests;

/// <summary>#14631: the values "Mute This Alert" fills in belong to one event, so the rule made from them mutes that event's alert.</summary>
public sealed class MutePrefillPairingTests
{
    private static async Task<AlertOutcome> Fire(Action<Harness> arrange, MuteRule? rule = null)
    {
        var h = new Harness { IsMuted = rule is null ? null : rule.Matches };
        arrange(h);
        await h.Build(withFailedJobsFetcher: true).EvaluateServerAsync(Harness.Snapshot());
        return Assert.Single(h.Deliverer.Outcomes);
    }

    private static MuteRule FormRule(AlertOutcome fired, string? storedText = null)
    {
        var form = new AlertMuteContext { ServerName = fired.ServerName, MetricName = fired.MetricName };
        form.PopulateFromDetailText(storedText ?? fired.DetailText, fired.MetricName);
        var query = form.SeedQueryTextPattern(SensitiveStatements.Text);
        return new MuteRule
        {
            ServerName = form.ServerName,
            MetricName = form.MetricName,
            DatabasePattern = form.DatabaseName,
            QueryTextPattern = query,
            WaitTypePattern = form.SeedWaitTypePattern(query),
            ClientAppPattern = form.ClientAppName,
        };
    }

    private static Action<Harness> Sessions(params (string Database, string Query, string Wait)[] sessions) => h =>
    {
        h.Settings.LongRunningQueryEnabled = true;
        h.Adapter.LongRunning.AddRange(sessions.Select((s, i) => new LongRunningQueryInfo
        {
            SessionId = 70 + i,
            DatabaseName = s.Database,
            QueryText = s.Query,
            WaitType = s.Wait,
            ElapsedSeconds = 3000 - i,
        }));
    };

    private static Action<Harness> Timeouts(params (string? Database, string? App, long Samples)[] pairs) => h =>
    {
        h.Settings.ClientTimeoutsEnabled = true;
        var run = h.Now.AddSeconds(-5);
        AttentionTopItem[] Top(Func<(string? Database, string? App, long Samples), string?> name) => pairs
            .Where(p => name(p) is not null)
            .GroupBy(p => name(p)!)
            .Select(g => new AttentionTopItem(g.Key, g.Sum(p => p.Samples)))
            .OrderByDescending(t => t.Samples)
            .ToArray();
        h.Adapter.Attention = new AttentionWindow(
            AttentionAlertTests.Runs(run, 8),
            new[] { AttentionAlertTests.Count(run, 600) },
            pairs.Select(p => new AttentionSampleGroup(run.AddSeconds(2), p.Database, p.App, p.Samples)).ToList(),
            Array.Empty<AttentionTopItem>(), Top(p => p.Database), Top(p => p.App));
    };

    [Fact]
    public async Task ASessionWithoutADatabase_FillsNoDatabaseOfALaterSession_AndTheRuleMutesItsQuery()
    {
        var rule = FormRule(await Fire(Sessions(("", "SELECT 1", ""), ("Sales", "SELECT 2", ""))));

        Assert.Equal("SELECT 1", rule.QueryTextPattern);
        Assert.Null(rule.DatabasePattern);
        Assert.True((await Fire(Sessions(("", "SELECT 1", "")), rule)).Muted);
        Assert.False((await Fire(Sessions(("Sales", "SELECT 2", "")), rule)).Muted);
    }

    [Fact]
    public async Task ALongRunningQuery_IsStillMutedWhenItWaitsOnSomethingElse()
    {
        var rule = FormRule(await Fire(Sessions(("Sales", "SELECT 1", "PAGEIOLATCH_SH"))));
        Assert.True((await Fire(Sessions(("Sales", "SELECT 1", "CXPACKET")), rule)).Muted);

        /* With no usable text, the wait type stays. */
        foreach (var query in new[] { "", "-- statement text withheld (#4348)" })
        {
            Assert.Equal("PAGEIOLATCH_SH", FormRule(await Fire(Sessions(("Sales", query, "PAGEIOLATCH_SH")))).WaitTypePattern);
        }
    }

    [Fact]
    public async Task ClientTimeouts_FillAPairThatExists_AndTheRuleMutesThatPair()
    {
        var rule = FormRule(await Fire(Timeouts(("A", "app1", 31), ("A", "app2", 30), ("B", "app3", 45))));

        Assert.Equal(("B", "app3"), (rule.DatabasePattern, rule.ClientAppPattern));
        Assert.True((await Fire(Timeouts(("B", "app3", 45)), rule)).Muted);
        Assert.False((await Fire(Timeouts(("A", "app1", 31)), rule)).Muted);

        /* The top pair has no database, so the form has none either. */
        var noDatabase = FormRule(await Fire(Timeouts((null, "service", 50), ("A", "app1", 20))));
        Assert.Equal((null, "service"), (noDatabase.DatabasePattern, noDatabase.ClientAppPattern));
    }

    /* The Viewer's toast and the clear judge the whole text, so a rule for one application must not cover another one. */
    [Fact]
    public async Task ARuleForOneClientApplication_CoversATimeoutsTextOnlyWhenTheTextNamesNoOther()
    {
        async Task<bool> Covers(params (string? Database, string? App, long Samples)[] pairs)
        {
            var fired = await Fire(Timeouts(pairs));
            var alert = new AlertMuteContext { ServerName = fired.ServerName, MetricName = fired.MetricName };
            alert.PopulateFromDetailText(fired.DetailText, fired.MetricName);
            return new MuteRule { MetricName = fired.MetricName, ClientAppPattern = "appX" }.Matches(alert);
        }

        Assert.True(await Covers(("A", "appX", 45)));
        Assert.False(await Covers(("A", "appX", 45), ("B", "appY", 31), ("C", "appY", 30)));

        /* The top pair has no application, and a rule for an application never covers that pair. */
        Assert.False(await Covers(("A", null, 45), ("B", "appX", 31)));
    }

    /* A statement the filter withholds today, in an alert stored before, and a text of one space. */
    [Theory]
    [InlineData("CREATE LOGIN [a] WITH PASSWORD = 'p'")]
    [InlineData(" ")]
    public async Task ALongRunningQueryWhoseTextFillsNothing_KeepsItsWaitType(string query)
    {
        var fired = await Fire(Sessions(("Sales", query, "PAGEIOLATCH_SH")));
        /* The alert's text as it was stored before the filter was on. */
        var rule = FormRule(fired, fired.DetailText!.Replace("-- statement text withheld (#4348)", query, StringComparison.Ordinal));

        Assert.Null(rule.QueryTextPattern);
        Assert.Equal("PAGEIOLATCH_SH", rule.WaitTypePattern);
    }

    /* #14637 counts the items headed "Incident" or "Incident n of m". A database can have a name that begins the same. */
    [Fact]
    public void ADatabaseWhoseNameBeginsWithIncident_AddsNoUnknownEvent_SoItsRuleCoversTheAlert()
    {
        var detail = AlertContextBuilders.ContextToDetailText(AlertContextBuilders.BuildPvsPressureContext("Srv", new()
        {
            new() { DatabaseName = "IncidentArchive", PvsSizeMb = 500, DatabaseDataSizeMb = 1000 },
        }));
        var alert = new AlertMuteContext { ServerName = "Srv", MetricName = "Version Store (PVS)" };
        alert.PopulateFromDetailText(detail, alert.MetricName);

        Assert.True(new MuteRule { MetricName = alert.MetricName, DatabasePattern = "IncidentArchive" }.Matches(alert));
    }

    [Fact]
    public void TheWebForm_TakesItsValuesFromOneItem_AndNoMomentaryWaitType()
    {
        if (!MuteRulesBehaviourTests.TryRun("prefillItems", out var r)) return;

        string? Field(string row, string field) => r.GetProperty(row).GetProperty(field).GetString();
        Assert.Equal("SELECT 1", Field("sessions", "query_text_pattern"));
        Assert.Null(Field("sessions", "database_pattern"));
        Assert.Null(Field("sessions", "wait_type_pattern"));
        Assert.Equal("CXPACKET", Field("noText", "wait_type_pattern"));
        Assert.Equal("CXPACKET", Field("withheld", "wait_type_pattern"));
        Assert.Equal("CXPACKET", Field("blank", "wait_type_pattern"));
        Assert.Equal("THREADPOOL", Field("poison", "wait_type_pattern"));
        Assert.Equal("service", Field("timeouts", "client_app_pattern"));
        Assert.Null(Field("timeouts", "database_pattern"));
    }
}
