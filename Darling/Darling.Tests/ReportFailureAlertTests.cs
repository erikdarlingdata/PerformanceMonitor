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
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #1119: the "Report Failure" alert over <c>collect.ssrs_execution_log</c>. The pure half (<see cref="ReportFailureAlert"/>) is driven with
/// rows built here; the evaluator half (<c>ApplyReportFailuresAsync</c>) runs with a controllable clock and a recording deliverer, so the
/// cooldown, the per-report mute and the failed-send retry are seen from what is sent.
/// </summary>
public sealed class ReportFailureAlertTests
{
    private const int ServerId = 511190;
    private const string Name = "REPORT-SRV";
    private const string Catalog = "ReportServer";

    /// <summary>The harness's clock; the stored local times below are two hours ahead of it (offset +120).</summary>
    private static readonly DateTime Now = new(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>A failure that ended <paramref name="endedMinutesAgo"/> before it was stored <paramref name="storedMinutesAgo"/> minutes ago.</summary>
    private static ReportFailureAlert.Failure Failure(
        string path,
        string status = "rsProcessingAborted",
        double endedMinutesAgo = 2,
        double storedMinutesAgo = 1,
        string? executionId = null,
        string? parameters = null,
        string? additionalInfo = null,
        string? user = @"DOMAIN\svc-reports",
        string database = Catalog,
        int? offset = 120)
    {
        var endLocal = Now.AddMinutes(-endedMinutesAgo).AddMinutes(offset ?? 0);
        return new ReportFailureAlert.Failure(
            CollectedAtUtc: Now.AddMinutes(-storedMinutesAgo),
            DatabaseName: database,
            InstanceName: "RS-NODE-1",
            ItemPath: path,
            UserName: user,
            ExecutionId: executionId ?? Guid.NewGuid().ToString("N"),
            RequestType: "Interactive",
            Format: "RPL",
            ItemAction: "Render",
            TimeStart: DateTime.SpecifyKind(endLocal.AddSeconds(-250), DateTimeKind.Unspecified),
            TimeEnd: DateTime.SpecifyKind(endLocal, DateTimeKind.Unspecified),
            UtcOffsetMinutes: offset,
            TimeDataRetrievalMs: 249_000,
            TimeProcessingMs: 900,
            TimeRenderingMs: 0,
            Source: "Live",
            Status: status,
            RowCount: 0,
            Parameters: parameters,
            AdditionalInfo: additionalInfo);
    }

    private static DarlingSelfAlertTests.Harness Harness() => new() { Now = Now, ReportFailureEnabled = true };

    /* ---------------- the pure half ---------------- */

    [Fact]
    public void OnlyTheWholeSuccessStatusPasses_AndNewsIsJudgedAgainstTheCollectionTime()
    {
        Assert.False(ReportFailureAlert.Qualifies(SsrsExecutionLogCollector.SuccessStatus));
        Assert.False(ReportFailureAlert.Qualifies(null));
        Assert.True(ReportFailureAlert.Qualifies("rsProcessingAborted"));
        Assert.True(ReportFailureAlert.Qualifies("rrRenderingError"));
        Assert.True(ReportFailureAlert.Qualifies("rsSuccessful"));

        /* Ended 59 minutes before it was stored: news under a 60-minute lookback, not under 30. */
        var recent = Failure("/Sales/Daily", endedMinutesAgo: 60, storedMinutesAgo: 1);
        Assert.True(ReportFailureAlert.IsNews(recent, 60));
        Assert.False(ReportFailureAlert.IsNews(recent, 30));

        /* The first pass stores a day of log: a failure from yesterday is stored now and is not news. */
        Assert.False(ReportFailureAlert.IsNews(Failure("/Sales/Daily", endedMinutesAgo: 20 * 60, storedMinutesAgo: 0), 60));

        /* A failure held through a cooldown stays news, because the gap is measured to when the store had it, not to the clock. */
        Assert.True(ReportFailureAlert.IsNews(Failure("/Sales/Daily", endedMinutesAgo: 600, storedMinutesAgo: 590), 60));

        /* With no offset the end cannot be placed in UTC: news. A lookback outside 1 to 1440 is clamped. */
        Assert.True(ReportFailureAlert.IsNews(Failure("/Sales/Daily", endedMinutesAgo: 5000, storedMinutesAgo: 0, offset: null), 60));
        Assert.True(ReportFailureAlert.IsNews(Failure("/Sales/Daily", endedMinutesAgo: 1400, storedMinutesAgo: 0), 99_999));
    }

    [Fact]
    public void FailuresGroupByCatalogAndPath_NeverByStatus_AndAStoredTwiceExecutionCountsOnce()
    {
        var twice = Failure("/Sales/Daily", executionId: "abc", endedMinutesAgo: 3);
        var rows = new[]
        {
            twice,
            twice with { CollectedAtUtc = Now },
            Failure("/sales/daily", status: "rsHttpRuntimeClientDisconnectionError", endedMinutesAgo: 1),
            Failure("/Sales/Daily", status: "rsProcessingAborted", endedMinutesAgo: 2),
            Failure("/HR/Headcount", endedMinutesAgo: 4),
            Failure("/HR/Headcount", database: "ReportServer$Other", endedMinutesAgo: 5),
            Failure(ReportFailureAlert.UnknownItemPath, endedMinutesAgo: 6),
        };

        var distinct = ReportFailureAlert.Distinct(rows);
        Assert.Equal(rows.Length - 1, distinct.Count);

        var groups = ReportFailureAlert.GroupByReport(distinct);
        Assert.Equal(4, groups.Count);

        /* The most failures first; the path is compared without case, and the newest failure leads its group. */
        var sales = groups[0];
        Assert.Equal(3, sales.Failures.Count);
        Assert.Equal("/sales/daily", sales.ReportPath);
        Assert.Equal(new[] { ("rsProcessingAborted", 2), ("rsHttpRuntimeClientDisconnectionError", 1) }, sales.Statuses);

        /* The same path in two catalogs is two reports, with two incidents. */
        var hr = groups.Where(g => g.ReportPath == "/HR/Headcount").ToList();
        Assert.Equal(2, hr.Count);
        Assert.NotEqual(ReportFailureAlert.Incident(Name, hr[0])!.DedupKey, ReportFailureAlert.Incident(Name, hr[1])!.DedupKey);

        /* The status is not in the key: the report's incident is the same whatever it failed with. */
        var otherStatus = ReportFailureAlert.GroupByReport(new[] { Failure("/sales/daily", status: "rsReportServerDatabaseError") }).Single();
        Assert.Equal(ReportFailureAlert.Incident(Name, sales)!.DedupKey, ReportFailureAlert.Incident(Name, otherStatus)!.DedupKey);

        /* An item the log could not resolve has no identity: no incident. */
        var unknown = groups.Single(g => !g.IsKnown);
        Assert.Null(ReportFailureAlert.Incident(Name, unknown));
    }

    [Fact]
    public void TheParameters_KeepTheirOrderAndShape_AndOnlyThePairTheFilterNamesIsWithheld()
    {
        const string Raw = "Region=North%20West&Password=hunter2&DateFrom%3Aisnull=true&Empty=&Team=A%26B&pwdonly";

        /* The collector stores the log's own encoded shape, with the named pair's value withheld and a named pair with no name withheld whole. */
        var stored = SsrsExecutionLogCollector.ScrubParameters(Raw, SensitiveStatements.Text);
        Assert.Equal("Region=North%20West&Password=%28withheld%29&DateFrom%3Aisnull=true&Empty=&Team=A%26B&pwdonly", stored);
        Assert.Equal(
            "Region=North&x=%28withheld%29&%28withheld%29",
            SsrsExecutionLogCollector.ScrubParameters("Region=North&x=1&lonely", v => v == "Region=North" ? v : "named"));
        Assert.Null(SsrsExecutionLogCollector.ScrubParameters(null, SensitiveStatements.Text));

        /* The card decodes, leaves out the null and empty ones, and judges the whole pair again. */
        Assert.Equal("Region=North West; Password=(withheld); Team=A&B", ReportFailureAlert.CleanParameters(Raw, SensitiveStatements.Text));
        Assert.Equal("Region=North West; Password=(withheld); Team=A&B", ReportFailureAlert.CleanParameters(stored, SensitiveStatements.Text));
        Assert.Null(ReportFailureAlert.CleanParameters("DateFrom:isnull=true&Empty=", SensitiveStatements.Text));

        /* Cut after the judging, to the card's length. */
        var long_ = ReportFailureAlert.CleanParameters("List=" + new string('x', 2000), SensitiveStatements.Text)!;
        Assert.True(long_.Length <= ReportFailureAlert.ParametersMaxLength + 3, long_.Length.ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    [Fact]
    public void AParameterNamedLikeACredential_HasItsValueWithheld_WhateverTheValueLooksLike_AndTheOthersStayReadable()
    {
        /* The statement filter reads SQL text: a bare value under these names is nothing it knows, so the name has to decide (#1119). */
        const string Raw = "Region=North&UserPassword=hunter2&DbPwd=hunter2&Client_Secret=abc&api-key=abc&AccessToken=abc&ConnectionString=abc&Team=A";

        var identity = new Func<string?, string?>(v => v);
        var stored = SsrsExecutionLogCollector.ScrubParameters(Raw, identity)!;
        var withheld = Uri.EscapeDataString(SsrsExecutionLogCollector.WithheldValue);
        Assert.Equal(
            "Region=North&UserPassword=" + withheld + "&DbPwd=" + withheld + "&Client_Secret=" + withheld + "&api-key=" + withheld
            + "&AccessToken=" + withheld + "&ConnectionString=" + withheld + "&Team=A",
            stored);

        var card = ReportFailureAlert.CleanParameters(Raw, identity)!;
        var shown = SsrsExecutionLogCollector.WithheldValue;
        Assert.Equal(
            "Region=North; UserPassword=" + shown + "; DbPwd=" + shown + "; Client_Secret=" + shown + "; api-key=" + shown
            + "; AccessToken=" + shown + "; ConnectionString=" + shown + "; Team=A",
            card);
        Assert.DoesNotContain("hunter2", card, StringComparison.Ordinal);
        Assert.DoesNotContain("hunter2", stored, StringComparison.Ordinal);

        /* The null flag of a parameter and an empty value are states, not secrets: they are not withheld. */
        Assert.Equal("Token%3Aisnull=true&Pwd=", SsrsExecutionLogCollector.ScrubParameters("Token%3Aisnull=true&Pwd=", identity));
        Assert.False(SsrsExecutionLogCollector.IsSensitiveParameterName("Region"));
        Assert.True(SsrsExecutionLogCollector.IsSensitiveParameterName("USERPASSWORD"));
    }

    [Fact]
    public void AParameterNamedKeyOrEncryptionKey_HasItsValueWithheld_ButAKeyInsideAnotherNameStaysReadable()
    {
        Assert.All(new[] { "Key", "key", "Encryption_Key", "encryptionKey" }, name => Assert.True(SsrsExecutionLogCollector.IsSensitiveParameterName(name), name));
        Assert.All(new[] { "ProductKey", "KeyDate", "Monkey" }, name => Assert.False(SsrsExecutionLogCollector.IsSensitiveParameterName(name), name));

        /* Both places the name decides: the collector's stored list and the card's. */
        const string Raw = "Key=k1&key=k2&Encryption_Key=k3&encryptionKey=k4&ProductKey=P-100&KeyDate=2026-01-01";
        var identity = new Func<string?, string?>(v => v);

        var withheld = Uri.EscapeDataString(SsrsExecutionLogCollector.WithheldValue);
        Assert.Equal(
            "Key=" + withheld + "&key=" + withheld + "&Encryption_Key=" + withheld + "&encryptionKey=" + withheld + "&ProductKey=P-100&KeyDate=2026-01-01",
            SsrsExecutionLogCollector.ScrubParameters(Raw, identity));

        var shown = SsrsExecutionLogCollector.WithheldValue;
        Assert.Equal(
            "Key=" + shown + "; key=" + shown + "; Encryption_Key=" + shown + "; encryptionKey=" + shown + "; ProductKey=P-100; KeyDate=2026-01-01",
            ReportFailureAlert.CleanParameters(Raw, identity));
    }

    /// <summary>A rule made from the history row matches the row's report, also when the row cuts its path, and no other one. The row
    /// is the alert's own or the one that a message per event stores.</summary>
    [Theory]
    [InlineData(5, false)]
    [InlineData(300, false)]
    [InlineData(5, true)]
    [InlineData(300, true)]
    public void ARuleMadeFromTheRow_MutesThatReportOnly(int nameLength, bool perEvent)
    {
        var path = "/Sales/" + new string('d', nameLength);
        ReportFailureAlert.ReportGroup Group(string itemPath, string database = Catalog) =>
            Assert.Single(ReportFailureAlert.GroupByReport(new[] { Failure(itemPath, database: database) }));
        bool IsMuted(MuteRule r, ReportFailureAlert.ReportGroup g) => r.Matches(ReportFailureAlert.MuteContext(Name, null, g));

        var context = ReportFailureAlert.BuildContext(Name, new[] { Group(path) }, SensitiveStatements.Text);
        var row = AlertContextBuilders.ContextToDetailText(perEvent ? Assert.Single(PerEventNotification.Split(context, 5)).Context : context);
        var form = new AlertMuteContext { ServerName = Name, MetricName = ReportFailureAlert.Metric };
        form.PopulateFromDetailText(row, ReportFailureAlert.Metric);

        Assert.Equal(Catalog, form.DatabaseName);
        Assert.False(string.IsNullOrEmpty(form.QueryText));
        var rule = new MuteRule
        {
            ServerName = Name,
            MetricName = ReportFailureAlert.Metric,
            DatabasePattern = form.DatabaseName,
            QueryTextPattern = form.SeedQueryTextPattern(text => text),
        };
        Assert.True(IsMuted(rule, Group(path)));
        Assert.False(IsMuted(rule, Group("/HR/Headcount")));
        Assert.False(IsMuted(rule, Group(path, "OtherCatalog")));
    }

    /// <summary>With a message per event, a digest rule can hold every report that has a message of its own. An open report without one,
    /// because its path is unknown or the card is full, still gets a message.</summary>
    [Theory]
    [InlineData(1, ReportFailureAlert.UnknownItemPath)]
    [InlineData(ReportFailureAlert.MaxShownReports, "/Sales/Daily")]
    public void AnOpenReportWithoutAnIncident_IsSent_WhenTheRulesHoldEveryOtherOne(int heldReports, string openPath)
    {
        /* Two failures each rank the held reports first. */
        var failures = Enumerable.Range(1, heldReports).SelectMany(n => new[] { Failure("/HR/Report" + n), Failure("/HR/Report" + n) })
            .Append(Failure(openPath));
        var context = ReportFailureAlert.BuildContext(Name, ReportFailureAlert.GroupByReport(failures), SensitiveStatements.Text);
        var rule = new MuteRule { ServerName = Name, MetricName = ReportFailureAlert.Metric, QueryTextPattern = "/HR/" };

        var judged = MuteJudgment.JudgeSplit(
            context, null, 10, Name, Name, ReportFailureAlert.Metric, _ => false, c => rule.Matches(c) ? "held" : null, ex => throw ex);

        Assert.Equal(heldReports, judged.Count(m => m.Judgment.Hold is not null));
        Assert.Single(judged, m => !m.Judgment.Silenced);
    }

    [Fact]
    public void ThePathUserAndInstance_AreCutAndFoldedInEveryAlertText_ButTheIncidentKeepsTheStoredPath()
    {
        var longPath = "/Sales/" + new string('p', 3000);
        var hostile = Failure("/Sales/Daily\r\n@here injected\u2028line", user: "bad\r\nuser");

        var groups = ReportFailureAlert.GroupByReport(new[] { hostile });
        var texts = new List<string>
        {
            ReportFailureAlert.CurrentValue(groups),
            ReportFailureAlert.ShortMessage(groups),
        };
        var item = ReportFailureAlert.BuildItem(Name, groups[0], SensitiveStatements.Text);
        texts.Add(item.Heading);
        texts.AddRange(item.Fields.Select(f => f.Value));
        foreach (var text in texts)
        {
            Assert.False(text.Any(c => char.IsControl(c) || c == '\u2028' || c == '\u2029'), text);
        }

        /* The incident (and with it the mute pattern) still reads the path as stored. */
        Assert.Equal(new[] { hostile.ItemPath! }, ReportFailureAlert.Incident(Name, groups[0])!.InvolvedObjects);
        Assert.Equal(hostile.ItemPath, groups[0].ReportPath);

        var longGroups = ReportFailureAlert.GroupByReport(new[] { Failure(longPath) });
        var longItem = ReportFailureAlert.BuildItem(Name, longGroups[0], SensitiveStatements.Text);
        Assert.True(ReportFailureAlert.CurrentValue(longGroups).Length < ReportFailureAlert.DisplayMaxLength + 200);
        Assert.True(ReportFailureAlert.ShortMessage(longGroups).Length < ReportFailureAlert.DisplayMaxLength + 200);
        Assert.True(longItem.Heading.Length <= ReportFailureAlert.DisplayMaxLength + 3);
        Assert.All(longItem.Fields.Where(f => f.Label != "Parameters"), f => Assert.True(f.Value.Length < ReportFailureAlert.DisplayMaxLength + 200, f.Label));
    }

    [Fact]
    public void TheCut_NeverEndsOnTheHighHalfOfASurrogatePair()
    {
        const int Max = ReportFailureAlert.DisplayMaxLength;
        var grin = char.ConvertFromUtf32(0x1F600);

        /* The pair starts at the last kept position: the cut ends one unit earlier, and what is shown is valid text. */
        var split = new string('a', Max - 1) + grin + "tail";
        var shown = ReportFailureAlert.Display(split);
        Assert.EndsWith("...", shown, StringComparison.Ordinal);
        var kept = shown[..^3];
        Assert.Equal(Max - 1, kept.Length);
        Assert.False(char.IsSurrogate(kept[^1]));
        Assert.Equal(shown, Encoding.UTF8.GetString(Encoding.UTF8.GetBytes(shown)));

        /* A pair that ends exactly at the cut stays whole. */
        Assert.Equal(new string('a', Max - 2) + grin + "...", ReportFailureAlert.Display(new string('a', Max - 2) + grin + "tail"));

        /* The same through the card: a report path with the pair at its last kept position. */
        var group = ReportFailureAlert.GroupByReport(new[] { Failure("/" + new string('a', Max - 2) + grin + "tail") }).Single();
        var heading = ReportFailureAlert.BuildItem(Name, group, SensitiveStatements.Text).Heading;
        Assert.Equal(heading, Encoding.UTF8.GetString(Encoding.UTF8.GetBytes(heading)));
    }

    [Fact]
    public void UserNamesSharingTheirFirstDisplayLength_AreCountedApart_AndTheCardCountsAllOfThem()
    {
        var shared = new string('u', ReportFailureAlert.DisplayMaxLength);
        var failures = Enumerable.Range(0, 5).Select(i => Failure("/Sales/Daily", user: shared + i.ToString(System.Globalization.CultureInfo.InvariantCulture))).ToList();

        var group = ReportFailureAlert.GroupByReport(failures).Single();
        var users = ReportFailureAlert.BuildItem(Name, group, SensitiveStatements.Text).Fields.Single(f => f.Label == "User Name").Value;

        /* Five users, three listed: two are counted in the trailing +N. */
        Assert.EndsWith(" +" + (5 - ReportFailureAlert.MaxShownUsers).ToString(System.Globalization.CultureInfo.InvariantCulture), users, StringComparison.Ordinal);
    }

    [Fact]
    public void TheAdditionalInfo_GivesItsDatasetsAndMemory_AndACutOrHostileDocumentNeverThrows()
    {
        const string Info = """
<AdditionalInfo>
  <EstimatedMemoryUsageKB><Pagination>12</Pagination><Processing>4567</Processing></EstimatedMemoryUsageKB>
  <Connections>
    <Connection>
      <DataSets>
        <DataSet><Name>Orders</Name><RowsRead>1200</RowsRead><TotalTimeDataRetrieval>249000</TotalTimeDataRetrieval></DataSet>
        <DataSet><Name>Regions</Name><RowsRead>7</RowsRead><TotalTimeDataRetrieval>12</TotalTimeDataRetrieval></DataSet>
      </DataSets>
    </Connection>
  </Connections>
</AdditionalInfo>
""";
        var facts = ReportFailureAlert.ParseAdditionalInfo(Info);
        Assert.Equal(4567, facts.ProcessingMemoryKb);
        Assert.Equal(
            new[] { new ReportFailureAlert.DatasetInfo("Orders", 1200, 249000), new ReportFailureAlert.DatasetInfo("Regions", 7, 12) },
            facts.Datasets);

        /* The collector cuts the text at its cap: what was read before the cut is kept. */
        var cut = Info[..(Info.IndexOf("<DataSet><Name>Regions", StringComparison.Ordinal) + 20)];
        Assert.Equal("Orders", Assert.Single(ReportFailureAlert.ParseAdditionalInfo(cut).Datasets).Name);

        Assert.Empty(ReportFailureAlert.ParseAdditionalInfo("not xml").Datasets);
        Assert.Empty(ReportFailureAlert.ParseAdditionalInfo("""<!DOCTYPE x [<!ENTITY e "boom">]><AdditionalInfo>&e;</AdditionalInfo>""").Datasets);
        Assert.Same(ReportFailureAlert.AdditionalInfoFacts.None, ReportFailureAlert.ParseAdditionalInfo(null));

        /* The collector stores a document the statement filter passes as it is, and one it names as the withheld marker, of which the card
           reads nothing. */
        const string WithSecret = "<AdditionalInfo><Connections><Connection><ConnectionString>Data Source=example;User ID=reports;Password=hunter2</ConnectionString></Connection></Connections></AdditionalInfo>";
        Assert.Same(Info, SsrsExecutionLogCollector.ScrubAdditionalInfo(Info, SensitiveStatements.Text));
        Assert.Equal(SsrsExecutionLogCollector.WithheldValue, SsrsExecutionLogCollector.ScrubAdditionalInfo(WithSecret, SensitiveStatements.Text));
        Assert.Null(SsrsExecutionLogCollector.ScrubAdditionalInfo(null, SensitiveStatements.Text));
        Assert.Empty(ReportFailureAlert.ParseAdditionalInfo(SsrsExecutionLogCollector.WithheldValue).Datasets);
    }

    [Fact]
    public void TheCard_ListsFiveReports_CountsTheRest_AndCarriesAnIncidentForEachReportShown()
    {
        var rows = Enumerable.Range(1, 7).SelectMany(n => Enumerable.Range(0, 8 - n).Select(_ => Failure($"/Folder/Report{n}"))).ToList();
        /* The newest failure of the lead report: the card's values come from it. */
        rows.Add(Failure("/Folder/Report1", parameters: "Region=North&Password=hunter2", endedMinutesAgo: 1));
        var groups = ReportFailureAlert.GroupByReport(rows);

        var context = ReportFailureAlert.BuildContext(Name, groups, SensitiveStatements.Text);

        var items = context.Details.Where(d => !d.Heading.StartsWith("Incident", StringComparison.Ordinal)).ToList();
        Assert.Equal(6, items.Count);
        Assert.Equal("+2 more reports", items[^1].Heading);
        Assert.Equal(5, context.Incidents!.Count);

        var lead = items[0];
        Assert.Equal("/Folder/Report1", lead.Heading);
        Assert.Equal(ReportFailureAlert.Incident(Name, groups[0])!.DedupKey, lead.OwnerDedupKey);
        Assert.Contains(lead.Fields, f => f.Label == "Parameters" && f.Value == "Region=North; Password=(withheld)");
        Assert.Contains(lead.Fields, f => f.Label == "Duration" && f.Value.StartsWith("4 min 10 s (data retrieval 249,000 ms", StringComparison.Ordinal));
        Assert.Contains(lead.Fields, f => f.Label == "Execution" && f.Value.EndsWith("report server RS-NODE-1, catalog " + Catalog, StringComparison.Ordinal));

        Assert.Equal("29 report failures in 7 reports: /Folder/Report1, /Folder/Report2, /Folder/Report3, /Folder/Report4, /Folder/Report5 and 2 more", ReportFailureAlert.CurrentValue(groups));
        Assert.Equal("/Folder/Report1 failed 8x (rsProcessingAborted) (+21 more in 6 other reports)", ReportFailureAlert.ShortMessage(groups));
    }

    /* ---------------- the evaluator half ---------------- */

    [Fact]
    public async Task OneMessagePerServer_HoldsWhatFailsInTheCooldown_AndCountsItInTheNextMessage()
    {
        var h = Harness();
        var e = h.Build();

        await e.ApplyReportFailuresAsync(ServerId, Name, new[] { Failure("/Sales/Daily"), Failure("/HR/Headcount") }, h.Now, 60, Ct);
        var first = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(ReportFailureAlert.Metric, first.MetricName);
        Assert.Equal(AlertSeverityLevel.Warning, first.Severity);
        Assert.Equal(2d, first.NumericCurrentValue);
        Assert.Equal(2, first.Context!.Incidents!.Count);

        /* Inside the cooldown nothing goes out, and the failures read are not passed. */
        h.Now = h.Now.AddMinutes(1);
        var held = new[] { Failure("/Sales/Daily", storedMinutesAgo: -1) };
        await e.ApplyReportFailuresAsync(ServerId, Name, held, h.Now, 60, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* Past the cooldown the next read still holds them, with the new ones. */
        h.Now = h.Now.AddMinutes(5);
        await e.ApplyReportFailuresAsync(ServerId, Name, held.Append(Failure("/Sales/Daily", storedMinutesAgo: -5)).ToArray(), h.Now, 60, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal(2d, h.Deliverer.Outcomes[1].NumericCurrentValue);

        /* A read of old history only (the collector's first day) sends nothing. */
        var quiet = Harness();
        await quiet.Build().ApplyReportFailuresAsync(ServerId, Name, new[] { Failure("/Sales/Daily", endedMinutesAgo: 600, storedMinutesAgo: 0) }, quiet.Now, 60, Ct);
        Assert.Empty(quiet.Deliverer.Outcomes);
    }

    [Fact]
    public async Task AMuteRuleCoversOneReport_TheOthersStillFire_WhenNoneIsOpenOnlyTheHeldGoToTheDigest_AndWhenItCoversEveryReportTheFireIsRecordedMuted()
    {
        var h = Harness();
        h.MuteWhen = c => c.MetricName == ReportFailureAlert.Metric && c.QueryText is string q && q.Contains("Daily", StringComparison.Ordinal) && c.DatabaseName == Catalog;
        var e = h.Build();

        await e.ApplyReportFailuresAsync(ServerId, Name, new[] { Failure("/Sales/Daily"), Failure("/Sales/Daily"), Failure("/HR/Headcount") }, h.Now, 60, Ct);
        var sent = Assert.Single(h.Deliverer.Outcomes);
        Assert.False(sent.Muted);
        Assert.Equal(1d, sent.NumericCurrentValue);
        Assert.DoesNotContain("Daily", sent.DetailText, StringComparison.Ordinal);
        Assert.Contains("/HR/Headcount", sent.DetailText, StringComparison.Ordinal);

        var all = Harness();
        all.MuteWhen = c => c.MetricName == ReportFailureAlert.Metric;
        await all.Build().ApplyReportFailuresAsync(ServerId, Name, new[] { Failure("/Sales/Daily"), Failure("/HR/Headcount") }, all.Now, 60, Ct);
        var muted = Assert.Single(all.Deliverer.Outcomes);
        Assert.True(muted.Muted);
        Assert.Equal(2d, muted.NumericCurrentValue);

        /* One report muted by a rule, one held by a digest rule's window, none open: only the held report is listed, held for the digest,
           whichever of the two ranks first. */
        foreach (var mutedFirst in new[] { true, false })
        {
            var mixed = Harness();
            mixed.MuteWhen = c => c.MetricName == ReportFailureAlert.Metric && c.QueryText == "/Sales/Daily";
            mixed.DigestWhen = c => c.MetricName == ReportFailureAlert.Metric && c.QueryText == "/HR/Headcount" ? "digest window" : null;
            var rows = mutedFirst
                ? new[] { Failure("/Sales/Daily"), Failure("/Sales/Daily"), Failure("/HR/Headcount") }
                : new[] { Failure("/Sales/Daily"), Failure("/HR/Headcount"), Failure("/HR/Headcount") };
            await mixed.Build().ApplyReportFailuresAsync(ServerId, Name, rows, mixed.Now, 60, Ct);
            var held = Assert.Single(mixed.Deliverer.Outcomes);
            Assert.False(held.Muted);
            Assert.NotNull(held.Hold);
            Assert.Equal(mutedFirst ? 1d : 2d, held.NumericCurrentValue);
            Assert.DoesNotContain("Daily", held.DetailText, StringComparison.Ordinal);
            Assert.Contains("/HR/Headcount", held.DetailText, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task OneReportOpenAndOneHeldForTheDigest_BothAreListedInOneOpenFire_AndTheMarksMovePastBoth()
    {
        var h = Harness();
        h.DigestWhen = c => c.MetricName == ReportFailureAlert.Metric && c.QueryText == "/HR/Headcount" ? "digest window" : null;
        var e = h.Build();
        const string Second = "ReportServer$Second";

        /* The held report ranks first (same count and end, its path sorts first): it is listed beside the open one, not dropped. */
        await e.ApplyReportFailuresAsync(
            ServerId, Name, new[] { Failure("/Sales/Daily", storedMinutesAgo: 2), Failure("/HR/Headcount", database: Second, storedMinutesAgo: 1) },
            h.Now, 60, Ct);
        var sent = Assert.Single(h.Deliverer.Outcomes);
        Assert.False(sent.Muted);
        Assert.Null(sent.Hold);
        Assert.Equal(2d, sent.NumericCurrentValue);
        Assert.Contains("/Sales/Daily", sent.DetailText, StringComparison.Ordinal);
        Assert.Contains("/HR/Headcount", sent.DetailText, StringComparison.Ordinal);
        Assert.Equal(2, sent.Context!.Incidents!.Count);
        Assert.Equal(
            new Dictionary<string, DateTime> { [Catalog] = Now.AddMinutes(-2), [Second] = Now.AddMinutes(-1) },
            e.ReportFailureMarksForTests(ServerId).Catalogs);
    }

    [Fact]
    public async Task AMutedFire_DoesNotStartTheDeliveryCooldown_AndAnAlwaysMutedReportIsRecordedOncePerCooldown()
    {
        var h = Harness();
        h.MuteWhen = c => c.MetricName == ReportFailureAlert.Metric && c.QueryText == "/Sales/Daily";
        var e = h.Build();

        await e.ApplyReportFailuresAsync(ServerId, Name, new[] { Failure("/Sales/Daily") }, h.Now, 60, Ct);
        Assert.True(Assert.Single(h.Deliverer.Outcomes).Muted);

        /* A minute later, inside the cooldown: a report no rule covers fails and is sent at once. */
        h.Now = h.Now.AddMinutes(1);
        await e.ApplyReportFailuresAsync(ServerId, Name, new[] { Failure("/Sales/Daily", storedMinutesAgo: -1), Failure("/HR/Headcount", storedMinutesAgo: -1) }, h.Now, 60, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        var sent = h.Deliverer.Outcomes[1];
        Assert.False(sent.Muted);
        Assert.Equal(1d, sent.NumericCurrentValue);
        Assert.Contains("/HR/Headcount", sent.DetailText, StringComparison.Ordinal);

        /* The muted report fails again inside the cooldown of its own muted fire: no second Muted row yet. */
        h.Now = h.Now.AddMinutes(1);
        await e.ApplyReportFailuresAsync(ServerId, Name, new[] { Failure("/Sales/Daily", storedMinutesAgo: -2) }, h.Now, 60, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* Past it, the one Muted row for the cooldown. */
        h.Now = h.Now.AddMinutes(4);
        await e.ApplyReportFailuresAsync(ServerId, Name, new[] { Failure("/Sales/Daily", storedMinutesAgo: -2) }, h.Now, 60, Ct);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.True(h.Deliverer.Outcomes[2].Muted);
    }

    [Fact]
    public async Task SwitchedOff_ItSendsNothingAndForgetsItsMarks_SoSwitchingItOnStartsFromTheLookback()
    {
        var h = Harness();
        var e = h.Build();
        Assert.Equal(h.Now.AddMinutes(-60), await e.ReportFailureSeedAsync(ServerId, h.Now, 60));
        await e.ApplyReportFailuresAsync(ServerId, Name, new[] { Failure("/Sales/Daily") }, h.Now, 60, Ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(Now.AddMinutes(-1), e.ReportFailureMarksForTests(ServerId).Catalogs[Catalog]);

        /* Off, by its own switch or by the master switch: a failure read is not sent, and the seed and the marks are gone. */
        foreach (var off in new Action[] { () => h.ReportFailureEnabled = false, () => h.Settings.AlertsEnabled = false })
        {
            h.ReportFailureEnabled = true;
            h.Settings.AlertsEnabled = true;
            h.Now = h.Now.AddHours(3);
            await e.ReportFailureSeedAsync(ServerId, h.Now, 60);
            off();
            await e.ApplyReportFailuresAsync(ServerId, Name, new[] { Failure("/HR/Headcount", storedMinutesAgo: -180) }, h.Now, 60, Ct);
            Assert.Single(h.Deliverer.Outcomes);
            var (seed, catalogs) = e.ReportFailureMarksForTests(ServerId);
            Assert.Null(seed);
            Assert.Empty(catalogs);
        }

        /* On again, hours later: the next read starts at the lookback, not where the alert stopped. */
        h.Settings.AlertsEnabled = true;
        h.ReportFailureEnabled = true;
        h.Now = h.Now.AddHours(3);
        Assert.Equal(h.Now.AddMinutes(-60), await e.ReportFailureSeedAsync(ServerId, h.Now, 60));
        Assert.Empty(e.ReportFailureMarksForTests(ServerId).Catalogs);
    }

    [Fact]
    public async Task EachCatalogKeepsItsOwnMark_AndACapCutLeavesTheLastCollectionTimeForTheNextPass()
    {
        var h = Harness();
        h.Settings.CooldownMinutes = 0;
        var e = h.Build();
        const string Second = "ReportServer$Second";

        /* A pass that saw one catalog's batch of a collection and not yet the other's moves only the first catalog's mark. */
        await e.ApplyReportFailuresAsync(ServerId, Name, new[] { Failure("/Sales/Daily", storedMinutesAgo: 3) }, h.Now, 60, Ct);
        Assert.Equal(
            new Dictionary<string, DateTime> { [Catalog] = Now.AddMinutes(-3) },
            e.ReportFailureMarksForTests(ServerId).Catalogs);
        await e.ApplyReportFailuresAsync(ServerId, Name, new[] { Failure("/HR/Headcount", database: Second, storedMinutesAgo: 3) }, h.Now, 60, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal(
            new Dictionary<string, DateTime> { [Catalog] = Now.AddMinutes(-3), [Second] = Now.AddMinutes(-3) },
            e.ReportFailureMarksForTests(ServerId).Catalogs);

        /* The read was cut at the cap with the newest collection time on its last row: that collection waits for the next pass. */
        var cut = Enumerable.Range(0, ReportFailureAlert.MaxRowsPerRead - 1).Select(_ => Failure("/Big", storedMinutesAgo: 2))
            .Append(Failure("/Late", storedMinutesAgo: 1))
            .ToList();
        await e.ApplyReportFailuresAsync(ServerId, Name, cut, h.Now, 60, Ct);
        var first = h.Deliverer.Outcomes[^1];
        Assert.Equal(ReportFailureAlert.MaxRowsPerRead - 1d, first.NumericCurrentValue);
        Assert.DoesNotContain("/Late", first.DetailText, StringComparison.Ordinal);
        Assert.Equal(Now.AddMinutes(-2), e.ReportFailureMarksForTests(ServerId).Catalogs[Catalog]);

        /* Every row of the cut read shares one collection time: judged, the mark moves, and the log says the rest is not announced. */
        var whole = Enumerable.Range(0, ReportFailureAlert.MaxRowsPerRead).Select(_ => Failure("/Big", storedMinutesAgo: 1)).ToList();
        await e.ApplyReportFailuresAsync(ServerId, Name, whole, h.Now, 60, Ct);
        Assert.Equal((double)ReportFailureAlert.MaxRowsPerRead, h.Deliverer.Outcomes[^1].NumericCurrentValue);
        Assert.Equal(Now.AddMinutes(-1), e.ReportFailureMarksForTests(ServerId).Catalogs[Catalog]);
        Assert.Contains(h.Log.Entries, l => l.Level == Microsoft.Extensions.Logging.LogLevel.Warning && l.Message.Contains("are not announced", StringComparison.Ordinal));

        /* The read's floor: the oldest mark in play, never more than a day before the clock. */
        Assert.Equal(Now.AddMinutes(-10), DarlingSelfAlertEvaluator.ReportFailureReadFloor(Now.AddMinutes(-10), new Dictionary<string, DateTime>(), Now));
        Assert.Equal(Now.AddMinutes(-20), DarlingSelfAlertEvaluator.ReportFailureReadFloor(Now.AddMinutes(-10), new Dictionary<string, DateTime> { ["a"] = Now.AddMinutes(-20) }, Now));
        Assert.Equal(Now.AddDays(-1), DarlingSelfAlertEvaluator.ReportFailureReadFloor(Now.AddDays(-3), new Dictionary<string, DateTime>(), Now));
    }

    [Fact]
    public async Task ASendThatReachesNoChannel_IsTriedAgainAfterTheFailedSendDelay_NotAfterTheCooldown()
    {
        var h = Harness();
        h.Settings.CooldownMinutes = 30;
        var channels = new AnsweringDeliverer
        {
            Answer = AlertDelivery.FromFanout(
                new EmailFanoutResult(
                    EmailOutcome: AlertChannelOutcome.Failed, SendError: "SMTP: 535 authentication failed",
                    WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
                muted: false, trayChannelPresent: false),
        };
        h.Deliverer.Inner = channels;
        var e = h.Build();
        var rows = new[] { Failure("/Sales/Daily") };

        await e.ApplyReportFailuresAsync(ServerId, Name, rows, h.Now, 60, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddSeconds(30);
        await e.ApplyReportFailuresAsync(ServerId, Name, rows, h.Now, 60, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        /* A minute after the failed send, well inside the 30-minute cooldown, the same failure goes out again. */
        channels.Answer = null;
        h.Now = h.Now.AddSeconds(31);
        await e.ApplyReportFailuresAsync(ServerId, Name, rows, h.Now, 60, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>The channels: answers every send with <see cref="Answer"/> (null reads as delivered).</summary>
    private sealed class AnsweringDeliverer : IAlertDeliverer
    {
        public AlertDelivery? Answer { get; set; }

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
            Task.FromResult(Answer);
    }
}
