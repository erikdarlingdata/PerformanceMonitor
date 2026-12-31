/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// Alert History's range, row-limit, server and Show dismissed choices (#4843): source pins for what the page asks
/// get_alert_history for, and a run of the shipped page under Node (<c>alert-history-range-harness.mjs</c>) for what
/// it does with each choice. Node is skipped when it is not installed.
/// </summary>
public sealed class AlertHistoryRangePageTests
{
    private static string Page() =>
        ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "pages", "alerts.js").ReplaceLineEndings("\n");

    [Fact]
    public void ThePageReadsGetAlertHistoryWithTheFourChoicesAndNeverAFixedWindow()
    {
        var page = Page();
        Assert.DoesNotContain("hours_back: 24", page);
        Assert.DoesNotContain("limit: 200 }", page);
        Assert.Contains("readTool(\"get_alert_history\", req.params)", page);
        // #5562: the range is the shared picker's spec, read as of each read; a finished range also sends its end.
        Assert.Contains("windowResultOfSpec(choices.spec);", page);
        Assert.Contains("hours_back: w.hours", page);
        Assert.Contains("as_of: w.asOf", page);
        // Review r1 H2: the reply is trimmed to the range start, since the read takes whole hours.
        Assert.Contains("trimAlertsToStart(res.data.alerts || [], req.startMs)", page);
        Assert.Contains("limit: choices.limit", page);
        Assert.Contains("server_name: choices.server || null", page);
        Assert.Contains("include_dismissed: choices.dismissed ? \"true\" : null", page);
        Assert.Contains("readTool(\"list_servers\", {})", page);
        Assert.Contains("res.data.truncated === true", page);
    }

    [Fact]
    public void NoWindowOrLimitIsOfferedThatTheToolOrTheDispatchLayerRefuses()
    {
        var page = Page();
        // #5562 R8: no hand-listed windows and no "All". The picker takes its reach from the catalog's max_hours for the read, which is
        // the 2160 hours (90 days) the read's validator accepts, so a longer range is greyed out with the reason and never clamped. That
        // is the alert table's retention (AlertHistoryRetentionDays, DarlingRetention.cs), the longest choice the Viewer offers (R8, L4b).
        Assert.DoesNotContain("WINDOW_CHOICES", page);
        Assert.Contains("read: \"get_alert_history\"", page);
        Assert.Contains("pageRangePicker({", page);
        Assert.Equal(24 * PerformanceMonitor.Darling.Storage.DarlingRetentionHorizons.AlertHistoryRetentionDays, PerformanceMonitor.Darling.Service.WebReadReach.All["get_alert_history"].MaxHours);
        Assert.Equal(90, PerformanceMonitor.Darling.Storage.DarlingRetentionHorizons.AlertHistoryRetentionDays);

        var limits = System.Text.RegularExpressions.Regex.Match(page, "const LIMIT_CHOICES = \\[([0-9, ]+)\\]").Groups[1].Value
            .Split(',').Select(s => int.Parse(s.Trim())).ToList();
        Assert.Equal(new[] { 200, 500, 1000 }, limits);
        Assert.True(limits.Max() <= 1000, "the dispatch layer clamps a row count to 1000");
    }

    [Fact]
    public void TheChoicesLiveAtModuleScopeAndTheDismissRouteIsNotTheDesktopOne()
    {
        var page = Page();
        Assert.Contains("\nconst choices = {", page);
        Assert.DoesNotContain("/api/alerts/dismiss", page);
    }

    private static JsonElement Run(string scenario, string? timeZone = null)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "alert-history-range-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(scenario);
        if (timeZone is not null)
        {
            psi.ArgumentList.Add(timeZone);
        }

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the Alert History harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the Alert History harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    private static string Get(JsonElement read, string name) =>
        read.TryGetProperty(name, out var v) ? v.GetString()! : "(absent)";

    [Fact]
    public void EachChoiceReachesTheRead()
    {
        var r = Run("reads");
        var first = r.GetProperty("first");
        Assert.Equal("24", Get(first, "hours_back"));
        Assert.Equal("200", Get(first, "limit"));
        Assert.Equal("(absent)", Get(first, "server_name"));
        Assert.Equal("(absent)", Get(first, "include_dismissed"));

        Assert.Equal("168", Get(r.GetProperty("window"), "hours_back"));
        Assert.Equal("1000", Get(r.GetProperty("limit"), "limit"));
        Assert.Equal("srv-b", Get(r.GetProperty("server"), "server_name"));
        var dismissed = r.GetProperty("dismissed");
        Assert.Equal("true", Get(dismissed, "include_dismissed"));
        Assert.Equal("168", Get(dismissed, "hours_back"));
        Assert.Equal("1000", Get(dismissed, "limit"));
        Assert.Equal("srv-b", Get(dismissed, "server_name"));

        // The popup offers every preset and calendar period within the catalog's 90 days; the longer ones are greyed out, never clamped.
        Assert.Equal("Past 5 minutes,Past 15 minutes,Past 30 minutes,Past hour,Past 4 hours,Past day,Past 2 days,Past week,Past 30 days,Past 90 days,Today,Yesterday,Week to Date,Previous Week,Month to Date,Previous Month",
            string.Join(",", r.GetProperty("windowOptions").EnumerateArray().Select(e => e.GetString())));
        Assert.Equal("Year to Date,Previous Year",
            string.Join(",", r.GetProperty("windowGreyed").EnumerateArray().Select(e => e.GetString())));
        Assert.Equal("This page's reads reach at most 90 days back.", r.GetProperty("refused").GetString());
        // A finished range sends its end as as_of; a shorter-than-an-hour range reads the whole hour.
        Assert.EndsWith("Z", Get(r.GetProperty("finished"), "as_of"));
        Assert.Equal("1", Get(r.GetProperty("thirtyMinutes"), "hours_back"));
        Assert.Equal("200,500,1000", string.Join(",", r.GetProperty("limitOptions").EnumerateArray().Select(e => e.GetString())));
        Assert.Equal(",srv-a,srv-b", string.Join(",", r.GetProperty("serverOptions").EnumerateArray().Select(e => e.GetString())));
    }

    [Fact]
    public void TheChoicesSurviveThePollAndAVisitElsewhere()
    {
        var r = Run("survive");
        foreach (var step in new[] { "poll", "back" })
        {
            var reads = r.GetProperty(step).EnumerateArray().ToList();
            Assert.Single(reads);
            Assert.Equal("4", Get(reads[0], "hours_back"));
            Assert.Equal("500", Get(reads[0], "limit"));
            Assert.Equal("srv-a", Get(reads[0], "server_name"));
            Assert.Equal("true", Get(reads[0], "include_dismissed"));
        }

        var shown = r.GetProperty("shown");
        Assert.Equal("Past 4 hours", shown.GetProperty("window").GetString());
        Assert.Equal("500", shown.GetProperty("limit").GetString());
        Assert.Equal("srv-a", shown.GetProperty("server").GetString());
        Assert.True(shown.GetProperty("dismissed").GetBoolean());
    }

    /// <summary>#5632 Phase A: the Investigations panel reads nothing until it is opened, then lists each request with its
    /// newest report's verdict and summary from the two /api/read reads, reads one request's journal on that row's first
    /// expand, re-reads on the poll only while open, and never writes (the web role is SELECT-only).</summary>
    [Fact]
    public void TheInvestigationsPanel_ReadsWhenOpened_ShowsTheNewestVerdict_AndTheJournalOnExpand_AndNeverWrites()
    {
        var r = Run("investigations");
        Assert.Equal(0, r.GetProperty("readsBeforeOpen").GetInt32());
        Assert.True(r.GetProperty("panelFound").GetBoolean());
        Assert.Equal(new[] { "/api/read/list_investigation_requests", "/api/read/get_investigation_reports" },
            r.GetProperty("reads").EnumerateArray().Select(x => x.GetString()).ToArray());
        Assert.True(r.GetProperty("alertTableFirst").GetBoolean());
        var rows = r.GetProperty("rows").EnumerateArray().Select(x => x.GetString()!).ToArray();
        Assert.Equal(2, rows.Length);
        Assert.Contains("reported3reala long blocking chain from the nightly ETL", rows[0], StringComparison.Ordinal);
        Assert.DoesNotContain("older report", rows[0], StringComparison.Ordinal);
        Assert.Contains("open1", rows[1], StringComparison.Ordinal);
        var journal = r.GetProperty("journal").GetString()!;
        Assert.Contains("opened, service", journal, StringComparison.Ordinal);
        Assert.Contains("reported, agent:agent-a", journal, StringComparison.Ordinal);
        Assert.Equal(1, r.GetProperty("journalRead").GetInt32());
        Assert.Equal(2, r.GetProperty("pollReads").GetInt32());
        Assert.Equal(0, r.GetProperty("closedPollReads").GetInt32());
        Assert.Equal(0, r.GetProperty("writes").GetArrayLength());
    }

    /// <summary>#5834: the Investigations panel says when the list, the reports read or a request's journal held more
    /// than the page it returned, and says nothing when none did.</summary>
    [Fact]
    public void TheInvestigationsPanel_SaysWhenAReadWasCut_AndNothingWhenNoneWas()
    {
        var r = Run("investigationsTruncated");
        const string ListCut = "Showing the newest 2 requests; older ones are not listed.";
        const string ReportsCut = "held more requests than one reports read returns";
        const string JournalCut = "Showing the newest 2 journal rows; older ones are not listed.";
        var clear = r.GetProperty("clear");
        var cut = r.GetProperty("cut");
        foreach (var text in new[] { ListCut, ReportsCut })
        {
            Assert.DoesNotContain(text, clear.GetProperty("panel").GetString()!, StringComparison.Ordinal);
            Assert.Contains(text, cut.GetProperty("panel").GetString()!, StringComparison.Ordinal);
        }

        Assert.DoesNotContain(JournalCut, clear.GetProperty("journal").GetString()!, StringComparison.Ordinal);
        Assert.Contains(JournalCut, cut.GetProperty("journal").GetString()!, StringComparison.Ordinal);
    }

    [Fact]
    public void ATruncatedReplySaysMoreAlertsExistAndAClearOneDoesNot()
    {
        var r = Run("truncated");
        Assert.True(r.GetProperty("truncated").GetBoolean());
        Assert.False(r.GetProperty("notTruncated").GetBoolean());
        Assert.True(r.GetProperty("pollTruncated").GetBoolean());
        Assert.False(r.GetProperty("pollCleared").GetBoolean());
    }

    [Fact]
    public void DismissedRowsAreMarkedOnFirstDrawAndOnLaterReconciles()
    {
        var r = Run("dismissed");
        Assert.Equal(new[] { "", "alert-dismissed" }, r.GetProperty("classes").EnumerateArray().Select(e => e.GetString()).ToArray());
        Assert.Equal(new[] { "alert-dismissed", "", "alert-dismissed" }, r.GetProperty("afterPoll").EnumerateArray().Select(e => e.GetString()).ToArray());
    }

    [Fact]
    public void AKeptRowTakesItsDismissedMarkingFromALaterPoll()
    {
        var r = Run("dismissedLater");
        string[] Strings(string n) => r.GetProperty(n).EnumerateArray().Select(e => e.GetString() ?? "").ToArray();
        Assert.Equal(new[] { "", "" }, Strings("before"));
        Assert.Equal(new[] { "", "alert-dismissed" }, Strings("after"));
        Assert.Equal(new[] { "", "Dismissed" }, Strings("afterTitle"));
        Assert.Equal(new[] { false, true }, r.GetProperty("afterStatus").EnumerateArray().Select(e => e.GetBoolean()).ToArray());
        Assert.Equal("High CPU 1,High CPU 2", string.Join(",", Strings("order")));
        Assert.Equal(new[] { "", "" }, Strings("restored"));
    }

    [Fact]
    public void TwoServersThatShareADisplayNameKeepBothRows()
    {
        Assert.Equal(2, Run("sharedName").GetProperty("rows").GetInt32());
    }

    [Fact]
    public void TheRangePickerTakesItsReachFromTheCatalog_NinetyDays()
    {
        // #5562: the picker greys out what the read cannot reach and says why (the catalog's max_hours), so the page needs no hand-written
        // tooltip; the reach is the read's own 2160 hours, the alert table's retention (L4b).
        Assert.DoesNotContain("The web reads at most 7 days of alert history, so there is no All choice.", Page());
        Assert.DoesNotContain("the web read stops at the common 7 day reach", Page());
        Assert.Contains("get_alert_history reaches 2160 hours, 90 days", Page());
    }

    [Fact]
    public void ANewWindowReconcilesInPlace_RowsLeaveAndNewOnesLandInOrder()
    {
        var r = Run("reconcile");
        Assert.Equal("High CPU 1,High CPU 3,High CPU 5", string.Join(",", r.GetProperty("before").EnumerateArray().Select(e => e.GetString())));
        Assert.Equal("High CPU 0,High CPU 1,High CPU 2,High CPU 3", string.Join(",", r.GetProperty("after").EnumerateArray().Select(e => e.GetString())));
        Assert.True(r.GetProperty("keptNode").GetBoolean(), "an unchanged row keeps its DOM node across a window change");
        Assert.Equal("High CPU 3", string.Join(",", r.GetProperty("shrunk").EnumerateArray().Select(e => e.GetString())));
    }

    // Review r2 H1: alert_time is naive UTC with no zone suffix, which the browser reads as LOCAL time unless the page parses it as UTC. The
    // harness rows carry the server's real shape, and the same scenario runs in zones that are not UTC (and in UTC) because a UTC-only run
    // passes the old Date.parse code. The offset check proves Node honoured the zone, so the test cannot pass by running in UTC every time.
    [Theory]
    [InlineData("UTC", 0)]
    [InlineData("Europe/Berlin", -1)]
    [InlineData("America/New_York", 1)]
    [InlineData("Asia/Tokyo", -1)]
    public void ARangeShorterThanTheWholeHoursItFetches_ListsOnlyTheAlertsInsideIt(string zone, int offsetSign)
    {
        var r = Run("trim", zone);
        Assert.Equal(offsetSign, Math.Sign(r.GetProperty("tzOffsetMinutes").GetInt32()));
        string[] Names(string key) => r.GetProperty(key).EnumerateArray().Select(e => e.GetString()!).ToArray();
        Assert.Equal(new[] { "High CPU 0", "High CPU 19", "High CPU 89" }, Names("day"));
        Assert.Equal(new[] { "High CPU 0" }, Names("fiveMinutes"));
        Assert.Equal(new[] { "High CPU 0", "High CPU 19" }, Names("thirtyMinutes"));
        Assert.Equal(new[] { "High CPU 0", "High CPU 19", "High CPU 89" }, Names("fourHours"));
    }

    [Fact]
    public void TheMuteLinksStillRenderOnEveryRow()
    {
        var links = Run("mute").GetProperty("links").EnumerateArray().Select(e => e.GetString()!).ToList();
        Assert.Contains(links, l => l.StartsWith("Mute this alert #/mute-rules?server_id=1&server_name=srv-a&metric_name=", StringComparison.Ordinal));
        Assert.Contains(links, l => l.StartsWith("Mute similar #/mute-rules?metric_name=", StringComparison.Ordinal));
    }

    /// <summary>#7945: the line under the filters names the picked server the way the Server picker does, by its display name, not by the raw value.</summary>
    [Fact]
    public void TheFilterLine_NamesThePickedServer_ByThePickersLabel()
    {
        var r = Run("serverLabel");
        Assert.Equal("Server A", r.GetProperty("optionLabel").GetString());
        var meta = Assert.Single(r.GetProperty("meta").EnumerateArray()).GetString()!;
        Assert.Equal("Server A", meta);

        // #13761: servers that share a display name are told apart by their address.
        var labels = r.GetProperty("twinLabels").EnumerateArray().Select(x => x.GetString()!).ToArray();
        Assert.Equal(labels.Length, labels.Distinct().Count());
        Assert.Contains("host-1:sales", labels);
        Assert.Contains("Server A", labels);
        Assert.Contains(labels, l => l.Contains("Twin", StringComparison.Ordinal) && l.Contains("10.0.0.2", StringComparison.Ordinal));
    }

    /// <summary>#13761: Triage opened with no alert in its address links to Alert History and asks the service for nothing.</summary>
    [Fact]
    public void TriageWithoutAnAlert_LinksToAlertHistory_AndReadsNothing()
    {
        var r = Run("triageWithoutAlert");
        Assert.Equal(0, r.GetProperty("asked").GetInt32());
        Assert.Equal("#/alerts", Assert.Single(r.GetProperty("links").EnumerateArray()).GetString());
        Assert.True(r.GetProperty("askedForServer").GetInt32() > 0);
    }

    /// <summary>#7943: a poll whose read failed keeps the table and says so above it, and the next good poll reconciles the same rows, so
    /// an opened Detail line stays open. Only a first load that fails draws the error strip in the table's place.</summary>
    [Fact]
    public void AFailedPoll_KeepsTheTableAndItsOpenDetail_UntilTheNextGoodPoll()
    {
        var r = Run("pollFails");
        Assert.True(r.GetProperty("openBefore").GetBoolean());
        Assert.True(r.GetProperty("tableDuringFailure").GetBoolean(), "the failed poll replaced the table");
        Assert.Equal(2, r.GetProperty("rowsDuringFailure").GetInt32());
        var notice = Assert.Single(r.GetProperty("noticeDuringFailure").EnumerateArray().Select(e => e.GetString()!));
        Assert.Contains("the store did not answer", notice);
        Assert.Equal(0, r.GetProperty("errorStripDuringFailure").GetInt32());
        // The notice is a red strip for the footer too, so the failed poll does not move the page's Updated time.
        Assert.True(r.GetProperty("errorCounted").GetBoolean());
        Assert.True(r.GetProperty("sameRowAfter").GetBoolean());
        Assert.True(r.GetProperty("openAfter").GetBoolean(), "the poll after the failure closed the opened Detail line");
        Assert.Equal(0, r.GetProperty("noticeAfter").GetInt32());
        Assert.True(r.GetProperty("firstLoadErrorStrip").GetBoolean());
    }

    private static string[] Strings(JsonElement r, string name) => r.GetProperty(name).EnumerateArray().Select(e => e.GetString()!).ToArray();

    /// <summary>The table is kept through a failed read only when that read asked for what the table on screen was drawn from. A read after
    /// a changed Server choice that fails replaces the table with the error strip, so the previous server's rows are never listed under the
    /// new server's label.</summary>
    [Fact]
    public void AFailedReadAfterAServerChange_ReplacesTheTableWithTheError()
    {
        var r = Run("serverChangeFails");
        Assert.Equal(2, r.GetProperty("rowsBefore").GetInt32());
        Assert.Equal(0, r.GetProperty("table").GetInt32());
        Assert.Equal(0, r.GetProperty("rows").GetInt32());
        var strip = Assert.Single(Strings(r, "errorStrips"));
        Assert.Contains("the store did not answer", strip, StringComparison.Ordinal);
        Assert.Empty(Strings(r, "refreshNotices"));
        Assert.StartsWith("srv-b", r.GetProperty("meta").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>#5562: a range the page cannot read (Today at exactly midnight, zero length) shows that reason in the table's place, never
    /// the previous window's rows, on the poll as on a first load.</summary>
    [Fact]
    public void ARangeThatCannotBeReadYet_ReplacesTheTableWithTheReason()
    {
        var r = Run("rangeCannotBeReadOnPoll", "UTC");
        Assert.Equal(2, r.GetProperty("rowsBefore").GetInt32());
        Assert.Equal("12", Get(r.GetProperty("readBefore"), "hours_back"));
        Assert.Equal(0, r.GetProperty("readsAtMidnight").GetInt32());
        Assert.Equal(0, r.GetProperty("table").GetInt32());
        Assert.Equal(0, r.GetProperty("rows").GetInt32());
        var strip = Assert.Single(Strings(r, "errorStrips"));
        Assert.StartsWith("This range cannot be read yet: Today has only just started.", strip, StringComparison.Ordinal);
        Assert.Empty(Strings(r, "refreshNotices"));
    }

    /// <summary>The re-read after a dismiss the store accepted: a re-read that fails replaces the table with the error rather than listing
    /// the dismissed row as if nothing had changed.</summary>
    [Fact]
    public void AFailedReReadAfterADismiss_ReplacesTheTableWithTheError()
    {
        var r = Run("dismissRereadFails");
        Assert.Equal(1, r.GetProperty("posted").GetInt32());
        Assert.StartsWith("Dismissed 1 of 1", r.GetProperty("status").GetString()!, StringComparison.Ordinal);
        Assert.Equal(0, r.GetProperty("table").GetInt32());
        Assert.Equal(0, r.GetProperty("rows").GetInt32());
        var strip = Assert.Single(Strings(r, "errorStrips"));
        Assert.Contains("the store did not answer", strip, StringComparison.Ordinal);
        Assert.Empty(Strings(r, "refreshNotices"));
    }
}
