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
using PerformanceMonitor.Common;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #5987: the web by-tag page and the tag column and filter on the query grids, run as the shipped page scripts under Node against a scripted
/// <c>/api/read</c> (<c>query-tag-usage-harness.mjs</c>). Node is skipped when it is not installed.
/// </summary>
public sealed class QueryTagUsageBehaviourTests
{
    private static readonly Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "query-tag-usage-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.Environment["HARNESS_CUT_WINDOW_MESSAGE"] = McpHelpers.CutWindowNothingMessage;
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
            if (!proc.WaitForExit(60000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the query tag usage harness did not finish in 60 s");
            }

            Assert.True(proc.ExitCode == 0, "the query tag usage harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n').First(l => l.StartsWith('{')));
            return doc.RootElement.Clone();
        }
    }

    private static string[][] Rows(JsonElement e) =>
        e.EnumerateArray().Select(r => r.EnumerateArray().Select(c => c.GetString()!).ToArray()).Where(r => r.Length > 0).ToArray();

    /// <summary>
    /// #8083: on a store with no query tag the page asks <c>list_query_tags</c>, draws one line that links to Manage Query Tags, and never sends
    /// <c>get_resource_use_by_tag</c>: no section panel, no table, no per-server heading.
    /// </summary>
    [Fact]
    public void AStoreWithNoQueryTag_ShowsOneLineThatLinksToManageQueryTags_AndSendsNoByTagRead()
    {
        var run = Run().GetProperty("noTags");
        Assert.Equal(1, run.GetProperty("tagListReads").GetInt32());
        Assert.Equal(0, run.GetProperty("byTagReads").GetInt32());
        var strip = Assert.Single(run.GetProperty("strips").EnumerateArray());
        Assert.Contains("empty", strip.GetProperty("cls").GetString(), StringComparison.Ordinal);
        Assert.Equal("No query tags are defined. Define a tag and a rule in Manage Query Tags to see resource use by tag.", strip.GetProperty("text").GetString());
        var link = Assert.Single(run.GetProperty("links").EnumerateArray());
        Assert.Equal("#/manage-query-tags", link.GetProperty("href").GetString());
        Assert.Equal("Manage Query Tags", link.GetProperty("text").GetString());
        Assert.Equal(0, run.GetProperty("panels").GetInt32());
        Assert.Equal(0, run.GetProperty("tables").GetInt32());
        Assert.Equal(0, run.GetProperty("headings").GetInt32());
    }

    [Fact]
    public void ADeadlockWithoutAReadableGraph_AndACutScan_AreSaid()
    {
        var run = Run();
        string[] Lines(string name) => run.GetProperty(name).EnumerateArray().Select(l => l.GetString()!).ToArray();

        Assert.Contains("Deadlocks 1", Assert.Single(Lines("unreadableLine")), StringComparison.Ordinal);
        Assert.Contains("1", Assert.Single(Lines("unreadableLimits")), StringComparison.Ordinal);
        Assert.Contains("1,500", Assert.Single(Lines("cutLimits")), StringComparison.Ordinal);
        Assert.Empty(Lines("noLimits"));
    }

    /// <summary>
    /// #8083: with tags defined, a block the read answered with no tag row (only <c>untagged</c> and the total) is one line carrying the untagged
    /// figures, not a two-row table that says them twice. A block with a tag row keeps its table; so does one under a tag filter, which has no
    /// untagged row.
    /// </summary>
    [Fact]
    public void ABlockWhoseRowsAreAllUntagged_IsOneLineWithItsFigures_NotATwoRowTable()
    {
        var run = Run();
        var fleet = run.GetProperty("untaggedOnlyFleet");
        Assert.Equal(1, fleet.GetProperty("tables").GetInt32());
        var line = Assert.Single(fleet.GetProperty("lines").EnumerateArray()).GetString()!;
        Assert.Contains("untagged", line, StringComparison.Ordinal);
        Assert.Contains("CPU (ms) 4", line, StringComparison.Ordinal);
        Assert.Contains("Executions 2", line, StringComparison.Ordinal);
        // The servers run in the sidebar's order (the display name, so "b" before "Server A"), and the untagged-only one keeps its heading.
        Assert.Equal(new[] { "b", "Server A" }, fleet.GetProperty("headings").EnumerateArray().Select(h => h.GetString()).ToArray());

        var server = run.GetProperty("untaggedOnlyServer");
        Assert.Equal(0, server.GetProperty("tables").GetInt32());
        Assert.Single(server.GetProperty("lines").EnumerateArray());

        var tagged = run.GetProperty("taggedServer");
        Assert.Equal(1, tagged.GetProperty("tables").GetInt32());
        Assert.Empty(tagged.GetProperty("lines").EnumerateArray());

        var underTag = run.GetProperty("untaggedOnlyUnderTag");
        Assert.Equal(1, underTag.GetProperty("tables").GetInt32());
        Assert.Empty(underTag.GetProperty("lines").EnumerateArray());
    }

    [Fact]
    public void TheByTagPage_ShowsEachTagUntaggedAndTheTotal_ForThePlanCacheSection()
    {
        var run = Run();
        var rows = Rows(run.GetProperty("planRows"));
        Assert.Contains(rows, r => r[0] == "Prod");
        Assert.Contains(rows, r => r[0] == "Prod / Web");
        Assert.Contains(rows, r => r[0] == "untagged");
        Assert.Contains(rows, r => r[0] == "Total");
        // A figure is the read's own: the page adds nothing.
        Assert.Equal("9", rows.Single(r => r[0] == "Total")[1]);
        Assert.Equal("4", rows.Single(r => r[0] == "untagged")[1]);
        // The sections stay apart, and the deadlock section says how it counts.
        Assert.Contains("once for each tag among its processes", run.GetProperty("deadlockText").GetString());
        Assert.Equal("a", run.GetProperty("serverRead").GetProperty("server").GetString());
        // #6156: an empty section says "None in the last 24 hours." in plain words, with no status word in front of it.
        var deadlockText = run.GetProperty("deadlockText").GetString()!;
        Assert.Contains("None in the last 24 hours.", deadlockText);
        Assert.DoesNotContain("empty:", deadlockText);
    }

    /// <summary>#12805: a window with no work says so once, as the Viewer and Lite do, and a section that was not served keeps its own line.</summary>
    [Fact]
    public void AWindowWithNothingToShow_SaysWhyOnce()
    {
        var lines = Run().GetProperty("nothingLines").EnumerateArray().Select(l => l.GetString()).ToArray();
        Assert.Equal("No resource use was collected in the window on this server.", lines[0]);
        Assert.Null(lines[1]);
        Assert.Null(lines[2]);
    }

    [Fact]
    public void ChoosingFleet_ReadsWithoutAServer_AndShowsEveryServer()
    {
        var run = Run();
        var options = run.GetProperty("serverOptions").EnumerateArray().Select(o => o.GetString()).ToArray();
        Assert.Equal("", options[0]);
        Assert.Equal(new[] { "a", "b" }, options.Skip(1).Order().ToArray());
        Assert.False(run.GetProperty("fleetRead").TryGetProperty("server", out _));
        var text = run.GetProperty("fleetText").GetString()!;
        Assert.Contains("a", text);
        Assert.Contains("b", text);
        Assert.Contains("Fleet total", text);
    }

    [Fact]
    public void ANotCollectedSection_ShowsItsMessageOnly_WithNoTableOfZeros()
    {
        // #7376: a server the read answers not_collected (a readable secondary's Query Store, a PostgreSQL server) is the message alone. The server beside it keeps its table.
        var run = Run();
        var mixed = run.GetProperty("notCollectedMixed");
        Assert.Equal(1, mixed.GetProperty("tables").GetInt32());
        Assert.Contains(mixed.GetProperty("text").EnumerateArray(), n => n.GetString()!.Contains("sec-one", System.StringComparison.Ordinal));
        var single = run.GetProperty("notCollectedSingle");
        Assert.Equal(0, single.GetProperty("tables").GetInt32());
        Assert.Contains(single.GetProperty("text").EnumerateArray(), n => n.GetString()!.Contains("readable secondary", System.StringComparison.Ordinal));
        var all = run.GetProperty("notCollectedAll");
        Assert.Equal(0, all.GetProperty("tables").GetInt32());
        Assert.Equal(["each server says why.", "reason one", "reason two"], all.GetProperty("text").EnumerateArray().Select(n => n.GetString()).ToArray());
    }

    [Fact]
    public void AnHourlyFleetSection_ShowsTheReadsEdgesNote_AndARawSectionShowsNone()
    {
        // #6794: the hourly rollup leaves out the hours past its ceiling, so the page says so beside the heading.
        var run = Run();
        var hourly = string.Join(" ", run.GetProperty("fleetHourlyNote").EnumerateArray().Select(n => n.GetString()));
        Assert.Contains("Hourly data from ", hourly);
        Assert.Contains("The 10 minutes before the first full hour are not included.", hourly);
        Assert.Contains("The hourly rollup is built only up to ", hourly);
        Assert.Empty(run.GetProperty("rawMutedNotes").EnumerateArray());
        // #6800: the Query Store section of a routed fleet read carries the same kind of note, and the page shows it as it does the plan cache's.
        var queryStore = string.Join(" ", run.GetProperty("fleetQueryStoreNote").EnumerateArray().Select(n => n.GetString()));
        Assert.Contains("Daily and hourly data, with the raw intervals for the edges, from ", queryStore);
        Assert.Contains("The 43 minutes before the first full hour are not included.", queryStore);
    }

    [Fact]
    public void TheEmptyRegressionsPanel_NamesTheTimeTheStoresDataStarts_NotTheFieldAndThePointerToHints()
    {
        // #6831: "starts at effective_start (see hints)" sent a reader to a field the page never shows.
        var run = Run();
        Assert.Equal("empty", run.GetProperty("regressionsEmptyKind").GetString());
        var message = run.GetProperty("regressionsEmptyMessage").GetString()!;
        Assert.StartsWith("Nothing in the part of the window the store covers; the store's data for this read starts at ", message);
        Assert.Contains("2026", message);
        Assert.EndsWith(", so the stretch before it is not a report that nothing happened.", message);
        foreach (var pattern in new[] { @"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d", "effective_start", @"\(see hints\)", @"collect\." })
        {
            Assert.DoesNotMatch(pattern, message);
        }
    }

    [Fact]
    public void TheEdgeNotes_AreWordedFromFields_NotRawStampsOrRelationNames()
    {
        // #6831: the page's own words for every edge case, and none of the MCP text's raw UTC stamps, field names or relation names.
        var run = Run();
        var edges = run.GetProperty("edgeCases").EnumerateArray().Select(n => n.ValueKind == JsonValueKind.Null ? null : n.GetString()).ToArray();
        Assert.Contains("The 1 minute before the first full hour is not included.", edges[0]);
        Assert.Contains("The last hour is counted whole, so the data runs to ", edges[0]);
        Assert.Contains("How far the hourly rollup is built is not known", edges[1]);
        Assert.Null(edges[2]);
        Assert.Contains("Less than a minute before the first full hour is not included.", edges[3]);
        Assert.DoesNotContain("under a minute", edges[3]);
        // The first bucket came 5.5 hours after the window start: the missing span is named, never "the 330 minutes before the first full hour".
        Assert.StartsWith("Hourly data from ", edges[4]);
        Assert.Contains(" is not included.", edges[4]);
        Assert.Contains("The data from ", edges[4]);
        Assert.DoesNotContain("before the first full hour", edges[4]);
        var sources = run.GetProperty("sources").EnumerateArray().Select(n => n.GetString()).ToArray();
        Assert.Equal(["raw collections", "hourly rollup", "Query Store intervals", "hourly Query Store table, raw intervals for the edges", "dmv blocking snapshots"], sources);

        var page = run.GetProperty("fleetPageText").GetString()!;
        foreach (var pattern in new[] { @"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d", "effective_start", @"\(see hints\)", @"collect\." })
        {
            Assert.DoesNotMatch(pattern, page);
        }
    }

    [Fact]
    public void TheFleetSections_NameEachServerByDisplayName_AndKeepTheKeyWhenThereIsNone()
    {
        // #6157: the read names a server by its connection key; the heading is the display name list_servers gives it. The sections run in display-name order (#7402), so the key-named "b" comes before "Server A".
        var headings = Run().GetProperty("fleetHeadings").EnumerateArray().Select(h => h.GetString()).ToArray();
        Assert.Equal(new[] { "b", "Server A" }, headings);
    }

    [Fact]
    public void TheQueryStoreCard_InTheBacklogState_DrawsTheGapAndTheBacklogAsTwoNumbers_AndWithoutBacklogDrawsNothing()
    {
        // #6865: the section starts after the newest hour still waiting for the hourly builder. The gap (hours_left_out) and the backlog hours inside it
        // (backlog_hours_waiting) are different numbers, and the page words them as the MCP and Viewer notes do (QueryTagRollupHashRoute.BacklogNote).
        var run = Run();
        var start = run.GetProperty("backlogStart").GetString()!;
        Assert.False(string.IsNullOrWhiteSpace(start));
        var drawn = run.GetProperty("backlogNotes").EnumerateArray().Select(n => n.GetString()).ToArray();
        Assert.Equal([PerformanceMonitor.Darling.Storage.QueryTagRollupHashRoute.BacklogNote(start, 8, 4)], drawn);
        Assert.Contains("leaves out the first 8 hours of the window, because 4 hours in that part are still being built", drawn[0]);
        var one = run.GetProperty("backlogOneNotes").EnumerateArray().Select(n => n.GetString()).ToArray();
        Assert.Equal([PerformanceMonitor.Darling.Storage.QueryTagRollupHashRoute.BacklogNote(start, 1, 1)], one);
        Assert.Contains("the first 1 hour of the window, because 1 hour in that part is still being built", one[0]);
        Assert.Empty(run.GetProperty("noBacklogNotes").EnumerateArray());
        Assert.Empty(run.GetProperty("zeroBacklogNotes").EnumerateArray());
    }

    /// <summary>#13005: the page prints the read's interval_note, also over a section with no rows.</summary>
    [Fact]
    public void TheQueryStoreCard_PrintsTheIntervalNote_WithAndWithoutRows()
    {
        var run = Run();
        foreach (var name in new[] { "intervalNotes", "emptyIntervalNotes" })
        {
            Assert.Contains("the read's own sentence", run.GetProperty(name).EnumerateArray().Select(n => n.GetString()));
        }
    }

    [Fact]
    public void TheAvailabilityGroupCard_SaysAsReportedByTheDisplayName_AndFallsBackToTheKey()
    {
        // #6157: "As reported by <name>" read the connection key before.
        var run = Run();
        Assert.StartsWith("As reported by Server A, ", run.GetProperty("agSubtitleNamed").GetString());
        Assert.StartsWith("As reported by b, ", run.GetProperty("agSubtitleNoDisplayName").GetString());
        Assert.StartsWith("As reported by zz, ", run.GetProperty("agSubtitleUnknown").GetString());
        Assert.StartsWith("As reported by a, ", run.GetProperty("agSubtitleNoFleet").GetString());
    }

    [Fact]
    public void AClickOnATag_OpensItsSubtree_ThroughTheReadsTagParameter()
    {
        var run = Run();
        Assert.Equal("7", run.GetProperty("tagRead").GetProperty("tag").GetString());
        var rows = Rows(run.GetProperty("tagRows"));
        Assert.DoesNotContain(rows, r => r[0] == "untagged");
        Assert.Contains(rows, r => r[0] == "Total (this tag)");
    }

    [Fact]
    public void TheTopQueriesTagFilter_SendsTag_AndTheGridShowsOnlyThatTagsRows()
    {
        var run = Run();
        Assert.False(run.GetProperty("gridFirstAsk").TryGetProperty("tag", out _));
        Assert.Equal(3, run.GetProperty("gridFirst").GetArrayLength());
        Assert.Contains("untagged", run.GetProperty("tagOptions").EnumerateArray().Select(o => o.GetString()));
        Assert.Equal("Prod / Web", run.GetProperty("gridTagAsk").GetProperty("tag").GetString());
        var tagged = run.GetProperty("gridTagged");
        Assert.Equal(1, tagged.GetArrayLength());
        Assert.Contains("select 1", tagged[0].GetProperty("text").GetString());
        Assert.Equal("untagged", run.GetProperty("gridUntaggedAsk").GetProperty("tag").GetString());
        Assert.Equal(1, run.GetProperty("gridUntagged").GetArrayLength());
    }

    /// <summary>#12912: an ok tag list that carries a message is data, so the page reads the usage and the grid filter offers the tags.</summary>
    [Fact]
    public void AnOkTagListThatCarriesAMessage_DrawsTheSections_AndTheGridFilterOffersItsTags()
    {
        var run = Run();
        var page = run.GetProperty("cutList");
        Assert.Equal(1, page.GetProperty("byTagReads").GetInt32());
        Assert.Equal(0, page.GetProperty("noTagsStrips").GetInt32());
        Assert.True(page.GetProperty("panels").GetInt32() > 0);
        Assert.Contains("Prod / Web", run.GetProperty("tagOptions").EnumerateArray().Select(o => o.GetString()));
    }

    [Fact]
    public void ARowWithNoTag_ShowsNoPill_AndATaggedRowShowsItsPath()
    {
        var first = Run().GetProperty("gridFirst");
        var byText = first.EnumerateArray().ToDictionary(r => r.GetProperty("text").GetString()!.Contains("select 2") ? "none" : r.GetProperty("text").GetString()!.Contains("select 1") ? "web" : "batch");
        Assert.Equal(0, byText["none"].GetProperty("pills").GetArrayLength());
        Assert.Equal("Prod / Web", byText["web"].GetProperty("pills")[0].GetString());
    }

    private static string[] StripClasses(JsonElement strips) =>
        strips.EnumerateArray().Select(s => s.GetProperty("cls").GetString()!).ToArray();

    /// <summary>#6800: the fleet read can be refused busy (429, Retry-After) once its learned p90 makes it a long read. The page shows a
    /// notice, not an error, while it waits, sends the read once more after the Retry-After, and draws the answer.</summary>
    [Fact]
    public void ARefusedBusyRead_ShowsANoticeNotAnError_AndIsSentOnceMoreAfterTheRetryAfter()
    {
        var busy = Run().GetProperty("busyOnce");
        Assert.Equal(1, busy.GetProperty("readsBefore").GetInt32());
        /* #7934: the strip waiting to send the read again carries busy-retry, which marks a panel that has not drawn yet. */
        Assert.Contains("strip notice busy-retry", StripClasses(busy.GetProperty("stripsBefore")));
        Assert.DoesNotContain("strip error", StripClasses(busy.GetProperty("stripsBefore")));
        Assert.Equal(2, busy.GetProperty("readsAfter").GetInt32());
        Assert.True(busy.GetProperty("planCardAfter").GetBoolean());
        Assert.DoesNotContain("strip error", StripClasses(busy.GetProperty("stripsAfter")));
    }

    /// <summary>#6800: a second refusal is shown as the error it is, and the page does not ask a third time.</summary>
    [Fact]
    public void ASecondBusyRefusal_IsShownAsAnError_AndNotRetriedAgain()
    {
        var busy = Run().GetProperty("busyTwice");
        Assert.Equal(2, busy.GetProperty("readsAfter").GetInt32());
        Assert.Contains("strip error", StripClasses(busy.GetProperty("stripsAfter")));
        Assert.False(busy.GetProperty("planCardAfter").GetBoolean());
    }

    /// <summary>#8417: the harness advances the Retry-After wait itself, so an event loop stalled past the Retry-After (the load a busy
    /// test run puts on the machine) does not send the second read before the harness has counted the first.</summary>
    [Fact]
    public void ABusyRetry_WhileTheEventLoopStallsPastTheRetryAfter_IsSentOnlyWhenTheHarnessAdvancesTheWait()
    {
        var busy = Run().GetProperty("busyUnderLoad");
        Assert.Equal(1, busy.GetProperty("readsBefore").GetInt32());
        Assert.Equal(2, busy.GetProperty("readsAfter").GetInt32());
        Assert.True(busy.GetProperty("planCardAfter").GetBoolean());
    }

    /// <summary>#7945: a small figure such as 0.04 executions keeps two significant digits instead of reading 0.0; a figure from 0.1 up keeps one
    /// decimal, and a whole number prints whole.</summary>
    [Fact]
    public void ASmallFigure_KeepsTwoSignificantDigits_InsteadOfReadingZero()
    {
        var rows = Rows(Run().GetProperty("smallFigureRows"));
        var tag = Assert.Single(rows, r => r[0] == "T");
        Assert.Equal(new[] { "T", "0.04", "1,234.6", "7" }, tag);
    }

    /// <summary>
    /// #12363: a read that holds <c>pg_active_sessions</c> draws it as its own table under a "PostgreSQL" heading, the unit in the column
    /// header, the note under the heading and the untagged row, after the SQL Server sections. A SQL Server only read draws no PostgreSQL
    /// section, and a PostgreSQL only read draws none of the six SQL Server "the read sent no section" lines.
    /// </summary>
    [Fact]
    public void ThePostgresSection_IsItsOwnTableWithItsUnit_AndASqlServerOnlyReadHasNone()
    {
        var run = Run();
        var mixed = run.GetProperty("pgMixed");
        var sections = mixed.GetProperty("sections").EnumerateArray().Select(x => x.GetString()).ToArray();
        Assert.Equal(new[] { "plan_cache", "deadlocks", "pg_active_sessions" }, sections);
        Assert.Contains("PostgreSQL", mixed.GetProperty("headings").EnumerateArray().Select(h => h.GetString()!.Split(' ')[0]));
        Assert.Equal(new[] { "Tag", "Sampled active sessions", "Of which waiting" }, mixed.GetProperty("pgHeads").EnumerateArray().Select(h => h.GetString()).ToArray());
        Assert.Equal("Counts of session samples in the window, not CPU or time.", Assert.Single(mixed.GetProperty("pgMuted").EnumerateArray()).GetString());
        var rows = Rows(mixed.GetProperty("pgRows"));
        Assert.Contains(new[] { "Prod / Web", "30", "4" }, rows, new RowComparer());
        Assert.Contains(new[] { "untagged", "12", "1" }, rows, new RowComparer());
        Assert.Contains(new[] { "Total", "42", "5" }, rows, new RowComparer());

        var sqlOnly = run.GetProperty("pgSqlOnly");
        Assert.DoesNotContain("pg_active_sessions", sqlOnly.GetProperty("sections").EnumerateArray().Select(x => x.GetString()));
        Assert.DoesNotContain(sqlOnly.GetProperty("headings").EnumerateArray(), h => h.GetString()!.StartsWith("PostgreSQL", StringComparison.Ordinal));
        Assert.Equal(6, sqlOnly.GetProperty("sections").GetArrayLength());

        Assert.Equal(new[] { "pg_active_sessions" }, run.GetProperty("pgOnly").GetProperty("sections").EnumerateArray().Select(x => x.GetString()).ToArray());
    }

    /// <summary>
    /// #12363: an empty PostgreSQL section says the read's own sentence and an unavailable one says its message once, neither with a table of
    /// zeros. A fleet read draws one table per server that has rows and the sentence for one that has none.
    /// </summary>
    [Fact]
    public void ThePostgresSection_SaysItsOwnSentence_WhenEmptyOrUnavailable()
    {
        var run = Run();
        var empty = run.GetProperty("pgEmpty");
        Assert.Equal(0, empty.GetProperty("pgTables").GetInt32());
        Assert.Equal("No active session samples in the window.", Assert.Single(empty.GetProperty("pgStrips").EnumerateArray()).GetString());
        var unavailable = run.GetProperty("pgUnavailable");
        Assert.Equal(0, unavailable.GetProperty("pgTables").GetInt32());
        Assert.Equal("The session samples table is not there yet.", Assert.Single(unavailable.GetProperty("pgMuted").EnumerateArray(), m => m.GetString()!.StartsWith("The session", StringComparison.Ordinal)).GetString());
        var fleet = run.GetProperty("pgFleet");
        Assert.Equal(1, fleet.GetProperty("pgTables").GetInt32());
        Assert.Contains("No rows in the window for this server.", fleet.GetProperty("pgText").GetString(), StringComparison.Ordinal);
        Assert.Contains("Fleet total", fleet.GetProperty("pgText").GetString(), StringComparison.Ordinal);
    }

    /// <summary>#12948: a section whose range was not watched to its end is its sentence, never "None in" and never a table of zeros.</summary>
    [Fact]
    public void AnUnwatchedDeadlockSection_IsItsSentenceAlone()
    {
        const string failed = "did not run in this range";
        const string partly = "Only this morning was watched";
        var cards = Run().GetProperty("unwatched").EnumerateArray().ToList();
        Assert.All(cards, card => Assert.Equal(0, card.GetProperty("tables").GetInt32()));
        var text = cards.Select(card => card.GetProperty("text").GetString()!).ToList();
        Assert.Contains(failed, text[0], StringComparison.Ordinal);
        Assert.Contains(partly, text[1], StringComparison.Ordinal);
        Assert.All(text.Take(2), t => Assert.DoesNotContain("None in", t, StringComparison.Ordinal));
        Assert.Contains(failed, text[2], StringComparison.Ordinal);
        Assert.Contains(partly, text[2], StringComparison.Ordinal);
        Assert.Contains("None in", text[2], StringComparison.Ordinal);
        Assert.DoesNotContain("Fleet total", text[2], StringComparison.Ordinal);
        Assert.Contains("(1 of 2 servers measured)", Run().GetProperty("unwatchedTotal").GetString(), StringComparison.Ordinal);
        Assert.Contains(failed, Run().GetProperty("unwatchedPg").GetString(), StringComparison.Ordinal);
    }

    private sealed class RowComparer : System.Collections.Generic.IEqualityComparer<string[]>
    {
        public bool Equals(string[]? x, string[]? y) => x is not null && y is not null && x.SequenceEqual(y);

        public int GetHashCode(string[] obj) => obj.Length;
    }
}
