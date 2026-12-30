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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// Tiles, grid columns and legends that said something other than what they hold (#7416). The page script runs under Node
/// (<c>web-tile-truths-harness.mjs</c>), skipped when Node is not installed. The desktop apps' copies of the same words are checked directly.
/// </summary>
public sealed class WebTileTruthsTests
{
    private static readonly Lazy<JsonElement> Harness = new(() => RunHarness(null));

    internal static JsonElement Run(string? protectionReplyFile = null) => protectionReplyFile is null ? Harness.Value : RunHarness(protectionReplyFile);

    private static JsonElement RunHarness(string? protectionReplyFile)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-tile-truths-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        if (protectionReplyFile is not null)
        {
            psi.ArgumentList.Add(protectionReplyFile);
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
            if (!proc.WaitForExit(30000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the tile-truths harness did not finish in 30 s");
            }

            Assert.True(proc.ExitCode == 0, "the tile-truths harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    private static string[] Strings(JsonElement e) => e.EnumerateArray().Select(x => x.GetString()!).ToArray();

    [Fact]
    public void TheServerPageHeaderPlaceholder_HoldsWhatTheEnginesRealBandDraws()
    {
        // #12394: the placeholder drew six tiles, and a PostgreSQL band has its own set (Uptime, no Memory), so the panel grid moved down when the card arrived.
        // It then held a reason line for every server, but only a card that needs attention draws one, so a Healthy server's page moved up. Each case compares the
        // held head with the head fillServerHead draws for a card: the tile count of the engine's band, and a reason line only where the card has a reason.
        var p = Run().GetProperty("pending");
        Assert.True(p.GetProperty("held").GetBoolean());
        foreach (var name in new[] { "sqlserverHealthy", "sqlserverRanked", "postgresHealthy", "postgresRanked", "unknownHealthy" })
        {
            var c = p.GetProperty(name);
            Assert.Equal(c.GetProperty("real").GetProperty("tiles").GetInt32(), c.GetProperty("held").GetProperty("tiles").GetInt32());
            Assert.Equal(c.GetProperty("real").GetProperty("reasonLines").GetInt32(), c.GetProperty("held").GetProperty("reasonLines").GetInt32());
        }
        Assert.Equal(0, p.GetProperty("sqlserverHealthy").GetProperty("held").GetProperty("reasonLines").GetInt32());
        Assert.Equal(1, p.GetProperty("sqlserverRanked").GetProperty("held").GetProperty("reasonLines").GetInt32());
        Assert.Equal(0, p.GetProperty("sqlserverDefault").GetProperty("reasonLines").GetInt32());
    }

    private static JsonElement HeaderHeight()
    {
        var x = Run().GetProperty("headerHeight");
        Assert.False(x.TryGetProperty("error", out var error), "the header-height cases of the tile-truths harness failed: " + error);
        return x;
    }

    [Fact]
    public void TheServerPageHeader_HoldsTheBandsLastHeightUntilTheCardDrawsTheBand()
    {
        // #12486: a tile whose detail wraps (Protection, Restart pending) makes the real band taller than its tile count, so the slot holds the height the server's
        // last band drew, and the real band's draw releases it.
        var hold = HeaderHeight().GetProperty("hold");
        Assert.Equal("141px", hold.GetProperty("held").GetString());
        Assert.Equal("", hold.GetProperty("unseen").GetString());
        Assert.Equal("", hold.GetProperty("drawn").GetString());
    }

    [Fact]
    public void TheServerPageHeader_DropsTheHeldHeightWhenTheFleetReadNamesNoCard_AndKeepsTheHeightOfABandItDrew()
    {
        // #12486: renderServer holds the remembered height while its fleet read is out. A read that names no card for the route ends the wait: the slot's minimum goes
        // and the height is forgotten, so the next visit holds none. A slot that already drew its band is not the placeholder, so it keeps its height.
        var x = HeaderHeight().GetProperty("noCard");
        Assert.Equal("141px", x.GetProperty("whileOut").GetString());
        Assert.Equal("", x.GetProperty("afterAnswer").GetString());
        Assert.Equal(JsonValueKind.Null, x.GetProperty("remembered").ValueKind);
        Assert.Equal(300, x.GetProperty("drawnKept").GetInt32());
    }

    [Fact]
    public void TheServerPageHeader_KeepsTheStoredHeightWhenTheFleetReadFails_OrHoldsNoCards()
    {
        // #12486: a fleet read that failed, or a roll-up with no cards yet, says nothing about the server. The wait for the header tiles ends and the slot's minimum goes,
        // and the stored height stays, so the next visit holds the band's place again.
        var failedReads = HeaderHeight().GetProperty("failedReads");
        foreach (var name in new[] { "srv-failed", "srv-empty-rollup" })
        {
            var x = failedReads.GetProperty(name);
            Assert.Equal("141px", x.GetProperty("whileOut").GetString());
            Assert.Equal("", x.GetProperty("afterAnswer").GetString());
            Assert.Equal(JsonValueKind.Number, x.GetProperty("remembered").ValueKind);
            Assert.Equal(141, x.GetProperty("remembered").GetInt32());
        }
    }

    [Fact]
    public void TheServerPageHeader_DoesNotRememberTheBandsHeight_WhileATileIsOpen()
    {
        // #12486: an open tile's list is not in the band the next load draws, so the height measured while one is open is not stored. The page then holds a band that
        // is too tall, and the panels below it jump up when the card draws. Closing the tile lets the next measure through.
        var t = HeaderHeight().GetProperty("tileOpen");
        Assert.True(t.GetProperty("clamped").GetInt32() > 0, "the long Protection detail is clamped, so the tile can be opened");
        Assert.Equal(120, t.GetProperty("whileOpen").GetInt32());
        Assert.Equal(300, t.GetProperty("afterClose").GetInt32());
    }

    private static JsonElement NoteSlot()
    {
        var x = Run().GetProperty("noteSlot");
        Assert.False(x.TryGetProperty("error", out var error), "the tab-note-slot cases of the tile-truths harness failed: " + error);
        return x;
    }

    [Fact]
    public void TheServerPageTabSlot_ReservesTheNoteLine_ForAServerRememberedAsPostgres_BeforeTheCardArrives()
    {
        // #12568: the PostgreSQL Waits and I/O tabs carry a note and the SQL Server ones do not, so the rule over both registries reserves no line for them.
        // A server this browser remembers as PostgreSQL reserves the line from the PostgreSQL registry alone, so the slot holds the bar and the note from the first frame.
        var x = NoteSlot();
        Assert.Equal("subtabs-slot with-note", x.GetProperty("pgWaits").GetString());
        Assert.Equal("subtabs-slot with-note", x.GetProperty("pgIo").GetString());
    }

    [Fact]
    public void TheServerPageTabSlot_ReservesNoLine_ForAPostgresTabWithNoNote_AndKeepsTheRuleForOtherServers()
    {
        // #12568: a PostgreSQL tab with no note reserves no line. A server remembered as SQL Server and one not remembered keep the rule that reserves a line only for a tab
        // with a note in both registries.
        var x = NoteSlot();
        Assert.Equal("subtabs-slot", x.GetProperty("pgOverview").GetString());
        Assert.Equal("subtabs-slot", x.GetProperty("sqlIo").GetString());
        Assert.Equal("subtabs-slot with-note", x.GetProperty("sqlQueries").GetString());
        Assert.Equal("subtabs-slot", x.GetProperty("unknownIo").GetString());
        Assert.Equal("subtabs-slot with-note", x.GetProperty("unknownQueries").GetString());
    }

    [Fact]
    public void TheServerPageTabSlot_ReservesNoLine_ForARememberedPostgresServerOnATabOnlyTheSqlServerRegistryHas()
    {
        // #12568: a tab id only the SQL Server registry has opens on the PostgreSQL Overview, which has no note, so the line the SQL Server tab carries is not reserved.
        Assert.Equal("subtabs-slot", NoteSlot().GetProperty("pgQueries").GetString());
    }

    /// <summary>#13667: the tabs that show master's own figures say so with the card's own texts. Another tab keeps only its own note.</summary>
    [Fact]
    public void TheServerPage_SaysTheFiguresAreMasters_OnItsTabs_OnlyWhenTheCardSaysSo()
    {
        var x = Run().GetProperty("masterFigures");
        Assert.False(x.TryGetProperty("error", out var error), "the master-figures cases of the tile-truths harness failed: " + error);
        foreach (var tab in new[] { "overview", "waits", "cpu", "memory", "blocking", "io", "iotrends", "activity" })
        {
            var strip = Assert.Single(x.GetProperty("marked").GetProperty(tab).EnumerateArray(), s => s.GetProperty("text").GetString()!.Contains("LINE", StringComparison.Ordinal));
            Assert.Equal("WHOLE", strip.GetProperty("title").GetString());
            Assert.DoesNotContain("LINE", x.GetProperty("plain").GetProperty(tab).GetRawText(), StringComparison.Ordinal);
        }

        Assert.DoesNotContain("LINE", x.GetProperty("marked").GetProperty("queries").GetRawText(), StringComparison.Ordinal);
        Assert.Equal(1, x.GetProperty("marked").GetProperty("queries").GetArrayLength());
    }

    private static JsonElement NoteHeight(string section = "noteHeight")
    {
        var x = Run().GetProperty(section);
        Assert.False(x.TryGetProperty("error", out var error), "the tab-note-height cases of the tile-truths harness failed: " + error);
        return x;
    }

    [Fact]
    public void TheServerPageTabSlot_ReservesTheHeightTheNoteLastDrew_OnARevisit_AndOneLineOnAFirstVisit()
    {
        // #12588: a note that wraps is taller than the one line the slot reserves, so the panels move down when the card draws it. The revisit reserves the height the note
        // last drew for the tab and engine. A first visit, and a PostgreSQL tab with only the other engine's height remembered, keep the one line.
        var x = NoteHeight();
        Assert.Equal("subtabs-slot with-note", x.GetProperty("firstVisit").GetProperty("className").GetString());
        Assert.Equal(JsonValueKind.Null, x.GetProperty("firstVisit").GetProperty("held").ValueKind);
        // Once the note is drawn its own content sets the height, so a resize that rewraps it leaves no gap under it.
        Assert.Equal(JsonValueKind.Null, x.GetProperty("drawn").GetProperty("held").ValueKind);
        Assert.Equal(96, x.GetProperty("drawn").GetProperty("stored").GetInt32());
        Assert.Equal("subtabs-slot with-note", x.GetProperty("revisit").GetProperty("className").GetString());
        Assert.Equal("96px", x.GetProperty("revisit").GetProperty("held").GetString());
        Assert.Equal("subtabs-slot with-note", x.GetProperty("otherEngine").GetProperty("className").GetString());
        Assert.Equal(JsonValueKind.Null, x.GetProperty("otherEngine").GetProperty("held").ValueKind);

        // The page's own write: the card of a server remembered as PostgreSQL draws the note, and its measured height is stored under that engine and tab, not held on the slot.
        var written = x.GetProperty("written");
        Assert.Equal(JsonValueKind.Null, written.GetProperty("before").GetProperty("held").ValueKind);
        Assert.Equal(JsonValueKind.Null, written.GetProperty("after").GetProperty("held").ValueKind);
        Assert.Equal(84, written.GetProperty("stored").GetInt32());
        Assert.Equal(JsonValueKind.Null, written.GetProperty("otherEngine").ValueKind);
    }

    [Fact]
    public void TheServerPageTabSlot_ReplacesTheRememberedNoteHeight_WhenTheNoteDrawsADifferentHeight_AndForgetsItWhenNoNoteDraws()
    {
        // #12588: the height of the note that drew replaces the remembered one for the next visit. A measure that is not a height (no layout) leaves it,
        // and a tab that drew no note forgets it, so the next visit reserves one line again.
        var x = NoteHeight();
        Assert.Equal(JsonValueKind.Null, x.GetProperty("changed").GetProperty("held").ValueKind);
        Assert.Equal(48, x.GetProperty("changed").GetProperty("stored").GetInt32());
        Assert.Equal("48px", x.GetProperty("revisitChanged").GetProperty("held").GetString());
        Assert.Equal(JsonValueKind.Null, x.GetProperty("notAHeight").GetProperty("held").ValueKind);
        Assert.Equal(48, x.GetProperty("notAHeight").GetProperty("stored").GetInt32());
        Assert.Equal(JsonValueKind.Null, x.GetProperty("noNote").GetProperty("stored").ValueKind);
        Assert.Equal("subtabs-slot with-note", x.GetProperty("revisitNoNote").GetProperty("className").GetString());
        Assert.Equal(JsonValueKind.Null, x.GetProperty("revisitNoNote").GetProperty("held").ValueKind);

        // A server remembered as PostgreSQL whose card names SQL Server draws a tab with no note: the reserve held for the first frame is given up, the variable and the class.
        var flipped = x.GetProperty("flipped");
        Assert.Equal("subtabs-slot with-note", flipped.GetProperty("before").GetProperty("className").GetString());
        Assert.Equal("84px", flipped.GetProperty("before").GetProperty("held").GetString());
        Assert.Equal("subtabs-slot", flipped.GetProperty("after").GetProperty("className").GetString());
        Assert.Equal(JsonValueKind.Null, flipped.GetProperty("after").GetProperty("held").ValueKind);
    }

    [Fact]
    public void TheRememberedNoteHeight_RoundTripsThroughTheBrowserStore_GarbageIsNeverStoredOrRead_AndTheStoreIsBounded()
    {
        // #12588: the height is stored by engine and tab id in whole pixels. A key or value this code would not write is never stored, a stored one that is not readable
        // as a height (older shape, wrong types, out of range, not JSON) reads as nothing remembered, and the store drops its oldest entry past the cap.
        var x = NoteHeight("noteStore");
        var round = x.GetProperty("roundTrip");
        Assert.Equal(96, round.GetProperty("waits").GetInt32());
        Assert.Equal(48, round.GetProperty("queries").GetInt32());
        foreach (var name in new[] { "notAHeight", "otherEngine", "longId", "upperCase", "forgotten" })
        {
            Assert.Equal(JsonValueKind.Null, round.GetProperty(name).ValueKind);
        }
        Assert.Equal(1, round.GetProperty("forgottenStored").GetInt32());

        var variants = x.GetProperty("fallbacks").EnumerateObject().ToList();
        Assert.NotEmpty(variants);
        foreach (var v in variants)
        {
            Assert.True(v.Value.ValueKind == JsonValueKind.Null, v.Name + " reads as nothing remembered");
        }

        var capped = x.GetProperty("capped");
        Assert.Equal(100, capped.GetProperty("stored").GetInt32());
        Assert.Equal(JsonValueKind.Null, capped.GetProperty("oldest").ValueKind);
        Assert.Equal(JsonValueKind.Number, capped.GetProperty("newest").ValueKind);
    }

    private static JsonElement HeadHeight()
    {
        var x = Run().GetProperty("headHeight");
        Assert.False(x.TryGetProperty("error", out var error), "the page-head cases of the tile-truths harness failed: " + error);
        return x;
    }

    [Fact]
    public void TheServerPageHead_HoldsTheHeightItLastDrewAtThisPageWidth_UntilTheCardArrives_AndHoldsNothingAtAnotherWidth()
    {
        // #12734: at a narrow page width the badges and the database button arrive with the card and wrap the range control onto a second line, which grows the head and moves
        // every panel below it. The head holds the height it last drew for the server at the same page width (two lines narrow, one line wide) from the first frame of a revisit,
        // and the card releases it. A first visit holds nothing, the band's own remembered height is a separate one, and a height stored with no width holds nothing.
        var x = HeadHeight();
        Assert.Equal(JsonValueKind.Null, x.GetProperty("narrowFirst").GetProperty("held").ValueKind);
        Assert.Equal("141px", x.GetProperty("narrowRevisit").GetProperty("band").GetString());
        Assert.Equal("58px", x.GetProperty("narrowRevisit").GetProperty("held").GetString());
        Assert.Equal("", x.GetProperty("narrowRevisit").GetProperty("after").GetString());
        Assert.Equal(141, x.GetProperty("bandAfter").GetInt32());
        Assert.Equal(JsonValueKind.Null, x.GetProperty("wideFirst").GetProperty("held").ValueKind);
        Assert.Equal("27px", x.GetProperty("wideRevisit").GetProperty("held").GetString());
        Assert.Equal("", x.GetProperty("wideRevisit").GetProperty("after").GetString());

        // A revisit at a wider page than the one the head was drawn at holds nothing, and the head its card drew replaces the stored pair, so the next visit at that width holds it.
        Assert.Equal(JsonValueKind.Null, x.GetProperty("widerRevisit").GetProperty("held").ValueKind);
        Assert.Equal("27px", x.GetProperty("widerNext").GetProperty("held").GetString());
        Assert.Equal(JsonValueKind.Null, x.GetProperty("bareRevisit").GetProperty("held").ValueKind);

        // The head is narrower by a classic vertical scrollbar when the card lands than at the first frame of a reload, while the viewport's width is the same: the revisit holds
        // the height, and holds it too when the page already scrolls at the first frame.
        Assert.Equal(JsonValueKind.Null, x.GetProperty("scrollFirst").GetProperty("held").ValueKind);
        Assert.Equal("58px", x.GetProperty("scrollRevisit").GetProperty("held").GetString());
        Assert.Equal("", x.GetProperty("scrollRevisit").GetProperty("after").GetString());
        Assert.Equal("58px", x.GetProperty("scrollAlreadyScrolling").GetProperty("held").GetString());

        // The stored pair keeps its width through the browser store: read again, it gives the height at that width and nothing at another.
        Assert.Equal(58, x.GetProperty("reloadedPair").GetProperty("sameWidth").GetInt32());
        Assert.Equal(JsonValueKind.Null, x.GetProperty("reloadedPair").GetProperty("otherWidth").ValueKind);
    }

    [Fact]
    public void TheServerPageHead_GivesUpTheHeldHeight_WhenTheReadNamesNoCard_KeepsTheStoredPairWhenTheReadFails_AndStoresNoMeasureThatIsNotAHeight()
    {
        // #12734: a fleet read that names no card for the route ends the wait, so the held minimum goes and the height is forgotten. A read that fails releases the hold too, but says
        // nothing about the server, so the stored pair stays. A measure that is not a height (zero, none) or a page width that is not a width leaves the pair the store holds.
        var x = HeadHeight();
        Assert.Equal("58px", x.GetProperty("goneVisit").GetProperty("held").GetString());
        Assert.Equal("", x.GetProperty("goneVisit").GetProperty("after").GetString());
        Assert.Equal(JsonValueKind.Null, x.GetProperty("goneRevisit").GetProperty("held").ValueKind);

        Assert.Equal("58px", x.GetProperty("failedVisit").GetProperty("held").GetString());
        Assert.Equal("", x.GetProperty("failedVisit").GetProperty("after").GetString());
        Assert.Equal(58, x.GetProperty("failedStored").GetInt32());
        Assert.Equal("58px", x.GetProperty("failedRevisit").GetProperty("held").GetString());

        var noLayout = x.GetProperty("noLayout");
        Assert.Equal(JsonValueKind.Null, noLayout.GetProperty("afterZeroFirst").ValueKind);
        Assert.Equal(58, noLayout.GetProperty("stored").GetInt32());
        Assert.Equal(58, noLayout.GetProperty("afterZero").GetInt32());
        Assert.Equal(58, noLayout.GetProperty("afterNoMeasure").GetInt32());
        Assert.Equal(58, noLayout.GetProperty("afterNoWidth").GetInt32());
    }

    [Fact]
    public void TheServerPageHead_HoldsNothing_ForARevisitInTheSessionThatAlreadyHasTheCard_AndAReloadedTabStillHolds()
    {
        // #12734: a revisit inside the session paints the head from the card the page remembers and fetches nothing, so no answer would release a held minimum.
        // The head holds nothing there, while a reloaded tab (a page that remembers no card) holds the height the session stored.
        var x = HeadHeight();
        Assert.Equal(JsonValueKind.Null, x.GetProperty("sessionFirst").GetProperty("held").ValueKind);
        Assert.Equal(JsonValueKind.Null, x.GetProperty("sessionRevisit").GetProperty("held").ValueKind);
        Assert.Equal("58px", x.GetProperty("sessionReload").GetProperty("held").GetString());
    }

    [Fact]
    public void TheServerPageHead_RemembersNoMeasure_WhileTheDatabasesPopoverIsOpen_AndRemembersOneOnceItIsClosed()
    {
        // #12734: the Databases popover is part of the head, so a head measured while it is open is taller than the head itself. The poll that answers while the reader
        // keeps it open stores nothing, the next visit holds the height drawn before, and the first answer after it closes stores the head again.
        var x = HeadHeight().GetProperty("popover");
        Assert.Equal("true", x.GetProperty("opened").GetString());
        Assert.Equal("true", x.GetProperty("keptOpen").GetString());
        Assert.Equal("58px", x.GetProperty("whileOpen").GetProperty("held").GetString());
        Assert.Equal("false", x.GetProperty("closed").GetString());
        Assert.Equal("27px", x.GetProperty("afterClose").GetProperty("held").GetString());
    }

    [Fact]
    public void TheRememberedBandHeight_RoundTripsThroughTheBrowserStore_AndGarbageIsNeverStoredOrRead()
    {
        // #12486: the height is stored per server name hash in whole pixels. A value that is not a height is never stored, a stored one that is not readable as a
        // height (older shape, wrong types, out of range, not JSON) reads as nothing remembered, and a server seen again moves to the newest end of the eviction order.
        var x = HeaderHeight();
        var round = x.GetProperty("roundTrip");
        Assert.Equal(141, round.GetProperty("a").GetInt32());
        Assert.Equal(120, round.GetProperty("b").GetInt32());
        Assert.Equal(JsonValueKind.Null, round.GetProperty("unseen").ValueKind);
        Assert.Equal(JsonValueKind.Null, round.GetProperty("notAHeight").ValueKind);
        Assert.Equal(JsonValueKind.Null, round.GetProperty("forgotten").ValueKind);
        Assert.Equal(1, round.GetProperty("forgottenStored").GetInt32());
        Assert.Equal(new[] { 120, 141 }, x.GetProperty("order").EnumerateArray().Select(e => e.GetInt32()).ToArray());

        var variants = x.GetProperty("fallbacks").EnumerateObject().ToList();
        Assert.NotEmpty(variants);
        foreach (var v in variants)
        {
            Assert.True(v.Value.ValueKind == JsonValueKind.Null, v.Name + " reads as nothing remembered");
        }
    }

    [Fact]
    public void TheProtectionTile_SaysItemsAndDatabases_NotABareCount()
    {
        var chip = Run().GetProperty("protectionChip").GetString()!;
        Assert.Contains("6 items on 3 databases", chip, StringComparison.Ordinal);
    }

    [Fact]
    public void TheIdentityCapacityTile_PrintsEveryDigitOfARemainingCountAbove2Pow53()
    {
        // #7416: the service sends the bigint remaining count as digits because a JSON number rounds above 2^53. Number() on it printed 2,767,011,611,056,432,600.
        var chip = Run().GetProperty("bigIdentityChip").GetString()!;
        var digits = new string(chip.Where(char.IsDigit).ToArray());
        Assert.Contains("2767011611056432742", digits, StringComparison.Ordinal);
        Assert.Contains("left", chip, StringComparison.Ordinal);
    }

    [Fact]
    public void TheIdentityCapacityTile_NamesTheFullestColumn_AndAClickOpensThePanel()
    {
        var r = Run();
        var chip = r.GetProperty("identityChip").GetString()!;
        Assert.Contains("Sales.dbo.Orders.OrderId: 100% used, 0 left", chip, StringComparison.Ordinal);
        Assert.Contains("worst of 3 columns", chip, StringComparison.Ordinal);
        Assert.True(r.GetProperty("identityClickStopped").GetBoolean(), "the tile keeps its click, so the card around it does not also open the server");
        Assert.Equal("#/server/srv-a/config", r.GetProperty("hashAfterClick").GetString());
        Assert.Contains("[data-title=\"Identity Capacity\"]", Strings(r.GetProperty("scrolledTo")));

        /* A service that sends no column keeps the generic sentence. */
        Assert.Contains("The worst is warning", r.GetProperty("legacyIdentityChip").GetString()!, StringComparison.Ordinal);
    }

    [Fact]
    public void TheOverviewTiles_SayNotAvailable_ForAZeroNothingWatched()
    {
        var r = Run();
        Assert.Equal(["--", "--"], Strings(r.GetProperty("summaryUnwatched")));
        Assert.Equal(["0", "0"], Strings(r.GetProperty("summaryWatched")));
    }

    [Fact]
    public void TheServiceObjectiveTile_IsDrawnOnAzureSqlDatabaseOnly()
    {
        var r = Run();
        Assert.DoesNotContain("Service objective", Strings(r.GetProperty("boxedLabels")));
        Assert.Contains("Service objective", Strings(r.GetProperty("azureLabels")));
    }

    [Fact]
    public void HealthChecks_ShowsItsSentenceAsText_NotAsATile()
    {
        var r = Run();
        Assert.Single(Strings(r.GetProperty("healthSentenceClasses")));
        var tiles = Strings(r.GetProperty("healthTiles"));
        Assert.Single(tiles);
        Assert.EndsWith("Captured", tiles[0], StringComparison.Ordinal);
    }

    [Fact]
    public void AlertSetupGaps_DropsTheColumnThatRepeatsTheSentence_AndKeepsItWhenAnAlertIsNamed()
    {
        var r = Run();
        Assert.Equal(["What is wrong"], Strings(r.GetProperty("gapHeadersWithoutAlerts")));
        Assert.Equal(["What is wrong", "Alerts"], Strings(r.GetProperty("gapHeadersWithAlerts")));
    }

    [Fact]
    public void AlertSetupGaps_SayWhatDarlingsOwnAlertsCover_AndNeverCallACoveredSetupComplete()
    {
        var words = Run().GetProperty("gapCoverage").EnumerateArray().Select(Strings).ToArray();
        Assert.Equal("", words[0][0]);
        Assert.Contains("Every severity from 19 to 25", words[0][1], StringComparison.Ordinal);
        Assert.Equal("Covered by the Severe Error alert: severity 20, 21 and error 823.", words[1][0]);
        Assert.Contains("Every other required severity and error", words[1][1], StringComparison.Ordinal);
        Assert.Equal("The Agent Alert Fired alert reports new firings of alerts without an operator: Error 825.", words[2][0]);
        Assert.Contains("No gaps beside what Darling's own alerts cover.", words[2][1], StringComparison.Ordinal);
    }

    [Fact]
    public void MemoryPressureEvents_ShowsWords_AndFillsTheRow()
    {
        var p = Run().GetProperty("pressure");
        var cells = Strings(p.GetProperty("cells"));
        Assert.Contains("Normal", cells);
        Assert.Contains("Medium", cells);
        Assert.Contains("Severe", cells);
        Assert.DoesNotContain("2", cells);
        Assert.True(p.GetProperty("wide").GetBoolean());
    }

    [Fact]
    public void TheGrantChartLegend_NamesTheBuiltInPools_AndKeepsTheNumberForAnyOther()
    {
        Assert.Equal(["Internal pool: Available MB", "Default pool: Available MB", "Pool 5: Available MB"], Strings(Run().GetProperty("legend")));
        Assert.Equal(["Internal pool", "Default pool", "Pool 5"], new[] { 1, 2, 5 }.Select(ResourceGovernorPools.Name).ToArray());
    }

    [Fact]
    public void PerfmonCounters_PrintWholeNumbersWhole_AndShowTheObjectWhereACounterRepeats()
    {
        var r = Run();
        var repeat = r.GetProperty("perfmonRepeat");
        var plain = r.GetProperty("perfmonPlain");
        var cells = Strings(plain.GetProperty("cells"));
        Assert.Contains("1", cells);
        Assert.Contains("86", cells);
        Assert.DoesNotContain("1.00", cells);
        Assert.DoesNotContain("86.00", cells);
        Assert.DoesNotContain("Object", Strings(plain.GetProperty("headers")));
        Assert.Contains("Object", Strings(repeat.GetProperty("headers")));
        Assert.Contains("SQLServer:Database Replica", Strings(repeat.GetProperty("cells")));
        Assert.Contains("SQLServer:Database Mirroring", Strings(repeat.GetProperty("cells")));
    }

    [Fact]
    public void TheDesktopProtectionTile_SaysItemsAndDatabases()
    {
        var items = new[]
        {
            new DatabaseProtectionOverdue(DatabaseProtectionBands.KindFullBackup, "Sales", "overdue", TimeSpan.FromDays(9)),
            new DatabaseProtectionOverdue(DatabaseProtectionBands.KindCheckDb, "Sales", "never", null),
            new DatabaseProtectionOverdue(DatabaseProtectionBands.KindCheckDb, "Hr", "never", null),
        };
        Assert.Equal("3 items on 2 databases", DatabaseProtectionBands.ChipValue(items));
        Assert.Equal("1 item on 1 database", DatabaseProtectionBands.ChipValue(items.Take(1).ToList()));
        Assert.Null(DatabaseProtectionBands.ChipValue(Array.Empty<DatabaseProtectionOverdue>()));
    }

    [Fact]
    public void TheDesktopAlertGapColumn_NamesAlertsOnly()
    {
        Assert.Equal("", ViewerAgentAlertsText.GapWhich(new AgentAlertGap("missing_severity_alerts", "No alert for severity 21.", [], [21])));
        Assert.Equal("Sev 20, Sev 19", ViewerAgentAlertsText.GapWhich(new AgentAlertGap("alert_disabled", "An alert is disabled, so it cannot fire.", ["Sev 20", "Sev 19"], [])));
    }

    [Fact]
    public void TheCpuTile_NamesTheSettingAPostgresTargetLacks()
    {
        var chips = Run().GetProperty("cpuSources");
        Assert.Contains("Google resource name", chips.GetProperty("noGoogleName").GetString(), StringComparison.Ordinal);
        Assert.Contains("Azure resource id", chips.GetProperty("noAzureId").GetString(), StringComparison.Ordinal);
        Assert.Contains("Google", chips.GetProperty("google").GetString(), StringComparison.Ordinal);
        Assert.DoesNotContain("set the", chips.GetProperty("gap").GetString(), StringComparison.Ordinal);
    }

    // #8778: a server holding more workers than max worker threads with nothing waiting for one reads OK, with the worker
    // count over the ceiling under it, not a negative free count.
    [Fact]
    public void TheThreadsChip_OnAServerPastTheWorkerCeilingWithNothingWaiting_ReadsOkWithTheWorkerCount() =>
        Assert.Equal("ThreadsOK1,782 workers / 1,472 max", Run().GetProperty("workersPastCeiling").GetString());

    // #8778: a Warning band from 20 or more runnable tasks names them, as the Viewer's Threads value does, not OK on a yellow chip.
    [Fact]
    public void TheThreadsChip_OnAWarningFromRunnableTasks_ReadsTheRunnableCount() =>
        Assert.Equal("ThreadsWARN25 runnable100 workers / 512 max", Run().GetProperty("runnableWarning").GetString());

    // #7560: PostgreSQL has no memory-grant reading and no blocking count behind the fleet card, so those two tiles
    // show -- (as CPU and Threads do) instead of an OK and a 0 that read as measured. A SQL Server card keeps both.
    [Fact]
    public void ThePostgresCard_LeavesOutMemory_PrintsNotAvailableForBlocking_AndASqlServerCardKeepsItsReadings()
    {
        var engines = Run().GetProperty("engineChips");
        var pg = engines.GetProperty("postgres");
        Assert.False(pg.TryGetProperty("Memory", out _), "a PostgreSQL card has no Memory tile");
        Assert.StartsWith("Blocking--", pg.GetProperty("Blocking").GetString(), StringComparison.Ordinal);

        var sql = engines.GetProperty("sqlServer");
        Assert.StartsWith("MemoryOK", sql.GetProperty("Memory").GetString(), StringComparison.Ordinal);
        Assert.StartsWith("Blocking0", sql.GetProperty("Blocking").GetString(), StringComparison.Ordinal);
        Assert.StartsWith("Deadlocks0", sql.GetProperty("Deadlocks").GetString(), StringComparison.Ordinal);

        /* #12948: a 0 that nothing watched is a dash and says so. A reply without the fields (above) keeps its count. */
        var sqlUnwatched = engines.GetProperty("sqlNotWatched");
        Assert.Equal("Blocking--not measured in the past hour", sqlUnwatched.GetProperty("Blocking").GetString());
        Assert.Equal("Deadlocks--not measured in the past hour", sqlUnwatched.GetProperty("Deadlocks").GetString());
        Assert.Equal("Blocking--not measured in the past hour", engines.GetProperty("postgresStopped").GetProperty("Blocking").GetString());
        var pgUnwatched = engines.GetProperty("postgresNotWatched");
        Assert.Contains("not checked in the past hour", pgUnwatched.GetProperty("Blocking").GetString(), StringComparison.Ordinal);
        Assert.Equal("Deadlocks--not measured in the past hour", pgUnwatched.GetProperty("Deadlocks").GetString());
    }

    // #7616 / #7654: a PostgreSQL card prints the blocking captures it measured. A measured 0 reads 0, and -- is only for no capture in the window.
    [Fact]
    public void ThePostgresCard_PrintsItsBlockingCaptures_AndNotAvailableOnlyWhenNoCaptureRan()
    {
        var engines = Run().GetProperty("engineChips");
        Assert.StartsWith("Blocking2 captures", engines.GetProperty("postgresBlocking").GetProperty("Blocking").GetString(), StringComparison.Ordinal);
        Assert.StartsWith("Blocking0 captures", engines.GetProperty("postgresQuiet").GetProperty("Blocking").GetString(), StringComparison.Ordinal);
        var none = engines.GetProperty("postgresNoCapture").GetProperty("Blocking").GetString();
        Assert.StartsWith("Blocking--", none, StringComparison.Ordinal);
        Assert.Contains("not checked", none, StringComparison.Ordinal);

        /* Two captures is too few to band: the count shows, and the chip carries the service's reason. */
        var young = engines.GetProperty("postgresYoung").GetProperty("Blocking").GetString();
        Assert.StartsWith("Blocking2 captures", young, StringComparison.Ordinal);
        Assert.Contains("fewer than 3 captures in this window", young, StringComparison.Ordinal);
    }

    // #7616 / #3631: the fleet's Blocking (recent) total adds SQL Server waits and PostgreSQL captures, so the tile names the units the service sent.
    [Fact]
    public void TheBlockingTotalTile_NamesBothUnits_WhenTheServiceSendsThem()
    {
        var tile = Run().GetProperty("blockingTile");
        var both = tile.GetProperty("both").GetString();
        Assert.Contains("SQL Server blocked waits", both, StringComparison.Ordinal);
        Assert.Contains("PostgreSQL blocking captures", both, StringComparison.Ordinal);
        Assert.Equal(JsonValueKind.Null, tile.GetProperty("none").ValueKind);

        /* #12948: a total no card measured is a dash with no colour. A measured 0 stays 0. */
        string?[] Totals(string key) => tile.GetProperty("totals").GetProperty(key).EnumerateArray().Select(t => t.GetString()).ToArray();
        Assert.Equal(["0||", "0|warning|NOTE"], Totals("measured"));
        Assert.Equal(["--||No server has a measured blocking count for this window.", "--||No server has a measured deadlock count for this window. NOTE"], Totals("unmeasured"));
        Assert.Equal(["0||1 of 2 servers measured.", "0|warning|1 of 2 servers measured. NOTE"], Totals("partly"));
    }

    [Fact]
    public void TheAlertSetupTile_CountsTheGaps_AndAStatusWordHasOneCasing()
    {
        var r = Run();
        var setup = r.GetProperty("alertSetup");
        Assert.Equal("3 gaps", setup.GetProperty("gaps3").GetString());
        Assert.Equal("1 gap", setup.GetProperty("gaps1").GetString());
        Assert.Equal("OK", setup.GetProperty("ok").GetString());

        var chips = r.GetProperty("quietChips").EnumerateObject().Select(p => p.Name).ToArray();
        Assert.Contains("ThreadsOK", chips);
        Assert.Contains("MemoryOK", chips);

        var sweep = r.GetProperty("sweepTiles");
        Assert.Equal("OK", sweep.GetProperty("Verdict").GetString());
        Assert.Equal("Unavailable", sweep.GetProperty("Read").GetString());
    }

    /// <summary>#7660: the Skipped Cycles panel, drawn through the page's own fanout on the Collection Health tab of both products. The last skip's
    /// sentence is a strip under the tiles (never a tile) with its gap in the browser's zone, the Cause tile says the sentence's words for every cause
    /// the service names, and a server that skipped nothing draws no strip at all.</summary>
    [Fact]
    public void TheSkippedCyclesSentence_IsAStripUnderTheTiles_OnASkippingServerOnly()
    {
        var r = Run().GetProperty("skippedCycles");

        foreach (var site in new[] { "sql", "pg" })
        {
            var s = r.GetProperty(site);
            Assert.True(s.GetProperty("panel").GetBoolean(), site + ": the panel is on the tab");
            var tiles = s.GetProperty("tiles");
            Assert.False(tiles.TryGetProperty("Last message", out _), site + ": the sentence is not a tile");
            Assert.Equal("running jobs", tiles.GetProperty("Cause").GetString());
            var strip = Assert.Single(s.GetProperty("strips").EnumerateArray().Select(e => e.GetString()!).ToArray());
            Assert.Contains("Read OK: the check ran and found 1 skipped cycle", strip, StringComparison.Ordinal);
            Assert.Contains("was still running when the next one was due", strip, StringComparison.Ordinal);
            Assert.Contains("The gap ran from " + s.GetProperty("localGap").GetString() + " to ", strip, StringComparison.Ordinal);
            Assert.DoesNotContain(" UTC", strip, StringComparison.Ordinal);
            var order = s.GetProperty("order").EnumerateArray().Select(e => e.GetString()).ToArray();
            Assert.Equal(new[] { "stat", "stat", "stat", "stat", "stat", "stat", "strip" }, order);
        }

        foreach (var site in new[] { "healthy", "healthyPg" })
        {
            var s = r.GetProperty(site);
            Assert.True(s.GetProperty("panel").GetBoolean(), site + ": the panel is on the tab");
            Assert.Equal(0, s.GetProperty("strips").GetArrayLength());
            Assert.Equal("OK", s.GetProperty("tiles").GetProperty("Read").GetString());
        }

        Assert.Equal("scheduled analysis", r.GetProperty("analysis").GetProperty("tiles").GetProperty("Cause").GetString());
        Assert.Equal("none measured", r.GetProperty("unmeasured").GetProperty("tiles").GetProperty("Cause").GetString());
        foreach (var site in new[] { "measured", "measuredPg" })
        {
            var measured = r.GetProperty(site).GetProperty("tiles");
            Assert.Equal("collectors", measured.GetProperty("Cause").GetString());
            Assert.Equal("15.0 s", measured.GetProperty("Cause ran for").GetString());
        }

        Assert.Equal("waiting for a fleet collection slot", r.GetProperty("gate").GetProperty("tiles").GetProperty("Cause").GetString());
        Assert.Equal("memory launch guard", r.GetProperty("guard").GetProperty("tiles").GetProperty("Cause").GetString());
    }

    [Fact]
    public void TheRecommendationTiles_AreSentencesAcrossThePanel_NotStatTiles()
    {
        var r = Run().GetProperty("recommendations");
        foreach (var page in new[] { "scheduler", "planCache" })
        {
            var one = r.GetProperty(page);
            Assert.Single(one.GetProperty("sentences").EnumerateArray());
            Assert.DoesNotContain("Recommendation", Strings(one.GetProperty("tileLabels")));
        }
    }

    [Fact]
    public void ThePoolColumn_OfTheMemoryGrantsGrids_NamesThePool()
    {
        var pools = Run().GetProperty("pools");
        foreach (var grid in new[] { "grants", "semaphores", "semaphoreWindow" })
        {
            var cells = Strings(pools.GetProperty(grid));
            Assert.Contains("Internal pool", cells);
            Assert.Contains("Default pool", cells);
            Assert.Contains("Pool 7", cells);
            Assert.DoesNotContain("1", cells);
            Assert.DoesNotContain("2", cells);
        }
    }

    /// <summary>#7578: the Semaphore column of the Memory grids prints "Regular" and "Small query", not the bare 0 and 1.</summary>
    [Fact]
    public void TheSemaphoreColumn_NamesTheSemaphore()
    {
        var words = Run().GetProperty("semaphoreWords");
        var window = Strings(words.GetProperty("window"));
        Assert.Contains("Regular", window);
        Assert.Contains("Small query", window);
        Assert.Contains("5", window);
        var newest = Strings(words.GetProperty("newest"));
        Assert.Contains("Regular", newest);
        Assert.Contains("Small query", newest);
        // The Resource Semaphore read of the Memory tab's table (read-fields.js) names them too.
        var read = Strings(words.GetProperty("read"));
        Assert.Contains("Regular", read);
        Assert.Contains("Small query", read);
    }

    /// <summary>#5644 W9: the window grid shows the time of each peak beside the peak (waiters, then granted), under names that say which peak.</summary>
    [Fact]
    public void TheMemoryGrantWindow_ShowsTheTimeOfEachPeakBesideThePeak()
    {
        var headers = Run().GetProperty("windowCellClasses").EnumerateObject().Select(p => p.Name).ToList();
        Assert.Equal(headers.IndexOf("Peak waiters") + 1, headers.IndexOf("Peak waiters at"));
        Assert.Equal(headers.IndexOf("Peak granted") + 1, headers.IndexOf("Peak granted at"));
        Assert.DoesNotContain("Peak at", headers);
    }

    /// <summary>#7578: the date-time columns of Resource Semaphore Pressure wrap with the narrow flow-cell floor, so First and Last are not pushed past the panel.</summary>
    [Fact]
    public void TheSemaphorePressureGrid_WrapsItsDateTimeColumns()
    {
        var classes = Run().GetProperty("windowCellClasses");
        foreach (var header in new[] { "Peak waiters at", "Peak granted at", "First", "Last" })
        {
            var cls = classes.GetProperty(header).GetString()!.Split(' ');
            Assert.Contains("wrap", cls);
            Assert.Contains("flow-cell", cls);
            Assert.Contains("flow-tight", cls);
        }
        // #7578: every header wraps at its spaces, so twelve columns fit the 948 px panel of a 1280 px window (a header of nowrap text kept the grid at 1389 px).
        var headers = Run().GetProperty("windowHeaderClasses");
        foreach (var header in headers.EnumerateObject())
            Assert.Contains("wrap-head", header.Value.GetString()!.Split(' '));
        // Choosing a sort rewrites every header's class name, and the rewrite keeps the wrapping header.
        Assert.Equal("ascending", Run().GetProperty("sortedState").GetString());
        foreach (var header in Run().GetProperty("windowHeaderClassesAfterSort").EnumerateObject())
            Assert.Contains("wrap-head", header.Value.GetString()!.Split(' '));
        // A number column keeps its single line.
        Assert.DoesNotContain("wrap", classes.GetProperty("Snapshots").GetString()!.Split(' '));
    }

    /// <summary>#7578: the File I/O Stats latency columns carry their unit, as the charts on the same tab do.</summary>
    [Fact]
    public void TheFileIoLatencyColumns_NameTheirUnit()
    {
        var headers = Strings(Run().GetProperty("fileIoHeaders"));
        Assert.Contains("Read latency (ms)", headers);
        Assert.Contains("Write latency (ms)", headers);
    }

    /// <summary>#7578: a quiet server's null Runnable % is a real answer (no other request was running), so the tile prints 0.0, not a dash, and says what the figure is.</summary>
    [Fact]
    public void TheRunnableTile_PrintsZeroForANullShare_AndExplainsTheFigure()
    {
        var runnable = Run().GetProperty("runnable");
        /* #7729: a whole number prints without the decimal, so the null share reads 0. */
        Assert.Equal("0", runnable.GetProperty("nullPercent").GetString()!);
        Assert.NotEqual("—", runnable.GetProperty("value").GetString());
        Assert.Contains("no other request was running", Strings(runnable.GetProperty("tooltip")).Single(), StringComparison.Ordinal);
    }

    [Fact]
    public void ThePlatformColumn_IsDroppedWhenNoRowNamesAPlatform_AndKeptWhenOneDoes()
    {
        var p = Run().GetProperty("platform");
        Assert.DoesNotContain("Platform", Strings(p.GetProperty("boxed")));
        Assert.Contains("Platform", Strings(p.GetProperty("managed")));
        Assert.Contains("platform managed", Strings(p.GetProperty("managedCells")));
    }

    /// <summary>#8532: a fleet card that counted a deadlock never shows a zero rate beside the count. One deadlock in a
    /// day is 0.04/hr, which one decimal place writes as "0.0"; the tile says "&lt;0.1" there, the desktop cards' rule. A
    /// rate one decimal place can write is the rounded number, and no deadlocks over a measured window still read "0.0".</summary>
    [Fact]
    public void TheDeadlocksTile_SaysLessThanATenth_WhenAPositiveRateRoundsToZero()
    {
        var rates = Run().GetProperty("deadlockRates");
        Assert.Equal("<0.1/hr", rates.GetProperty("one").GetString());
        Assert.Equal("0.1/hr", rates.GetProperty("two").GetString());
        Assert.Equal("0.0/hr", rates.GetProperty("none").GetString());
        Assert.Equal("50.0/hr", rates.GetProperty("busy").GetString());
    }

    [Fact]
    public void TheBlockingAndDeadlocksTiles_NameTheWindowTheReplyCovered_EvenWithNoEvents()
    {
        var w = Run().GetProperty("windowChips");
        foreach (var tile in new[] { "Blocking", "Deadlocks" })
        {
            var hourQuiet = w.GetProperty("hour").GetProperty("quiet").GetProperty(tile).GetString();
            var dayQuiet = w.GetProperty("day").GetProperty("quiet").GetProperty(tile).GetString();
            Assert.False(string.IsNullOrWhiteSpace(hourQuiet), tile + " with no events carries no detail, so nothing says what window it counts");
            Assert.NotEqual(hourQuiet, dayQuiet);

            // The window is read from the reply, and the figures the tile already showed stay after it.
            foreach (var span in new[] { "hour", "day" })
            {
                var quiet = w.GetProperty(span).GetProperty("quiet").GetProperty(tile).GetString()!;
                var busy = w.GetProperty(span).GetProperty("busy").GetProperty(tile).GetString()!;
                Assert.StartsWith(quiet, busy, StringComparison.Ordinal);
                Assert.True(busy.Length > quiet.Length, tile + " lost its figures when it named the window");
            }

            // A reply that carries no window leaves the tile as it was: no detail on a quiet card.
            Assert.Equal(JsonValueKind.Null, w.GetProperty("noWindow").GetProperty(tile).ValueKind);
        }
    }

    [Fact]
    public void TheUnrateableRowsColumn_IsDroppedWhenEveryRowIsZero_AndKeptWhenOneSampleIsLeftOut()
    {
        var u = Run().GetProperty("unrateable");
        Assert.DoesNotContain("Unrateable Rows", Strings(u.GetProperty("allZero")));
        Assert.Contains("Unrateable Rows", Strings(u.GetProperty("someSamples")));
    }

    [Fact]
    public void TheDesktopAlertSetupWord_IsOkOrTheGapCount()
    {
        AgentAlertGap Gap(string m) => new("missing_severity_alerts", m, [], [21]);
        Assert.Equal("OK", ViewerAgentAlertsText.SetupWord(new AgentAlertInstanceStatus("ok", [])));
        Assert.Equal("1 gap", ViewerAgentAlertsText.SetupWord(new AgentAlertInstanceStatus("gaps", [Gap("a")])));
        Assert.Equal("3 gaps", ViewerAgentAlertsText.SetupWord(new AgentAlertInstanceStatus("gaps", [Gap("a"), Gap("b"), Gap("c")])));
    }
}
