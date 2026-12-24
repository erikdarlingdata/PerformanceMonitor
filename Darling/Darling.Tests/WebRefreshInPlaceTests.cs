/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #6933: the auto-refresh keeps what is on screen. The shipped Fleet page and server page (with the real panel renderer) run under
/// Node (<c>web-refresh-in-place-harness.mjs</c>) against a fake DOM and a fetch the scenario holds open. A poll keeps the existing
/// elements and shows no loading strip while its read is outstanding, a failed poll read keeps the old content and shows the error,
/// and the reader's own navigation still draws fresh. Skipped when Node is not installed.
/// </summary>
public sealed class WebRefreshInPlaceTests
{
    private static bool TryRun(string scenario, out JsonElement result)
    {
        result = default;
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-refresh-in-place-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(scenario);

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page script cannot be run.");
            return false;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(30000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the refresh-in-place harness did not finish in 30 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the refresh-in-place harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            result = doc.RootElement.Clone();
            return true;
        }
    }

    [Fact]
    public void FleetPoll_KeepsThePageOnScreenWhileItsReadRuns_ThenSwapsTheNewOneIn()
    {
        if (!TryRun("fleetPoll", out var r)) return;
        Assert.True(r.GetProperty("sameHeadWhileReading").GetBoolean());
        Assert.True(r.GetProperty("textUnchangedWhileReading").GetBoolean());
        Assert.Equal(0, r.GetProperty("loadingWhileReading").GetInt32());
        Assert.True(r.GetProperty("swapped").GetBoolean());
        Assert.Equal(0, r.GetProperty("loadingAfter").GetInt32());
        Assert.True(r.GetProperty("hasServerAfter").GetBoolean());
    }

    [Fact]
    public void FleetPoll_WhoseReadFails_KeepsTheOldPageAndShowsTheError_UntilTheNextPollSucceeds()
    {
        if (!TryRun("fleetPollFails", out var r)) return;
        Assert.True(r.GetProperty("sameHead").GetBoolean());
        Assert.True(r.GetProperty("hasServer").GetBoolean());
        Assert.Equal(0, r.GetProperty("loading").GetInt32());
        var error = Assert.Single(r.GetProperty("errors").EnumerateArray().Select(e => e.GetString()!));
        Assert.Contains("fleet down", error);
        Assert.Equal(0, r.GetProperty("errorsAfterRecovery").GetInt32());
    }

    [Fact]
    public void FleetNavigation_StillDrawsFresh_WithTheLoadingStrip()
    {
        if (!TryRun("fleetNavigation", out var r)) return;
        Assert.Equal(1, r.GetProperty("loadingWhileReading").GetInt32());
        Assert.False(r.GetProperty("hasServerWhileReading").GetBoolean());
        Assert.Equal(0, r.GetProperty("loadingAfter").GetInt32());
    }

    [Fact]
    public void ServerPoll_KeepsEachPanelsElementAndContent_ThenFillsItInPlace()
    {
        if (!TryRun("serverPoll", out var r)) return;
        Assert.True(r.GetProperty("sameGrid").GetBoolean());
        Assert.True(r.GetProperty("samePanel").GetBoolean());
        Assert.Equal(0, r.GetProperty("loadingWhileReading").GetInt32());
        Assert.Contains("value-1", r.GetProperty("textWhileReading").GetString());
        Assert.True(r.GetProperty("samePanelAfter").GetBoolean());
        Assert.Equal(1, r.GetProperty("panelCount").GetInt32());
        Assert.Contains("value-2", r.GetProperty("textAfter").GetString());
        Assert.Equal(0, r.GetProperty("loadingAfter").GetInt32());
    }

    [Fact]
    public void ServerPoll_WhosePanelReadFails_KeepsTheOldContentAndShowsTheError_UntilTheNextPollSucceeds()
    {
        if (!TryRun("serverPollFails", out var r)) return;
        Assert.True(r.GetProperty("samePanel").GetBoolean());
        Assert.True(r.GetProperty("stillShowsOld").GetBoolean());
        Assert.Equal(0, r.GetProperty("loading").GetInt32());
        var error = Assert.Single(r.GetProperty("errors").EnumerateArray().Select(e => e.GetString()!));
        Assert.Contains("read down", error);
        Assert.Equal(0, r.GetProperty("errorsAfterRecovery").GetInt32());
        Assert.Contains("value-3", r.GetProperty("textAfterRecovery").GetString());
    }

    [Fact]
    public void ServerPoll_WithAHiddenPanelThatKeepsItsLoadingStrip_StillRefreshesTheOtherPanels()
    {
        if (!TryRun("hiddenPanelPoll", out var r)) return;
        Assert.True(r.GetProperty("sameShown").GetBoolean());
        Assert.True(r.GetProperty("sameHidden").GetBoolean());
        Assert.Contains("new", r.GetProperty("textAfter").GetString());
    }

    [Fact]
    public void LoadingPanel_HoldsTheHeightOfItsViz_AndDropsItWhenItDraws()
    {
        // #11848 part B: a loading panel reserves its viz's height so the panels below it do not move as each lands.
        if (!TryRun("loadingHeight", out var r)) return;
        var loading = r.GetProperty("loading").EnumerateArray().Select(e => e.GetString()!).ToArray();
        Assert.Equal(new[] { "panel-body loading-line", "panel-body loading-stat", "panel-body loading-table", "panel-body loading-bandlist", "panel-body" }, loading);
        Assert.All(r.GetProperty("stillLoading").EnumerateArray(), e => Assert.Equal(0, e.GetInt32()));
        Assert.All(r.GetProperty("drawn").EnumerateArray(), e => Assert.Equal("panel-body", e.GetString()));
        Assert.Equal("panel-body loading-line", r.GetProperty("failedLoading").GetString());
        Assert.Equal("panel-body", r.GetProperty("failedAfter").GetString());
    }

    [Fact]
    public void TrendPanel_HoldsItsDrawnHeight_AndAnEmptyOneKeepsItWhenAskedTo()
    {
        // #11930: the Queries tab's charts reserve plot, legend and note line, and an empty or failed one that opts in keeps the box.
        if (!TryRun("holdHeight", out var r)) return;
        Assert.Equal("panel-body loading-line loading-note", r.GetProperty("loadingNote").GetString());
        Assert.Equal("panel-body loading-line", r.GetProperty("loadingPlain").GetString());
        // an empty answer: held for the three that ask (two trends, one table), dropped for the two that do not
        var held = r.GetProperty("emptyEnvelope").EnumerateArray().Select(e => e.GetString()).ToArray();
        Assert.Equal(new[] { "panel-body hold-line hold-note", "panel-body", "panel-body hold-line", "panel-body hold-table", "panel-body" }, held);
        // a trend that comes back as data with no points draws its own empty line, and is held the same way
        var emptyLine = r.GetProperty("emptyLine").EnumerateArray().Select(e => e.GetString()).ToArray();
        Assert.Equal(new[] { "panel-body hold-line hold-note", "panel-body" }, emptyLine);
        Assert.Equal("panel-body hold-line hold-note", r.GetProperty("failedHeld").GetString());
    }

    [Fact]
    public void ActiveQueries_WhileItsSnapshotListIsRead_HoldsAPlaceholderCardNotALoadingLine()
    {
        // #11930: the card that replaces the loading line is much taller than it, so the slot holds a card of the grid's reserved size.
        if (!TryRun("activeQueriesPlaceholder", out var r)) return;
        Assert.True(r.GetProperty("firstChildIsPlaceholder").GetBoolean());
        Assert.Equal(0, r.GetProperty("loadingLinesBefore").GetInt32());
        Assert.Equal(1, r.GetProperty("plainHasLoadingLine").GetInt32());
        Assert.True(r.GetProperty("replacedByGrid").GetBoolean());
    }

    [Fact]
    public void QueriesTab_LazyPlaceholders_HoldWhatTheirPanelsShellHolds()
    {
        // #11930: the Queries tab shows a lazyPanels placeholder first, so each placeholder must be as tall as the shell the panel draws
        // when it comes near: the same loading class (the viz height and a trend's note line), and Active Queries' picker row.
        if (!TryRun("queriesLazyShells", out var r)) return;
        Assert.Equal(0, r.GetProperty("stillPlaceholders").GetInt32());
        var panels = r.GetProperty("panels").EnumerateArray().ToArray();
        Assert.Equal(5, panels.Length);
        foreach (var p in panels)
        {
            var title = p.GetProperty("title").GetString();
            var placeholder = p.GetProperty("placeholder");
            var realized = p.GetProperty("realized");
            Assert.True(placeholder.GetProperty("body").GetString() == realized.GetProperty("body").GetString(),
                title + ": placeholder body '" + placeholder.GetProperty("body").GetString() + "' but the panel's is '" + realized.GetProperty("body").GetString() + "'");
            Assert.Equal(realized.GetProperty("picker").GetBoolean(), placeholder.GetProperty("picker").GetBoolean());
        }
        // Active Queries' card and the Top Queries card (#12019: its ranking picker) draw a picker row under their title; the three charts draw none
        Assert.True(panels[0].GetProperty("placeholder").GetProperty("picker").GetBoolean());
        Assert.True(panels[4].GetProperty("placeholder").GetProperty("picker").GetBoolean());
        Assert.All(panels.Skip(1).Take(3), p => Assert.False(p.GetProperty("placeholder").GetProperty("picker").GetBoolean()));
    }

    [Fact]
    public void QueriesTab_LowerPanels_HoldARankedGridOrHeatmapHeightWhileLoading_AndOnlyTheHeatmapKeepsItWhenEmpty()
    {
        // #11981: Query Store Clutter, Query Heatmap, Long Query Completions and Plan Corrections started at the 10 rem table box and grew when their data landed.
        if (!TryRun("queriesLowerPanelHeights", out var r)) return;
        var panels = r.GetProperty("panels").EnumerateArray().ToDictionary(p => p.GetProperty("title").GetString()!);
        Assert.Equal(4, panels.Count);
        var expected = new Dictionary<string, string>
        {
            ["Query Store Clutter"] = "panel-body loading-grid",
            ["Query Heatmap"] = "panel-body loading-heatmap",
            ["Long Query Completions"] = "panel-body loading-grid",
            ["Plan Corrections"] = "panel-body loading-grid",
        };
        foreach (var (title, cls) in expected)
        {
            Assert.Equal(cls, panels[title].GetProperty("placeholder").GetProperty("body").GetString());
            Assert.Equal(cls, panels[title].GetProperty("realized").GetProperty("body").GetString());
        }
        // the two cards with a picker row under their title reserve it on the placeholder
        Assert.True(panels["Query Heatmap"].GetProperty("placeholder").GetProperty("reserve").GetBoolean());
        Assert.True(panels["Long Query Completions"].GetProperty("placeholder").GetProperty("reserve").GetBoolean());
        Assert.False(panels["Query Store Clutter"].GetProperty("placeholder").GetProperty("reserve").GetBoolean());
        Assert.False(panels["Plan Corrections"].GetProperty("placeholder").GetProperty("reserve").GetBoolean());
        // an empty answer: the heatmap keeps its box, the tables drop theirs
        var after = r.GetProperty("afterEmpty").EnumerateArray().ToDictionary(p => p.GetProperty("title").GetString()!, p => p.GetProperty("body").GetString());
        Assert.Equal("panel-body hold-heatmap", after["Query Heatmap"]);
        Assert.Equal("panel-body", after["Query Store Clutter"]);
        Assert.Equal("panel-body", after["Long Query Completions"]);
        Assert.Equal("panel-body", after["Plan Corrections"]);
    }

    [Fact]
    public void ServerPage_FirstOpen_TheCardArrivingLeavesTheTabNoteNodeWhereItWas()
    {
        // #11981: the card's arrival drew the same note again as a new node, and the grid under it moved.
        if (!TryRun("tabNoteKeptForCard", out var r)) return;
        Assert.Equal("This tab reads only part of the range.", r.GetProperty("noteBeforeText").GetString());
        Assert.True(r.GetProperty("sameNode").GetBoolean());
        Assert.True(r.GetProperty("stillOnPage").GetBoolean());
    }

    [Fact]
    public void QueriesTab_FirstOpen_AHeldQueryStoreReadDoesNotHoldBackTheHeatmapOrPlanCorrectionsReads()
    {
        // #11970: with clutter and regressions still out, the heatmap's and the plan corrections' panels (both in view) sent no read until one ended.
        if (!TryRun("queriesFirstOpenReads", out var r)) return;
        var reads = r.GetProperty("reads").EnumerateArray().Select(x => x.GetString()).ToArray();
        Assert.Contains("get_query_store_clutter", reads);
        Assert.Contains("get_query_store_regressions", reads);
        Assert.Contains("get_query_heatmap", reads);
        Assert.Contains("get_plan_corrections", reads);
    }

    [Fact]
    public void ServerPage_FirstOpen_DrawsTheTabBarBeforeTheFleetCardArrives_AndTheCardLeavesItAsItWas()
    {
        // #11969: the strip showed a one-row loading slot until the slowest fleet roll-up landed, then grew to its two rows and moved the panels.
        if (!TryRun("subtabStripBeforeCard", out var r)) return;
        var before = r.GetProperty("before");
        var after = r.GetProperty("after");
        Assert.Equal(1, before.GetProperty("bars").GetInt32());
        Assert.Equal(0, before.GetProperty("loading").GetInt32());
        Assert.Equal(before.GetProperty("slotClass").GetString(), after.GetProperty("slotClass").GetString());
        Assert.Equal(before.GetProperty("tabs").GetRawText(), after.GetProperty("tabs").GetRawText());
        Assert.Equal(1, after.GetProperty("bars").GetInt32());
    }

    [Fact]
    public void ServerPage_AnotherServerOpenedBeforeTheFirstOnesCard_NeverDrawsTheFirstOnesPanels()
    {
        if (!TryRun("secondServerBeforeFirstCard", out var r)) return;
        Assert.Contains(r.GetProperty("sentBefore").EnumerateArray(), u => u.GetString()!.Contains("server=SRV2", System.StringComparison.Ordinal));
        Assert.DoesNotContain(r.GetProperty("sentAfter").EnumerateArray(), u => u.GetString()!.Contains("server=SRV1", System.StringComparison.Ordinal));
    }

    [Fact]
    public void ServerPage_BeforeTheCardArrives_HoldsTheTabBarSlotAndTheNoteOfATabThatAlwaysHasOne()
    {
        // #11930: the tab bar appeared 0.7 s after the panels and pushed the grid down.
        if (!TryRun("subtabSlot", out var r)) return;
        Assert.True(r.GetProperty("queriesHasNote").GetBoolean());
        Assert.False(r.GetProperty("overviewHasNote").GetBoolean());
        Assert.False(r.GetProperty("unknownHasNote").GetBoolean());
        Assert.False(r.GetProperty("mixedHasNote").GetBoolean());
        Assert.Equal("subtabs-slot with-note", r.GetProperty("notedSlot").GetString());
        Assert.Equal("subtabs-slot", r.GetProperty("plainSlot").GetString());
    }

    [Fact]
    public void ServerPoll_PanelsThatSettleInOneFrame_SwapInOneBatchWithOneLayout()
    {
        // #11848 part C: three panels answer together, so the page lays out once (keepScroll's forced layout), at the frame, not three times.
        if (!TryRun("batchedSwap", out var r)) return;
        Assert.All(r.GetProperty("liveText").EnumerateArray(), e => Assert.Contains("value-1", e.GetString()));
        Assert.All(r.GetProperty("textBeforeFrame").EnumerateArray(), e => Assert.Contains("value-1", e.GetString()));
        Assert.Equal(0, r.GetProperty("layoutsBeforeFrame").GetInt32());
        Assert.Equal(1, r.GetProperty("framesRequested").GetInt32());
        Assert.All(r.GetProperty("textAfterFrame").EnumerateArray(), e => Assert.Contains("value-2", e.GetString()));
        Assert.Equal(1, r.GetProperty("layoutsAfterFrame").GetInt32());
        Assert.True(r.GetProperty("sameElements").GetBoolean());
        // a pass cancelled before its frame paints nothing and lays out nothing
        Assert.All(r.GetProperty("textAfterCancelled").EnumerateArray(), e => Assert.Contains("value-2", e.GetString()));
        Assert.Equal(0, r.GetProperty("layoutsForCancelled").GetInt32());
    }

    [Fact]
    public void WholeGridSwap_WhoseLastPanelToAnswerHidesItself_StillLands()
    {
        // #7934: hiding a panel changes its attributes only, so the swap's watcher must see attribute changes as well as children.
        if (!TryRun("hiddenLastPanelSwap", out var r)) return;
        Assert.False(r.GetProperty("swappedBeforeHide").GetBoolean());
        Assert.Equal(1, r.GetProperty("doneRuns").GetInt32());
        Assert.True(r.GetProperty("swapped").GetBoolean(), "the grid was not swapped in after the last panel hid itself");
        Assert.Contains("new", r.GetProperty("textAfter").GetString());
    }

    [Fact]
    public void ServerPoll_OfAGridWithALoneHalfWidthPanel_RefreshesPanelsInPlace_AndKeepsTheSoloMark()
    {
        // #7534: span-solo sits on the live panel only, so it must not make the poll fall back to a whole-grid swap or be dropped by it.
        if (!TryRun("soloPanelPoll", out var r)) return;
        Assert.True(r.GetProperty("markedBefore").GetBoolean());
        Assert.True(r.GetProperty("sameWide").GetBoolean());
        Assert.True(r.GetProperty("sameLone").GetBoolean());
        Assert.Contains("new", r.GetProperty("loneText").GetString());
        Assert.Equal("panel card span-solo", r.GetProperty("loneClass").GetString());
        Assert.Equal("panel card span-2", r.GetProperty("wideClass").GetString());
    }

    [Fact]
    public void ServerNavigation_StillDrawsAFreshGrid_WithLoadingStrips()
    {
        if (!TryRun("serverNavigation", out var r)) return;
        Assert.False(r.GetProperty("samePanel").GetBoolean());
        Assert.Equal(1, r.GetProperty("loadingWhileReading").GetInt32());
        Assert.Equal(0, r.GetProperty("loadingAfter").GetInt32());
    }

    [Fact]
    public void FleetPoll_ThatLandsAfterTheReaderLeft_DrawsNothingOverTheNewPage()
    {
        if (!TryRun("fleetPollAfterNavigation", out var r)) return;
        Assert.True(r.GetProperty("onlyOtherPage").GetBoolean());
        Assert.False(r.GetProperty("hasServer").GetBoolean());
    }

    [Fact]
    public void ServerPoll_WhoseCardFlipsTheServerOffline_RepaintsThePanelsInPlace()
    {
        if (!TryRun("serverPollOfflineFlip", out var r)) return;
        Assert.True(r.GetProperty("samePanelWhileReading").GetBoolean());
        Assert.Equal(0, r.GetProperty("loadingWhileReading").GetInt32());
        Assert.Contains("value-1", r.GetProperty("textWhileReading").GetString());
        Assert.True(r.GetProperty("samePanelAfter").GetBoolean());
        Assert.Contains("value-2", r.GetProperty("textAfter").GetString());
        Assert.Equal(0, r.GetProperty("loadingAfter").GetInt32());
    }

    [Fact]
    public void WholeGridSwap_StartedBeforeTheGridWasRedrawn_DoesNotLandOverTheNewPanels()
    {
        if (!TryRun("staleGridSwap", out var r)) return;
        Assert.True(r.GetProperty("keepsNewScope").GetBoolean());
        Assert.Contains("new-scope", r.GetProperty("text").GetString());
        Assert.True(r.GetProperty("swapsWhenUnchanged").GetBoolean());
    }

    [Fact]
    public void SavedViewPoll_WhosePanelIsRefusedBusy_KeepsTheOldDataAndHoldsThePageUntilTheSecondAnswer()
    {
        // #7942: the Retry-After wait is neither a loading strip nor a counted read, so without this the notice replaced the data and the
        // page was stamped updated while the panel's second read had not run.
        if (!TryRun("busyRetryPoll", out var r)) return;
        Assert.Contains("value-1", r.GetProperty("firstText").GetString());
        Assert.True(r.GetProperty("samePanel").GetBoolean());
        var duringWait = r.GetProperty("textDuringWait").GetString()!;
        Assert.Contains("value-1", duringWait);
        Assert.DoesNotContain("Retrying", duringWait);
        Assert.True(r.GetProperty("inFlightDuringWait").GetBoolean(), "the Retry-After wait did not count as a read of the page");
        Assert.Contains("value-2", r.GetProperty("textAfter").GetString());
        Assert.False(r.GetProperty("inFlightAfter").GetBoolean());
        Assert.Equal(0, r.GetProperty("loadingAfter").GetInt32());
        Assert.Equal(3, r.GetProperty("readCalls").GetInt32());
    }

    private static string[] Strings(JsonElement e) => e.EnumerateArray().Select(x => x.GetString()!).ToArray();

    [Fact]
    public void LoadingStatPanel_DrawsAsManyTilesAsTheLoadedOne_InTheSameGridColumns()
    {
        // #12569: a loading stat panel draws its tiles where the answer draws them, so the panels below it do not move when the answer lands.
        if (!TryRun("statLoadingTiles", out var r)) return;
        var loading = r.GetProperty("loading");
        var loaded = r.GetProperty("loaded");
        var tiles = Strings(loaded.GetProperty("labels"));
        Assert.NotEmpty(tiles);
        Assert.Equal(tiles, Strings(loading.GetProperty("labels")));
        // a stat with no value keeps its tile, one that needs a value the page knows or is a page-cut flag has none, in both states
        Assert.Contains("Absent value", tiles);
        Assert.DoesNotContain("Needs the engine", tiles);
        Assert.DoesNotContain("Page cut", tiles);
        Assert.NotNull(loading.GetProperty("columns").GetString());
        Assert.Equal(loaded.GetProperty("columns").GetString(), loading.GetProperty("columns").GetString());
        Assert.Equal(1, loading.GetProperty("loading").GetInt32());
        Assert.Equal("panel-body loading-stat", loading.GetProperty("body").GetString());
        // the loaded panel is a plain body with no loading element left
        Assert.Equal(0, loaded.GetProperty("loading").GetInt32());
        Assert.Equal("panel-body", loaded.GetProperty("body").GetString());
    }

    [Fact]
    public void ServerPropertiesPanel_WhileLoading_HoldsTheTilesTheAnswerDraws_AndAnAbsentFigureKeepsItsTile()
    {
        // #12569: the Overview's Server Properties tiles keep their widths and rows when the answer arrives.
        if (!TryRun("serverPropertiesTiles", out var r)) return;
        var loading = r.GetProperty("loading");
        var loaded = r.GetProperty("loaded");
        var tiles = Strings(loaded.GetProperty("labels"));
        Assert.NotEmpty(tiles);
        Assert.Equal(tiles, Strings(loading.GetProperty("labels")));
        Assert.NotNull(loading.GetProperty("columns").GetString());
        Assert.Equal(loaded.GetProperty("columns").GetString(), loading.GetProperty("columns").GetString());
        Assert.Equal("panel-body loading-stat", loading.GetProperty("body").GetString());
        Assert.Equal("panel-body", loaded.GetProperty("body").GetString());
        // the loaded tiles show the answer's figures, and an answer with the socket count absent has the same tiles with a dash in that one
        var values = Strings(loaded.GetProperty("values"));
        Assert.Contains("17.0.1", values);
        Assert.Contains("Developer", values);
        var absent = r.GetProperty("loadedWithAbsent");
        Assert.Equal(tiles, Strings(absent.GetProperty("labels")));
        Assert.Equal(loaded.GetProperty("columns").GetString(), absent.GetProperty("columns").GetString());
        var socket = System.Array.IndexOf(tiles, "Sockets");
        Assert.True(socket >= 0, "the Sockets tile is missing");
        Assert.NotEqual(values[socket], Strings(absent.GetProperty("values"))[socket]);
        // an Azure SQL Database (engine edition 5) draws the tiles its answer draws, not the SQL Server set, and a page that knows no edition draws the SQL Server set
        var azureLoaded = r.GetProperty("azureLoaded");
        var azureTiles = Strings(azureLoaded.GetProperty("labels"));
        Assert.Contains("vCores", azureTiles);
        Assert.DoesNotContain("Sockets", azureTiles);
        Assert.Equal(azureTiles, Strings(r.GetProperty("azureLoading").GetProperty("labels")));
        Assert.Equal(azureLoaded.GetProperty("columns").GetString(), r.GetProperty("azureLoading").GetProperty("columns").GetString());
        var noCard = r.GetProperty("noCardLoading");
        Assert.Equal(tiles, Strings(noCard.GetProperty("labels")));
        Assert.Equal(loaded.GetProperty("columns").GetString(), noCard.GetProperty("columns").GetString());
        Assert.Equal("panel-body loading-stat", noCard.GetProperty("body").GetString());
    }

    [Fact]
    public void StatPanelWhoseTilesTheAnswerDecides_KeepsTheLoadingStrip()
    {
        // #12569: a sentence, a drop-when-empty stat and a stat that needs a value the page does not know have no blank tile to draw, so the panel keeps its strip.
        if (!TryRun("statLoadingStrips", out var r)) return;
        foreach (var name in new[] { "sentence", "hideWhenEmpty", "unknownEngine" })
        {
            var p = r.GetProperty(name);
            Assert.Equal(0, p.GetProperty("tiles").GetInt32());
            Assert.Equal(1, p.GetProperty("loading").GetInt32());
            Assert.Equal("panel-body loading-stat", p.GetProperty("body").GetString());
        }
    }

    [Fact]
    public void OverviewTab_WhileLoading_HoldsTheTimelineAndFindingsHeights_AndTheStatPanelsKeepTheirs()
    {
        // #12569: the timeline's five strips and the findings grid hold a height near the one they draw, so the panels below do not move down as they land.
        if (!TryRun("overviewNeighbourHeights", out var r)) return;
        Assert.Equal("panel-body loading-strips", r.GetProperty("timeline").GetString());
        Assert.Equal("panel-body loading-grid", r.GetProperty("findings").GetString());
        Assert.Equal("panel-body loading-table", r.GetProperty("pgFindings").GetString());
        Assert.Equal("panel-body loading-stat", r.GetProperty("overview").GetString());
        Assert.Equal("panel-body loading-stat", r.GetProperty("properties").GetString());
    }
}
