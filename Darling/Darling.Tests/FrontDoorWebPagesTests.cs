/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #6840: the web pages of the front door, from the shipped scripts run under Node (<c>web-front-door-harness.mjs</c>)
/// against a fake DOM and a recording fetch. Skipped when Node is not installed. The facts: without a front door every request
/// and link is what it was before (no header, no prefix); with one, every API helper and the two pages that call fetch
/// themselves name the picked store; the store rides in the address and comes back off it; a server name more than one store
/// has gets the front door's answer and a choice; and the fleet page draws a section per store, one failing store showing its
/// own error while the others draw.
/// </summary>
public sealed class FrontDoorWebPagesTests
{
    private static JsonElement Run(string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-front-door-harness.mjs"));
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
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(30000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the front door web harness did not finish in 30 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the front door web harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    private static string?[] Stores(JsonElement r) =>
        r.GetProperty("calls").EnumerateArray()
            .Select(c => c.GetProperty("store").ValueKind == JsonValueKind.Null ? null : c.GetProperty("store").GetString()).ToArray();

    [Fact]
    public void WithoutAFrontDoor_NoRequestCarriesAStoreAndEveryRequestKeepsItsShape()
    {
        var r = Run("plain");
        Assert.False(r.GetProperty("frontDoor").GetBoolean());
        Assert.Equal(JsonValueKind.Null, r.GetProperty("store").ValueKind);
        Assert.Equal("#/server/x", r.GetProperty("link").GetString());

        var calls = r.GetProperty("calls").EnumerateArray().ToArray();
        // apiGet, apiGetJoined, apiGetFleet, apiSend, apiWrite, apiSendRead, mute-rules send, known-patterns send
        Assert.Equal(8, calls.Length);
        foreach (var c in calls)
        {
            var names = c.GetProperty("headers").EnumerateObject().Select(p => p.Name).OrderBy(n => n).ToArray();
            Assert.DoesNotContain("X-Darling-Store", names);
            Assert.True(names.SequenceEqual(new[] { "Accept" }) || names.SequenceEqual(new[] { "Accept", "Content-Type" }), string.Join(",", names));
        }

        // reads send exactly {headers, signal}; writes exactly {body, headers, method}, as before
        foreach (var c in calls.Take(3))
            Assert.Equal(new[] { "headers", "signal" }, c.GetProperty("initKeys").EnumerateArray().Select(k => k.GetString()).ToArray());
        foreach (var c in calls.Skip(3))
            Assert.Equal(new[] { "body", "headers", "method" }, c.GetProperty("initKeys").EnumerateArray().Select(k => k.GetString()).ToArray());
    }

    [Fact]
    public void WithAFrontDoor_EveryHelperAndBothRawFetchPagesNameTheStore()
    {
        var r = Run("headers");
        var calls = r.GetProperty("calls").EnumerateArray().ToArray();
        Assert.Equal(
            new[] { "/api/a", "/api/read/b", "/api/fleet", "/api/c", "/api/d", "/api/e", "/api/mute-rules", "/api/known-patterns", "/api/fleet" },
            calls.Select(c => c.GetProperty("url").GetString()).ToArray());
        // the last read asked for another store's fleet by name, the rest use the picked one
        Assert.Equal(Enumerable.Repeat("use1", 8).Append("use2").ToArray(), Stores(r));
    }

    [Fact]
    public void WithAFrontDoorButNoStorePicked_NoHeaderIsSent()
    {
        Assert.All(Stores(Run("noStore")), s => Assert.Null(s));
    }

    [Fact]
    public void ASharedRead_IsSharedOnlyWithinOneStore()
    {
        // two callers in use1 share one request; the same path in use2 is its own request
        Assert.Equal(new[] { "use1", "use2" }, Stores(Run("joined")));
    }

    /// <summary>
    /// #8633: an idle Fleet Overview tick behind three stores read every store's /api/fleet twice, the sidebar's read and the
    /// page's poll re-render a few seconds after it had landed. Now the poll takes the sidebar's roll-up: one request per store
    /// per tick. A navigation, a second poll in the same tick, a poll that trails by more than the share window and a poll
    /// after a failed sidebar read each still send their own.
    /// </summary>
    [Fact]
    public void AFleetTick_ReadsEachStoresRollUpOnce_AndOnlyThePollsReReadTakesTheSidebarsRead()
    {
        var r = Run("fleetTick");
        static int[] Counts(JsonElement e) => e.EnumerateArray().Select(x => x.GetInt32()).ToArray();

        // one request per store per tick, over two ticks (two per store per tick before the fix)
        foreach (var store in new[] { "use1", "use2", "use3" })
        {
            Assert.Equal(1, r.GetProperty("tick1").GetProperty(store).GetInt32());
            Assert.Equal(2, r.GetProperty("tick2").GetProperty(store).GetInt32());
        }

        Assert.True(r.GetProperty("pageGotCards").GetBoolean());
        Assert.Equal(new[] { 1, 1, 1 }, Counts(r.GetProperty("navigationAdded")));
        Assert.Equal(new[] { 1, 1, 1 }, Counts(r.GetProperty("secondPollAdded")));
        Assert.Equal(new[] { 1, 1, 1 }, Counts(r.GetProperty("latePollAdded")));
        Assert.Equal(new[] { 1, 1, 1 }, Counts(r.GetProperty("afterFailedSidebarAdded")));
    }

    [Fact]
    public void BrowserState_KeyedByAStoreLocalId_FollowsTheStore_AndStateKeyedByAServerIdFollowsTheServer()
    {
        var r = Run("browserState");
        var inUse1 = r.GetProperty("inUse1");
        var inUse2 = r.GetProperty("inUse2");

        // set in use1
        Assert.Equal("use1", inUse1.GetProperty("store").GetString());
        Assert.True(inUse1.GetProperty("collapsed5").GetBoolean());

        // tag 5 collapsed in use1 is not tag 5 of use2, and the groups use2 collapses stay in use2
        Assert.Equal("use2", inUse2.GetProperty("store").GetString());
        Assert.False(inUse2.GetProperty("collapsed5").GetBoolean());
        Assert.True(r.GetProperty("inUse2After").GetProperty("collapsed6").GetBoolean());
        Assert.False(r.GetProperty("inUse2After").GetProperty("collapsed5").GetBoolean());
        Assert.True(r.GetProperty("backInUse1").GetProperty("collapsed5").GetBoolean());
        Assert.False(r.GetProperty("backInUse1").GetProperty("collapsed6").GetBoolean());

        // a server id is the same server in every store, so its favourite, acknowledgement and database filter show in both
        Assert.True(inUse2.GetProperty("favorite").GetBoolean());
        Assert.True(inUse2.GetProperty("acknowledged").GetBoolean());
        Assert.Equal(new[] { "db1" }, inUse2.GetProperty("dbFilter").EnumerateArray().Select(e => e.GetString()).ToArray());

        // the groups store mode left are untouched, and the shared choices are still written to the sidebar key
        Assert.Equal(new[] { 9 }, r.GetProperty("legacyGroups").EnumerateArray().Select(e => e.GetInt32()).ToArray());
        Assert.True(r.GetProperty("legacyGrouped").GetBoolean());
        Assert.False(inUse1.GetProperty("collapsed9").GetBoolean());
    }

    [Fact]
    public void WithoutAFrontDoor_TheBrowserKeepsItsStateUnderTheKeysItAlwaysUsed()
    {
        var r = Run("browserStatePlain");
        Assert.Equal(new[] { 5 }, r.GetProperty("sidebar").GetProperty("collapsedGroups").EnumerateArray().Select(e => e.GetInt32()).ToArray());
        Assert.Equal(
            new[] { "darling.local.acks.v1", "darling.local.dbFilter.v1", "darling.local.favorites.v1", "darling.local.sidebar.v1" },
            r.GetProperty("keys").EnumerateArray().Select(e => e.GetString()).ToArray());
    }

    [Fact]
    public void TheStoreHashPrefix_IsAddedAndStrippedAndRoundTrips()
    {
        var r = Run("address");
        var split = r.GetProperty("split").EnumerateArray().Select(e => (
            Store: e.GetProperty("store").ValueKind == JsonValueKind.Null ? null : e.GetProperty("store").GetString(),
            Hash: e.GetProperty("hash").GetString())).ToArray();
        Assert.Equal(("use1", "#/server/x/queries"), split[0]);
        Assert.Equal(("use1", "#/fleet"), split[1]);          // a store alone opens the fleet
        Assert.Equal(("use1", "#/fleet"), split[2]);          // so does a store and a trailing slash
        Assert.Equal(("a b/c", "#/alerts"), split[3]);        // names are URL-encoded in the hash
        Assert.Null(split[4].Store);                          // no prefix: the hash as it came
        Assert.Equal("#/server/x", split[4].Hash);
        Assert.Null(split[5].Store);
        Assert.Equal("", split[5].Hash);
        Assert.Null(split[6].Store);                          // an empty name is no store
        Assert.Null(split[7].Store);                          // a name that cannot be decoded is no store

        Assert.Equal("#/s/use1/server/x", r.GetProperty("link").GetString());
        Assert.Equal("#/s/use9/server/x", r.GetProperty("linkOther").GetString());
        Assert.Equal("#/s/a%20b%2Fc/fleet", r.GetProperty("linkEncoded").GetString());
        Assert.Equal("server/x", r.GetProperty("notAHash").GetString());
        Assert.Equal("#/server/web%2F01/queries", r.GetProperty("routeHash").GetString());
        Assert.Equal("a b/c", r.GetProperty("roundTrip").GetProperty("store").GetString());
        Assert.Equal("#/finops/web%2F01/io", r.GetProperty("roundTrip").GetProperty("hash").GetString());
    }

    [Fact]
    public void ABareServerLink_AsksTheFrontDoor_AndEachAnswerHasItsOwnShape()
    {
        var r = Run("locate");
        Assert.Equal("/api/front-door/locate?server=found", r.GetProperty("url").GetString());

        var a = r.GetProperty("answers");
        Assert.Equal("found", a.GetProperty("found").GetProperty("kind").GetString());
        Assert.Equal("use1", a.GetProperty("found").GetProperty("store").GetString());

        // 409: the front door's sentence and the stores both survive (apiGet would have dropped the body)
        var amb = a.GetProperty("ambiguous");
        Assert.Equal("ambiguous", amb.GetProperty("kind").GetString());
        Assert.Equal("web02 is in use1 and use2.", amb.GetProperty("message").GetString());
        Assert.Equal(new[] { "use1", "use2" }, amb.GetProperty("stores").EnumerateArray().Select(s => s.GetString()).ToArray());

        Assert.Equal("notfound", a.GetProperty("missing").GetProperty("kind").GetString());
        Assert.Equal("No store has web03.", a.GetProperty("missing").GetProperty("message").GetString());
        Assert.Equal("error", a.GetProperty("broken").GetProperty("kind").GetString());
        Assert.Equal("error", a.GetProperty("network").GetProperty("kind").GetString());

        // the choice: one link per store, each opening the same route in that store
        Assert.Contains("web02 is in use1 and use2.", r.GetProperty("message").GetString());
        var links = r.GetProperty("links").EnumerateArray().Select(l => (l.GetProperty("text").GetString()!, l.GetProperty("href").GetString()!)).ToArray();
        Assert.Equal(new[] { ("use1", "#/s/use1/server/web02/queries"), ("use2", "#/s/use2/server/web02/queries") }, links);

        // a store name that looks like markup is text in the strip and encoded in the link
        Assert.Contains("<img src=x>", r.GetProperty("evilText").GetString());
        Assert.Equal("#/s/%3Cimg%20src%3Dx%3E/server/web02", r.GetProperty("evilLinks")[0].GetProperty("href").GetString());
    }

    [Fact]
    public void TheStorePicker_StartsInTheAddressStore_ThenTheLastOne_ThenTheFirst_AndReloadsOnAChange()
    {
        var r = Run("init");
        Assert.Equal("use2", r.GetProperty("fromHash").GetString());      // the address wins over the remembered store
        Assert.Equal("use2", r.GetProperty("fromMemory").GetString());    // then the one this browser used last
        Assert.Equal("use1", r.GetProperty("first").GetString());         // then the first listed
        Assert.Equal("use1", r.GetProperty("unknownInHash").GetString()); // a name the front door does not list is not used
        Assert.True(r.GetProperty("frontDoor").GetBoolean());
        Assert.Equal(new[] { "use1", "use2 (stale)", "<b>use3</b> (unreachable)" }, r.GetProperty("options").EnumerateArray().Select(o => o.GetString()).ToArray());

        // choosing use2 while on use1's server page: same route in use2, remembered, and the page reloads
        Assert.Equal("#/s/use2/server/web01/queries", r.GetProperty("hashAfter").GetString());
        Assert.Equal(1, r.GetProperty("reloads").GetInt32());
        Assert.Equal("use2", r.GetProperty("remembered").GetString());
        Assert.Equal("use2", r.GetProperty("storeAfter").GetString());

        // #6917: the picker says what a store scopes, and the label stays "Store"
        Assert.Equal(new[] { "Alerts, views and settings come from this store." }, r.GetProperty("notes").EnumerateArray().Select(o => o.GetString()).ToArray());
        var noteIds = r.GetProperty("noteIds").EnumerateArray().Select(o => o.GetString()).ToArray();
        Assert.Single(noteIds);
        Assert.Equal(noteIds[0], r.GetProperty("describedBy").GetString());
        Assert.Equal(new[] { "Store" }, r.GetProperty("labels").EnumerateArray().Select(o => o.GetString()).ToArray());
    }

    [Fact]
    public void TheFleetPage_DrawsASectionPerStore_AndAFailingStoreShowsItsOwnError()
    {
        var r = Run("fleet");
        var sections = r.GetProperty("sections").EnumerateArray().ToArray();
        Assert.Equal(new[] { "use1", "use2", "<i>use3</i>" }, sections.Select(s => s.GetProperty("store").GetString()).ToArray());

        // each section's heading names the store and its health
        Assert.Contains("use1", sections[0].GetProperty("head").GetString());
        Assert.Contains("ok", sections[0].GetProperty("head").GetString());
        Assert.Contains("unreachable", sections[1].GetProperty("head").GetString());
        Assert.Contains("<i>use3</i>", sections[2].GetProperty("head").GetString());

        // use2's read failed: its section holds the error and no cards; the others drew their cards
        Assert.Equal(new[] { "use2 did not answer in time" }, sections[1].GetProperty("errors").EnumerateArray().Select(e => e.GetString()).ToArray());
        Assert.Equal(0, sections[1].GetProperty("cards").GetInt32());
        Assert.Equal(new[] { "alpha", "bravo" }, sections[0].GetProperty("titles").EnumerateArray().Select(e => e.GetString()).ToArray());
        Assert.Equal(new[] { "charlie" }, sections[2].GetProperty("titles").EnumerateArray().Select(e => e.GetString()).ToArray());
        Assert.Empty(sections[0].GetProperty("errors").EnumerateArray());
        Assert.Empty(sections[2].GetProperty("errors").EnumerateArray());

        // one fleet read per store, each naming its own store
        Assert.Equal(new[] { "<i>use3</i>", "use1", "use2" }, r.GetProperty("fleetCalls").EnumerateArray().Select(e => e.GetString()).ToArray());

        // a card opens its server in ITS store
        Assert.Equal("#/s/use1/server/alpha", r.GetProperty("hashes").GetProperty("use1").GetString());
        Assert.Equal("#/s/%3Ci%3Euse3%3C%2Fi%3E/server/charlie", r.GetProperty("hashes").GetProperty("<i>use3</i>").GetString());
    }

    [Fact]
    public void TheFleetPage_DrawsThePickedStoreFirst_MarkedCurrent_AndTheOtherStoreStillDraws()
    {
        var sections = Run("fleetCurrentSecond").GetProperty("sections").EnumerateArray().ToArray();
        Assert.Equal(new[] { "use2", "use1" }, sections.Select(s => s.GetProperty("store").GetString()).ToArray());
        Assert.Contains("current", sections[0].GetProperty("headClass").GetString()!.Split(' '));
        Assert.Equal("true", sections[0].GetProperty("ariaCurrent").GetString());
        Assert.Equal(new[] { "current" }, sections[0].GetProperty("marks").EnumerateArray().Select(e => e.GetString()).ToArray());
        // the other store is not marked, and its servers still draw
        Assert.DoesNotContain("current", sections[1].GetProperty("headClass").GetString()!.Split(' '));
        Assert.Equal(JsonValueKind.Null, sections[1].GetProperty("ariaCurrent").ValueKind);
        Assert.Empty(sections[1].GetProperty("marks").EnumerateArray());
        Assert.Equal(new[] { "bravo" }, sections[0].GetProperty("titles").EnumerateArray().Select(e => e.GetString()).ToArray());
        Assert.Equal(new[] { "alpha" }, sections[1].GetProperty("titles").EnumerateArray().Select(e => e.GetString()).ToArray());
    }

    /// <summary>#9203: with stores on different builds, each store's section on the Fleet page shows that store's own build next to its
    /// name, and a store that said none shows none.</summary>
    [Fact]
    public void TheFleetPage_ShowsEachStoresOwnBuildNextToItsName_AndNothingForAStoreThatSaidNone()
    {
        var sections = Run("fleetStoreBuilds").GetProperty("sections").EnumerateArray().ToDictionary(
            s => s.GetProperty("store").GetString()!,
            s => s.GetProperty("builds").EnumerateArray().Select(e => e.GetString()).ToArray());
        Assert.Equal(new[] { "Version 3.12.0 (commit 111111111)" }, sections["use1"]);
        Assert.Equal(new[] { "Version 3.13.0 (commit 222222222)" }, sections["use2"]);
        Assert.Empty(sections["use3"]);
    }

    /// <summary>#12487: a section still loading is sized from the height kept for its store, so a section that answers first is not moved when
    /// the sections above it arrive. A store with nothing kept, or a garbage value, keeps the plain loading strip, and a huge kept height is capped.</summary>
    [Fact]
    public void TheFleetPage_SizesAStillLoadingSectionFromTheHeightKeptForItsStore_AndKeepsThePlainStripWhenNoneOrAGarbageValueIsKept()
    {
        var r = Run("fleetSectionHeights");
        var cap = r.GetProperty("cap").GetInt32();
        static string[] Heights(JsonElement visit, string phase) => visit.GetProperty(phase).EnumerateArray().Select(s => s.GetProperty("minHeight").GetString()!).ToArray();

        var perStore = r.GetProperty("perStore");
        Assert.Equal(new[] { "use1", "use2", "use3", "use4", "use5" }, perStore.GetProperty("loading").EnumerateArray().Select(s => s.GetProperty("store").GetString()).ToArray());
        // kept 640, nothing kept, a string, a value past the cap, a negative value
        Assert.Equal(new[] { "640px", "", "", cap + "px", "" }, Heights(perStore, "loading"));
        Assert.All(perStore.GetProperty("loading").EnumerateArray(), s => Assert.Equal(1, s.GetProperty("loading").GetInt32()));
        // once a store's own read answers its section holds no height of its own
        Assert.All(Heights(perStore, "answered"), h => Assert.Equal("", h));
        Assert.All(perStore.GetProperty("answered").EnumerateArray(), s => Assert.Equal(0, s.GetProperty("loading").GetInt32()));

        // a kept value that is not JSON at all leaves every section on the plain strip
        Assert.All(Heights(r.GetProperty("notJson"), "loading"), h => Assert.Equal("", h));
    }

    /// <summary>#12487: the stores answer one at a time. Whichever answers first, the sections end in the drawn order with the same content,
    /// and a section still loading holds its kept height while the others answer.</summary>
    [Fact]
    public void TheFleetPage_EndsInTheSameOrderWithTheSameContent_WhicheverStoreAnswersFirst_AndHoldsTheSectionsStillLoading()
    {
        var r = Run("fleetAnswerOrder");
        var drawn = r.GetProperty("drawn");
        var reversed = r.GetProperty("reversed");

        // the picked store is drawn first, in both visits, and the two visits end alike
        Assert.Equal(new[] { "use2", "use1", "use3" }, drawn.GetProperty("final").EnumerateArray().Select(s => s.GetProperty("store").GetString()).ToArray());
        Assert.Equal(drawn.GetProperty("final").GetRawText(), reversed.GetProperty("final").GetRawText());

        static string Kept(string store) => store switch { "use1" => "500px", "use2" => "800px", _ => "300px" };
        foreach (var visit in new[] { drawn, reversed })
        {
            var steps = visit.GetProperty("steps").EnumerateArray().ToArray();
            Assert.Equal(3, steps.Length);
            for (var i = 0; i < steps.Length; i++)
            {
                // step i has i + 1 stores answered: those are plain, the ones still loading hold what was kept for them
                var sections = steps[i].EnumerateArray().ToArray();
                Assert.Equal(new[] { "use2", "use1", "use3" }, sections.Select(s => s.GetProperty("store").GetString()!).ToArray());
                Assert.Equal(i + 1, sections.Count(s => s.GetProperty("loading").GetInt32() == 0));
                foreach (var s in sections)
                {
                    var stillLoading = s.GetProperty("loading").GetInt32() == 1;
                    Assert.Equal(stillLoading ? Kept(s.GetProperty("store").GetString()!) : "", s.GetProperty("minHeight").GetString());
                }
            }
        }
    }

    /// <summary>#12487: a section that answers keeps its height for the next visit, capped, and the next visit sizes its loading strip from it.</summary>
    [Fact]
    public void TheFleetPage_KeepsTheHeightOfASectionThatAnswered_AndTheNextVisitSizesItsLoadingStripFromIt()
    {
        var r = Run("fleetSectionHeightsKept");
        var cap = r.GetProperty("cap").GetInt32();

        // the first visit has nothing kept, so both sections start on the plain strip
        Assert.All(r.GetProperty("first").EnumerateArray(), s => Assert.Equal("", s.GetProperty("minHeight").GetString()));

        // 2 cards measure 1200, 400 cards measure past the cap, and each is kept with the page's column count
        var stored = r.GetProperty("stored");
        Assert.Equal(1200, stored.GetProperty("use1").GetProperty("h").GetInt32());
        Assert.Equal(cap, stored.GetProperty("use2").GetProperty("h").GetInt32());
        Assert.Equal(r.GetProperty("columns").GetInt32(), stored.GetProperty("use1").GetProperty("c").GetInt32());
        Assert.Equal(new[] { "1200px", cap + "px" }, r.GetProperty("second").EnumerateArray().Select(s => s.GetProperty("minHeight").GetString()).ToArray());
    }

    /// <summary>#12487: a kept height replays only at the column count it was measured at. A height kept at another column count and a value
    /// with no column count leave the strip plain, and a visit keeps the height at the width it measured.</summary>
    [Fact]
    public void TheFleetPage_ReplaysAKeptHeightOnlyAtTheColumnCountItWasMeasuredAt()
    {
        var r = Run("fleetSectionHeightsColumns");
        Assert.NotEqual(r.GetProperty("wide").GetInt32(), r.GetProperty("narrow").GetInt32());
        static string[] Held(JsonElement visit) => visit.EnumerateArray().Select(h => h.GetString()!).ToArray();

        // kept at this column count, kept at another, a bare number, a height with no column count
        Assert.Equal(new[] { "640px", "", "", "" }, Held(r.GetProperty("atWide")));
        // the wide visit kept every store at the wide count, so a narrow visit starts them all on the plain strip
        Assert.All(Held(r.GetProperty("atNarrow")), h => Assert.Equal("", h));
        // and the narrow visit kept the narrow count, so the next narrow visit holds the height it measured (1 card measures 1100)
        Assert.Equal(new[] { "1100px", "1100px", "1100px", "1100px" }, Held(r.GetProperty("atNarrowAgain")));
    }

    /// <summary>#12487: a store whose read fails off a poll ends on its error strip with no held height, and its kept height is dropped so the
    /// next visit starts it on the plain strip. The store that answers keeps the height it measured.</summary>
    [Fact]
    public void TheFleetPage_DropsTheHeightKeptForAStoreWhoseReadFails_AndShowsItsErrorStrip()
    {
        var r = Run("fleetSectionFailure");
        // both sections held what was kept for them while loading
        Assert.Equal(new[] { "900px", "700px" }, r.GetProperty("loading").EnumerateArray().Select(s => s.GetProperty("minHeight").GetString()).ToArray());

        var answered = r.GetProperty("answered").EnumerateArray().ToArray();
        Assert.Equal(new[] { "use1", "use2" }, answered.Select(s => s.GetProperty("store").GetString()).ToArray());
        // neither holds a height once its read ended, and only the failed store shows an error strip
        Assert.All(answered, s => Assert.Equal("", s.GetProperty("minHeight").GetString()));
        Assert.Equal(new[] { 1, 0 }, answered.Select(s => s.GetProperty("errors").GetInt32()).ToArray());

        // the failed store's kept height is gone and the answered store's is what it measured (1 card measures 1100)
        var stored = r.GetProperty("stored");
        Assert.False(stored.TryGetProperty("use1", out _));
        Assert.Equal(1100, stored.GetProperty("use2").GetProperty("h").GetInt32());
        Assert.Equal(r.GetProperty("columns").GetInt32(), stored.GetProperty("use2").GetProperty("c").GetInt32());
    }

    /// <summary>#12567: a first visit has nothing kept, so a section still loading holds what its server count lays out to: the roll-up and the
    /// all-healthy line, the rows its cards fill at the grid's column count (each as tall as a card measures, with the grid's gap between rows)
    /// and the Updated line. The same count takes more rows at a narrower width.</summary>
    [Fact]
    public void TheFleetPage_HoldsAFirstVisitSectionAtTheRowsItsServerCountFillsAtTheGridsColumnCount()
    {
        var r = Run("fleetFirstVisitHolds");
        var card = r.GetProperty("card").GetInt32();
        var gap = r.GetProperty("gap").GetInt32();
        Assert.True(gap > 0, "the grid has a gap between its rows");
        var oneRow = r.GetProperty("top").GetInt32() + card + r.GetProperty("tail").GetInt32();
        Assert.NotEqual(r.GetProperty("columns").GetInt32(), r.GetProperty("narrowColumns").GetInt32());
        static int[] Held(JsonElement visit) => visit.GetProperty("loading").EnumerateArray().Select(s => s.GetProperty("stripPx").GetInt32()).ToArray();

        // one card, a full row of cards, a row and one more, two rows and one more: the first row, then a card and the grid's gap more each time
        var rows = Held(r.GetProperty("rows"));
        Assert.Equal(oneRow, rows[0]);
        Assert.Equal(oneRow, rows[1]);
        var pitch = card + gap;
        Assert.Equal(oneRow + pitch, rows[2]);
        Assert.Equal(oneRow + 2 * pitch, rows[3]);

        // a row and one more cards fill two rows at the wide width, and so do a narrow row and one more at the narrow width. Fewer cards fit one
        // row at the wide width and take two at the narrow one
        var wide = Held(r.GetProperty("wide"));
        var narrow = Held(r.GetProperty("narrow"));
        Assert.Equal(oneRow + pitch, wide[0]);
        Assert.Equal(oneRow, wide[1]);
        Assert.Equal(wide[0], narrow[1]);
        Assert.True(narrow[0] >= narrow[1]);
    }

    /// <summary>#12567: the probe card draws the band of the store's engine. A store whose list names every server as PostgreSQL holds the taller
    /// PostgreSQL band, and a mixed store, a store with no PostgreSQL servers and a store that did not say hold the standard SQL Server band.</summary>
    [Fact]
    public void TheFleetPage_SizesAFirstVisitSectionByTheBandOfItsEngine_ThePostgreSqlBandOnlyForAStoreOfPostgreSqlServers()
    {
        var r = Run("fleetFirstVisitEngine");
        var sql = r.GetProperty("sqlCard").GetInt32();
        var pg = r.GetProperty("pgCard").GetInt32();
        Assert.True(pg > sql, "the PostgreSQL band is taller than the standard SQL Server band");
        var rows = r.GetProperty("rowsHeld").GetInt32();
        int Held(int card) => r.GetProperty("top").GetInt32() + rows * card + (rows - 1) * r.GetProperty("gap").GetInt32() + r.GetProperty("tail").GetInt32();
        var held = r.GetProperty("loading").EnumerateArray().ToDictionary(s => s.GetProperty("store").GetString()!, s => s.GetProperty("stripPx").GetInt32());

        Assert.Equal(Held(pg), held["use1"]);
        // no PostgreSQL server, a mixed store and a store that did not say
        Assert.Equal(Held(sql), held["use2"]);
        Assert.Equal(Held(sql), held["use3"]);
        Assert.Equal(Held(sql), held["use4"]);
    }

    /// <summary>#12733: a first visit holds a section about as tall as the same section settled with cards that carry data, for each engine,
    /// whether the server count fills one row, several rows or part of a row, in a body of narrow tiles and in one of wide tiles.</summary>
    [Fact]
    public void TheFleetPage_HoldsAFirstVisitSectionWithinAFewPercentOfTheSettledSection_ForEachEngine()
    {
        var r = Run("fleetFirstVisitMatchesSettled");
        var visits = r.GetProperty("visits").EnumerateArray().ToArray();

        Assert.Equal(12, visits.Length);
        Assert.Equal(2, visits.Select(v => v.GetProperty("columns").GetInt32()).Distinct().Count());
        foreach (var v in visits)
        {
            // the settled PostgreSQL card these visits compare against has the chips whose text wraps
            var labels = v.GetProperty("labels").EnumerateArray().Select(l => l.GetString()).ToArray();
            if (v.GetProperty("engine").GetString() == "postgres")
            {
                Assert.Contains(labels, l => l!.StartsWith("Collectors"));
                Assert.Contains(labels, l => l!.StartsWith("Uptime"));
                Assert.Contains(labels, l => l!.StartsWith("Restart pending"));
            }

            var held = v.GetProperty("held").GetInt32();
            var settled = v.GetProperty("settled").GetInt32();
            var what = v.GetProperty("engine").GetString() + " with " + v.GetProperty("count").GetInt32() + " servers in " + v.GetProperty("columns").GetInt32() + " columns: held " + held + " against settled " + settled;
            Assert.True(held > 0, what);
            Assert.True(System.Math.Abs(held - settled) <= 0.05 * settled, what);
        }
    }

    /// <summary>#12567: a page that cannot measure the probe (no layout) or measures a card of no height keeps the plain loading strip on every
    /// section and leaves no probe behind. The same visit with a layout holds an estimate.</summary>
    [Fact]
    public void TheFleetPage_KeepsThePlainStrip_WhenTheProbeMeasuresNothingOrACardOfNoHeight()
    {
        var r = Run("fleetFirstVisitUnmeasured");

        Assert.All(r.GetProperty("laidOut").GetProperty("loading").EnumerateArray(), s => Assert.True(s.GetProperty("stripPx").GetInt32() > 0));
        foreach (var mode in new[] { "noLayout", "zeroCard" })
        {
            var visit = r.GetProperty(mode);
            Assert.All(visit.GetProperty("loading").EnumerateArray(), s =>
            {
                Assert.Equal("", s.GetProperty("strip").GetString());
                Assert.Equal(1, s.GetProperty("loading").GetInt32());
            });
            Assert.Equal(0, visit.GetProperty("probes").GetInt32());
        }
    }

    /// <summary>#12567: a store whose server count is zero, missing, negative or not a number keeps the plain loading strip, a count far past the
    /// cap holds the cap, and the probe the page measures with is gone before it draws.</summary>
    [Fact]
    public void TheFleetPage_KeepsThePlainStripForAStoreWithNoUsableServerCount_CapsAHugeOne_AndLeavesNoProbeBehind()
    {
        var r = Run("fleetFirstVisitHolds");
        var unusable = r.GetProperty("unusable");
        var sections = unusable.GetProperty("loading").EnumerateArray().ToArray();

        // a count of 4, then zero, missing, negative and a string, then one far past the cap
        Assert.True(sections[0].GetProperty("stripPx").GetInt32() > 0);
        Assert.All(sections.Skip(1).Take(4), s => Assert.Equal("", s.GetProperty("strip").GetString()));
        Assert.Equal(r.GetProperty("cap").GetInt32(), sections[5].GetProperty("stripPx").GetInt32());

        // every section still shows its one loading line, none holds a height of its own, and no probe is left in the page
        Assert.All(sections, s => Assert.Equal(1, s.GetProperty("loading").GetInt32()));
        Assert.All(sections, s => Assert.Equal("", s.GetProperty("minHeight").GetString()));
        Assert.Equal(0, unusable.GetProperty("probes").GetInt32());
    }

    /// <summary>#12567: a kept height still wins over the estimate. A store with nothing kept, or a height kept at another column count, holds
    /// the estimate for its server count.</summary>
    [Fact]
    public void TheFleetPage_PrefersAKeptHeightToTheServerCountEstimate()
    {
        var r = Run("fleetFirstVisitKept");
        var none = r.GetProperty("none").EnumerateArray().ToArray();
        var some = r.GetProperty("some").EnumerateArray().ToArray();

        // nothing kept: every store holds its estimate on the loading strip and none holds a body height
        Assert.All(none, s => Assert.True(s.GetProperty("stripPx").GetInt32() > 0));
        Assert.All(none, s => Assert.Equal("", s.GetProperty("minHeight").GetString()));

        // the store with a height kept at this column count holds it on its body and no estimate. The store with none, and the store whose
        // height was kept at another column count, hold the estimate
        Assert.Equal("640px", some[0].GetProperty("minHeight").GetString());
        Assert.Equal(0, some[0].GetProperty("stripPx").GetInt32());
        foreach (var i in new[] { 1, 2 })
        {
            Assert.Equal("", some[i].GetProperty("minHeight").GetString());
            Assert.Equal(none[i].GetProperty("stripPx").GetInt32(), some[i].GetProperty("stripPx").GetInt32());
        }
    }

    /// <summary>#12567: on a first visit the stores answer one at a time. Whichever answers first, the sections end in the drawn order with the
    /// same content, and a section still loading holds the height its server count sized it to while the others answer.</summary>
    [Fact]
    public void TheFleetPage_OnAFirstVisit_EndsInTheSameOrderWithTheSameContent_WhicheverStoreAnswersFirst_AndHoldsTheSectionsStillLoading()
    {
        var r = Run("fleetFirstVisitOrder");
        var drawn = r.GetProperty("drawn");
        var reversed = r.GetProperty("reversed");

        // the picked store is drawn first, in both visits, and the two visits start and end alike
        Assert.Equal(new[] { "use2", "use1", "use3" }, drawn.GetProperty("final").EnumerateArray().Select(s => s.GetProperty("store").GetString()).ToArray());
        Assert.Equal(drawn.GetProperty("final").GetRawText(), reversed.GetProperty("final").GetRawText());
        Assert.Equal(drawn.GetProperty("start").GetRawText(), reversed.GetProperty("start").GetRawText());

        // every store starts on a strip its server count sized, and the larger count holds the taller strip
        var start = drawn.GetProperty("start").EnumerateArray().ToDictionary(s => s.GetProperty("store").GetString()!, s => s.GetProperty("stripPx").GetInt32());
        Assert.All(start.Values, h => Assert.True(h > 0));
        Assert.True(start["use3"] > start["use1"] && start["use1"] > start["use2"]);

        foreach (var visit in new[] { drawn, reversed })
        {
            var steps = visit.GetProperty("steps").EnumerateArray().ToArray();
            Assert.Equal(3, steps.Length);
            for (var i = 0; i < steps.Length; i++)
            {
                // step i has i + 1 stores answered: those hold no strip, the ones still loading hold what they started with
                var sections = steps[i].EnumerateArray().ToArray();
                Assert.Equal(new[] { "use2", "use1", "use3" }, sections.Select(s => s.GetProperty("store").GetString()!).ToArray());
                Assert.Equal(i + 1, sections.Count(s => s.GetProperty("loading").GetInt32() == 0));
                foreach (var s in sections)
                {
                    var stillLoading = s.GetProperty("loading").GetInt32() == 1;
                    Assert.Equal(stillLoading ? start[s.GetProperty("store").GetString()!] : 0, s.GetProperty("stripPx").GetInt32());
                }
            }
        }
    }

    [Fact]
    public void TheSidebar_ListsThePickedStoreFirst_MarkedCurrent_AndTheOtherStoreStillDraws()
    {
        var r = Run("sidebarCurrentSecond");
        var headers = r.GetProperty("headers").EnumerateArray().ToArray();
        Assert.Equal(new[] { "use2", "use1" }, headers.Select(h => h.GetProperty("store").GetString()).ToArray());
        Assert.Contains("current", headers[0].GetProperty("cls").GetString()!.Split(' '));
        Assert.Equal("true", headers[0].GetProperty("ariaCurrent").GetString());
        Assert.Equal(new[] { "current" }, headers[0].GetProperty("marks").EnumerateArray().Select(e => e.GetString()).ToArray());
        Assert.DoesNotContain("current", headers[1].GetProperty("cls").GetString()!.Split(' '));
        Assert.Equal(JsonValueKind.Null, headers[1].GetProperty("ariaCurrent").ValueKind);
        Assert.Empty(headers[1].GetProperty("marks").EnumerateArray());
        // both stores' servers still draw, the picked store's first, and the caller's list is not reordered
        Assert.Equal(new[] { "bravo", "alpha" }, r.GetProperty("items").EnumerateArray().Select(e => e.GetString()).ToArray());
        Assert.Equal(new[] { "use1", "use2" }, r.GetProperty("groupOrder").EnumerateArray().Select(e => e.GetString()).ToArray());
    }

    [Fact]
    public void TheSidebar_GroupsServersByStore_AndAFailingStoreShowsItsOwnLine()
    {
        var r = Run("sidebar");
        Assert.Equal(new[] { "use1current", "use2unreachable", "<i>use3</i>stale" }, r.GetProperty("headers").EnumerateArray().Select(e => e.GetString()).ToArray());
        Assert.Equal(new[] { "use2 is not answering" }, r.GetProperty("errors").EnumerateArray().Select(e => e.GetString()).ToArray());

        // only the current store's server lights up as the open page
        var items = r.GetProperty("items").EnumerateArray().Select(i => (i.GetProperty("server").GetString()!, i.GetProperty("active").GetBoolean())).ToArray();
        Assert.Equal(new[] { ("alpha", true), ("charlie", false) }, items);

        Assert.Equal("#/s/%3Ci%3Euse3%3C%2Fi%3E/server/charlie", r.GetProperty("otherHash").GetString());
        Assert.Equal("#/s/use1/server/alpha", r.GetProperty("ownHash").GetString());
        // the favourite star belongs to the store in use: one row has it, the other store's row does not
        Assert.Equal(1, r.GetProperty("stars").GetInt32());
    }

    [Fact]
    public void TheFleetPage_WithNoStoresListed_SaysSoAndDrawsOnce()
    {
        var r = Run("fleetNoStores");
        Assert.Contains("lists no stores", r.GetProperty("text").GetString());
        Assert.Equal(0, r.GetProperty("sections").GetInt32());
        Assert.Equal(0, r.GetProperty("fleetCalls").GetInt32());
        Assert.Equal(0, r.GetProperty("removed").GetInt32());
    }

    [Fact]
    public void TheSidebarSearch_DoesNotSayNoServersMatchUnderAStoreWhoseReadFailed()
    {
        var r = Run("sidebarSearchWithAFailedStore");
        var onlyFailed = r.GetProperty("onlyFailed");
        Assert.Equal(new[] { "use1 is not answering" }, onlyFailed.GetProperty("errors").EnumerateArray().Select(e => e.GetString()).ToArray());
        Assert.Equal(0, onlyFailed.GetProperty("noMatch").GetInt32());

        // a store that did read and matched nothing still says so, even beside a store that failed
        Assert.Equal(1, r.GetProperty("failedAndReadable").GetProperty("noMatch").GetInt32());
        Assert.Equal(1, r.GetProperty("readableOnly").GetProperty("noMatch").GetInt32());
    }

    [Fact]
    public void TheRememberedStore_IsWrittenInOnePlace_AndAStorageThatRefusesTheWriteBreaksNothing()
    {
        var r = Run("rememberStore");
        var written = r.GetProperty("written").EnumerateArray().Select(e => (e[0].GetString(), e[1].GetString())).ToArray();
        Assert.Equal(new (string?, string?)[] { ("darling.frontDoor.store", "use2") }, written);
        Assert.Equal("use2", r.GetProperty("fromMemory").GetString());
        Assert.Equal(JsonValueKind.Null, r.GetProperty("threw").ValueKind);
        Assert.Equal("use1", r.GetProperty("storeAfter").GetString());
    }

    [Fact]
    public void ThePage_TakesAdminWritesOffFromTheStoreInUse()
    {
        var r = Run("adminWrites");
        Assert.False(r.GetProperty("use1").GetProperty("off").GetBoolean());
        Assert.False(r.GetProperty("use1").GetProperty("managed").GetBoolean());
        Assert.True(r.GetProperty("use2").GetProperty("off").GetBoolean());
        Assert.True(r.GetProperty("use2").GetProperty("managed").GetBoolean());
        Assert.False(r.GetProperty("use3").GetProperty("off").GetBoolean());
        Assert.True(r.GetProperty("sameObject").GetBoolean());
    }
}
