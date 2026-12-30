/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>#2437 / #2424: the fleet page's "+N more need attention" line leads to a needs-attention filter. These tests run the rollup arithmetic here
/// and the shipped <c>fleet.js</c> under Node (<c>web-fleet-silence-harness.mjs</c>, <c>drive</c>) against the rollup as the service serializes it,
/// except two scenarios that serve a constructed reply, and read back the grid and notice after each reader action. Skipped without Node.</summary>
public sealed class FleetPageAttentionFilterTests
{
    private static readonly DateTime Now = new(2026, 9, 10, 12, 0, 0, DateTimeKind.Utc);

    /// <summary>
    /// The count and the filter are one predicate. <c>BuildRollup</c> derives "+N more" from <c>Band != Healthy</c>, the payload carries that band
    /// per card as the shipped serializer writes it, and the page keeps exactly the cards that band names. A card banded Healthy over a Critical CPU
    /// reading stays out: the page reads the band and never re-derives one from a metric.
    /// </summary>
    [Fact]
    public void TheBrowsersFilter_ReadsTheSameBandTheCountWasComputedFrom()
    {
        var cards = BuildFleet(healthy: 45, critical: 4, warning: 6, offline: 2);
        var rollup = Rollup(cards);

        /* The server's own arithmetic: everything not Healthy is either ranked or counted in the overflow. */
        var problems = cards.Count(c => c.Band != FleetHealthBand.Healthy);
        Assert.Equal(12, problems);
        Assert.Equal(problems, rollup.WorstServers.Count + rollup.AdditionalProblemCount);
        Assert.Equal(problems, rollup.WarningCount + rollup.CriticalCount + rollup.OfflineCount);
        Assert.Equal("\"Healthy\"", JsonSerializer.Serialize(FleetHealthBand.Healthy, DarlingFleetReader.JsonOptions));

        cards.Add(new FleetServerCard
        {
            ServerId = 999,
            DisplayName = "hot",
            ServerName = "hot",
            Band = FleetHealthBand.Healthy,
            IsOnline = true,
            CpuSeverity = HealthSeverity.Critical,
        });

        if (!Drive(cards, "[{\"toggle\":true}]", out var states)) return;

        Assert.Equal(Titles(cards), Titles(states[0]));
        AssertFilterOn(states[1], NeedAttention(cards));
        Assert.DoesNotContain("hot", Titles(states[1]));
    }

    /// <summary>The link carries the count the service sent. The reply's count is raised past anything the cards imply, so a page that counted them again shows a different number.</summary>
    [Fact]
    public void TheOverflowCount_IsTheServersOwn()
    {
        var cards = BuildFleet(healthy: 5, critical: 40, warning: 12, offline: 0);
        var rollup = Rollup(cards);

        Assert.Equal(5, rollup.WorstServers.Count);
        Assert.Equal(47, rollup.AdditionalProblemCount);

        var served = cards.Count + 1000;
        if (!Drive(cards, "[]", out var states, additionalProblemCount: served)) return;

        var overflow = Assert.Single(states[0].GetProperty("links").EnumerateArray(), l => l.GetProperty("text").GetString()!.StartsWith('+'));
        var text = overflow.GetProperty("text").GetString();
        Assert.Contains(served.ToString(CultureInfo.InvariantCulture), text);
        Assert.DoesNotContain(rollup.AdditionalProblemCount.ToString(CultureInfo.InvariantCulture), text);
    }

    /// <summary>
    /// The overflow line navigates and can be reached without a mouse: it is a focusable button, Enter and Space turn the filter on, a click does
    /// too, and an unrelated key does nothing. The header checkbox follows, so the filter is visible wherever it was turned on.
    /// </summary>
    [Fact]
    public void TheOverflowLine_IsActivatable_AndTurnsTheFilterOn()
    {
        var cards = BuildFleet(healthy: 5, critical: 40, warning: 12, offline: 0);
        const string steps = "[{\"press\":\"overflow\",\"key\":\"x\"},{\"press\":\"overflow\",\"key\":\"Enter\"},{\"toggle\":false},"
            + "{\"press\":\"overflow\",\"key\":\" \"},{\"toggle\":false},{\"press\":\"overflow\",\"key\":\"click\"}]";
        if (!Drive(cards, steps, out var states)) return;

        var overflow = Assert.Single(states[0].GetProperty("links").EnumerateArray(), l => l.GetProperty("text").GetString()!.StartsWith('+'));
        Assert.Equal("button", overflow.GetProperty("role").GetString());
        Assert.Equal("0", overflow.GetProperty("tabindex").GetString());

        var problems = NeedAttention(cards);
        AssertFilterOff(states[1], cards);
        AssertFilterOn(states[2], problems);
        AssertFilterOff(states[3], cards);
        AssertFilterOn(states[4], problems);
        AssertFilterOff(states[5], cards);
        AssertFilterOn(states[6], problems);
    }

    /// <summary>
    /// The active filter says what it did, in the words the desktop viewer uses for the same arithmetic: the count while cards are shown, and the
    /// all-clear arms when none are, including a fleet with no cards to filter.
    /// </summary>
    [Fact]
    public void TheFilter_SaysWhatItDid_InTheSameWordsTheViewerUses()
    {
        const string on = "[{\"toggle\":true}]";

        var mixed = BuildFleet(healthy: 5, critical: 40, warning: 12, offline: 0);
        if (!Drive(mixed, on, out var some)) return;
        Assert.Contains(FleetRollup.AttentionFilterCountText(52, 57), Notice(some[1]));

        if (!Drive(BuildFleet(healthy: 6, critical: 0, warning: 0, offline: 0), on, out var allWell)) return;
        Assert.Contains(FleetRollup.AttentionFilterCountText(0, 6), Notice(allWell[1]));

        if (!Drive(BuildFleet(healthy: 1, critical: 0, warning: 0, offline: 0), on, out var one)) return;
        Assert.Contains(FleetRollup.AttentionFilterCountText(0, 1), Notice(one[1]));

        if (!Drive(BuildFleet(healthy: 6, critical: 0, warning: 0, offline: 0), on, out var none, dropCards: true)) return;
        Assert.Contains(FleetRollup.AttentionFilterCountText(0, 0), Notice(none[1]));
    }

    /// <summary>
    /// With a search term typed, the all-clear names the population it cleared. "All 6 servers are healthy" would claim the fleet holds six servers
    /// when the search left six of a larger fleet, so the narrowed sentence says "matching" and carries the matched count.
    /// </summary>
    [Fact]
    public void WhenASearchNarrowsTheFleet_TheAllClearNamesTheMatchingServers()
    {
        var cards = BuildFleet(healthy: 6, critical: 0, warning: 0, offline: 0);
        if (!Drive(cards, "[{\"toggle\":true},{\"search\":\"h0\"},{\"search\":\"h00\"}]", out var states)) return;

        var wide = Notice(states[1]);
        Assert.DoesNotContain("matching server", wide);

        var several = Notice(states[2]);
        Assert.Contains("matching server", several);
        Assert.Contains(" 6 matching server", several);

        var single = Notice(states[3]);
        Assert.Contains("matching server", single);
        Assert.Contains(" 1 matching server", single);
    }

    /// <summary>#14157: a card's whole title, typed in the search box, finds that card alone, also when one server's name is another's name with
    /// its address and the titles therefore carry the address twice.</summary>
    [Fact]
    public void ACardsWholeTitle_TypedInTheSearch_FindsThatCardAlone()
    {
        var cards = new[] { ("Prod", "host-a"), ("Prod", "host-b"), ("Prod (host-a)", "host-c") }
            .Select((s, i) => new FleetServerCard { ServerId = i + 1, DisplayName = s.Item1, ServerName = s.Item2, Band = FleetHealthBand.Healthy, IsOnline = true })
            .ToList();
        if (!Drive(cards, "[]", out var drawn)) return;
        var titles = Titles(drawn[0]);
        Assert.Equal(3, titles.Distinct().Count());

        var steps = JsonSerializer.Serialize(titles.Select(t => new { search = t }));
        Assert.True(Drive(cards, steps, out var found));
        Assert.Equal(titles, Enumerable.Range(1, 3).Select(i => Assert.Single(Titles(found[i]))));

        static string[] Titles(JsonElement state) => state.GetProperty("titles").EnumerateArray().Select(t => t.GetString()!).ToArray();
    }

    /// <summary>
    /// The colour follows the sentence, not the filter being on: servers listed is a warning, an all-clear is ok, and a search that matched nothing
    /// is neutral and does not claim the fleet is healthy. The notice is a live status region, so a screen reader hears it re-word.
    /// </summary>
    [Fact]
    public void TheActiveState_IsPaintedByWhatItSays_NotByBeingOn()
    {
        const string on = "[{\"toggle\":true}]";

        if (!Drive(BuildFleet(healthy: 5, critical: 4, warning: 6, offline: 2), on, out var listed)) return;
        Assert.Contains("warn", NoticeClasses(listed[1]));
        Assert.Equal("status", listed[1].GetProperty("noticeRole").GetString());

        if (!Drive(BuildFleet(healthy: 6, critical: 0, warning: 0, offline: 0), on, out var allClear)) return;
        Assert.Contains("ok", NoticeClasses(allClear[1]));
        Assert.Equal("status", allClear[1].GetProperty("noticeRole").GetString());

        if (!Drive(BuildFleet(healthy: 5, critical: 4, warning: 6, offline: 2), "[{\"toggle\":true},{\"search\":\"zzz\"}]", out var nothing)) return;
        Assert.Contains("none", NoticeClasses(nothing[2]));
        Assert.Equal("status", nothing[2].GetProperty("noticeRole").GetString());
        Assert.DoesNotContain("healthy", Notice(nothing[2]), StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// The header checkbox and the "+N more" line are two ends of one switch, and either undoes the other. The filter survives the page's refresh
    /// (a full re-render), and it is never stored, so a reload opens with the whole fleet.
    /// </summary>
    [Fact]
    public void TheFilterState_HasOneHome_AndSurvivesTheRefresh()
    {
        var cards = BuildFleet(healthy: 5, critical: 40, warning: 12, offline: 0);
        const string steps = "[{\"press\":\"overflow\",\"key\":\"Enter\"},{\"refresh\":true},{\"press\":\"showAll\",\"key\":\"click\"},"
            + "{\"toggle\":true},{\"toggle\":false}]";
        if (!Drive(cards, steps, out var states)) return;

        var problems = NeedAttention(cards);
        AssertFilterOn(states[1], problems);
        AssertFilterOn(states[2], problems);
        AssertFilterOff(states[3], cards);
        AssertFilterOn(states[4], problems);
        AssertFilterOff(states[5], cards);

        /* Every stored key with its value, so a page that writes the flag under any key, on first render or on a toggle, changes this list. */
        var stored = Storage(states[0]);
        for (var i = 1; i < states.GetArrayLength(); i++)
        {
            Assert.Equal(stored, Storage(states[i]));
        }
    }

    /// <summary>
    /// The filter composes with the search term, and the notice's denominator is what the search left, not the fleet: with "00" typed the grid holds
    /// four servers and the notice counts three of those four.
    /// </summary>
    [Fact]
    public void TheFilter_ComposesWithTheSearch_AndCountsAgainstWhatTheSearchLeft()
    {
        var cards = BuildFleet(healthy: 5, critical: 4, warning: 6, offline: 2);
        if (!Drive(cards, "[{\"toggle\":true},{\"search\":\"00\"}]", out var states)) return;

        Assert.Equal(new[] { "c00", "o00", "w00" }, Titles(states[2]));
        Assert.Contains(FleetRollup.AttentionFilterCountText(3, 4), Notice(states[2]));
    }

    /// <summary>A tag-grouped fleet is filtered by the same list as the flat one, and shows the same notice.</summary>
    [Fact]
    public void TheGroupedView_ShowsTheActiveState_AndTheSameFilteredCards()
    {
        var cards = BuildFleet(healthy: 5, critical: 4, warning: 6, offline: 2);
        if (!Drive(cards, "[{\"group\":true},{\"toggle\":true}]", out var states, tagged: true)) return;

        Assert.True(states[1].GetProperty("groupHeaders").GetInt32() > 0);
        Assert.Equal(Titles(cards), Titles(states[1]));
        Assert.Null(Notice(states[1]));

        Assert.True(states[2].GetProperty("groupHeaders").GetInt32() > 0);
        AssertFilterOn(states[2], NeedAttention(cards));
    }

    /// <summary>
    /// One sentence per state. With the filter on, the notice explains an empty grid, so the grid's own "No servers match" line stays out. With the
    /// filter off, a search that matched nothing gets that line.
    /// </summary>
    [Fact]
    public void AnEmptyGrid_IsExplainedOnce_ByTheNoticeWhenItShows_AndByTheEmptyLineWhenItDoesNot()
    {
        var cards = BuildFleet(healthy: 5, critical: 4, warning: 6, offline: 2);
        if (!Drive(cards, "[{\"search\":\"zzz\"},{\"toggle\":true}]", out var states)) return;

        Assert.Null(Notice(states[1]));
        Assert.NotNull(states[1].GetProperty("emptyLine").GetString());

        Assert.NotNull(Notice(states[2]));
        Assert.Equal(JsonValueKind.Null, states[2].GetProperty("emptyLine").ValueKind);
    }

    /// <summary>
    /// #2779: an offline server's Collectors chip reads "Stale" in the neutral tone, not a green "OK". The fleet card and the server page's
    /// header draw the chip with the one shared builder, and both are run here.
    /// </summary>
    [Fact]
    public void OfflineServerCollectorsChip_ReadsStale_NotAGreenOk_OnTheFleetCard()
    {
        var cards = new List<FleetServerCard> { CollectingCard(1, "up", online: true), CollectingCard(2, "down", online: false) };
        if (!Drive(cards, "[]", out var states, wholeRollup: false)) return;

        var titles = states[0].GetProperty("titles").EnumerateArray().Select(t => t.GetString()).ToList();
        var chips = states[0].GetProperty("collectors");
        var up = chips[titles.IndexOf("up")];
        var down = chips[titles.IndexOf("down")];

        Assert.Equal("OK", up.GetProperty("value").GetString());
        Assert.Contains("sev-Healthy", up.GetProperty("cls").GetString());
        Assert.Equal("Stale", down.GetProperty("value").GetString());
        Assert.Contains("sev-Unknown", down.GetProperty("cls").GetString());
    }

    [Fact]
    public void OfflineServerCollectorsChip_ReadsStale_NotAGreenOk_OnTheServerHeader()
    {
        if (!RunHarness("web-server-fleet-gate-harness.mjs", "offlineHeader", new Dictionary<string, string>(), out var r)) return;

        var chip = r.GetProperty("collectors");
        Assert.Equal("Stale", chip.GetProperty("value").GetString());
        Assert.Contains("sev-Unknown", chip.GetProperty("cls").GetString());
    }

    // ── helpers ────────────────────────────────────────────────────────────────────────────────────

    private static FleetOverviewResult Rollup(List<FleetServerCard> cards) =>
        DarlingFleetReader.BuildRollup(cards, Now, Now.AddHours(-1), Now);

    private static string[] Titles(IEnumerable<FleetServerCard> cards) =>
        cards.Select(c => c.DisplayName).OrderBy(n => n, StringComparer.Ordinal).ToArray();

    private static string[] Titles(JsonElement state) =>
        state.GetProperty("titles").EnumerateArray().Select(t => t.GetString() ?? "").OrderBy(n => n, StringComparer.Ordinal).ToArray();

    private static List<FleetServerCard> NeedAttention(List<FleetServerCard> cards) =>
        cards.Where(c => c.Band != FleetHealthBand.Healthy || c.HasAdvisoryTile).ToList();

    private static string? Notice(JsonElement state) => state.GetProperty("notice").GetString();

    private static string[] Storage(JsonElement state) => state.GetProperty("storage").EnumerateArray().Select(e => e.GetString() ?? "").ToArray();

    private static string[] NoticeClasses(JsonElement state) =>
        (state.GetProperty("noticeClass").GetString() ?? "").Split(' ', StringSplitOptions.RemoveEmptyEntries);

    private static void AssertFilterOn(JsonElement state, List<FleetServerCard> expected)
    {
        Assert.True(state.GetProperty("toggle").GetBoolean());
        Assert.NotNull(Notice(state));
        Assert.Equal(Titles(expected), Titles(state));
    }

    private static void AssertFilterOff(JsonElement state, List<FleetServerCard> everything)
    {
        Assert.False(state.GetProperty("toggle").GetBoolean());
        Assert.Null(Notice(state));
        Assert.Equal(Titles(everything), Titles(state));
    }

    /// <summary>A fleet of pre-banded cards — the shape <c>BuildCard</c> produces, which is the only input
    /// <c>BuildRollup</c> reads. The bands are set directly because the reduction bands nothing itself; it
    /// counts what the shared classifier already decided.</summary>
    private static List<FleetServerCard> BuildFleet(int healthy, int critical, int warning, int offline)
    {
        var fleet = new List<FleetServerCard>();
        var id = 0;

        void Add(int count, FleetHealthBand band, string prefix)
        {
            for (var i = 0; i < count; i++)
            {
                fleet.Add(new FleetServerCard
                {
                    ServerId = ++id,
                    DisplayName = $"{prefix}{i:00}",
                    ServerName = $"{prefix}{i:00}",
                    Band = band,
                    IsOnline = band != FleetHealthBand.Offline,
                });
            }
        }

        Add(healthy, FleetHealthBand.Healthy, "h");
        Add(critical, FleetHealthBand.Critical, "c");
        Add(warning, FleetHealthBand.Warning, "w");
        Add(offline, FleetHealthBand.Offline, "o");

        return fleet;
    }

    /// <summary>A card whose three collectors read healthy, online or not: the severity the service keys on failures alone.</summary>
    private static FleetServerCard CollectingCard(int id, string name, bool online) => new()
    {
        ServerId = id,
        DisplayName = name,
        ServerName = name,
        Band = online ? FleetHealthBand.Healthy : FleetHealthBand.Offline,
        IsOnline = online,
        CollectorCount = 3,
        HealthyCollectorCount = 3,
        CollectorSeverity = HealthSeverity.Healthy,
    };

    /// <summary>Runs the fleet page's <c>drive</c> scenario over the cards (the rollup as the service serializes it, or the bare card list) and
    /// returns the page's state before the first step and after each one.</summary>
    private static bool Drive(List<FleetServerCard> cards, string steps, out JsonElement states, bool tagged = false, bool dropCards = false, bool wholeRollup = true,
        int? additionalProblemCount = null)
    {
        states = default;
        var file = Path.GetTempFileName();
        try
        {
            var json = wholeRollup
                ? JsonSerializer.Serialize(Rollup(cards), DarlingFleetReader.JsonOptions)
                : JsonSerializer.Serialize(cards, DarlingFleetReader.JsonOptions);
            if (additionalProblemCount is { } served)
            {
                var node = JsonNode.Parse(json)!.AsObject();
                Assert.True(node.ContainsKey("additional_problem_count"));
                node["additional_problem_count"] = served;
                json = node.ToJsonString();
            }

            File.WriteAllText(file, json);

            var env = new Dictionary<string, string>
            {
                [wholeRollup ? "FLEET_REPLY_FILE" : "FLEET_CARDS_FILE"] = file,
                ["FLEET_STEPS"] = steps,
            };
            if (tagged) env["FLEET_TAGGED"] = "1";
            if (dropCards) env["FLEET_DROP_CARDS"] = "1";

            if (!RunHarness("web-fleet-silence-harness.mjs", "drive", env, out var result)) return false;
            states = result.GetProperty("states");
            return true;
        }
        finally
        {
            File.Delete(file);
        }
    }

    private static bool RunHarness(string harness, string scenario, Dictionary<string, string> env, out JsonElement result)
    {
        result = default;
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", harness));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(scenario);
        foreach (var (key, value) in env) psi.Environment[key] = value;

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
                Assert.Fail("the harness " + harness + " did not finish in 30 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the harness " + harness + " failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            result = doc.RootElement.Clone();
            return true;
        }
    }
}
