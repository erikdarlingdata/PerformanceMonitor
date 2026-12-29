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
using PerformanceMonitor.Common;
using PerformanceMonitor.Common.Tags;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The pure projection behind the Overview card grid (#5352): the card set narrowed by the needs-attention toggle
/// (#2424) and the search box, plus the count line. Free of WPF so it is unit-testable.
/// </summary>
public static class OverviewCardView
{
    /// <summary>
    /// The fields a search term matches for a card: display name, instance name, each tag pill's name and the names of the
    /// tags above it (#7984), so "prod" finds every server tagged under Production. Same fields as Lite's Overview search.
    /// </summary>
    public static string?[] SearchFields(ServerSummaryItem card)
    {
        ArgumentNullException.ThrowIfNull(card);

        var fields = new List<string?> { card.DisplayName, card.ServerName };
        foreach (var pill in card.TagPills)
        {
            fields.Add(pill.Name);
            fields.AddRange(pill.AncestorNames);
        }

        return fields.ToArray();
    }

    /// <summary>
    /// The pills for one card: its assigned tags that exist, ordered by name so a card is stable, each carrying
    /// the names of the tags above it for the search (#7984). The pill shows only its own tag's name.
    /// </summary>
    public static IReadOnlyList<ServerTagPill> TagPills(IReadOnlyList<DarlingTag> tags, IEnumerable<int> assignedTagIds)
    {
        ArgumentNullException.ThrowIfNull(tags);
        ArgumentNullException.ThrowIfNull(assignedTagIds);

        var tagById = tags.ToDictionary(t => t.Id);
        var nodes = tags.Select(t => new TagTreeNode(t.Id, t.Name, t.ParentId)).ToList();
        return assignedTagIds
            .Select(id => tagById.TryGetValue(id, out var tag) ? tag : null)
            .Where(t => t is not null)
            .OrderBy(t => t!.Name, StringComparer.OrdinalIgnoreCase)
            .Select(t => new ServerTagPill(t!.Name, t!.Colour, TagTreeRules.Ancestors(nodes, t!.Id).Select(a => a.Name).ToList()))
            .ToList();
    }

    /// <summary>
    /// The cards the grid shows, narrowed by the needs-attention predicate when <paramref name="attentionOnly"/> is on and
    /// by the search when non-blank (both on means the intersection). The caller's order is kept.
    /// </summary>
    public static List<ServerSummaryItem> Project(
        IReadOnlyList<ServerSummaryItem> cards, bool attentionOnly, string? search)
    {
        ArgumentNullException.ThrowIfNull(cards);

        IEnumerable<ServerSummaryItem> shown = attentionOnly ? FleetRollup.NeedsAttention(cards) : cards;

        if (ServerOverviewFilter.Normalize(search) is { } term)
        {
            shown = shown.Where(c => ServerOverviewFilter.Matches(term, SearchFields(c)));
        }

        return shown.ToList();
    }

    /// <summary>
    /// The fleet roll-up above the cards, narrowed by the search box so panel and grid agree. With no search it is
    /// <see cref="FleetRollup.Build"/> over every card. With one it reduces only matching cards, sums their blocking and deadlock
    /// counts, and <see cref="FleetRollup.FilteredOfTotal"/> carries the enabled fleet size. A null <paramref name="totals"/> is
    /// a failed fleet-wide read: with no search the totals show unavailable, with one the matched cards' counts stand. The
    /// needs-attention toggle does not narrow it.
    /// </summary>
    public static FleetRollup BuildRollup(
        IReadOnlyList<ServerSummaryItem> cards, FleetTotals? totals, int registeredCount, string? search)
    {
        ArgumentNullException.ThrowIfNull(cards);

        if (ServerOverviewFilter.Normalize(search) is not { } term)
        {
            return FleetRollup.Build(cards, totals, totalServerCount: registeredCount);
        }

        var matched = cards.Where(c => ServerOverviewFilter.Matches(term, SearchFields(c))).ToList();
        /* Each card adds what the fleet-wide read adds for it: BlockingCountForBand is a SQL Server card's blocked
           waits and a PostgreSQL card's captures that saw blocking, and null (no capture in the window) adds nothing. */
        var matchedTotals = new FleetTotals
        {
            TotalBlockingEvents = matched.Sum(c => (long)(c.BlockingCountForBand ?? 0)),
            TotalDeadlocks = matched.Sum(c => (long)c.DeadlockCount),
        };
        var rollup = FleetRollup.Build(matched, matchedTotals, totalServerCount: matched.Count);
        rollup.FilteredOfTotal = registeredCount;
        /* #13994: a server without a card has no name or tags to search, so it may be one the search is for. */
        rollup.SearchMayMissServers = NotAllRead(partNotRead: false, cards.Count, registeredCount);
        return rollup;
    }

    /// <summary>
    /// Whether the Fleet Health block (heading, toggle, Search box, Sort) is drawn (#7354). It follows the ENABLED fleet,
    /// not the servers the search left: gating on <see cref="FleetRollup.TotalServers"/> hid the Search box when a search
    /// matched nothing, so the term could not be cleared.
    /// </summary>
    public static bool ShowsRollup(FleetRollup rollup)
    {
        ArgumentNullException.ThrowIfNull(rollup);
        return (rollup.FilteredOfTotal ?? rollup.TotalServers) > 0;
    }

    /// <summary>
    /// Whether the "All N enabled servers healthy" line is shown. <see cref="FleetRollup.IsAllClear"/> is vacuously true
    /// when a search matches nothing, which would print "All 0 enabled servers healthy". <see cref="CountText"/> covers
    /// that state. While a part of the cards is still being read (<paramref name="stillReading"/>), nobody knows yet (#13911),
    /// and when a part could not be read (<paramref name="notRead"/>), nobody knows at all (#13925).
    /// </summary>
    public static bool ShowsAllClear(FleetRollup rollup, bool stillReading = false, bool notRead = false)
    {
        ArgumentNullException.ThrowIfNull(rollup);
        return !stillReading && !notRead && rollup.TotalServers > 0 && rollup.IsAllClear;
    }

    /// <summary>Whether a fact of the shown fleet is missing: a part was not read (<paramref name="partNotRead"/>), or an enabled server has no card
    /// because its own read failed. The cards that are left cannot say that every server is healthy (#13925).</summary>
    public static bool NotAllRead(bool partNotRead, int cardCount, int enabledCount) =>
        partNotRead || cardCount < enabledCount;

    private const string NothingFoundNotAllRead = "Nothing found, but not everything could be read.";

    /// <summary>
    /// The line beside the toggle, or null when nothing narrows the grid. A search that emptied the grid says so and must
    /// not fall through to the all-clear. Neither may an empty grid while a part of the cards is still being read (<paramref name="stillReading"/>)
    /// or could not be read (<paramref name="notRead"/>).
    /// </summary>
    public static string? CountText(
        IReadOnlyList<ServerSummaryItem> cards, int shown, bool attentionOnly, string? search, bool stillReading = false,
        bool notRead = false)
    {
        ArgumentNullException.ThrowIfNull(cards);

        var searching = ServerOverviewFilter.Normalize(search) is not null;
        if ((stillReading || notRead) && attentionOnly && shown == 0 && !searching && cards.Count > 0)
        {
            return stillReading ? "No server needs attention so far." : NothingFoundNotAllRead;
        }

        if (!searching)
        {
            /* #8115: the filtered grid is FleetRollup.NeedsAttention(cards), so its Healthy cards are exactly the ones with an advisory tile. */
            var healthyWithAdvisories = cards.Count(c => c.HasAdvisoryTile && FleetRollup.ClassifyBand(c) == FleetHealthBand.Healthy);
            return attentionOnly ? FleetRollup.AttentionFilterCountText(shown, cards.Count, healthyWithAdvisories) : null;
        }

        if (cards.Count == 0)
        {
            return attentionOnly ? FleetRollup.AttentionFilterCountText(shown, cards.Count) : null;
        }

        if (shown > 0)
        {
            return $"showing {shown} of {cards.Count}";
        }

        /* Empty grid with a search on. When the toggle is also on, the search may have matched cards that are
           simply healthy; saying "no match" would then be false, and the all-clear would be a lie about the
           whole fleet, so that case gets its own sentence. */
        if (attentionOnly && Project(cards, attentionOnly: false, search).Count > 0)
        {
            return stillReading ? "No server matching the search needs attention so far."
                : notRead ? NothingFoundNotAllRead
                : "No server matching the search needs attention.";
        }

        return ServerOverviewFilter.NoMatchText;
    }

    /// <summary>True when the count line's sentence is the search's, not the attention filter's, so the viewer
    /// colours it neutrally instead of amber (a count) or green (an all-clear).</summary>
    public static bool IsSearchLine(int shown, bool attentionOnly, string? search, int cardCount) =>
        cardCount > 0 && ServerOverviewFilter.Normalize(search) is not null && (shown == 0 || !attentionOnly);
}
