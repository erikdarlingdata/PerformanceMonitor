/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis.Recommendations;

/// <summary>
/// Which top-level state the Lite Recommendations surface is in. The control shows one region per state and the view-model
/// picks it from the load inputs, so the selection is testable without WPF.
/// </summary>
public enum LiteRecommendationsState
{
    /// <summary>A read is in flight — show the spinner.</summary>
    Loading,

    /// <summary>
    /// The engine has not yet collected its minimum history window
    /// (<c>AnalysisService.MinimumDataHours</c>); recommendations are not meaningful yet.
    /// </summary>
    InsufficientData,

    /// <summary>
    /// The analysis window collected zero facts even though the engine's lifetime data-span gate passed
    /// (<c>AnalysisService.WindowEmptyMessage</c>, #3524/#3551): a dead collector or an unreachable target, so a distinct
    /// notice is shown, never the all-clear.
    /// </summary>
    WindowEmpty,

    /// <summary>The read or the analysis failed (#11994), so there is no answer: a notice is shown, never the all-clear.</summary>
    Failed,

    /// <summary>The read completed and produced zero recommendations — the all-clear.</summary>
    Empty,

    /// <summary>The read completed with one or more recommendations to render.</summary>
    Loaded
}

/// <summary>
/// One recommendation as a card: a WPF-free DTO wrapping a <see cref="LiteRecommendationItem"/> plus display flags.
/// <para>Lite is advise-only (#2138): a per-workstation DuckDB store cannot hold a shared remediation journal, so there is no
/// Apply button. The shared tab has a server selector, so no "Open in Active Queries" link. Cards offer "Ask AI", and
/// "Copy fix" when a statement can be derived.</para>
/// </summary>
public sealed class LiteRecommendationCardViewModel
{
    /// <param name="item">The recommendation this card shows.</param>
    /// <param name="serverClock">
    /// The monitored server's own clock (#4766), for the Ask-AI prompt's window. <c>null</c> reads the window in UTC.
    /// </param>
    public LiteRecommendationCardViewModel(LiteRecommendationItem item, ServerClock? serverClock = null)
    {
        Item = item ?? throw new ArgumentNullException(nameof(item));
        /* #10486: the card text is the shared core's, the same one the Darling Viewer's card wraps. */
        Core = new RecommendationCardCore(
            (RecommendationSeverityBand)item.Severity, RecommendationTitleText.Readable(item.Title), item.Database,
            item.AdviceText, item.CopyPasteSql, item.NotPagedReason, item.ServerName, item.WindowStartUtc, item.WindowEndUtc,
            serverClock);
    }

    /// <summary>The underlying advise-only recommendation row.</summary>
    public LiteRecommendationItem Item { get; }

    /// <summary>The shared card text (#10486).</summary>
    internal RecommendationCardCore Core { get; }

    /// <summary>The three-band severity (drives the badge glyph + colour).</summary>
    public LiteRecommendationSeverity Severity => Item.Severity;

    /// <summary>Short uppercase severity label for the badge, e.g. "CRITICAL".</summary>
    public string SeverityLabel => Core.SeverityLabel;

    /// <summary>A glyph for the badge (Segoe MDL2 Assets code point) per severity.</summary>
    public string SeverityGlyph => Core.SeverityGlyph;

    /// <summary>The card heading: the finding's headline, or its fact token read as words (<see cref="RecommendationTitleText"/>).</summary>
    public string Title => Core.Title;

    /// <summary>#6159: false when the section's header already carries this card's title, so the title is read once.</summary>
    public bool ShowTitle { get; internal set; } = true;

    /// <summary>#11229: what UI Automation reads for the card: the text a sighted user sees on it, the severity badge, the database,
    /// the title when the card shows it, and the advice. Without it the card is read as its type name.</summary>
    public string AccessibleName => string.Join(". ", new[]
    {
        SeverityLabel,
        HasDatabase ? DatabaseBracketed : null,
        ShowTitle ? Title : null,
        HasAdvice ? AdviceText : null,
    }.Where(part => !string.IsNullOrWhiteSpace(part)));

    /// <summary>
    /// The affected database wrapped in brackets for display, or empty for a server-scoped
    /// finding (so the database line collapses).
    /// </summary>
    public string DatabaseBracketed => Core.DatabaseBracketed;

    /// <summary>Whether a database line should be shown at all.</summary>
    public bool HasDatabase => Core.HasDatabase;

    /// <summary>The operator-facing advice prose.</summary>
    public string? AdviceText => Core.AdviceText;

    /// <summary>Whether there is advice prose to render.</summary>
    public bool HasAdvice => Core.HasAdvice;

    /// <summary>#3712: the "Not paged" line, the gate's reason this finding was kept off email, the webhooks
    /// and the tray, prefixed so the line reads as a status rather than as more advice.</summary>
    public string NotPagedText => Core.NotPagedText;

    /// <summary>Whether the not-paged line should be shown (a delivered finding, or one below the notify
    /// floor, has nothing to say here).</summary>
    public bool ShowNotPaged => Core.ShowNotPaged;

    /// <summary>The copy-paste-ready fix T-SQL, if any.</summary>
    public string? CopyPasteSql => Core.CopyPasteSql;

    // ---- affordance model (advise-only) -----------------------------------

    /// <summary>
    /// Whether the "Copy fix" button is shown: only when a derivable copy-paste statement exists.
    /// </summary>
    public bool ShowCopyFix => Core.ShowCopyFix;

    /// <summary>
    /// Whether the "Ask AI" (copy MCP prompt) button is shown. Shown for every card: Lite exposes
    /// the same MCP investigation tools as the Dashboard, so any finding can be handed to AI.
    /// </summary>
    public bool ShowAskAi => true;

    // ---- Ask-AI prompt ----------------------------------------------------

    /// <summary>
    /// The MCP investigation prompt copied to the clipboard by "Ask AI". Each end of the window is converted to the server's
    /// local time with the offset its clock had at that instant (#4766), so a finding that predates a daylight saving change
    /// reads right.
    /// </summary>
    public string AskAiPrompt => Core.AskAiPrompt;

    /// <summary>
    /// The window of a finding that carries none, the shared <see cref="RecommendationAskAiPrompt.FallbackWindow"/>: the two hours
    /// before <paramref name="utcNow"/>, each end shown on <paramref name="serverClock"/> (#4766).
    /// </summary>
    internal static (DateTime From, DateTime To) FallbackWindow(ServerClock serverClock, DateTime utcNow)
        => RecommendationAskAiPrompt.FallbackWindow(serverClock, utcNow);
}

/// <summary>
/// A severity group (Critical / Warning / Info) of cards, rendered as a collapsible section.
/// Plain DTO so the grouping is unit-testable. Mirrors the Dashboard's section view-model.
/// </summary>
public sealed class LiteRecommendationSectionViewModel
{
    public LiteRecommendationSectionViewModel(
        LiteRecommendationSeverity severity, IReadOnlyList<LiteRecommendationCardViewModel> cards, bool expanded,
        string? header = null)
    {
        Severity = severity;
        Cards = cards ?? throw new ArgumentNullException(nameof(cards));
        IsExpanded = expanded;
        _header = header;
    }

    // When set (incident grouping), overrides the severity-derived header.
    private readonly string? _header;

    /// <summary>The severity this section groups.</summary>
    public LiteRecommendationSeverity Severity { get; }

    /// <summary>The cards in this section, in the order the reader returned them.</summary>
    public IReadOnlyList<LiteRecommendationCardViewModel> Cards { get; }

    /// <summary>How many cards the section holds.</summary>
    public int Count => Cards.Count;

    /// <summary>Whether the section's expander starts expanded.</summary>
    public bool IsExpanded { get; }

    /// <summary>
    /// The header label. For incident groups it's the supplied incident header (primary finding +
    /// count + severity); falls back to the severity label ("Critical (3)") when no header was set.
    /// </summary>
    public string Header => _header ?? (Severity switch
    {
        LiteRecommendationSeverity.Critical => $"Critical ({Count})",
        LiteRecommendationSeverity.Warning => $"Warning ({Count})",
        _ => $"Info ({Count})"
    });
}

/// <summary>
/// The WPF-free core of the Lite Recommendations surface. Groups a severity-sorted <see cref="LiteRecommendationItem"/> list
/// (from <see cref="LiteRecommendationsReader"/>) into the Critical, Warning and Info sections and selects the single
/// <see cref="LiteRecommendationsState"/>. A snapshot view-model: each load builds a fresh instance, so there is no
/// <c>INotifyPropertyChanged</c> surface.
/// </summary>
public sealed class LiteRecommendationsViewModel
{
    /// <summary>The severity sections, Critical → Warning → Info, omitting empty ones.</summary>
    public IReadOnlyList<LiteRecommendationSectionViewModel> Sections { get; }

    /// <summary>The selected top-level state.</summary>
    public LiteRecommendationsState State { get; }

    /// <summary>
    /// The insufficient-data message to show in the <see cref="LiteRecommendationsState.InsufficientData"/>
    /// state (the engine's own message, or a default).
    /// </summary>
    public string InsufficientDataMessage { get; }

    /// <summary>
    /// The message for the <see cref="LiteRecommendationsState.WindowEmpty"/> state (the engine's own or a default), always
    /// suffixed with the Collection Health pointer. Empty in every other state.
    /// </summary>
    public string WindowEmptyMessage { get; }

    /// <summary>
    /// #5558: the one-sentence note shown above a Loaded or Empty list when this node holds a secondary copy of some
    /// databases in an availability group (their per-database findings are the primary's), or null for none.
    /// </summary>
    public string? ReplicaNote { get; private set; }

    /// <summary>Sets <see cref="ReplicaNote"/> and returns this view-model, so a caller can chain it onto a factory.
    /// Only the Loaded and Empty states show it; the others replace the whole list area with their own message.</summary>
    public LiteRecommendationsViewModel WithReplicaNote(string? note)
    {
        ReplicaNote = string.IsNullOrWhiteSpace(note) ? null : note;
        return this;
    }

    /// <summary>Total card count across all sections.</summary>
    public int TotalCount => Sections.Sum(s => s.Count);

    private LiteRecommendationsViewModel(
        IReadOnlyList<LiteRecommendationSectionViewModel> sections,
        LiteRecommendationsState state,
        string insufficientDataMessage,
        string windowEmptyMessage = "")
    {
        Sections = sections;
        State = state;
        InsufficientDataMessage = insufficientDataMessage;
        WindowEmptyMessage = windowEmptyMessage;
    }

    /// <summary>The default insufficient-data prose when the engine supplied none, the Viewer's too (#10486).</summary>
    public const string DefaultInsufficientDataMessage = RecommendationCardCore.DefaultInsufficientDataMessage;

    /// <summary>Builds the loading-state view-model (no data yet, read in flight).</summary>
    public static LiteRecommendationsViewModel Loading() =>
        new(Array.Empty<LiteRecommendationSectionViewModel>(), LiteRecommendationsState.Loading, string.Empty);

    /// <summary>Builds the failed-state view-model (#11994): the load or the analysis ended on an error, so nothing is known.</summary>
    public static LiteRecommendationsViewModel Failed() =>
        new(Array.Empty<LiteRecommendationSectionViewModel>(), LiteRecommendationsState.Failed, string.Empty);

    /// <summary>
    /// Builds the insufficient-data-state view-model from the engine's message (or the default when
    /// it is null/blank).
    /// </summary>
    public static LiteRecommendationsViewModel InsufficientData(string? engineMessage) =>
        new(
            Array.Empty<LiteRecommendationSectionViewModel>(),
            LiteRecommendationsState.InsufficientData,
            RecommendationCardCore.InsufficientDataText(engineMessage));

    /// <summary>The default window-empty prose when the engine supplied no message, the Viewer's too (#10486).</summary>
    public const string DefaultWindowEmptyMessage = RecommendationCardCore.DefaultWindowEmptyMessage;

    /// <summary>
    /// Appended to every window-empty message so the operator lands on the surface that diagnoses a dead collector: the
    /// in-app tab here, <c>get_collection_health</c> in the MCP <c>analyze_server</c> tool.
    /// </summary>
    public const string WindowEmptyCollectionHealthPointer = RecommendationCardCore.WindowEmptyCollectionHealthPointer;

    /// <summary>
    /// Builds the window-empty view-model (#3524/#3551) from the engine's <c>AnalysisService.WindowEmptyMessage</c> (or a default
    /// when null or blank), suffixed with the Collection Health pointer. Rendered instead of the all-clear when the window
    /// collected zero facts on a server whose lifetime span gate passed, a dead-collector shape.
    /// </summary>
    public static LiteRecommendationsViewModel WindowEmpty(string? engineMessage) =>
        new(
            Array.Empty<LiteRecommendationSectionViewModel>(),
            LiteRecommendationsState.WindowEmpty,
            string.Empty,
            RecommendationCardCore.WindowEmptyText(engineMessage));

    /// <summary>
    /// The clock one server's cards convert on (#4766): the collected server clock (<paramref name="collected"/>), else that
    /// SERVER'S OWN open tab's (<paramref name="openTabClock"/>, the connect probe's offset), else the machine's
    /// (<see cref="ServerTimeHelper.ClockForServer(ServerClock?, ServerClock?)"/>). Never the ACTIVE tab's: this tab has its own
    /// selector. MCP tools keep their own UTC fallback (<c>McpServerLocalWindow.ClockForAsync</c>).
    /// </summary>
    internal static ServerClock CardClock(ServerClock? collected, ServerClock? openTabClock) =>
        ServerTimeHelper.ClockForServer(collected, openTabClock);

    /// <summary>
    /// Builds a loaded or empty view-model from the reader's flat, severity-sorted list, grouped into Critical, Warning and Info
    /// sections (empty ones omitted) in the reader's order. Critical and Warning start expanded and Info collapsed.
    /// <paramref name="serverClock"/> is the clock of the server the items belong to (#4766), carried onto each card for the
    /// Ask-AI prompt's window. <c>null</c> reads that window in UTC.
    /// </summary>
    public static LiteRecommendationsViewModel FromItems(
        IEnumerable<LiteRecommendationItem> items, ServerClock? serverClock = null)
    {
        var list = items as IReadOnlyList<LiteRecommendationItem> ?? items?.ToList()
                   ?? (IReadOnlyList<LiteRecommendationItem>)Array.Empty<LiteRecommendationItem>();

        if (list.Count == 0)
            return new(Array.Empty<LiteRecommendationSectionViewModel>(), LiteRecommendationsState.Empty, string.Empty);

        return new(GroupByIncident(list, serverClock ?? ServerClock.Utc), LiteRecommendationsState.Loaded, string.Empty);
    }

    /// <summary>
    /// The view-model of a pass that just ran (#12948). A pass that saw only part of its window is not "All clear": with no card
    /// it shows the coverage in place of the all-clear, and with cards the coverage joins the note above them.
    /// </summary>
    public static LiteRecommendationsViewModel FromGenerated(
        IReadOnlyList<LiteRecommendationItem> items, ServerClock? serverClock, WindowCoverage? coverage, string? replicaNote)
    {
        var partial = coverage is { IsPartial: true }
            ? $"PARTIAL COVERAGE: {coverage.Describe()}. The unobserved stretch could have held anything, and nothing here speaks for it."
            : null;
        if (partial is not null && items.Count == 0)
        {
            return WindowEmpty(string.IsNullOrWhiteSpace(replicaNote) ? partial : partial + " " + replicaNote);
        }

        return FromItems(items, serverClock).WithReplicaNote(string.Join(" ", new[] { partial, replicaNote }.Where(n => !string.IsNullOrWhiteSpace(n))));
    }

    /// <summary>
    /// Groups the reader's severity-sorted list into one collapsible section per INCIDENT: cards sharing an
    /// <see cref="LiteRecommendationItem.IncidentId"/> form one group headed by their highest-severity finding. A finding with no
    /// incident id is its own single-card group. Groups appear in severity order. A group expands unless it is Info-only.
    /// Mirrors the Dashboard's GroupByIncident.
    /// </summary>
    private static List<LiteRecommendationSectionViewModel> GroupByIncident(
        IReadOnlyList<LiteRecommendationItem> list, ServerClock serverClock)
    {
        var order = new List<string>();
        var buckets = new Dictionary<string, List<LiteRecommendationItem>>(StringComparer.Ordinal);
        var soloCount = 0;
        foreach (var item in list)
        {
            var key = string.IsNullOrEmpty(item.IncidentId) ? "__solo_" + soloCount++ : item.IncidentId;
            if (!buckets.TryGetValue(key, out var bucket))
            {
                bucket = new List<LiteRecommendationItem>();
                buckets[key] = bucket;
                order.Add(key);
            }
            bucket.Add(item);
        }

        var sections = new List<LiteRecommendationSectionViewModel>(order.Count);
        foreach (var key in order)
            sections.Add(BuildIncidentSection(buckets[key], serverClock));
        return sections;
    }

    /// <summary>
    /// Builds one incident section from its cards. The header names the primary (first) finding, the finding count and the
    /// incident severity, and the section expands unless the incident is Info-only.
    /// </summary>
    private static LiteRecommendationSectionViewModel BuildIncidentSection(
        IReadOnlyList<LiteRecommendationItem> incidentItems, ServerClock serverClock)
    {
        var cards = incidentItems
            .Select(i => new LiteRecommendationCardViewModel(i, serverClock))
            .ToList();
        var primary = cards[0]; // reader sorted severity-desc -> the first card is the incident primary
        foreach (var card in cards)
            card.ShowTitle = card.Title != primary.Title; // the section header already names the primary (#6159)
        var severity = primary.Severity;
        var header = RecommendationCardCore.IncidentHeader(primary.Title, cards.Count, (RecommendationSeverityBand)severity);
        return new LiteRecommendationSectionViewModel(
            severity, cards, expanded: severity != LiteRecommendationSeverity.Info, header);
    }

    /// <summary>
    /// Builds the MCP investigation prompt "Ask AI" copies to the clipboard. Pure, so the interpolation is testable. The window
    /// times are formatted in the timezone the caller passed. The text is shared with Darling (#6389) and keeps collected text
    /// inside its quotes.
    /// </summary>
    public static string BuildAskAiPrompt(string serverName, string title, DateTime from, DateTime to)
        => PerformanceMonitor.Analysis.RecommendationAskAiPrompt.Build(serverName, title, from, to);
}
