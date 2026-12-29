/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Three-band severity for the viewer's Recommendations surface, the mirror of Lite's <c>LiteRecommendationSeverity</c>. The
/// engine's <c>double</c> score (0-~2.0) maps onto it. Ordinals run Critical &gt; Warning &gt; Info so a descending enum sort
/// matches a descending severity sort.
/// </summary>
public enum RecommendationSeverity
{
    Info = 0,
    Warning = 1,
    Critical = 2
}

/// <summary>
/// The top-level state of the Recommendations surface, as Lite's <c>LiteRecommendationsState</c>. The service persists
/// insufficient data to the V19 <c>analysis_state</c> marker (<c>DarlingObservability.WriteAnalysisStateAsync</c>), so
/// a young deployment reads <see cref="InsufficientData"/>, not a false <see cref="Empty"/>.
/// </summary>
public enum RecommendationsState
{
    /// <summary>A read is in flight.</summary>
    Loading,

    /// <summary>
    /// Zero recommendations AND the persisted marker says the engine has not cleared its 24h minimum-history window, so "still
    /// collecting" shows rather than a false all-clear.
    /// </summary>
    InsufficientData,

    /// <summary>
    /// Zero recommendations AND the persisted marker records a window-empty pass (#3524/#3551): the span gate passed but the window
    /// collected zero facts, a dead collector or unreachable target, so a "collection appears broken" notice shows, never the
    /// all-clear.
    /// </summary>
    WindowEmpty,

    /// <summary>The read completed and produced zero recommendations — the all-clear.</summary>
    Empty,

    /// <summary>The read completed with one or more recommendations to render.</summary>
    Loaded
}

/// <summary>
/// An advise-only recommendation row (the viewer does not depend on Lite), built from a persisted
/// <see cref="AnalysisFinding"/>.
/// <para>No in-app Apply or mute: the viewer reads Postgres only, and mute lives on Alert History.</para>
/// </summary>
public sealed class RecommendationItem
{
    /// <summary>The three-band severity used for sorting and the badge glyph/colour.</summary>
    public RecommendationSeverity Severity { get; init; }

    /// <summary>The raw engine severity (0-~2.0), the secondary sort within a band.</summary>
    public double RawSeverity { get; init; }

    /// <summary>The affected database, or null for a server-scoped finding.</summary>
    public string? Database { get; init; }

    /// <summary>The one-line card heading.</summary>
    public string Title { get; init; } = string.Empty;

    /// <summary>The name other cards give this finding (<see cref="RecommendationCardCore.CoFiredTitleFor"/>).</summary>
    public string CoFiredTitle { get; init; } = string.Empty;

    /// <summary>
    /// Operator-facing advice prose from <see cref="FactAdvice.GetComposedForFinding"/> (remediation plus investigation line).
    /// Settable so the co-fired cross-reference can be appended after mapping.
    /// </summary>
    public string? AdviceText { get; set; }

    /// <summary>
    /// Copy-paste-ready T-SQL from the finding's PERSISTED <see cref="AnalysisFinding.Remediation"/> action, as the Dashboard's
    /// RecommendationsReader does (BuildCopyPasteFromAction). Null when the action carries no copy-paste target. Persisted
    /// findings do not store the ephemeral drill-down, so <see cref="FactRemediation.GenerateForFinding"/> returns null here.
    /// </summary>
    public string? CopyPasteSql { get; init; }

    /// <summary>
    /// The finding's PERSISTED remediation action (or null), the source of <see cref="CopyPasteSql"/>. The viewer has no legacy
    /// RecommendationSetting store, so a structured standing-config action (DB_CONFIG / RCSI / FILE_AUTOGROWTH_PERCENT) is the only
    /// signal that a finding is a config fix and not a time-bound incident. It gates the "Open in Active Queries" deep-link.
    /// </summary>
    public RemediationAction? Remediation { get; init; }

    /// <summary>
    /// The finding's incident id, the key the surface collapses cards under. Empty for findings analyzed before incident_id
    /// existed, which render as standalone single-card incidents.
    /// </summary>
    public string IncidentId { get; init; } = string.Empty;

    /// <summary>The monitored server's display name (for the Ask-AI prompt).</summary>
    public string ServerName { get; init; } = string.Empty;

    /// <summary>
    /// The finding's monitored-server id (<see cref="AnalysisFinding.ServerId"/>), which picks the tab the "Open in Active
    /// Queries" deep-link opens. A real id is never 0, so 0 means "no server anchor".
    /// </summary>
    public int ServerId { get; init; }

    /// <summary>UTC start of the finding's time window (analysis TimeRangeStart), or null.</summary>
    public DateTime? WindowStartUtc { get; init; }

    /// <summary>UTC end of the finding's time window (analysis TimeRangeEnd), or null.</summary>
    public DateTime? WindowEndUtc { get; init; }

    /// <summary>The finding's root fact key, which says where on a PostgreSQL server its link goes (#6134).</summary>
    public string RootFactKey { get; init; } = string.Empty;

    /// <summary>True when the finding's server runs PostgreSQL (#6134): its link must not open a SQL Server tab.</summary>
    public bool IsPostgres { get; init; }

    /// <summary>
    /// #10486: why this finding was NOT delivered to email or the webhooks, the routing gate's reason (a lone fact, no matched
    /// co-fire check), judged by <see cref="PerformanceMonitor.Notifications.FindingRoutingLens"/> as Lite's card does. Null when it
    /// paged, was below the notify floor, or no lens was supplied. The card shows it as the muted "Not paged" line.
    /// </summary>
    public string? NotPagedReason { get; init; }

    /// <summary>
    /// #10486: true when <see cref="NotPagedReason"/> rests on the shipped default route because the store's route column is NULL
    /// (darling.json's knob governs and the Viewer cannot read it). The card's line then says the route was assumed.
    /// </summary>
    public bool NotPagedRouteAssumed { get; init; }
}

/// <summary>
/// One recommendation rendered as a card: a plain DTO wrapping a <see cref="RecommendationItem"/> plus the display and
/// visibility flags the XAML binds to, so the affordance model and Ask-AI prompt are unit-testable. Mirrors Lite's
/// <c>LiteRecommendationCardViewModel</c>: advise-only (no Apply, no mute). Every card offers "Ask AI", and cards whose
/// persisted action carries a copy-paste statement also offer "Copy fix".
/// </summary>
public sealed class RecommendationCardViewModel
{
    /// <param name="item">The recommendation this card shows.</param>
    /// <param name="serverClock">
    /// The monitored server's own clock (#4766), for the Ask-AI prompt's window. <c>null</c> reads the window in UTC.
    /// </param>
    public RecommendationCardViewModel(RecommendationItem item, ServerClock? serverClock = null)
    {
        Item = item ?? throw new ArgumentNullException(nameof(item));
        /* #10486: the card text is the shared core's, the same one Lite's card wraps. */
        Core = new RecommendationCardCore(
            (RecommendationSeverityBand)item.Severity, RecommendationTitleText.Readable(item.Title), item.Database,
            item.AdviceText, item.CopyPasteSql, item.NotPagedReason, item.ServerName, item.WindowStartUtc, item.WindowEndUtc,
            serverClock, item.NotPagedRouteAssumed);
    }

    /// <summary>The underlying advise-only recommendation row.</summary>
    public RecommendationItem Item { get; }

    /// <summary>The shared card text (#10486).</summary>
    internal RecommendationCardCore Core { get; }

    /// <summary>The three-band severity (drives the badge glyph + colour).</summary>
    public RecommendationSeverity Severity => Item.Severity;

    /// <summary>Short uppercase severity label for the badge, e.g. "CRITICAL".</summary>
    public string SeverityLabel => Core.SeverityLabel;

    /// <summary>A glyph for the badge (Segoe MDL2 Assets code point) per severity, Lite's glyphs.</summary>
    public string SeverityGlyph => Core.SeverityGlyph;

    /// <summary>The card heading: the finding's headline, or its fact token read as words (<see cref="RecommendationTitleText"/>).</summary>
    public string Title => Core.Title;

    /// <summary>#6159: false when the section's header already carries this card's title, so the title is read once.</summary>
    public bool ShowTitle { get; internal set; } = true;

    /// <summary>
    /// The affected database wrapped in brackets for display, or empty for a server-scoped finding
    /// (so the database line collapses).
    /// </summary>
    public string DatabaseBracketed => Core.DatabaseBracketed;

    /// <summary>Whether a database line should be shown at all.</summary>
    public bool HasDatabase => Core.HasDatabase;

    /// <summary>The operator-facing advice prose, shown without the markdown backticks that the stored text keeps (#12805).</summary>
    public string? AdviceText => Core.AdviceText?.Replace("`", "", StringComparison.Ordinal);

    /// <summary>Whether there is advice prose to render.</summary>
    public bool HasAdvice => Core.HasAdvice;

    /// <summary>#10486: the "Not paged" line, the routing gate's reason this finding was kept off email and the webhooks,
    /// prefixed so the line reads as a status rather than as more advice. The prefix says the digest route was assumed when the
    /// store's route column is NULL. Empty when there is none.</summary>
    public string NotPagedText => Core.NotPagedText;

    /// <summary>Whether the not-paged line is shown (a delivered finding, or one below the notify floor, has nothing to say here).</summary>
    public bool ShowNotPaged => Core.ShowNotPaged;

    /// <summary>The copy-paste-ready fix T-SQL, if any.</summary>
    public string? CopyPasteSql => Core.CopyPasteSql;

    /// <summary>Whether "Copy fix" is shown: only when a copy-paste statement exists.</summary>
    public bool ShowCopyFix => Core.ShowCopyFix;

    /// <summary>
    /// Whether "Ask AI" is shown. Shown for every card — the Darling service exposes the same MCP
    /// investigation tools the prompt references, so any finding can be handed to AI.
    /// </summary>
    public bool ShowAskAi => true;

    // ---- "Open in Active Queries" deep-link (aggregate → per-server tab) ---------------

    /// <summary>The finding's monitored-server id, so the shell opens the right per-server tab.</summary>
    public int ServerId => Item.ServerId;

    /// <summary>Raw UTC start of the finding window (drives the deep-link read), or null.</summary>
    public DateTime? WindowStartUtc => Item.WindowStartUtc;

    /// <summary>Raw UTC end of the finding window (drives the deep-link read), or null.</summary>
    public DateTime? WindowEndUtc => Item.WindowEndUtc;

    /// <summary>
    /// Whether the row carries a standing config-fix action: <see cref="RemediationAction.DbConfigTargets"/>,
    /// <see cref="RemediationAction.RcsiTargets"/> (a DB_CONFIG action can carry only these) or
    /// <see cref="RemediationAction.FileGrowthTargets"/>. Force-plan and MISSING_INDEX stay incidents, as in Dashboard.
    /// </summary>
    private bool HasStructuredFixAction => FactRemediation.IsConfigFix(Item.Remediation);

    /// <summary>
    /// Whether this is a standing CONFIG-FIX finding rather than a time-bound incident. With no legacy RecommendationSetting
    /// store, the structured action is the only config-fix signal here.
    /// </summary>
    public bool IsConfigFix => HasStructuredFixAction;

    /// <summary>
    /// Whether this is a time-bound INCIDENT finding (CPU/memory/blocking/waits/plan-regression/missing-index), anything that is
    /// NOT a structured standing config fix. The Dashboard's <c>IsIncident</c> also checks <c>Setting == None</c>, which the viewer
    /// cannot observe. Incidents get the Active Queries deep-link and config fixes do not.
    /// </summary>
    public bool IsIncident => !HasStructuredFixAction;

    /// <summary>
    /// Whether the "Open in Active Queries" deep-link is shown: an INCIDENT finding that carries BOTH a time window (to scope the
    /// read) AND a server id (to open the right tab), ported from the Dashboard's <c>ShowOpenInActiveQueries => IsIncident</c>.
    /// A config-fix finding (AUTO_SHRINK, RCSI, autogrowth, MAXDOP) hides it even with a window and server, because Active Queries
    /// cannot explain a standing misconfiguration.
    /// </summary>
    public bool ShowOpenInActiveQueries =>
        IsIncident && Item.ServerId != 0 && Item.WindowStartUtc.HasValue && Item.WindowEndUtc.HasValue
        && LinkTarget != RecommendationLinkTarget.None
        && !FactKinds.IsStandingStateKey(Item.RootFactKey); // #7416: no running query explains a setting or a volume's free space

    /// <summary>
    /// Where the deep-link goes for this finding's engine (#6134): Active Queries on SQL Server, the PostgreSQL
    /// Activity tab on PostgreSQL, or none when this PostgreSQL server has no matching view.
    /// </summary>
    public RecommendationLinkTarget LinkTarget => RecommendationDeepLink.Resolve(Item.IsPostgres, Item.RootFactKey);

    /// <summary>The link button's label for this finding's engine.</summary>
    public string OpenLinkLabel => RecommendationDeepLink.Label(LinkTarget);

    /// <summary>The link button's tooltip for this finding's engine.</summary>
    public string OpenLinkToolTip => RecommendationDeepLink.ToolTip(LinkTarget);

    /// <summary>
    /// The UTC window the deep-link scopes Active Queries to: the finding's own window when it is a real range, widened to
    /// +/-<see cref="ViewerServerTab.DrillDownHalfWindowMinutes"/> (#1409) around the point for a degenerate (start &gt;= end)
    /// window so the read is never empty. Meaningful only when <see cref="ShowOpenInActiveQueries"/> is true, else a
    /// "now"-anchored band.
    /// </summary>
    public (DateTime FromUtc, DateTime ToUtc) DeepLinkWindowUtc()
    {
        var from = Item.WindowStartUtc ?? DateTime.UtcNow;
        var to = Item.WindowEndUtc ?? from;
        if (to <= from)
        {
            from = from.AddMinutes(-ViewerServerTab.DrillDownHalfWindowMinutes);
            to = to.AddMinutes(ViewerServerTab.DrillDownHalfWindowMinutes);
        }

        return (from, to);
    }

    /// <summary>
    /// The MCP investigation prompt copied by "Ask AI". The window is in the monitored server's local time, each end converted
    /// with the offset the server's clock had at that instant (#4766) so a finding on either side of a daylight saving change reads right.
    /// </summary>
    public string AskAiPrompt => Core.AskAiPrompt;

    /// <summary>
    /// The window of a finding that carries none, the shared <see cref="RecommendationAskAiPrompt.FallbackWindow"/>: the two hours
    /// before <paramref name="utcNow"/>, each end shown on <paramref name="serverClock"/> (#4766).
    /// </summary>
    internal static (DateTime From, DateTime To) FallbackWindow(ServerClock serverClock, DateTime utcNow)
        => PerformanceMonitor.Analysis.RecommendationAskAiPrompt.FallbackWindow(serverClock, utcNow);
}

/// <summary>
/// An incident group of cards, rendered as a collapsible section. Plain DTO so the grouping is
/// unit-testable. Mirrors Lite's <c>LiteRecommendationSectionViewModel</c>.
/// </summary>
public sealed class RecommendationSectionViewModel
{
    public RecommendationSectionViewModel(
        RecommendationSeverity severity, IReadOnlyList<RecommendationCardViewModel> cards, bool expanded,
        string header)
    {
        Severity = severity;
        Cards = cards ?? throw new ArgumentNullException(nameof(cards));
        IsExpanded = expanded;
        Header = header;
    }

    /// <summary>The severity of the section's primary (highest) finding.</summary>
    public RecommendationSeverity Severity { get; }

    /// <summary>The cards in this section, in the reader's severity-desc order.</summary>
    public IReadOnlyList<RecommendationCardViewModel> Cards { get; }

    /// <summary>How many cards the section holds.</summary>
    public int Count => Cards.Count;

    /// <summary>Whether the section's expander starts expanded.</summary>
    public bool IsExpanded { get; }

    /// <summary>The header label: primary finding + count (when &gt; 1) + severity.</summary>
    public string Header { get; }
}

/// <summary>
/// The WPF-free core of Recommendations: maps persisted rows to advise-only items, adds the co-fired cross-reference
/// and groups by incident. Mirrors Lite's reader and view-model. Each load builds a fresh instance, so there is no
/// <c>INotifyPropertyChanged</c>.
/// </summary>
public sealed class RecommendationsViewModel
{
    /// <summary>The incident sections, in severity order, or empty.</summary>
    public IReadOnlyList<RecommendationSectionViewModel> Sections { get; }

    /// <summary>The selected top-level state.</summary>
    public RecommendationsState State { get; }

    /// <summary>
    /// The message in the <see cref="RecommendationsState.InsufficientData"/> state: the engine's persisted message, or
    /// <see cref="DefaultInsufficientDataMessage"/> when it gave none. Empty in every other state.
    /// </summary>
    public string InsufficientDataMessage { get; }

    /// <summary>
    /// The message in the <see cref="RecommendationsState.WindowEmpty"/> state: the engine's persisted message (or
    /// <see cref="DefaultWindowEmptyMessage"/>) suffixed with the Collection Health pointer. Empty in every other state.
    /// </summary>
    public string WindowEmptyMessage { get; }

    /// <summary>The words of the <see cref="RecommendationsState.Empty"/> state: all clear only for a finished pass over a watched, recent window (#12948, #13021).</summary>
    public string EmptyMessage { get; private init; } = AllClearMessage;

    internal const string AllClearMessage = "All clear. No current recommendations.";

    internal const string NoAnalysisYetMessage = "No analysis has finished yet.";

    internal const string StateUnreadMessage = "The analysis state could not be read.";

    /// <summary>
    /// #5558: the one-sentence note shown above a Loaded or Empty list when the monitored node holds a secondary copy
    /// of some databases in an availability group (their per-database findings are the primary's), or null for none.
    /// </summary>
    public string? ReplicaNote { get; private set; }

    /// <summary>Sets <see cref="ReplicaNote"/> and returns this view-model, so a caller can chain it onto a factory.
    /// Only the Loaded and Empty states show it; the others replace the whole list area with their own message.</summary>
    public RecommendationsViewModel WithReplicaNote(string? note)
    {
        ReplicaNote = string.IsNullOrWhiteSpace(note) ? null : note;
        return this;
    }

    /// <summary>Total card count across all sections.</summary>
    public int TotalCount => Sections.Sum(s => s.Count);

    private RecommendationsViewModel(
        IReadOnlyList<RecommendationSectionViewModel> sections, RecommendationsState state, string insufficientDataMessage,
        string windowEmptyMessage = "")
    {
        Sections = sections;
        State = state;
        InsufficientDataMessage = insufficientDataMessage;
        WindowEmptyMessage = windowEmptyMessage;
    }

    /// <summary>The default insufficient-data prose when the engine supplied no message (mirrors Lite's).</summary>
    public const string DefaultInsufficientDataMessage = RecommendationCardCore.DefaultInsufficientDataMessage;

    /// <summary>Builds the loading-state view-model (no data yet, read in flight).</summary>
    public static RecommendationsViewModel Loading() =>
        new(Array.Empty<RecommendationSectionViewModel>(), RecommendationsState.Loading, string.Empty);

    /// <summary>The view-model of a read that failed: a note in the place of the cards, which is no all-clear (#13998).</summary>
    public static RecommendationsViewModel Failed() =>
        InsufficientData("The recommendations could not be read, so this is not an all-clear. The application log has the error. Try again.");

    /// <summary>
    /// Builds the insufficient-data view-model from the persisted analysis-state marker's message (the default when null or blank),
    /// mirroring Lite's <c>LiteRecommendationsViewModel.InsufficientData</c> with the V19 marker as source.
    /// </summary>
    public static RecommendationsViewModel InsufficientData(string? message) =>
        new(
            Array.Empty<RecommendationSectionViewModel>(),
            RecommendationsState.InsufficientData,
            RecommendationCardCore.InsufficientDataText(message));

    /// <summary>The default window-empty prose when the marker carried no message (mirrors Lite's).</summary>
    public const string DefaultWindowEmptyMessage = RecommendationCardCore.DefaultWindowEmptyMessage;

    /// <summary>
    /// Appended to every window-empty message so the operator lands on the surface that diagnoses a dead collector, the same
    /// pointer the MCP <c>analyze_server</c> tool appends. Mirrors Lite's.
    /// </summary>
    public const string WindowEmptyCollectionHealthPointer = RecommendationCardCore.WindowEmptyCollectionHealthPointer;

    /// <summary>
    /// Builds the window-empty view-model (#3524/#3551) from the persisted marker's message (the default when null or blank),
    /// suffixed with the Collection Health pointer. Mirrors Lite's <c>LiteRecommendationsViewModel.WindowEmpty</c>, with the V19
    /// marker's <see cref="AnalysisStateMarker.WindowEmpty"/> shape as source.
    /// </summary>
    public static RecommendationsViewModel WindowEmpty(string? message) =>
        new(
            Array.Empty<RecommendationSectionViewModel>(),
            RecommendationsState.WindowEmpty,
            string.Empty,
            RecommendationCardCore.WindowEmptyText(message?.TrimEnd()));

    /// <summary>
    /// Builds the view-model from the persisted rows and analysis-state markers. Rows arrive pre-sorted and grouping
    /// keeps that order. Any finding wins as Loaded, else <paramref name="insufficientData"/> (24h gate), else
    /// <paramref name="windowEmpty"/> (#3524, #3551), else Empty.
    /// <paramref name="serverClock"/> (#4766) sets the Ask-AI window on each card, null meaning UTC.
    /// <paramref name="forcePlanStates"/> and <paramref name="forcePlanStateUnavailableReason"/> render each card's
    /// command (<see cref="BuildCopyPasteSql"/>). <paramref name="routingLens"/> (#10486) judges "Not paged", null none.
    /// <paramref name="unwatchedNote"/> (#13021) replaces the all-clear, null meaning the last hours were watched and analyzed.
    /// </summary>
    public static RecommendationsViewModel FromFindings(
        IReadOnlyList<ViewerFindingRow> rows, string serverName, ServerClock? serverClock = null,
        bool insufficientData = false, string? insufficientDataMessage = null,
        bool windowEmpty = false, string? windowEmptyMessage = null, bool isPostgres = false,
        IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? forcePlanStates = null,
        string? forcePlanStateUnavailableReason = null, PerformanceMonitor.Notifications.FindingRoutingLens? routingLens = null,
        bool noPassYet = false, bool stateReadFailed = false, string? unwatchedNote = null)
    {
        if (rows is null || rows.Count == 0)
            return ZeroFindingState(insufficientData, insufficientDataMessage, windowEmpty, windowEmptyMessage, noPassYet, stateReadFailed, unwatchedNote);

        var items = new List<RecommendationItem>(rows.Count);
        foreach (var row in rows)
        {
            if (row is null)
                continue;
            items.Add(MapItem(row, serverName, isPostgres, forcePlanStates, forcePlanStateUnavailableReason, routingLens));
        }

        if (items.Count == 0)
            return ZeroFindingState(insufficientData, insufficientDataMessage, windowEmpty, windowEmptyMessage, noPassYet, stateReadFailed, unwatchedNote);

        AppendCoFired(items);
        return new(GroupByIncident(items, serverClock ?? ServerClock.Utc), RecommendationsState.Loaded, string.Empty);
    }

    /// <summary>
    /// Picks the state for a zero-finding read: <see cref="RecommendationsState.InsufficientData"/> when the marker says the
    /// 24h data-span gate is not cleared, <see cref="RecommendationsState.WindowEmpty"/> when it records a window-empty pass
    /// (#3524/#3551), else <see cref="RecommendationsState.Empty"/>. The writer makes the two marker shapes mutually exclusive,
    /// and insufficient-data is checked first defensively.
    /// </summary>
    private static RecommendationsViewModel ZeroFindingState(
        bool insufficientData, string? insufficientMessage, bool windowEmpty, string? windowEmptyMessage, bool noPassYet, bool stateReadFailed,
        string? unwatchedNote)
    {
        if (insufficientData)
            return InsufficientData(insufficientMessage);
        if (windowEmpty)
            return WindowEmpty(windowEmptyMessage);
        return new(Array.Empty<RecommendationSectionViewModel>(), RecommendationsState.Empty, string.Empty)
        {
            EmptyMessage = stateReadFailed ? StateUnreadMessage : noPassYet ? NoAnalysisYetMessage : unwatchedNote ?? AllClearMessage
        };
    }

    /// <summary>
    /// Maps one persisted row to a <see cref="RecommendationItem"/>: Title, severity and database match the grid, advice
    /// comes from <see cref="FactAdvice"/>, SQL from the persisted action (<see cref="BuildCopyPasteSql"/>).
    /// </summary>
    internal static RecommendationItem MapItem(
        ViewerFindingRow row, string serverName, bool isPostgres = false,
        IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? forcePlanStates = null,
        string? forcePlanStateUnavailableReason = null, PerformanceMonitor.Notifications.FindingRoutingLens? routingLens = null)
    {
        var finding = row.Finding;
        var advice = FactAdvice.GetComposedForFinding(finding);

        return new RecommendationItem
        {
            Severity = ToSeverity(row.RawSeverity),
            RawSeverity = row.RawSeverity,
            Database = string.IsNullOrEmpty(row.DatabaseName) ? null : row.DatabaseName,
            Title = row.Title,
            CoFiredTitle = RecommendationCardCore.CoFiredTitleFor(finding, row.Title),
            // #6135: the PostgreSQL blocks are written for agents too (tool names, how the engine judged it).
            // The card keeps what happened and what to do; MCP readers still get the whole block.
            AdviceText = PgTargetAdvice.IsPgKey(finding.RootFactKey)
                ? ComposeShortPostgresAdvice(advice)
                : ComposeAdvice(advice),
            CopyPasteSql = BuildCopyPasteSql(finding.Remediation, forcePlanStates, forcePlanStateUnavailableReason),
            Remediation = finding.Remediation,
            IncidentId = finding.IncidentId,
            ServerName = serverName ?? string.Empty,
            ServerId = finding.ServerId,
            WindowStartUtc = AsUtc(finding.TimeRangeStart),
            WindowEndUtc = AsUtc(finding.TimeRangeEnd),
            RootFactKey = finding.RootFactKey ?? string.Empty,
            IsPostgres = isPostgres,
            /* #10486: read off the persisted fields (root key, confidence, chain length) through the shared lens, as Lite's
               card is; null when the finding paged, was below the floor, or no lens was supplied. */
            NotPagedReason = routingLens?.NotPagedReason(finding),
            NotPagedRouteAssumed = routingLens?.RouteAssumed == true
        };
    }

    /// <summary>
    /// #10486: the lens the cards' "Not paged" line is judged by, from the store's alert settings row: its notify floor (clamped as
    /// the service clamps it) and its uncorroborated-finding route. A NULL route column means darling.json's knob governs and the
    /// Viewer cannot read it, so the lens takes the knob's shipped default (the digest) and marks the route as assumed. Null for no
    /// row, so no card shows the line.
    /// </summary>
    internal static PerformanceMonitor.Notifications.FindingRoutingLens? RoutingLensFor(AlertSettingsRow? row)
    {
        if (row is null)
        {
            return null;
        }

        var route = PerformanceMonitor.Notifications.FindingRouting.TryParseRoute(row.AnalysisUncorroboratedRoute);
        return new PerformanceMonitor.Notifications.FindingRoutingLens(
            Math.Clamp(row.AnalysisNotifySeverity, 0.0, 2.0),
            route ?? PerformanceMonitor.Notifications.FindingRoute.Digest)
        {
            RouteAssumed = route is null
        };
    }

    /// <summary>
    /// Maps an engine finding's <c>double</c> severity onto the band with the SAME cutoffs as both apps' recommendation readers
    /// and <see cref="ViewerDataService.SeverityBand"/>: &gt;= 1.5 Critical, &gt;= 0.75 Warning, else Info.
    /// </summary>
    internal static RecommendationSeverity ToSeverity(double severity) =>
        (RecommendationSeverity)RecommendationCardCore.Band(severity);

    /// <summary>
    /// Composes the advice prose from an <see cref="AdviceBlock"/>: the remediation line plus the investigation line when present.
    /// Null when no advice matched the root fact key.
    /// </summary>
    internal static string? ComposeAdvice(AdviceBlock? advice) => RecommendationCardCore.ComposeAdvice(advice);

    /// <summary>
    /// #6135: the card text for a PostgreSQL finding: one line of what was seen (the investigation's first sentence) and up to two
    /// of what to do (the remediation's first). A sentence that names an MCP tool or an internal term is dropped whole so no half
    /// sentence is left. The full block stays in the MCP and agent reads. Null when nothing is left to show.
    /// </summary>
    internal static string? ComposeShortPostgresAdvice(AdviceBlock? advice)
    {
        if (advice is null)
            return null;

        var seen = FirstPlainSentences(advice.Investigation, 1);
        var todo = FirstPlainSentences(advice.Remediation, 2);
        if (seen.Length == 0 && todo.Length == 0)
            return null;
        if (seen.Length == 0)
            return todo;
        return todo.Length == 0 ? seen : seen + "\n" + todo;
    }

    private static readonly System.Text.RegularExpressions.Regex s_sentenceBreak =
        new(@"(?<=[.!?])\s+(?=[A-Z0-9])", System.Text.RegularExpressions.RegexOptions.CultureInvariant);

    /// <summary>MCP tool names (get_pg_...) and the agent-side vocabulary a viewer reader has no use for.</summary>
    private static readonly System.Text.RegularExpressions.Regex s_agentOnlyTerm =
        new(@"\bget_[a-z0-9_]+|\bMCP\b|\bFALLBACK\b|\bfleet\b|\bfifty\b|\bagents?\b",
            System.Text.RegularExpressions.RegexOptions.CultureInvariant | System.Text.RegularExpressions.RegexOptions.IgnoreCase);

    private static string FirstPlainSentences(string? text, int count)
    {
        if (string.IsNullOrWhiteSpace(text))
            return string.Empty;

        var kept = s_sentenceBreak.Split(text.Trim())
            .Select(x => x.Trim())
            .Where(x => x.Length > 0 && !s_agentOnlyTerm.IsMatch(x))
            .Take(count);
        return string.Join(" ", kept);
    }

    /// <summary>
    /// The card's copy-paste T-SQL from the PERSISTED <see cref="RemediationAction"/> via
    /// <see cref="FactRemediation.RenderCopyPasteCommand"/>, since drill-down is not stored. RCSI carries its risk
    /// disclosure as a header. Null when nothing is renderable.
    /// <para>A blocked force-plan target gets only its blockers as comments. Null <paramref name="states"/> with a
    /// <paramref name="stateUnavailableReason"/> keeps every statement and opens with
    /// <see cref="FactRemediation.StateNotReadPrefix"/>.</para>
    /// </summary>
    internal static string? BuildCopyPasteSql(
        RemediationAction? action,
        IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? states = null,
        string? stateUnavailableReason = null) =>
        FactRemediation.RenderCopyPasteCommand(action, states, stateUnavailableReason);

    /// <summary>
    /// Appends a "what else fired in this analysis window" cross-reference to each card's advice text (correlate-and-focus slice 1).
    /// Render-time, and a no-op for a single card. Mirrors Lite's and the Dashboard's reader.
    /// </summary>
    internal static void AppendCoFired(List<RecommendationItem> items) =>
        RecommendationCardCore.AppendCoFired(items, it => it.CoFiredTitle, it => it.RawSeverity, it => it.AdviceText, (it, text) => it.AdviceText = text);

    /// <summary>
    /// Groups the severity-sorted items into one collapsible section per INCIDENT: cards sharing an
    /// <see cref="RecommendationItem.IncidentId"/> form one group headed by the highest-severity finding. A finding with no
    /// incident id is its own group. Groups keep severity order and expand unless Info-only. Mirrors Lite's GroupByIncident.
    /// </summary>
    private static List<RecommendationSectionViewModel> GroupByIncident(
        IReadOnlyList<RecommendationItem> list, ServerClock serverClock)
    {
        var order = new List<string>();
        var buckets = new Dictionary<string, List<RecommendationItem>>(StringComparer.Ordinal);
        var soloCount = 0;
        foreach (var item in list)
        {
            var key = string.IsNullOrEmpty(item.IncidentId) ? "__solo_" + soloCount++ : item.IncidentId;
            if (!buckets.TryGetValue(key, out var bucket))
            {
                bucket = new List<RecommendationItem>();
                buckets[key] = bucket;
                order.Add(key);
            }
            bucket.Add(item);
        }

        var sections = new List<RecommendationSectionViewModel>(order.Count);
        foreach (var key in order)
            sections.Add(BuildIncidentSection(buckets[key], serverClock));
        return sections;
    }

    /// <summary>
    /// Builds one incident section from its cards (in severity-desc order). The header names the first finding, the finding count
    /// and the incident severity, and the section expands unless Info-only. Mirrors Lite's BuildIncidentSection.
    /// </summary>
    private static RecommendationSectionViewModel BuildIncidentSection(
        IReadOnlyList<RecommendationItem> incidentItems, ServerClock serverClock)
    {
        var cards = incidentItems
            .Select(i => new RecommendationCardViewModel(i, serverClock))
            .ToList();
        var primary = cards[0]; // severity-desc sorted -> the first card is the incident primary
        foreach (var card in cards)
            card.ShowTitle = card.Title != primary.Title; // the section header already names the primary (#6159)
        var severity = primary.Severity;
        var header = RecommendationCardCore.IncidentHeader(primary.Title, cards.Count, (RecommendationSeverityBand)severity);
        return new RecommendationSectionViewModel(
            severity, cards, expanded: severity != RecommendationSeverity.Info, header);
    }

    /// <summary>
    /// Builds the MCP investigation prompt "Ask AI" copies for a finding, ported from Lite's prompt. Pure so the interpolation is
    /// unit-testable. The window times use whatever timezone the caller passed (the card passes server-local).
    /// </summary>
    public static string BuildAskAiPrompt(string serverName, string title, DateTime from, DateTime to)
        => PerformanceMonitor.Analysis.RecommendationAskAiPrompt.Build(serverName, title, from, to);

    /// <summary>
    /// #6135: the status line with the Overview card's offline sentence after it for an offline server, so findings
    /// from the last collection do not read as current. Unchanged for a server that is not offline.
    /// </summary>
    internal static string WithOfflineNote(string status, bool offline)
    {
        if (!offline)
            return status;
        return string.IsNullOrEmpty(status) ? FleetRollup.OfflineNote : status + ". " + FleetRollup.OfflineNote;
    }

    /// <summary>
    /// #13771: the findings that still describe the server and the time of the analysis the tab shows. A quiet pass newer than the batch ends it, and
    /// its own time is then the tab's. The time is null when there is neither a finding nor a quiet pass.
    /// </summary>
    internal static (List<ViewerFindingRow> Rows, DateTime? AnalyzedUtc) CurrentFindings(
        IReadOnlyList<ViewerFindingRow> rows, AnalysisStateMarker? state)
    {
        var quiet = state?.QuietPassUtc;
        var current = rows.Where(r => QuietPass.Stands(r.Finding, quiet)).ToList();
        var batchStands = current.Count > 0
            && (quiet is null || current.Any(IsOfAPass));
        return (current, batchStands ? current[0].Finding.AnalysisTime : quiet);
    }

    /// <summary>Whether a whole analysis pass stored the finding. The detector of repeated statements also stores its own between passes.</summary>
    private static bool IsOfAPass(ViewerFindingRow row) =>
        !string.Equals(row.Finding.RootFactKey, SameStatementPileupDetector.RootFactKey, StringComparison.Ordinal);

    /// <summary>The note above the list. Findings that a later pass left standing because it could not judge the server carry that pass's
    /// message (#13879). With no finding, the list itself shows it. A newer pass on demand stores its findings and leaves the state row.</summary>
    internal static string? NoteAboveCards(IReadOnlyList<ViewerFindingRow> rows, AnalysisStateMarker? state, string? replicaNote) =>
        rows.Count > 0 && state is { WindowEmpty: true, Message: { } message } && !rows.Any(r => IsOfAPass(r) && r.Finding.AnalysisTime > state.AnalysisTimeUtc)
            ? replicaNote is null ? message.TrimEnd() : message.TrimEnd() + " " + replicaNote
            : replicaNote;

    /// <summary>
    /// The tab's status line: when the newest analysis ran, in the display mode with its zone, converted on
    /// <paramref name="serverClock"/> (#4766). Pure.
    /// </summary>
    internal static string FormatLastAnalyzed(DateTime analysisTimeUtc, TimeDisplayMode mode)
    {
        /* #8576: the page's own refresh stamp is fleet-wide (this machine's zone in Local mode, UTC otherwise), and this line used to
           read the server's offset ("(UTC-05:00)") beside it, a second clock on one tab. It now takes the refresh stamp's clock and
           names it in the same words, "2026-06-01 15:00:00 UTC". */
        return $"Last analyzed {ViewerTimeHelper.FormatFleetWide(analysisTimeUtc, "yyyy-MM-dd HH:mm:ss", mode)}";
    }

    /// <summary>
    /// Stamps a nullable engine timestamp as UTC (the pipeline records TimeRangeStart/End in UTC; the
    /// PG read-back tags them Utc, but re-stamp defensively). Null passes through.
    /// </summary>
    private static DateTime? AsUtc(DateTime? value) =>
        value is null ? null : DateTime.SpecifyKind(value.Value, DateTimeKind.Utc);
}
