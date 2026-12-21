/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Analysis.Recommendations;

/// <summary>
/// The data layer for the Lite Recommendations surface. Reads the engine findings a server persisted to DuckDB (via
/// <see cref="FindingStore.GetRecentFindingsAsync"/>) and maps each to a <see cref="LiteRecommendationItem"/>. Mirrors the
/// Dashboard's <c>RecommendationsReader</c> (engine severity banding, latest batch only). Lite has no legacy critical_issues
/// store and no de-dupe across producers.
///
/// <para>
/// Advice prose comes from the shared <see cref="FactAdvice"/> table keyed on the finding's root fact key. The copy-paste T-SQL
/// comes from the finding's persisted <see cref="PerformanceMonitor.Analysis.RemediationAction"/> (<c>remediation_action_json</c>)
/// rendered by <see cref="FactRemediation.RenderCopyPasteCommand"/>, the source the Darling viewer's Copy-fix uses, so both
/// produce byte-identical commands. <see cref="FactRemediation.GenerateForFinding"/> is the fallback for a finding still
/// carrying its ephemeral drill-down. A finding with no execution shape renders advise-only.
/// </para>
///
/// <para>
/// The per-row mappers are <c>internal static</c> so the finding to card mapping can be tested without a database or UI.
/// </para>
/// </summary>
public sealed class LiteRecommendationsReader
{
    private readonly FindingStore _findingStore;

    public LiteRecommendationsReader(FindingStore findingStore)
    {
        _findingStore = findingStore ?? throw new ArgumentNullException(nameof(findingStore));
    }

    /// <summary>
    /// Reads the latest analysis batch for the server and returns the mapped advise-only cards sorted by severity descending.
    /// <paramref name="hoursBack"/> bounds the read (see <see cref="LatestBatchOnly"/>). <paramref name="serverName"/> is
    /// carried onto each card for the Ask-AI prompt.
    /// </summary>
    public async Task<List<LiteRecommendationItem>> GetRecommendationsAsync(
        int serverId, string serverName, int hoursBack = 24, int limit = 100)
    {
        var findings = await _findingStore.GetRecentFindingsAsync(serverId, hoursBack, limit);
        /* #3712: the two knobs the notification path applied when these findings fired, so the grid's
           not-paged marker and the gate's decision read the same settings. */
        var lens = new FindingRoutingLens(App.AnalysisNotifySeverity, App.AnalysisUncorroboratedRoute);
        return await MapWithForcePlanStateAsync(
            findings, serverName, lens, batch => _findingStore.TryGetForcePlanTargetStatesAsync(serverId, batch));
    }

    /// <summary>
    /// Reads the forcing state behind the shown batch's force-plan targets once, and maps the findings to cards over it (#8542),
    /// so a card gives no force statement for a plan the store blocks. A failed read withholds nothing and its reason rides to
    /// the card, whose command then opens by saying no target was checked. Both the stored load
    /// (<see cref="GetRecommendationsAsync"/>) and Generate now go through here.
    /// </summary>
    /// <param name="readForcePlanStates">The state read for a set of findings: the dictionary and a null
    /// reason, or null and why the read failed.</param>
    internal static async Task<List<LiteRecommendationItem>> MapWithForcePlanStateAsync(
        IReadOnlyList<AnalysisFinding> findings, string serverName, FindingRoutingLens? lens,
        Func<IReadOnlyList<AnalysisFinding>, Task<(IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? States, string? UnavailableReason)>> readForcePlanStates)
    {
        ArgumentNullException.ThrowIfNull(readForcePlanStates);
        var (forcePlanStates, forcePlanStateNote) = await readForcePlanStates(LatestBatchOnly(findings));
        return MapFindings(findings, serverName, lens, forcePlanStates, forcePlanStateNote);
    }

    /// <summary>
    /// Maps a finding list (ordered <c>analysis_time DESC, severity DESC</c> by the store) to the sorted advise-only card list.
    /// Pure over the inputs. The forcing state and the reason it could not be read are required so a caller says what it read
    /// (#8542). <see cref="MapWithForcePlanStateAsync"/> reads and passes them.
    /// </summary>
    internal static List<LiteRecommendationItem> MapFindings(
        IReadOnlyList<AnalysisFinding> findings, string serverName, FindingRoutingLens? lens,
        IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? forcePlanStates,
        string? forcePlanStateUnavailableReason)
    {
        var latest = LatestBatchOnly(findings);

        var items = new List<LiteRecommendationItem>(latest.Count);
        foreach (var finding in latest)
        {
            if (finding is null)
                continue;
            items.Add(MapFinding(finding, serverName, lens, forcePlanStates, forcePlanStateUnavailableReason));
        }

        items.Sort(CompareForDisplay);
        AppendCoFired(items);
        return items;
    }

    /// <summary>
    /// Appends a "what else fired in this analysis window" cross-reference to each card's advice text. Render-time, so it always
    /// reflects the current batch. No-op for a single card.
    /// </summary>
    private static void AppendCoFired(List<LiteRecommendationItem> items) =>
        RecommendationCardCore.AppendCoFired(items, it => it.Title, it => it.RawSeverity, it => it.AdviceText, (it, text) => it.AdviceText = text);

    /// <summary>
    /// Keeps only the most-recent analysis run's findings, because <see cref="FindingStore.GetRecentFindingsAsync"/> returns
    /// EVERY batch in the window and each run would otherwise add another card per finding. Mirrors the Dashboard reader.
    /// </summary>
    internal static IReadOnlyList<AnalysisFinding> LatestBatchOnly(IReadOnlyList<AnalysisFinding> findings)
    {
        if (findings is null || findings.Count <= 1)
            return findings ?? Array.Empty<AnalysisFinding>();

        var latest = findings[0].AnalysisTime; // ordered DESC -> [0] is the most recent batch
        var latestOnly = new List<AnalysisFinding>(findings.Count);
        foreach (var f in findings)
        {
            if (f is not null && f.AnalysisTime == latest)
                latestOnly.Add(f);
        }

        return latestOnly;
    }

    /// <summary>
    /// Maps one engine <see cref="AnalysisFinding"/> to a <see cref="LiteRecommendationItem"/>. Advice comes from
    /// <see cref="FactAdvice"/> for the root fact key. The copy-paste command comes from the persisted
    /// <see cref="AnalysisFinding.Remediation"/> via <see cref="BuildCopyPasteSql"/>, falling back to
    /// <see cref="FactRemediation.GenerateForFinding"/> for a finding still carrying its drill-down. Null renders advise-only.
    /// </summary>
    /// <param name="lens">#3712: the notify floor and routing knob to judge the not-paged marker by. Null computes no marker.</param>
    /// <param name="forcePlanStates">#8542: the read-time forcing state of the finding's force-plan targets.
    /// Null withholds no statement.</param>
    /// <param name="forcePlanStateUnavailableReason">Why that state could not be read, when it could not: the
    /// command then opens by saying no target was checked.</param>
    internal static LiteRecommendationItem MapFinding(
        AnalysisFinding finding, string serverName, FindingRoutingLens? lens = null,
        IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? forcePlanStates = null,
        string? forcePlanStateUnavailableReason = null)
    {
        // Value-stated advice frozen into StoryText at analysis time (current MAXDOP/CTFP/etc.),
        // with the static block as the fallback for legacy findings. StoryText now holds advice
        // JSON, never the old (always-empty) story prose, so it is no longer a Title/text fallback.
        var advice = FactAdvice.GetComposedForFinding(finding);

        return new LiteRecommendationItem
        {
            Severity = SeverityBand(finding.Severity),
            RawSeverity = finding.Severity,
            Database = string.IsNullOrEmpty(finding.DatabaseName) ? null : finding.DatabaseName,
            Title = RecommendationCardCore.TitleFor(finding),
            AdviceText = ComposeAdvice(advice),
            // Persisted-action render is the PRIMARY source (mirrors the Darling viewer); the live
            // drill-down generator is only a fallback when no action was persisted (see class remarks).
            CopyPasteSql = NullIfEmpty(BuildCopyPasteSql(finding.Remediation, forcePlanStates, forcePlanStateUnavailableReason))
                        ?? NullIfEmpty(FactRemediation.GenerateForFinding(finding, forcePlanStates, forcePlanStateUnavailableReason)),
            IncidentId = finding.IncidentId,
            ServerName = serverName ?? string.Empty,
            WindowStartUtc = AsUtc(finding.TimeRangeStart),
            WindowEndUtc = AsUtc(finding.TimeRangeEnd),
            /* #3712: read off the persisted fields (root key, confidence, chain length) through the shared
               lens; null when the finding paged, was below the floor, or no lens was supplied. */
            NotPagedReason = lens?.NotPagedReason(finding)
        };
    }

    /// <summary>
    /// Rebuilds a card's copy-paste T-SQL from the finding's PERSISTED <see cref="RemediationAction"/> through the shared
    /// <see cref="FactRemediation.RenderCopyPasteCommand"/>, so a Lite and a Darling card produce byte-identical commands.
    /// Lite has no in-app executor. Null when the action is null or carries no renderable target.
    /// </summary>
    internal static string? BuildCopyPasteSql(
        RemediationAction? action,
        IReadOnlyDictionary<ForcePlanTargetKey, ForcePlanTargetState>? forcePlanStates = null,
        string? forcePlanStateUnavailableReason = null) =>
        FactRemediation.RenderCopyPasteCommand(action, forcePlanStates, forcePlanStateUnavailableReason);

    /// <summary>
    /// Maps an engine finding's <c>double</c> severity onto the canonical band, with the Dashboard reader's cutoffs:
    /// <c>&gt;= 1.5</c> Critical, <c>&gt;= 0.75</c> Warning, else Info.
    /// </summary>
    internal static LiteRecommendationSeverity SeverityBand(double severity) =>
        (LiteRecommendationSeverity)RecommendationCardCore.Band(severity);

    /// <summary>
    /// Composes the advice prose from a <see cref="AdviceBlock"/>: the remediation line, then the investigation line when present.
    /// Null when no advice matched the root fact key.
    /// </summary>
    internal static string? ComposeAdvice(AdviceBlock? advice) => RecommendationCardCore.ComposeAdvice(advice);

    /// <summary>
    /// Total display order: canonical severity desc, raw severity desc, database (ordinal, case-insensitive), then title, so it is
    /// deterministic regardless of input order.
    /// </summary>
    private static int CompareForDisplay(LiteRecommendationItem x, LiteRecommendationItem y)
    {
        // Higher band first (enum ordinals are Info<Warning<Critical, so descending).
        int bySeverity = ((int)y.Severity).CompareTo((int)x.Severity);
        if (bySeverity != 0)
            return bySeverity;

        int byRaw = y.RawSeverity.CompareTo(x.RawSeverity);
        if (byRaw != 0)
            return byRaw;

        int byDb = string.Compare(
            x.Database ?? string.Empty, y.Database ?? string.Empty, StringComparison.OrdinalIgnoreCase);
        if (byDb != 0)
            return byDb;

        return string.Compare(x.Title, y.Title, StringComparison.Ordinal);
    }

    /// <summary>Returns null for a null/empty/whitespace string, else the trimmed-nothing original.</summary>
    private static string? NullIfEmpty(string? value) =>
        string.IsNullOrWhiteSpace(value) ? null : value;

    /// <summary>
    /// Stamps a nullable engine timestamp as UTC. The analysis pipeline records the window in UTC and the DuckDB read-back can
    /// return Kind=Unspecified.
    /// </summary>
    private static DateTime? AsUtc(DateTime? value) =>
        value is null ? null : DateTime.SpecifyKind(value.Value, DateTimeKind.Utc);
}
