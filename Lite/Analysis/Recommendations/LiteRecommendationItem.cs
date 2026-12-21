/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitorLite.Analysis.Recommendations;

/// <summary>
/// Canonical three-band severity for the Lite Recommendations surface. The analysis engine's <c>double</c> score (0 to about 2.0)
/// maps onto this enum so one list sorts and renders consistently. Ordinals run Critical &gt; Warning &gt; Info so a descending
/// sort on the enum matches a descending sort on severity. Lite-local mirror of the Dashboard's CanonicalSeverity.
/// </summary>
public enum LiteRecommendationSeverity
{
    Info = 0,
    Warning = 1,
    Critical = 2
}

/// <summary>
/// A single Lite Recommendations row, a plain object with no WPF dependency so the reader's mapping is testable without a UI or
/// database. Built by <see cref="LiteRecommendationsReader"/> from an <see cref="PerformanceMonitor.Analysis.AnalysisFinding"/>.
///
/// <para>
/// Lite offers a COPYABLE remediation command and has NO in-app Apply path (#2138). The cause is Lite's store: its DuckDB file is
/// per-workstation, so two operators on one server would each hold half of a remediation journal, and the auto-force bot's
/// own-forces-only invariant needs one shared store. A card offers the diagnosis, the copy-paste T-SQL rendered from the persisted
/// <see cref="PerformanceMonitor.Analysis.RemediationAction"/> by the shared renderer the Darling viewer uses (byte-identical),
/// and an "Ask AI" MCP prompt.
/// </para>
/// </summary>
public sealed class LiteRecommendationItem
{
    /// <summary>The three-band severity used for sorting and the badge/icon.</summary>
    public LiteRecommendationSeverity Severity { get; set; }

    /// <summary>
    /// The raw engine severity (<c>double</c>, 0–~2.0) used as the secondary sort within a
    /// band so two findings in the same band still order by their underlying score.
    /// </summary>
    public double RawSeverity { get; set; }

    /// <summary>The affected database, or null/empty for a server-scoped finding.</summary>
    public string? Database { get; set; }

    /// <summary>The one-line title shown as the card heading.</summary>
    public string Title { get; set; } = string.Empty;

    /// <summary>
    /// Operator-facing advice prose, composed from <see cref="PerformanceMonitor.Analysis.FactAdvice"/> for the finding's root
    /// fact key. Falls back to the finding's story text. Null only when neither is available.
    /// </summary>
    public string? AdviceText { get; set; }

    /// <summary>
    /// Copy-paste-ready T-SQL rendered from the finding's persisted <see cref="PerformanceMonitor.Analysis.RemediationAction"/> by
    /// <see cref="PerformanceMonitor.Analysis.FactRemediation.RenderCopyPasteCommand"/>, the renderer the Darling viewer's Copy-fix
    /// uses. Null when the finding carries no execution shape, and such cards render advise-only.
    /// </summary>
    public string? CopyPasteSql { get; set; }

    /// <summary>
    /// The finding's incident id, the key the surface collapses cards under so related findings render as one report.
    /// Empty for findings analyzed before incident_id existed, and the view-model treats it as a standalone single-card incident.
    /// </summary>
    public string IncidentId { get; set; } = string.Empty;

    /// <summary>The monitored server's display name (for the Ask-AI prompt).</summary>
    public string ServerName { get; set; } = string.Empty;

    /// <summary>
    /// UTC start of the time window the finding pertains to (the analysis <c>TimeRangeStart</c>), for the Ask-AI prompt's window.
    /// Null when the finding carried no time bound.
    /// </summary>
    public DateTime? WindowStartUtc { get; set; }

    /// <summary>UTC end of the finding time window (the analysis <c>TimeRangeEnd</c>). Null when absent.</summary>
    public DateTime? WindowEndUtc { get; set; }

    /// <summary>
    /// #3712: why this finding was NOT delivered to email, the webhooks or the tray: the corroboration gate's reason (a lone fact,
    /// no matched co-fire check). Null when it was delivered, was never a delivery candidate (below the notify floor), or the
    /// reader was given no <see cref="PerformanceMonitor.Notifications.FindingRoutingLens"/>. The card renders it as a muted
    /// "Not paged" line.
    /// </summary>
    public string? NotPagedReason { get; set; }
}
