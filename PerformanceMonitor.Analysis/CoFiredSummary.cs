using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Builds the "what else fired in this analysis window" cross-reference shared by both apps' recommendation surfaces and
/// both MCP tools: a flat factual list, capped, highest severity first. It groups and persists nothing.
/// </summary>
public static class CoFiredSummary
{
    /// <summary>How many sibling titles to name before collapsing the rest into "(+N more)".</summary>
    public const int DefaultCap = 3;

    /// <summary>
    /// Default lead-in for the analysis-window surfaces. The incident-scoped alert path passes <see cref="IncidentLeadIn"/> to
    /// match its "Co-fired in this incident" heading.
    /// </summary>
    public const string WindowLeadIn = "Also surfaced in this analysis window:";

    /// <summary>
    /// Incident-scoped lead-in for <c>AnalysisNotificationService</c>'s per-incident alert, where the
    /// named siblings are the OTHER findings in the same incident (not the whole window).
    /// </summary>
    public const string IncidentLeadIn = "Also fired in this incident:";

    /// <summary>
    /// The distinct other finding titles in the same analysis window, highest severity first, excluding
    /// <paramref name="ownTitle"/>. <paramref name="windowTitles"/> pairs every card title in the window with its raw severity.
    /// </summary>
    public static IReadOnlyList<string> OtherTitles(
        string? ownTitle, IEnumerable<(string Title, double Severity)> windowTitles)
    {
        if (windowTitles is null)
            return Array.Empty<string>();

        return windowTitles
            .Where(t => !string.IsNullOrWhiteSpace(t.Title)
                     && !string.Equals(t.Title, ownTitle, StringComparison.Ordinal))
            .OrderByDescending(t => t.Severity)
            .Select(t => t.Title)
            .Distinct(StringComparer.Ordinal) // LINQ-to-objects Distinct keeps first (highest-severity) occurrence
            .ToList();
    }

    /// <summary>
    /// A one-line cross-reference ("{leadIn} A; B; C (+N more).") for a card's advice text or an alert detail, or null when
    /// there is nothing to name. Callers pass <paramref name="leadIn"/> without a trailing space, which this adds.
    /// </summary>
    public static string? Line(IReadOnlyList<string> others, int cap = DefaultCap, string leadIn = WindowLeadIn)
    {
        if (others is null || others.Count == 0)
            return null;

        var shown = others.Take(cap).ToList();
        var extra = others.Count - shown.Count;
        var list = string.Join("; ", shown);
        if (extra > 0)
            list += $" (+{extra} more)";
        return leadIn + " " + list + ".";
    }
}
