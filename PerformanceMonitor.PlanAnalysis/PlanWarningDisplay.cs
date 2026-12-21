/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// The viewer's warning header text and ordering (#4546), kept out of <c>PlanViewerControl.Properties.cs</c>
/// (WPF, Windows-only) so this project's tests can call it. Matches PerformanceStudio: benefit descending,
/// nulls last, same header suffix.
/// </summary>
public static class PlanWarningDisplay
{
    /// <summary>
    /// The warning header: "⚠ {type}{source tag}{legacy tag}: up to {N}% benefit", or without the benefit suffix
    /// when <see cref="PlanWarning.MaxBenefitPercent"/> is null. Matches PerformanceStudio's header text, including
    /// the " [legacy]" tag (#4566, erikdarlingdata/PerformanceStudio dev (85492a1) <c>PlanViewerControl.Properties.cs</c>).
    /// </summary>
    public static string PlanWarningHeader(PlanWarning warning)
    {
        var sourceTag = WarningSourceTag(warning);
        var legacyTag = warning.IsLegacy ? " [legacy]" : "";
        return warning.MaxBenefitPercent.HasValue
            ? $"\u26A0 {warning.WarningType}{sourceTag}{legacyTag}: up to {FormatBenefitPercent(warning.MaxBenefitPercent.Value)}% benefit"
            : $"\u26A0 {warning.WarningType}{sourceTag}{legacyTag}";
    }

    /// <summary>
    /// Orders warnings the way PerformanceStudio's viewer does: highest <see cref="PlanWarning.MaxBenefitPercent"/>
    /// first, unscored (null) warnings last, ties broken by severity descending then warning type ascending.
    /// </summary>
    public static IEnumerable<PlanWarning> OrderByBenefit(IEnumerable<PlanWarning> warnings) =>
        warnings
            .OrderByDescending(w => w.MaxBenefitPercent ?? -1)
            .ThenByDescending(w => w.Severity)
            .ThenBy(w => w.WarningType);

    /// <summary>#4520: marks the warnings SQL Server itself wrote into the plan, so they are not read as one
    /// of the analyzer's inferences. Only the engine's are tagged — they are the minority, and a badge on
    /// every warning would carry no information.</summary>
    private static string WarningSourceTag(PlanWarning warning) =>
        warning.Source == PlanWarningSource.SqlServer ? " [SQL Server]" : "";

    /// <summary>
    /// A benefit percentage as a bare number: whole from 100 up, one decimal below. <see cref="WaitRowText"/>
    /// uses its own whole-number format, as PerformanceStudio's wait row does.
    /// </summary>
    private static string FormatBenefitPercent(double pct) =>
        pct >= 100 ? $"{pct:N0}" : $"{pct:N1}";

    /// <summary>
    /// A warning severity as a fixed color for a dark background (#4572). The viewer uses theme brushes
    /// (<c>PlanViewerControl.WarningSeverityBrush</c>) and falls back to these when the theme lacks the key.
    /// </summary>
    public static string WarningSeverityColorHex(PlanWarningSeverity severity) =>
        severity == PlanWarningSeverity.Critical ? "#E57373"
        : severity == PlanWarningSeverity.Warning ? "#FFB347" : "#6BB5FF";

    /// <summary>
    /// What a statement's warnings are wherever the viewer counts or lists them (#8447): the statement-level
    /// warnings, then every operator's warnings in tree order, at every severity.
    /// </summary>
    public static List<PlanWarning> StatementWarnings(PlanStatement statement)
    {
        var all = new List<PlanWarning>(statement.PlanWarnings);
        if (statement.RootNode != null)
            AddOperatorWarnings(statement.RootNode, all);
        return all;
    }

    private static void AddOperatorWarnings(PlanNode node, List<PlanWarning> warnings)
    {
        warnings.AddRange(node.Warnings);
        foreach (var child in node.Children)
            AddOperatorWarnings(child, warnings);
    }

    /// <summary>
    /// The text that turns a warning header into a link to its operator (#4534). Null when
    /// <paramref name="originNodeIds"/> is empty, so a finding with no known operator gets no link.
    /// Mirrors PerformanceStudio's <c>AttachOriginNavigation</c>: one origin names it, several name the
    /// first as the target and list the rest in the tooltip.
    /// </summary>
    public static (string Suffix, string Tooltip)? OriginNavigationText(IReadOnlyList<int> originNodeIds)
    {
        if (originNodeIds.Count == 0)
            return null;

        var tooltip = originNodeIds.Count == 1
            ? $"Go to operator (Node {originNodeIds[0]})"
            : $"Go to Node {originNodeIds[0]}, also from {string.Join(", ", originNodeIds.Skip(1).Select(id => "Node " + id))}";

        return ("  \u2192", tooltip);
    }
}
