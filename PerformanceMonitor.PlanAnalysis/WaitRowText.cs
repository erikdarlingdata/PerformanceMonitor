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
/// The Wait Stats card's per-row "up to N%" benefit text (#4576), kept out of <c>PlanViewerControl.Properties.cs</c>
/// (WPF, Windows-only) so tests can call it. Mirrors PerformanceStudio's <c>PlanViewerControl.WaitStats.cs</c>,
/// which joins each wait row to the benefit the analyzer scored on the "Wait: {type}" finding
/// (<c>BenefitScorer.EmitWaitStatWarnings</c>) and recomputes nothing.
/// </summary>
public static class WaitRowText
{
    /// <summary>
    /// "up to N%" when a "Wait: {waitType}" finding in <paramref name="statementWarnings"/> has a positive
    /// <see cref="PlanWarning.MaxBenefitPercent"/>, else null. A wait type <c>BenefitScorer.EmitWaitStatWarnings</c>
    /// skipped (zero duration) has no finding and no text. The match ignores case because the grid and the
    /// warning list read the wait type off the same plan by different paths.
    /// </summary>
    public static string? Benefit(string waitType, IEnumerable<PlanWarning> statementWarnings)
    {
        var finding = statementWarnings.FirstOrDefault(w =>
            w.WarningType.Equals("Wait: " + waitType, System.StringComparison.OrdinalIgnoreCase));

        if (finding?.MaxBenefitPercent is not double pct || pct <= 0)
            return null;

        return $"up to {pct:N0}%";
    }
}
