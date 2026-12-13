/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Runtime.CompilerServices;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #11431: what the PLAN_REGRESSION fact pass hands the regressed-queries drill-down of the same pass, so the drill-down shows the rows the
/// fact scored and does not read the Query Store a second time (Lite's twin, #11246). <see cref="Kept"/> is the candidates the fact kept
/// after its input check, in the cost statement's order, over the window the fact scored (the drill-down already starts at the same edge,
/// <c>AnalysisContext.PlanRegressionWindowStart</c>). It is set only when the pass kept at least one: a pass that left the family out at its
/// deadline, faulted or kept nothing leaves it null and the drill-down reads as it always did.
/// </summary>
internal sealed class PlanRegressionHandover
{
    private static readonly ConditionalWeakTable<AnalysisContext, PlanRegressionHandover> s_handovers = new();

    internal IReadOnlyList<PgFactCollector.PlanRegressionCandidate>? Kept { get; private set; }

    /// <summary>Forgets what an earlier pass on a reused context handed over.</summary>
    internal static void Clear(AnalysisContext context) => s_handovers.Remove(context);

    internal static void SetKept(AnalysisContext context, IReadOnlyList<PgFactCollector.PlanRegressionCandidate> kept) =>
        s_handovers.GetOrCreateValue(context).Kept = kept;

    internal static PlanRegressionHandover? For(AnalysisContext context) =>
        s_handovers.TryGetValue(context, out var handover) ? handover : null;
}
