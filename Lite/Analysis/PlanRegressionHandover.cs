/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// #11246: what the PLAN_REGRESSION fact pass hands the regressed-queries drill-down of the same pass, so the drill-down shows the window the
/// fact scored and does not read the Query Store a second time. <see cref="Window"/> is the window the fact's cost read resolved
/// (<see cref="DuckDbFactCollector.ResolvePlanRegressionCostWindowAsync"/>), set as soon as it is known. <see cref="Kept"/> is the candidates
/// the fact kept after its input check, in the cost statement's order, and is set only when the pass got that far; a pass that left the family
/// out at its deadline, faulted, or kept nothing leaves it null and the drill-down reads over <see cref="Window"/>.
/// </summary>
internal sealed class PlanRegressionHandover
{
    private static readonly ConditionalWeakTable<AnalysisContext, PlanRegressionHandover> s_handovers = new();

    internal DuckDbFactCollector.PlanRegressionCostWindow? Window { get; private set; }

    internal IReadOnlyList<DuckDbFactCollector.PlanRegressionCandidate>? Kept { get; private set; }

    /// <summary>Forgets what an earlier pass on a reused context handed over.</summary>
    internal static void Clear(AnalysisContext context) => s_handovers.Remove(context);

    internal static void SetWindow(AnalysisContext context, DuckDbFactCollector.PlanRegressionCostWindow window) =>
        s_handovers.GetOrCreateValue(context).Window = window;

    internal static void SetKept(AnalysisContext context, IReadOnlyList<DuckDbFactCollector.PlanRegressionCandidate> kept) =>
        s_handovers.GetOrCreateValue(context).Kept = kept;

    internal static PlanRegressionHandover? For(AnalysisContext context) =>
        s_handovers.TryGetValue(context, out var handover) ? handover : null;
}
