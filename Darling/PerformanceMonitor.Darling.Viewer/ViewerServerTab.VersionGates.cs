/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows.Controls;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

public partial class ViewerServerTab : UserControl
{
    /// <summary>What the Plan Corrections grid says when its window holds no rows on a server whose version has automatic tuning.</summary>
    internal const string PlanCorrectionsQuietWindowText = "No plan corrections in this window.";

    private string _planCorrectionOwnText = PlanCorrectionsQuietWindowText;

    /// <summary>
    /// The engine facts the plan_correction collector's gate reads, from the server's registry entry (the same facts the FinOps PVS grid
    /// and get_plan_corrections read). A registry entry with no version is unknown, which is assumed newest.
    /// </summary>
    private CollectorTargetInfo PlanCorrectionTarget() => new()
    {
        IsAzureSqlDb = _server.EngineEdition == CollectorEngineCapability.AzureSqlDatabaseEngineEdition,
        IsAzureManagedInstance = _server.EngineEdition == CollectorEngineCapability.AzureManagedInstanceEngineEdition,
        SqlMajorVersion = _server.SqlMajorVersion ?? 0,
    };

    /// <summary>
    /// Words the Automatic Tuning and Plan Corrections empty states for <paramref name="target"/>. Both read the plan_correction
    /// collector's table, so both use the collector's sentence where the version has no automatic tuning (before SQL Server 2017).
    /// Automatic Tuning is a latest-snapshot read, so elsewhere empty means no cycle is stored. Plan Corrections windows on time,
    /// so elsewhere empty is a quiet window.
    /// </summary>
    private void ApplyPlanCorrectionEmptyTexts(CollectorTargetInfo target)
    {
        var collectorSentence = PlanCorrectionCollector.NoRowsMessage(target);
        EmptyState.SetText(AutomaticTuningGrid, collectorSentence);
        _planCorrectionOwnText = PlanCorrectionCollector.Instance.AppliesTo(target) ? PlanCorrectionsQuietWindowText : collectorSentence;
        EmptyState.SetText(PlanCorrectionGrid, _planCorrectionOwnText);
    }
}
