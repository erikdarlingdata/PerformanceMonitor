/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows.Controls;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    /// <summary>What the Plan Corrections grid says when its window holds no rows on a server whose version has automatic tuning.</summary>
    internal const string PlanCorrectionsQuietWindowText = "No plan corrections in the selected time window.";

    /// <summary>
    /// The server's SQL Server major version (13 is SQL Server 2016), from the connection check (#9099) or else the newest stored
    /// server_properties row. 0 is unknown, which the collector gates take as newest.
    /// </summary>
    private int _sqlMajorVersion;

    /// <summary>The engine facts the plan_correction collector's gate reads, from the edition and version this tab holds.</summary>
    private CollectorTargetInfo PlanCorrectionTarget() => new()
    {
        IsAzureSqlDb = _engineEdition == CollectorEngineCapability.AzureSqlDatabaseEngineEdition,
        IsAzureManagedInstance = _engineEdition == CollectorEngineCapability.AzureManagedInstanceEngineEdition,
        SqlMajorVersion = _sqlMajorVersion,
    };

    /// <summary>
    /// Reads the server's major version from the store once. No row or a failed read leaves it unknown (assumed newest). The grids
    /// are worded by <see cref="RefreshEngineEditionAsync"/> once the edition is known too, because an Azure SQL Database or
    /// Managed Instance stores product version 12.0.x, which alone would read as SQL Server 2014.
    /// </summary>
    private async System.Threading.Tasks.Task RefreshSqlMajorVersionAsync()
    {
        if (_sqlMajorVersion != 0)
        {
            return;
        }

        try
        {
            _sqlMajorVersion = await System.Threading.Tasks.Task.Run(() => _dataService.GetSqlMajorVersionAsync(_serverId));
        }
        catch (Exception) when (!ReadScope.IsCancelled)
        {
            /* Unknown stays unknown, and is assumed newest. */
        }
    }

    /// <summary>
    /// Words the Automatic Tuning and Plan Corrections grids' empty states for <paramref name="target"/>. Both read the
    /// plan_correction collector's table and take its sentence (the one get_plan_corrections gives) when the version has no
    /// automatic tuning. Automatic Tuning is a latest-snapshot read, so elsewhere an empty grid means no cycle is stored. Plan
    /// Corrections is windowed, so elsewhere an empty grid is a quiet window.
    /// </summary>
    private void ApplyPlanCorrectionEmptyTexts(CollectorTargetInfo target)
    {
        var collectorSentence = PlanCorrectionCollector.NoRowsMessage(target);
        EmptyState.SetText(AutomaticTuningGrid, collectorSentence);
        EmptyState.SetText(PlanCorrectionGrid, PlanCorrectionsOwnText(target));
    }

    /// <summary>The Plan Corrections grid's text for an empty window that was watched, or the version's sentence.</summary>
    private static string PlanCorrectionsOwnText(CollectorTargetInfo target) =>
        PlanCorrectionCollector.Instance.AppliesTo(target) ? PlanCorrectionsQuietWindowText : PlanCorrectionCollector.NoRowsMessage(target);
}
