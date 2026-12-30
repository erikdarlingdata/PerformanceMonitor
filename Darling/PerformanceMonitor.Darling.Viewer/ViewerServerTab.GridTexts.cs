/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>#14126: the SQL Server grids with the texts over them that describe the range of their rows.</summary>
public partial class ViewerServerTab
{
    private IReadOnlyList<GridTexts>? _sqlServerGridTexts;
    private IReadOnlyList<DataGrid>? _systemEventsGrids;

    /// <summary>A banner that stands only over a chart is not listed: the chart keeps its lines until its read draws.</summary>
    private IReadOnlyList<GridTexts> SqlServerGridTexts() => _sqlServerGridTexts ??=
    [
        new([QuerySnapshotsGrid], QuerySnapshotsTruncationBanner),
        new([QueryStatsGrid], QueryStatsTruncationBanner),
        new([ProcedureStatsGrid], ProcStatsTruncationBanner),
        new([ProcedureStatsGrid], ProcStatsLeftOutBanner),
        new([QueryStoreGrid], QueryStoreTruncationBanner),
        new([QueryStoreRegressionsGrid], QueryStoreRegressionsTruncationBanner),
        new([QueryStoreRegressionsGrid], QueryStoreRegressionsLeftOutBanner),
        new([QueryStoreRegressionsGrid], QueryStoreRegressionsCapNote),
        new([QueryStoreClutterGrid], QueryStoreClutterTruncationBanner),
        new([QueryStoreClutterGrid], QueryStoreClutterServerNote),
        new([QueryStoreOverheadGrid], null, QueryStoreOverheadNote),
        new([PlanCorrectionGrid], PlanCorrectionsTruncationBanner),
        new([BlockedProcessReportGrid], BlockedProcessReportsTruncationBanner),
        new([DeadlockGrid], DeadlocksTruncationBanner),
        new([ServerConfigChangesGrid], ServerConfigChangesTruncationBanner),
        new([DatabaseConfigChangesGrid], DatabaseConfigChangesTruncationBanner),
        new([TraceFlagChangesGrid], TraceFlagChangesTruncationBanner),
        new([CloudEventsGrid], CloudEventsDataStartBanner, CloudEventsNote),
        new([CloudSignalsGrid], null, CloudSignalsNote),
        new([CloudStateGrid], null, CloudStateNote),
        new([LatchStatsGrid], LatchStatsTruncationBanner),
        new([SpinlockStatsGrid], SpinlockStatsTruncationBanner),
        new([CollectionLogGrid], CollectionLogTruncationBanner),
        new([LongQueryCompletionsGrid], LongQueriesTruncationBanner),
    ];

    /// <summary>One banner stands over every System Events page, so only the grid of the picked page decides.</summary>
    private GridTexts SystemEventsGridTexts()
    {
        _systemEventsGrids ??=
        [
            SchedulerIssuesGrid,
            SevereErrorsGrid,
            MemoryConditionsGrid,
            MemoryBrokerGrid,
            MemoryNodeOomGrid,
            SignificantWaitsGrid,
            CpuTasksGrid,
            IoIssuesGrid,
            DefaultTraceGrid,
            SystemHealthEntriesGrid,
        ];
        return new GridTexts(_systemEventsGrids.Where(IsOnPickedPage).ToList(), SystemEventsTruncationBanner);
    }

    private static bool IsOnPickedPage(DependencyObject surface)
    {
        var node = LogicalTreeHelper.GetParent(surface);
        while (node is not null and not TabItem)
        {
            node = LogicalTreeHelper.GetParent(node);
        }

        return node is TabItem { IsSelected: true };
    }
}
