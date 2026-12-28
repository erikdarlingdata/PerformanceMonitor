/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Per-tab chart-helper forwarders. The stateful shapes (legend-panel tracking, the empty-state chart) live in
/// <see cref="ChartRenderHelper"/> and these instance forwarders keep the Render* call sites unchanged. The stateless theme,
/// axis-color and y-limit shapes delegate to <see cref="ChartStyle"/>.
/// </summary>
public partial class ViewerServerTab
{
    private readonly ChartRenderHelper _chartHelper = new();
    private FirstPaintLoading? _firstPaint;
    /// <summary>#8647: "Loading..." where a sub-tab's empty-state sentence goes until its first read returns.</summary>
    private FirstPaintLoading FirstPaint => _firstPaint ??= new FirstPaintLoading(_chartHelper, ApplyTheme,
        QueriesSubTabControl, FileIoSubTabs, BlockingSubTabs, SystemEventsSubTabControl)
        { ChoiceOf = ChoiceOf };

    private void ShowFirstPaintLoading()
    {
        ClearOlderNotLoadedTexts();
        FirstPaint.Show((InnerTabs.SelectedItem as TabItem)?.Content as DependencyObject);
        /* #13957: the note over the statement grid counts evictions of the range of its rows, so it goes when they do. */
        if (EmptyState.IsShowingLoading(PgTopQueriesGrid) || EmptyState.IsShowingLoading(PgTopFingerprintsGrid))
        {
            EmptyState.SetMessage(PgStatementsNote, "");
        }
    }

    /// <summary>What a person has picked now: the range, the databases and the query tag. A range that slides with now stays the same choice.</summary>
    private ComparisonChoice PickedChoice => CurrentComparisonChoice with { Compare = 0 };

    private HashSet<FrameworkElement>? _readWithTag;
    private HashSet<FrameworkElement>? _readByDatabaseOnly;
    private HashSet<FrameworkElement>? _readWithoutPick;
    private HashSet<FrameworkElement>? _readByRangeEnd;

    /// <summary>#13885: the part of <see cref="PickedChoice"/> that decides what <paramref name="surface"/> shows.</summary>
    private object? ChoiceOf(FrameworkElement surface)
    {
        _readWithTag ??= [QueryStatsGrid, QueryStatsSlicer, ProcedureStatsGrid, ProcStatsSlicer, QueryStoreGrid, QueryStoreSlicer, LongQueryCompletionsGrid];
        _readByDatabaseOnly ??= [DatabaseConfigGrid, DatabaseScopedConfigGrid, QueryStoreHealthGrid, AutomaticTuningGrid];
        /* The comparison grids say "Loading..." through ComparisonPanel. The live grid and the index check answer a button. */
        _readWithoutPick ??= [QueryStatsComparisonGrid, ProcStatsComparisonGrid, QueryStoreComparisonGrid, CurrentActiveQueriesGrid, SessionsByApplicationGrid,
            RunningJobsGrid, ServerConfigGrid, TraceFlagsGrid, ConfigAuditGrid, CollectionCaveatsGrid, CollectionHealthGrid, SweepPressureStatsGrid,
            HeaviestCollectorsGrid, AlertingReadsGrid, PgCollectionCaveatsGrid, PgAlertingReadsGrid, PgCollectorHealthGrid, PgSecurityChecksGrid,
            PgConfigAuditGrid, PgServerConfigGrid, PgLoggingAuditGrid, PgIndexCandidateResultsGrid];

        _readByRangeEnd ??= [PgCapacityForecastGrid, PgDatabaseGrowthGrid, PgPatroniGrid, PgPatroniPromotionsGrid];

        if (_readWithoutPick.Contains(surface)) return null;
        var picked = PickedChoice;
        if (_readByRangeEnd.Contains(surface))
        {
            /* A range that ends now keeps its answer whatever its start. */
            return picked.Range.Kind switch
            {
                TimeRangeKind.Fixed => picked.Range.EndUtc,
                TimeRangeKind.Calendar => picked.Range.Period,
                _ => null,
            };
        }

        return _readByDatabaseOnly.Contains(surface) ? picked.Databases : _readWithTag.Contains(surface) ? picked : picked with { Tag = null };
    }

    /// <summary>#13885: marks the calling load with the choice of now.</summary>
    private void EnterPickedRead()
    {
        var choice = PickedChoice;
        ReadChoice.Enter(this, tab => tab.PickedChoice == choice);
    }

    /// <summary>#13885: another range, database filter or query tag was picked: the tab on screen says so at once, before its read starts.</summary>
    internal void ShowPickedChoice()
    {
        BeginPickedComparison();
        ShowFirstPaintLoading();
    }

    private void ClearChart(ScottPlot.WPF.WpfPlot chart)
    {
        NoteDrawn(chart);
        _chartHelper.ClearChart(chart);
        ViewerChartCards.AttachChart(chart); // #8151: the clear swapped in a new plot
    }

    private void ShowChartLegend(ScottPlot.WPF.WpfPlot chart, bool oneRow = false) => _chartHelper.ShowChartLegend(chart, oneRow);

    private void RefreshEmptyChart(ScottPlot.WPF.WpfPlot chart, string legendText, string yAxisLabel)
    {
        NoteDrawn(chart);
        _chartHelper.RefreshEmptyChart(chart, legendText, yAxisLabel);
    }

    private static void ApplyTheme(ScottPlot.WPF.WpfPlot chart) => ChartStyle.ApplyThemeToChart(chart);

    private static void ReapplyAxisColors(ScottPlot.WPF.WpfPlot chart) => ChartStyle.ReapplyAxisColors(chart);

    private static void SetChartYLimitsWithLegendPadding(ScottPlot.WPF.WpfPlot chart, double dataYMin = 0, double dataYMax = 0)
        => ChartStyle.SetChartYLimitsWithLegendPadding(chart, dataYMin, dataYMax);
}
