/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    /// <summary>The Collection Cycles card's line until its read returns (#8647).</summary>
    internal const string SkippedCyclesUnreadText = EmptyState.LoadingText;

    /// <summary>
    /// #8647: the sub-tab just picked shows "Loading..." in place of its empty-state sentence on every chart, grid and the Daily
    /// Summary calendar that no read has filled, and on the Collection Cycles card. <see cref="ResolveFirstPaintLoading"/> ends
    /// whatever the read pass left.
    /// </summary>
    private void ShowFirstPaintLoading(TabItem? picked)
    {
        if (picked?.Content is not DependencyObject content)
        {
            return;
        }

        FirstPaint.Show(content);
        foreach (var texts in RangeGridTexts())
        {
            texts.HideWhileLoading();
        }

        /* The card's line is always shown above its grid, so it holds the same word instead of an empty band. */
        if (IsUnder(SkippedCyclesSummary, content) && string.IsNullOrEmpty(SkippedCyclesSummary.Text))
        {
            SkippedCyclesSummary.Text = SkippedCyclesUnreadText;
        }
    }

    private IReadOnlyList<GridTexts>? _rangeGridTexts;

    /// <summary>#14126: the grids with the texts over them that describe the range of their rows. A banner that stands only over a chart is
    /// not listed: the chart keeps its lines until its read draws.</summary>
    private IReadOnlyList<GridTexts> RangeGridTexts() => _rangeGridTexts ??=
    [
        new([QuerySnapshotsGrid], ActiveQueriesWindowTruncatedBanner),
        new([QueryStatsGrid], QueryStatsWindowTruncatedBanner),
        new([ProcedureStatsGrid], ProcStatsWindowTruncatedBanner),
        new([ProcedureStatsGrid], ProcStatsLeftOutBanner),
        new([QueryStoreGrid], QueryStoreWindowTruncatedBanner),
        new([PlanCorrectionGrid], PlanCorrectionsWindowTruncatedBanner),
        new([QueryStoreRegressionsGrid], QueryStoreRegressionsCapNote),
        new([BlockedProcessReportGrid], BlockedProcessReportsWindowTruncatedBanner),
        new([DeadlockGrid], DeadlocksWindowTruncatedBanner),
        new([LatchStatsGrid], LatchStatsWindowTruncatedBanner),
        new([SpinlockStatsGrid], SpinlockStatsWindowTruncatedBanner),
        new([CollectionLogGrid], CollectionLogWindowTruncatedBanner),
        new([SchedulerIssuesGrid], SchedulerIssuesWindowTruncatedBanner),
        new([SevereErrorsGrid], SevereErrorsWindowTruncatedBanner),
        new([MemoryConditionsGrid], MemoryConditionsWindowTruncatedBanner),
        new([MemoryBrokerGrid], MemoryBrokerWindowTruncatedBanner),
        new([MemoryNodeOomGrid], MemoryNodeOomWindowTruncatedBanner),
        new([SignificantWaitsGrid], SignificantWaitsWindowTruncatedBanner),
        new([CpuTasksGrid], CpuTasksWindowTruncatedBanner),
        new([IoIssuesGrid], IoIssuesWindowTruncatedBanner),
        new([DefaultTraceGrid], DefaultTraceWindowTruncatedBanner),
        new([SystemHealthEntriesGrid], SystemHealthEntriesWindowTruncatedBanner),
        new([ServerConfigChangesGrid], ServerConfigChangesWindowTruncatedBanner),
        new([DatabaseConfigChangesGrid], DatabaseConfigChangesWindowTruncatedBanner),
        new([TraceFlagChangesGrid], TraceFlagChangesWindowTruncatedBanner),
        new([LongQueryCompletionsGrid], LongQueriesWindowTruncatedBanner),
    ];

    /// <summary>What a person has picked now: the range, the databases and the query tag. A range that slides with now stays the same choice.</summary>
    private ComparisonChoice PickedChoice => CurrentComparisonChoice with { Compare = 0 };

    private HashSet<FrameworkElement>? _readWithTag;
    private HashSet<FrameworkElement>? _readByDatabaseOnly;
    private HashSet<FrameworkElement>? _readWithoutPick;

    /// <summary>#13885: the part of <see cref="PickedChoice"/> that decides what <paramref name="surface"/> shows.</summary>
    private object? ChoiceOf(FrameworkElement surface)
    {
        _readWithTag ??= [QueryStatsGrid, QueryStatsSlicer, ProcedureStatsGrid, ProcStatsSlicer, QueryStoreGrid, QueryStoreSlicer, LongQueryCompletionsGrid];
        _readByDatabaseOnly ??= [DatabaseConfigGrid, DatabaseScopedConfigGrid, QueryStoreHealthGrid, AutomaticTuningGrid];
        /* The comparison grids say "Loading..." through ComparisonPanel. */
        _readWithoutPick ??= [QueryStatsComparisonGrid, ProcStatsComparisonGrid, QueryStoreComparisonGrid, RunningJobsGrid, ServerConfigGrid, TraceFlagsGrid,
            ConfigAuditGrid, CollectionHealthGrid, SweepPressureStatsGrid, HeaviestCollectorsGrid, AlertingReadsGrid];

        if (_readWithoutPick.Contains(surface)) return null;
        var picked = PickedChoice;
        return _readByDatabaseOnly.Contains(surface) ? picked.Databases : _readWithTag.Contains(surface) ? picked : picked with { Tag = null };
    }

    /// <summary>#13885: marks the calling pass with the choice of now. Call it where the pass reads its window.</summary>
    private void EnterPickedRead()
    {
        var choice = PickedChoice;
        ReadChoice.Enter(this, tab => tab.PickedChoice == choice);
    }

    /// <summary>#13885: another range, database filter or query tag was picked: the tab on screen says so at once, before its read starts.</summary>
    private void ShowPickedChoice()
    {
        BeginPickedComparison();
        ShowFirstPaintLoading(MainTabControl.SelectedItem as TabItem);
    }

    /// <summary>
    /// #8647: the pass that read the picked tab ended without being superseded. A surface still saying "Loading..." was never
    /// filled, so it gets the empty look and the card line says it could not be read. <paramref name="failed"/>: the pass itself failed.
    /// </summary>
    private void ResolveFirstPaintLoading(bool failed = false)
    {
        if (MainTabControl.SelectedItem is not TabItem { Content: DependencyObject content })
        {
            return;
        }

        FirstPaint.Resolve(content, failed);

        if (SkippedCyclesSummary.IsVisible && SkippedCyclesSummary.Text == SkippedCyclesUnreadText)
        {
            SkippedCyclesSummary.Text = "Skipped cycles in 24 h: could not be read";
        }
    }

    private static bool IsUnder(DependencyObject node, DependencyObject root)
    {
        for (DependencyObject? current = node; current is not null; current = LogicalTreeHelper.GetParent(current))
        {
            if (ReferenceEquals(current, root))
            {
                return true;
            }
        }

        return false;
    }
}
