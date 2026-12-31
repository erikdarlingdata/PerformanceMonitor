/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Data;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static PerformanceMonitor.Darling.Storage.DarlingStoreTableHealthReader;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>#12805: the long panel lines are short, keep their warnings, and hold the whole text in a tooltip.</summary>
[Collection("application-theme")]
public sealed class ViewerShortPanelLines12805Tests
{
    [Fact]
    public void StoreHealthShortLines_KeepWarningsAndDropZeroCounts()
    {
        var off = new StoreAutovacuumSettings(false, 3, 0, 60, 200, "autovacuum_vacuum_cost_limit", 2, "autovacuum_vacuum_cost_delay", 65536, "maintenance_work_mem", 20, 8192, 8.0, 2, 0);
        var line = StoreHealthRows.AutovacuumSettingsShortText(off);
        Assert.StartsWith("Autovacuum is off: 0 of 3 workers running. Autovacuum write budget ", line, StringComparison.Ordinal);
        Assert.Contains("2 cancelled autovacuum", line, StringComparison.Ordinal);
        Assert.DoesNotContain("cost limit", line, StringComparison.Ordinal);
        Assert.Contains("cost limit", StoreHealthRows.AutovacuumSettingsText(off), StringComparison.Ordinal);

        var quiet = StoreHealthRows.HeaderShortText([]);
        Assert.DoesNotContain("behind", quiet, StringComparison.Ordinal);
        Assert.Contains("behind on autovacuum", StoreHealthRows.HeaderText([]), StringComparison.Ordinal);
    }

    [Fact]
    public void TrendTitle_LeavesOutDataBegins_OnlyWhenTheDataStartsNoteShowsIt()
    {
        var head = new DateTime(2026, 8, 15, 12, 0, 0, DateTimeKind.Unspecified);
        var series = new QueryTrendSeries(new List<QueryTrendPoint>(), RetentionTier.Raw, head, true);

        Assert.Equal("One point per collection", ViewerServerTab.ShortTrendCoverage(series, head.AddMinutes(-5)));
        Assert.StartsWith("One point per collection. Data begins ", ViewerServerTab.ShortTrendCoverage(series, head.AddDays(-3)), StringComparison.Ordinal);
        Assert.Equal("Hourly averages", ViewerServerTab.ShortTrendCoverage(new QueryTrendSeries(new List<QueryTrendPoint>(), RetentionTier.Hourly, head, false), null));
    }

    [Fact]
    public void QueryStoreOverheadNote_ShowsOneSentence_AndKeepsTheClerkInTheTooltip() => StaTestThread.Run(() =>
    {
        var note = new TextBlock();
        ViewerServerTab.ShowQueryStoreOverheadNote(note, new ViewerDataService.QueryStoreOverheadSummary
        {
            MemoryClerk = "No memory_clerks sample in this window, so Query Store's memory clerks are unknown.",
            MemoryClerkShort = "Query Store memory use is not known in this window.",
            ExcludedWaitTypes = "QDS_SHUTDOWN_QUEUE",
        });

        Assert.Equal("Query Store memory use is not known in this window.", note.Text);
        var full = ((TextBlock)note.ToolTip).Text;
        Assert.Contains("memory clerks are unknown", full, StringComparison.Ordinal);
        Assert.Contains("QDS_SHUTDOWN_QUEUE", full, StringComparison.Ordinal);
    });

    [Fact]
    public void RecommendationsFindingCell_Wraps() => StaTestThread.Run(() =>
    {
        /* The tab resolves the theme's StaticResources at load. */
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var theme = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
        app.Resources.MergedDictionaries.Add(theme);
        try
        {
            var grid = (DataGrid)new FinOpsTab().FindName("FinOpsRecommendationsDataGrid");
            var finding = grid.Columns.OfType<DataGridTextColumn>().Single(c => ((Binding)c.Binding).Path.Path == "Finding");

            Assert.Contains(finding.ElementStyle.Setters.OfType<Setter>(),
                s => s.Property == TextBlock.TextWrappingProperty && Equals(s.Value, TextWrapping.Wrap));
        }
        finally
        {
            app.Resources.MergedDictionaries.Remove(theme);
        }
    });

    [Fact]
    public void WorkersPart_IsLeftOut_WhenNoMaximumIsKnown()
    {
        Assert.Equal("", ServerHardwareScope.WorkerThreadsPart(null, 0));
        Assert.Equal("", ServerHardwareScope.WorkerThreadsUnit(0));
        Assert.Equal("n/a / 512", ServerHardwareScope.WorkerThreadsPart(null, 512));
    }
}
