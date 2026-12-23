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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage.FinOps;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12805: Index Analysis's database box filters both grids from the rows already read.</summary>
[Collection("application-theme")]
public sealed class ViewerIndexAnalysisDatabaseBoxTests
{
    [Fact]
    public void ADatabaseChoice_FiltersBothGrids_AndSurvivesARefresh()
    {
        StaTestThread.Run(() =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            if (!app.Resources.Contains("NumericCell"))
            {
                app.Resources.MergedDictionaries.Add(new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") });
            }

            var tab = new FinOpsTab();
            var box = (ComboBox)tab.FindName("FinOpsIndexAnalysisDatabaseBox");
            var rollups = (DataGrid)tab.FindName("FinOpsIndexAnalysisRollupGrid");
            var detail = (DataGrid)tab.FindName("FinOpsIndexAnalysisDetailGrid");
            var count = (TextBlock)tab.FindName("FinOpsIndexAnalysisCountIndicator");

            tab.BindIndexAnalysis(Read("alpha", "beta"));
            Assert.Equal(3, rollups.Items.Count);
            Assert.Equal(2, detail.Items.Count);

            box.SelectedItem = "beta";
            Assert.Equal("beta", Assert.Single(rollups.Items.Cast<IndexCleanupRollupRow>()).Scope);
            Assert.Equal("beta", Assert.Single(detail.Items.Cast<IndexCleanupRecommendationRow>()).DatabaseName);
            Assert.StartsWith("1 ", count.Text);

            tab.BindIndexAnalysis(Read("alpha", "beta"));
            Assert.Equal("beta", box.SelectedItem);
            Assert.Single(detail.Items);

            tab.BindIndexAnalysis(Read("alpha"));
            Assert.Equal("All Databases", box.SelectedItem);
            Assert.Equal(2, rollups.Items.Count);
            return true;
        });
    }

    private static IndexAnalysisWithSnapshotTimes Read(params string[] databases)
    {
        var rollups = databases.Select(d => new IndexCleanupRollup { DatabaseName = d }).ToList();
        return new IndexAnalysisWithSnapshotTimes(
            new IndexCleanupAnalysisResult
            {
                DatabaseRollups = rollups,
                OverallRollup = new IndexCleanupRollup(),
                Recommendations = databases.Select(d => new IndexCleanupRecommendation { DatabaseName = d }).ToList(),
                Notes = [],
            },
            new Dictionary<int, DateTime>());
    }
}
