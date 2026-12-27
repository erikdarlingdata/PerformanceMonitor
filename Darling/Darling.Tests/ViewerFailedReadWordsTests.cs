/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13606: in the real server tab, a read that failed does not look like a quiet range. The store's socket does not exist.</summary>
[Collection("viewer-time-statics")]
public sealed class ViewerFailedReadWordsTests
{
    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;
    private const string NoStore = "Host=/no-such-socket-dir;Port=5432;Database=darling;Username=darling;Timeout=5";

    private static void OnTab(Func<ViewerServerTab, Task> body) => StaTestThread.Run(async () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary? added = null;
        if (!app.Resources.Contains("NumericCell"))
        {
            added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
            app.Resources.MergedDictionaries.Add(added);
        }

        try
        {
            await body(new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "failed-read.invalid", "failed-read", true, null)) { SlowLoadSink = _ => { } });
        }
        finally
        {
            if (added is not null)
            {
                app.Resources.MergedDictionaries.Remove(added);
            }
        }
    });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AFailedLongQueriesRead_IsNoQuietRange(bool earlierRows) => OnTab(async tab =>
    {
        EmptyState.SetText(tab.LongQueryCompletionsGrid, LongQueriesEmptyText.Text(traceEnabled: true));
        var rows = (DataGridFilterManager<ViewerLongQueryRow>)typeof(ViewerServerTab).GetField("_longQueryFilterMgr", Private)!.GetValue(tab)!;
        rows.UpdateData(earlierRows ? [new ViewerLongQueryRow()] : []);

        await Assert.ThrowsAnyAsync<Exception>(() => (Task)typeof(ViewerServerTab).GetMethod("LoadLongQueriesAsync", Private)!.Invoke(tab, [null])!);

        var banner = tab.LongQueriesTruncationBanner;
        Assert.Equal(earlierRows ? Visibility.Visible : Visibility.Collapsed, banner.Visibility);
        Assert.Contains("failed", earlierRows ? banner.Text : EmptyState.GetText(tab.LongQueryCompletionsGrid), StringComparison.Ordinal);
    });

    [Fact]
    public void AFailedCollectorDurationRead_IsSaidOnTheChart_UntilARangeIsRead() => OnTab(tab =>
    {
        void Draw(List<CollectorDurationBucket>? buckets) =>
            typeof(ViewerServerTab).GetMethod("RenderCollectorDurationChart", Private)!.Invoke(tab, [buckets]);
        var card = Assert.IsType<ChartPanel>(tab.CollectorDurationChart.Parent);

        Draw(null);
        Assert.True(card.IsEmpty);
        Assert.Contains("failed", card.EmptyText, StringComparison.Ordinal);

        Draw([]);
        Assert.False(card.IsEmpty);
        return Task.CompletedTask;
    });
}
