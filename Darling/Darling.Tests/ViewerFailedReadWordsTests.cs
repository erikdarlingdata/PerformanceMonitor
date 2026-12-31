/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Threading;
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

    private static void OnTab(Func<ViewerServerTab, Task> body, string store = NoStore) => StaTestThread.Run(async () =>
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
            await body(new ViewerServerTab(new ViewerDataService(store), new DarlingServer(31, "failed-read.invalid", "failed-read", true, null)) { SlowLoadSink = _ => { } });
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

    /// <summary>#13885: the read fails after another range was picked. The rows of the range before go, and the grid says that the read failed.</summary>
    [Fact]
    public void AFailedLongQueriesRead_OfAnotherPick_KeepsNoOlderRows() => OnTab(async tab =>
    {
        void Pick(int hours)
        {
            var day = new DateTime(2026, 11, 1, 0, 0, 0, DateTimeKind.Utc);
            tab.SetToolbarWindowUtc(day, day.AddHours(hours));
            tab.ShowPickedChoice();
        }

        tab.InnerTabs.SelectedIndex = ViewerServerTab.LongQueriesInnerTabIndex;
        var grid = tab.LongQueryCompletionsGrid;
        var rows = (DataGridFilterManager<ViewerLongQueryRow>)typeof(ViewerServerTab).GetField("_longQueryFilterMgr", Private)!.GetValue(tab)!;
        Pick(3);
        rows.UpdateData([new ViewerLongQueryRow()]);
        Pick(6);

        await Assert.ThrowsAnyAsync<Exception>(() => (Task)typeof(ViewerServerTab).GetMethod("LoadLongQueriesAsync", Private)!.Invoke(tab, [null])!);

        Assert.Equal(Visibility.Collapsed, tab.LongQueriesTruncationBanner.Visibility);
        Assert.Empty(rows.UnfilteredRows!);
        Assert.False(EmptyState.IsShowingLoading(grid));
        Assert.Contains("failed", EmptyState.GetText(grid), StringComparison.Ordinal);
        Assert.True(EmptyState.HoldsText(grid, EmptyState.GetText(grid)!));
    });

    /// <summary>The store takes the connection and never answers, so the load is held until a newer one has begun. Then it is hung up on.</summary>
    [Fact]
    public void ALongQueriesLoadThatFailsAfterANewerOneBegan_SaysNothing()
    {
        using var store = new TcpListener(IPAddress.Loopback, 0);
        store.Start();
        OnTab(async tab =>
        {
            var rows = (DataGridFilterManager<ViewerLongQueryRow>)typeof(ViewerServerTab).GetField("_longQueryFilterMgr", Private)!.GetValue(tab)!;
            rows.UpdateData([new ViewerLongQueryRow()]);
            var older = (Task)typeof(ViewerServerTab).GetMethod("LoadLongQueriesAsync", Private)!.Invoke(tab, [null])!;
            Assert.False(older.IsCompleted);
            (typeof(ViewerServerTab).GetField("_loads", Private)?.GetValue(tab) as ScopedLoadGenerations)?.Claim("LoadLongQueriesAsync");

            store.Stop();
            Assert.Null(await Record.ExceptionAsync(() => older));
            Assert.Equal(Visibility.Collapsed, tab.LongQueriesTruncationBanner.Visibility);
        }, $"Host=127.0.0.1;Port={((IPEndPoint)store.LocalEndpoint).Port};Database=darling;Username=darling;Timeout=30");
    }

    /// <summary>Picking another sub-tab cancels the load that the store holds.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ACancelledLongQueriesLoad_IsNoFailedRead(bool earlierRows)
    {
        using var store = new TcpListener(IPAddress.Loopback, 0);
        store.Start();
        OnTab(async tab =>
        {
            var quiet = LongQueriesEmptyText.Text(traceEnabled: true);
            EmptyState.SetText(tab.LongQueryCompletionsGrid, quiet);
            var rows = (DataGridFilterManager<ViewerLongQueryRow>)typeof(ViewerServerTab).GetField("_longQueryFilterMgr", Private)!.GetValue(tab)!;
            rows.UpdateData(earlierRows ? [new ViewerLongQueryRow()] : []);

            using var pick = new CancellationTokenSource();
            ViewerReadScope.Enter(pick.Token);
            var load = (Task)typeof(ViewerServerTab).GetMethod("LoadLongQueriesAsync", Private)!.Invoke(tab, [null])!;
            Assert.False(load.IsCompleted);
            pick.Cancel();
            Assert.NotNull(await Record.ExceptionAsync(() => load));

            Assert.Equal(Visibility.Collapsed, tab.LongQueriesTruncationBanner.Visibility);
            Assert.Equal(quiet, EmptyState.GetText(tab.LongQueryCompletionsGrid));
        }, $"Host=127.0.0.1;Port={((IPEndPoint)store.LocalEndpoint).Port};Database=darling;Username=darling;Timeout=30");
    }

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
