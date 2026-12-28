/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;
using static Darling.Tests.ViewerFinOpsNewestAnswerTests;

namespace Darling.Tests;

/// <summary>#13974: a FinOps page that is selected during another page's load does not wait for that load.</summary>
[Collection("application-theme")]
public sealed class ViewerFinOpsPageSwitchTests
{
    [Theory]
    [InlineData(9, "FinOpsNoServerInventoryMessage")]
    [InlineData(8, "FinOpsNoAppConnectionsMessage")]
    [InlineData(2, "FinOpsNoStorageGrowthMessage")]
    [InlineData(3, "FinOpsNoIndexLockingMessage")]
    [InlineData(4, "FinOpsNoDbSizesMessage")]
    [InlineData(5, "FinOpsNoPvsStatsMessage")]
    [InlineData(10, "FinOpsIndexAnalysisNoDataMessage")]
    public void APageSelectedDuringALoad_SaysLoadingAtOnce_AndTheOldReadIsCancelled(int subTab, string messageName)
    {
        OnScreen(async (store, tab, status) =>
        {
            var message = (TextBlock)tab.FindName(messageName);
            var left = store.Hold();
            var refresh = tab.RefreshActiveSubTabAsync();
            await Within(left.Reached);

            var next = store.Hold();
            Select(tab, subTab);
            Assert.Equal((Visibility.Visible, ReadPart.LoadingText), (message.Visibility, message.Text));

            /* The first gate never opens, so only a cancel lets the new page's read start. */
            await Within(next.Reached);
            Assert.Equal((Visibility.Visible, ReadPart.LoadingText), (message.Visibility, message.Text));
            Assert.Empty(status);

            store.LetThrough();
            next.Open();
            await Within(refresh);
            Assert.NotEqual(ReadPart.LoadingText, message.Text);
            Assert.NotEqual(ShownServer.EmptiedText, message.Text);
            Assert.NotEqual(ShownServer.EmptiedText, ((TextBlock)tab.FindName("FinOpsNoUtilizationMessage")).Text);
            Assert.Contains("refreshed", Assert.Single(status), StringComparison.Ordinal);
        });
    }

    [Fact]
    public void BackOnThePageThatWasLeft_ItsAnswerShows()
    {
        OnScreen(async (store, tab, status) =>
        {
            var message = (TextBlock)tab.FindName("FinOpsNoUtilizationMessage");
            var left = store.Hold();
            var refresh = tab.RefreshActiveSubTabAsync();
            await Within(left.Reached);
            var inventory = store.Hold();
            Select(tab, 9);
            await Within(inventory.Reached);
            var back = store.Hold();
            Select(tab, 0);
            await Within(back.Reached);
            Assert.Equal((Visibility.Visible, ReadPart.LoadingText), (message.Visibility, message.Text));
            Assert.Empty(status);

            store.LetThrough();
            back.Open();
            await Within(refresh);
            Assert.Equal(Visibility.Visible, message.Visibility);
            Assert.NotEqual(ReadPart.LoadingText, message.Text);
            Assert.NotEqual(ShownServer.EmptiedText, message.Text);
            Assert.NotEqual(ReadPart.LoadingText, ((TextBlock)tab.FindName("FinOpsNoServerInventoryMessage")).Text);
            Assert.Contains("refreshed", Assert.Single(status), StringComparison.Ordinal);
        });
    }

    private static void Select(FinOpsTab tab, int subTab) => ((TabControl)tab.FindName("FinOpsSubTabControl")).SelectedIndex = subTab;

    /// <summary>Runs <paramref name="body"/> with Utilization selected in a shown window: the tab ignores a selection before it is loaded.</summary>
    private static void OnScreen(Func<HeldStore, FinOpsTab, List<string>, Task> body) => StaTestThread.Run(async () =>
    {
        using var patience = LongReads();
        using var store = new HeldStore();
        var tab = NewTab(store, 0);
        var window = new Window { Content = tab, Width = 1000, Height = 700, Left = 0, Top = 0 };
        StaTestThread.ShowOffScreen(window);
        try
        {
            var status = new List<string>();
            tab.StatusChanged += status.Add;
            await body(store, tab, status);
        }
        finally
        {
            window.Close();
        }
    });
}
