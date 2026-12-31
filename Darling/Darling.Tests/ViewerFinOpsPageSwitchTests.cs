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

    /// <summary>#14010: a Server Inventory load over rows says so in the count line until it ends: failed, replaced by a newer one, stopped, or
    /// with an answer.</summary>
    [Fact]
    public void AnInventoryLoadOverRows_SaysSoInTheCountLine_UntilItEnds()
    {
        OnScreen(async (store, tab, status) =>
        {
            const string Rest = "2 servers";
            const string Running = "2 servers, refreshing\u2026";
            var count = (TextBlock)tab.FindName("FinOpsServerInventoryCountIndicator");
            Select(tab, 9);
            await RefreshEndsAsync(tab);
            ShowInventoryRows(tab, removedIncluded: false);

            store.Failing = "SELECT";
            var failing = store.Hold();
            var failed = LoadInventory(tab);
            await Within(failing.Reached);
            Assert.Equal(Running, count.Text);
            failing.Open();
            await Assert.ThrowsAnyAsync<Exception>(() => Within(failed));
            Assert.Equal(Rest, count.Text);
            store.Failing = null;

            /* A load's reads run together. With one of them held, no statement of the older load arrives late at the newer load's gate. */
            store.Holding = ViewerDataService.ServerInventorySql;
            var olderGate = store.Hold();
            var older = LoadInventory(tab);
            await Within(olderGate.Reached);
            var newerGate = store.Hold();
            var newer = LoadInventory(tab);
            await Within(newerGate.Reached);
            store.LetThrough();
            olderGate.Open();
            await Within(older);
            Assert.Equal(Running, count.Text);
            newerGate.Open();
            await Within(newer);
            Assert.Equal("", count.Text);

            ShowInventoryRows(tab, removedIncluded: false);
            var left = store.Hold();
            _ = tab.RefreshActiveSubTabAsync();
            await Within(left.Reached);
            Assert.Equal(Running, count.Text);
            store.LetThrough();
            Select(tab, 8);
            await RefreshEndsAsync(tab);
            Assert.Equal(Rest, count.Text);

            var back = store.Hold();
            Select(tab, 9);
            await Within(back.Reached);
            Assert.Equal(Running, count.Text);
            store.LetThrough();
            back.Open();
            await RefreshEndsAsync(tab);
            Assert.Equal("", count.Text);
        });
    }

    /// <summary>#14010: "Show removed servers" changed during a load starts another one. The line names the list on screen and says that it is
    /// read until that load ends. The word stands before the note on removed servers, so a narrow window cuts the note first.</summary>
    [Fact]
    public void TheRemovedServersBox_ChangedDuringALoad_KeepsTheWordInTheCountLine()
    {
        OnScreen(async (store, tab, status) =>
        {
            const string Running = "2 servers, refreshing\u2026 (removed servers included)";
            var count = (TextBlock)tab.FindName("FinOpsServerInventoryCountIndicator");
            var box = (CheckBox)tab.FindName("FinOpsShowRemovedCheck");
            Select(tab, 9);
            box.IsChecked = true;
            await RefreshEndsAsync(tab);
            await Within(LoadInventory(tab)); // replaces the box's own load
            ShowInventoryRows(tab, removedIncluded: true);

            /* A load's reads run together. With one of them held, no statement of the older load arrives late at the newer load's gate. */
            store.Holding = ViewerDataService.ServerInventorySql;
            var olderGate = store.Hold();
            var older = LoadInventory(tab);
            await Within(olderGate.Reached);
            Assert.Equal(Running, count.Text);
            var newerGate = store.Hold();
            box.IsChecked = false;
            await Within(newerGate.Reached);
            store.LetThrough();
            olderGate.Open();
            Assert.False(await older.WaitAsync(TimeSpan.FromSeconds(20)));
            Assert.Equal(Running, count.Text);

            var last = LoadInventory(tab);
            newerGate.Open();
            Assert.True(await last.WaitAsync(TimeSpan.FromSeconds(20)));
            Assert.Equal("", count.Text);
        });
    }

    /// <summary>The page's refresh loop has ended. A refresh asked for while it runs returns at once.</summary>
    private static Task RefreshEndsAsync(FinOpsTab tab) =>
        TestWait.UntilAsync(() => !(bool)typeof(FinOpsTab).GetField("_refreshInFlight", Hidden)!.GetValue(tab)!, "the page's refresh to end",
            TimeSpan.FromSeconds(20), TestContext.Current.CancellationToken);

    private static Task<bool> LoadInventory(FinOpsTab tab) =>
        (Task<bool>)typeof(FinOpsTab).GetMethod("LoadFinOpsServerInventoryAsync", Hidden, Type.EmptyTypes)!.Invoke(tab, null)!;

    /// <summary>Two rows, as an answer read for that choice of the box leaves them. The held store itself answers with none.</summary>
    private static void ShowInventoryRows(FinOpsTab tab, bool removedIncluded)
    {
        tab.ServerInventoryFilters!.UpdateData([new ServerPropertyRow(), new ServerPropertyRow()]);
        typeof(FinOpsTab).GetField("_finopsInventoryShown", Hidden)!.SetValue(tab, removedIncluded);
    }

    private const BindingFlags Hidden = BindingFlags.Instance | BindingFlags.NonPublic;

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
