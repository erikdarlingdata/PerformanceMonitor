/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13606: which reload shows its answer, and when a saved change needs another one.</summary>
public sealed class ReloadOrderTests
{
    [Fact]
    public void OnlyTheNewestReloadShows_AndASaveSeesEveryReloadThatRanBesideIt()
    {
        var order = new ReloadOrder();
        Assert.False(order.RanBeside(order.Mark()));

        var older = order.Begin();
        var newer = order.Begin();
        Assert.False(order.IsNewest(older));
        Assert.True(order.IsNewest(newer));

        /* The older one's end does not end the newer one, so a save that starts here runs beside a reload. */
        order.End(older);
        Assert.True(order.RanBeside(order.Mark()));

        /* It ran as the save started and ended before the save did. */
        var during = order.Mark();
        order.End(newer);
        Assert.True(order.RanBeside(during));

        /* It began and ended while the save ran. */
        var quiet = order.Mark();
        Assert.False(order.RanBeside(quiet));
        order.End(order.Begin());
        Assert.True(order.RanBeside(quiet));
    }

    /// <summary>#13634: for a list that draws whichever answer comes first.</summary>
    [Fact]
    public void Show_IsFalseOnlyOnceALaterReloadHasShown()
    {
        var inOrder = new ReloadOrder();
        var older = inOrder.Begin();
        var newer = inOrder.Begin();
        Assert.True(inOrder.Show(older));
        Assert.True(inOrder.Show(newer));

        var crossed = new ReloadOrder();
        older = crossed.Begin();
        newer = crossed.Begin();
        Assert.False(crossed.Replaced(older));
        Assert.True(crossed.Show(newer));
        Assert.False(crossed.Show(older));
        Assert.True(crossed.Replaced(older));
        Assert.False(crossed.Replaced(newer));
    }
}
