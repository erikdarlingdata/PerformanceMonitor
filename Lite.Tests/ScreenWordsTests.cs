/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12805: the words two panels show for the same thing in different scopes.</summary>
public sealed class ScreenWordsTests
{
    [Fact]
    public void TheCollectorCount_SaysItIsForAllServers_OnlyWhenItIs()
    {
        var (all, one) = StaTestThread.Run(() =>
        {
            var text = new TextBlock();
            var health = new CollectorHealthSummary { TotalCollectors = 40 };
            MainWindow.PaintCollectorHealth(text, health, allServers: true);
            var everywhere = text.Text;
            MainWindow.PaintCollectorHealth(text, health);
            return (everywhere, text.Text);
        });

        Assert.Equal("Collectors: 40 OK (all servers)", all);
        Assert.Equal("Collectors: 40 OK", one);
    }

    [Fact]
    public void TheSlicersRangeLabel_IsEmptyForTheWholeWindow_AndFilledForAPartOfIt()
    {
        var start = new DateTime(2026, 6, 10, 0, 0, 0, DateTimeKind.Utc);
        var buckets = Enumerable.Range(0, 7).Select(i => new TimeSliceBucket { BucketTime = start.AddHours(i), Value = 1 }).ToList();

        var (whole, part) = StaTestThread.Run(() =>
        {
            var slicer = new TimeRangeSlicerControl { Width = 800, Height = 130 };
            slicer.LoadData(buckets, "Sessions", start, start.AddHours(6));
            var label = (TextBlock)slicer.FindName("RangeLabel");
            var all = label.Text;
            Chip(slicer, "60").RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
            return (all, label.Text);
        });

        Assert.Equal("", whole);
        Assert.EndsWith("(1h)", part, StringComparison.Ordinal);
    }

    private static Button Chip(DependencyObject root, string tag)
    {
        Button? Find(DependencyObject node) =>
            node is Button { Tag: string t } button && t == tag
                ? button
                : LogicalTreeHelper.GetChildren(node).OfType<DependencyObject>().Select(Find).FirstOrDefault(b => b is not null);

        return Find(root)!;
    }
}
