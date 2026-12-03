/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Ui;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10317: the status bar row both apps lay their status bar out in. <see cref="StatusBarPanel.Widths"/> is pure, so its rule is
/// checked on plain numbers: the message first, then the parts, margins included.
/// </summary>
public sealed class StatusBarPanelTests
{
    [Fact]
    public void Widths_WhenEverythingFits_GiveEachPartItsNaturalWidth_AndTheMessageTheRest()
    {
        AssertWidths(new[] { 120.0, 30, 50 }, StatusBarPanel.Widths(200, new[] { 40.0, 30, 50 }));
    }

    [Fact]
    public void Widths_AMessageThatFitsInHalfTheBar_ShowsWhole_AndTheWidestPartGivesWayFirst()
    {
        AssertWidths(new[] { 40.0, 30, 30 }, StatusBarPanel.Widths(100, new[] { 40.0, 30, 50 }));
    }

    [Fact]
    public void Widths_AMessageWiderThanHalfTheBar_AndTheParts_SplitTheBarEvenly()
    {
        AssertWidths(new[] { 50.0, 25, 25 }, StatusBarPanel.Widths(100, new[] { 80.0, 30, 30 }));
    }

    [Fact]
    public void Widths_AMessageWiderThanHalfTheBar_TakesWhatWholePartsLeave()
    {
        AssertWidths(new[] { 70.0, 10, 20 }, StatusBarPanel.Widths(100, new[] { 80.0, 10, 20 }));
    }

    [Theory]
    [InlineData(0.0)]
    [InlineData(-5.0)]
    public void Widths_ABarWithNoRoom_CapsEveryPartToZero_AndNoneBelow(double available)
    {
        AssertWidths(new[] { 0.0, 0, 0 }, StatusBarPanel.Widths(available, new[] { 40.0, 30, 30 }));
    }

    [Fact]
    public void Widths_ACollapsedChild_TakesNoShare()
    {
        AssertWidths(new[] { 40.0, 0, 30, 0, 30 }, StatusBarPanel.Widths(100, new[] { 40.0, 0, 30, 0, 50 }));
    }

    /// <summary>
    /// A host that measures the bar without a width limit and then arranges it narrower. The arrange measures each part it trims at
    /// the width it gives it, so the part ends in an ellipsis inside its slot, and that measure does not dirty the bar's own, so the
    /// layout settles and a further layout pass arranges nothing again.
    /// </summary>
    [Fact]
    public void ABarMeasuredWithoutAWidthLimit_AndArrangedNarrower_TrimsItsParts_AndSettles()
    {
        var (spans, before, after) = StaTestThread.Run(() =>
        {
            var panel = new StatusBarPanel();
            panel.Children.Add(new TextBlock { Text = "Offline: SQL2022-REPORTING-EAST", TextTrimming = TextTrimming.CharacterEllipsis });
            foreach (var text in new[] { "Collectors: 40 erroring", "Database: 48.2 MB", "Collection: 32s ago", "Servers: 4" })
            {
                panel.Children.Add(new TextBlock { Text = text, Margin = new Thickness(12, 0, 0, 0), TextTrimming = TextTrimming.CharacterEllipsis });
            }

            var host = new NarrowArrange { Child = panel, ArrangeWidth = 300 };
            var window = new Window { Content = host, Width = 900, Height = 200, Left = 0, Top = 0, WindowStartupLocation = WindowStartupLocation.Manual, ShowInTaskbar = false };
            StaTestThread.ShowOffScreen(window);
            try
            {
                ClippedTextProbe.Settle(window);
                var arranges = host.Arranges;
                window.UpdateLayout();
                ClippedTextProbe.Settle(window);
                return (panel.Children.Cast<TextBlock>()
                    .Select(t => (t.Text, Slot: LayoutInformation.GetLayoutSlot(t).Width - t.Margin.Left - t.Margin.Right, t.ActualWidth, Trimmed: StatusBarPanel.GetIsTrimmed(t)))
                    .ToArray(), arranges, host.Arranges);
            }
            finally
            {
                window.Close();
            }
        });

        Assert.Equal(before, after);
        Assert.True(spans.Sum(s => s.Slot) <= 300.5, $"the bar's slots take {spans.Sum(s => s.Slot):F1} of the 300 it is arranged at");
        Assert.Contains(spans, s => s.Trimmed);
        foreach (var s in spans)
        {
            Assert.True(s.ActualWidth <= Math.Max(0, s.Slot) + 0.5, $"'{s.Text}' is {s.ActualWidth:F1} wide in a {s.Slot:F1} slot, so it is clipped rather than trimmed");
        }
    }

    private static void AssertWidths(double[] expected, double[] actual)
    {
        Assert.Equal(expected.Length, actual.Length);
        for (var i = 0; i < expected.Length; i++)
        {
            Assert.True(Math.Abs(expected[i] - actual[i]) < 1e-9, $"child {i} is given {actual[i]}, not {expected[i]} ({string.Join(", ", actual)})");
        }
    }

    /// <summary>Measures its child without a width limit and arranges it at <see cref="ArrangeWidth"/>, counting its arranges.</summary>
    private sealed class NarrowArrange : Decorator
    {
        public double ArrangeWidth { get; init; }

        public int Arranges { get; private set; }

        protected override Size MeasureOverride(Size constraint)
        {
            Child.Measure(new Size(double.PositiveInfinity, constraint.Height));
            return new Size(ArrangeWidth, Child.DesiredSize.Height);
        }

        protected override Size ArrangeOverride(Size arrangeSize)
        {
            Arranges++;
            Child.Arrange(new Rect(0, 0, ArrangeWidth, arrangeSize.Height));
            return arrangeSize;
        }
    }
}
