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
    /// A bar measured at one width and arranged wider, with parts that do not all fit at either width. The arrange gives the parts
    /// other widths than the measure did, so it measures each of them again at the width it gives it: a part it trims ends in an
    /// ellipsis inside its slot, and a part it no longer trims is whole. That measure changes the parts' desired sizes and leaves the
    /// bar's own measure valid, because a bar measured again would undo the arrange's measure, and the next arrange would repeat it
    /// without end. WPF arranges an element at no less than its desired width, so an arrange is never narrower than the measure.
    /// </summary>
    [Fact]
    public void ABarArrangedWiderThanItWasMeasured_TrimsItsPartsToTheirNewSlots_AndKeepsItsOwnMeasure()
    {
        var (spans, measured, valid) = StaTestThread.Run(() =>
        {
            var panel = new StatusBarPanel();
            panel.Children.Add(new TextBlock { Text = "Offline: SQL2022-REPORTING-EAST", TextTrimming = TextTrimming.CharacterEllipsis });
            foreach (var text in new[] { "Collectors: 40 erroring", "Database: 48.2 MB", "Collection: 32s ago", "Servers: 4" })
            {
                panel.Children.Add(new TextBlock { Text = text, Margin = new Thickness(12, 0, 0, 0), TextTrimming = TextTrimming.CharacterEllipsis });
            }

            panel.Measure(new Size(300, 30));
            var atMeasure = panel.Children.Cast<TextBlock>().Select(t => t.DesiredSize.Width).ToArray();
            panel.Arrange(new Rect(0, 0, 400, 30));
            var read = (panel.Children.Cast<TextBlock>()
                .Select(t => (t.Text, Slot: LayoutInformation.GetLayoutSlot(t).Width - t.Margin.Left - t.Margin.Right, t.ActualWidth, t.DesiredSize.Width, Trimmed: StatusBarPanel.GetIsTrimmed(t)))
                .ToArray(), atMeasure, panel.IsMeasureValid);
            /* The parts leave the bar once it is read, so a bar whose measure the arrange made invalid has nothing to measure again when
               the thread goes idle: without the guard the assertion below fails, and the layout does not loop on the test thread. */
            panel.Children.Clear();
            return read;
        });

        var shown = string.Join("; ", spans.Select((s, i) => $"'{s.Text}' slot {s.Slot:F1}, desired {measured[i]:F1} then {s.Width:F1}, trimmed {s.Trimmed}"));
        Assert.True(spans.Select((s, i) => Math.Abs(s.Width - measured[i]) > 0.5).Any(changed => changed), "the arrange gave every part the width the measure did, so nothing is under test: " + shown);
        Assert.Contains(spans, s => s.Trimmed);
        Assert.True(Math.Abs(spans.Sum(s => s.Slot) + 48 - 400) < 0.5, $"the bar's slots take {spans.Sum(s => s.Slot) + 48:F1} of the 400 it is arranged at: " + shown);
        foreach (var s in spans)
        {
            Assert.True(s.ActualWidth <= s.Slot + 0.5, $"'{s.Text}' is {s.ActualWidth:F1} wide in a {s.Slot:F1} slot, so it is clipped rather than trimmed: " + shown);
        }

        Assert.True(valid, "the arrange's own measure of the parts made the bar's measure invalid, so the next layout pass measures the bar again and undoes it: " + shown);
    }

    private static void AssertWidths(double[] expected, double[] actual)
    {
        Assert.Equal(expected.Length, actual.Length);
        for (var i = 0; i < expected.Length; i++)
        {
            Assert.True(Math.Abs(expected[i] - actual[i]) < 1e-9, $"child {i} is given {actual[i]}, not {expected[i]} ({string.Join(", ", actual)})");
        }
    }
}
