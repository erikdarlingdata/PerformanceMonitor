/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// The Queries grids read the window the time strip was loaded with, and the strip's quick-range chips and handles send a range
/// inside that window. A range that reaches past the window's ends reads rows the grid's own load never reads, so the grid fills from
/// the "All" chip and empties again on the next refresh. Built on the shared STA thread from the real control, loaded the way the
/// Top Queries by Duration tab loads it (a window that does not start on the hour), with the chip clicked.
/// </summary>
public sealed class TopQueriesSlicerWindowTests
{
    private static readonly DateTime WindowStart = new(2026, 10, 22, 10, 37, 20, DateTimeKind.Utc);
    private static readonly DateTime WindowEnd = WindowStart.AddHours(24);

    private static List<TimeSliceBucket> Hourly(DateTime start, int count)
        => Enumerable.Range(0, count).Select(i => new TimeSliceBucket { BucketTime = start.AddHours(i), Value = 10 + i }).ToList();

    private static SlicerRangeEventArgs ClickChip(string chip)
        => StaTestThread.Run(() =>
        {
            var slicer = new TimeRangeSlicerControl();
            slicer.Measure(new Size(800, 130));
            slicer.Arrange(new Rect(0, 0, 800, 130));
            slicer.LoadData(Hourly(new DateTime(2026, 10, 22, 11, 0, 0, DateTimeKind.Utc), 23), "Total CPU (ms)", WindowStart, WindowEnd);

            SlicerRangeEventArgs? sent = null;
            slicer.RangeChanged += (_, e) => sent = e;

            var chips = (StackPanel)slicer.FindName("QuickRangeChips");
            var button = chips.Children.OfType<Button>().Single(b => Equals(b.Content, chip));
            button.RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));

            Assert.NotNull(sent);
            /* #13506: the caption and the highlight name the range the grid is sent. */
            Assert.Equal((sent!.StartUtc, sent.EndUtc), (slicer.SelectionStartUtc, slicer.SelectionEndUtc));
            Assert.EndsWith(chip == "All" ? "" : "(1h 37m)", ((TextBlock)slicer.FindName("RangeLabel")).Text, StringComparison.Ordinal);
            return sent!;
        });

    /// <summary>#13694: a message host that arrives after the strip came back empty still shows the reason, with its detail, until rows come back.</summary>
    [Fact]
    public void AHostThatArrivesAfterTheEmptyAnswer_TakesTheSentence_UntilRowsComeBack()
        => StaTestThread.Run(() =>
        {
            const string sentence = "Nothing ran in this window.";
            const string detail = "The collector was off.";
            var host = new TextBlock { Visibility = Visibility.Collapsed };
            var slicer = new TimeRangeSlicerControl();
            slicer.ShowLoadingUntilRead("first range");
            ReadChoice.Enter(slicer, _ => true);
            slicer.ShowEmpty(sentence, detail);

            slicer.EmptyMessage = host;

            Assert.Equal((sentence, Visibility.Visible), (host.Text, host.Visibility));
            Assert.Equal(detail, System.Windows.Automation.AutomationProperties.GetHelpText(host));
            Assert.Equal(Visibility.Collapsed, slicer.Visibility);

            slicer.ShowLoadingUntilRead("second range"); // #13885: the strip itself says "Loading..."
            Assert.Equal((Visibility.Collapsed, Visibility.Visible, true), (host.Visibility, slicer.Visibility, slicer.IsShowingLoading));
            ReadChoice.Enter(slicer, _ => true);

            slicer.LoadData(Hourly(new DateTime(2026, 10, 22, 11, 0, 0, DateTimeKind.Utc), 23), "Total CPU (ms)", WindowStart, WindowEnd);

            Assert.Equal((Visibility.Collapsed, Visibility.Visible), (host.Visibility, slicer.Visibility));
            return true;
        });

    /// <summary>#13957: the strip says "Loading..." on its first read, and a read that ends with no answer ends the text.</summary>
    [Fact]
    public void AFirstRead_SaysLoading_UntilItEnds()
        => StaTestThread.Run(() =>
        {
            var slicer = new TimeRangeSlicerControl();

            slicer.ShowLoadingUntilRead("first range");
            Assert.True(slicer.IsShowingLoading);

            slicer.EndUnread();
            Assert.Equal((false, ComparisonBaselineNote.StripNotLoaded), (slicer.IsShowingLoading, slicer.EmptyText));
            return true;
        });

    /// <summary>"All" selects the whole loaded window, so the range it sends is that window: not the hour before its start and not the
    /// hour after its end. The grid then reads exactly what its own load read, and the two agree.</summary>
    [Fact]
    public void AllChip_SendsTheLoadedWindow_NotTheHoursAroundIt()
    {
        var sent = ClickChip("All");

        Assert.Equal(WindowStart, sent.StartUtc);
        Assert.Equal(WindowEnd, sent.EndUtc);
    }

    /// <summary>A chip inside the window still lands its start on the hour the strip's buckets draw, and its end is the window's end,
    /// never the hour after it.</summary>
    [Fact]
    public void OneHourChip_SnapsItsStartToTheHour_AndEndsAtTheWindowEnd()
    {
        var sent = ClickChip("1h");

        Assert.Equal(new DateTime(2026, 10, 23, 9, 0, 0, DateTimeKind.Utc), sent.StartUtc);
        Assert.Equal(WindowEnd, sent.EndUtc);
    }

    /// <summary>
    /// The end handle is dragged a little left and the start handle far right, on a strip of 08:00 to 12:00 in hours: 11:00 to 12:00 is selected.
    /// The wheel out and back in keeps it, and enough notches out give the whole range.
    /// </summary>
    [Fact]
    public void TheWheel_AfterADragOfBothHandles_KeepsTheHoursOnScreen()
    {
        var eight = new DateTime(2026, 10, 22, 8, 0, 0, DateTimeKind.Utc);
        var (dragged, zoomed, whole, sent) = StaTestThread.Run(() =>
        {
            var slicer = new TimeRangeSlicerControl();
            slicer.Measure(new Size(800, 200));
            slicer.Arrange(new Rect(0, 0, 800, 200));
            slicer.LoadData(Hourly(eight, 4), "Sessions", eight, eight.AddHours(4));
            var count = 0;
            slicer.RangeChanged += (_, _) => count++;
            var w = slicer.SlicerBorder.ActualWidth;
            void Drag(double from, double to)
            {
                slicer.PressAt(from * w);
                slicer.DragTo(to * w);
                slicer.EndDrag();
                slicer.EndDrag();
            }

            Drag(1, 0.8);
            Drag(0, 0.9);
            var drags = count;
            var first = (slicer.SelectionStartUtc, slicer.SelectionEndUtc);
            slicer.ZoomAt(0.3 * w, zoomIn: false);
            slicer.ZoomAt(0.3 * w, zoomIn: true);
            var second = (slicer.SelectionStartUtc, slicer.SelectionEndUtc);
            for (var i = 0; i < 40; i++) slicer.ZoomAt(0.3 * w, zoomIn: false);
            return (first, second, (slicer.SelectionStartUtc, slicer.SelectionEndUtc), drags);
        });

        Assert.Equal((eight.AddHours(3), eight.AddHours(4)), dragged);
        Assert.Equal(dragged, zoomed);
        Assert.Equal((eight, eight.AddHours(4)), whole);
        Assert.Equal(2, sent);
    }

    /// <summary>A notch of the wheel while a handle is held changes nothing, and after the drag it zooms again.</summary>
    [Fact]
    public void TheWheel_DuringADrag_IsLeftOut()
    {
        var eight = new DateTime(2026, 10, 22, 8, 0, 0, DateTimeKind.Utc);
        var (held, during, after, sent) = StaTestThread.Run(() =>
        {
            var slicer = new TimeRangeSlicerControl();
            slicer.Measure(new Size(800, 200));
            slicer.Arrange(new Rect(0, 0, 800, 200));
            slicer.LoadData(Hourly(eight, 4), "Sessions", eight, eight.AddHours(4));
            var count = 0;
            slicer.RangeChanged += (_, _) => count++;
            var w = slicer.SlicerBorder.ActualWidth;
            var pressed = slicer.PressAt(0);
            slicer.DragTo(0.5 * w);
            var zoomed = slicer.ZoomAt(0.3 * w, zoomIn: true);
            var range = (slicer.SelectionStartUtc, slicer.SelectionEndUtc);
            slicer.EndDrag();
            var drags = count;
            return ((pressed, zoomed), range, slicer.ZoomAt(0.3 * w, zoomIn: false), drags);
        });

        Assert.Equal((true, false), held);
        Assert.Equal((eight.AddHours(2), eight.AddHours(4)), during);
        Assert.True(after);
        Assert.Equal(1, sent);
    }
}
