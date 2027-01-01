/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Darling.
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
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The Viewer's twin of Lite's time-strip window test: the Queries grids read the window the strip was loaded with, and the strip's
/// quick-range chips send a range inside that window, so the "All" chip reads exactly what the grid's own load read.
/// </summary>
public sealed class ViewerTopQueriesSlicerWindowTests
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
            slicer.ShowEmpty(sentence, detail);

            slicer.EmptyMessage = host;

            Assert.Equal((sentence, Visibility.Visible), (host.Text, host.Visibility));
            Assert.Equal(detail, System.Windows.Automation.AutomationProperties.GetHelpText(host));
            Assert.Equal(Visibility.Collapsed, slicer.Visibility);

            slicer.LoadData(Hourly(new DateTime(2026, 10, 22, 11, 0, 0, DateTimeKind.Utc), 23), "Total CPU (ms)", WindowStart, WindowEnd);

            Assert.Equal((Visibility.Collapsed, Visibility.Visible), (host.Visibility, slicer.Visibility));
            return true;
        });

    [Fact]
    public void AllChip_SendsTheLoadedWindow_NotTheHoursAroundIt()
    {
        var sent = ClickChip("All");

        Assert.Equal(WindowStart, sent.StartUtc);
        Assert.Equal(WindowEnd, sent.EndUtc);
    }

    [Fact]
    public void OneHourChip_SnapsItsStartToTheHour_AndEndsAtTheWindowEnd()
    {
        var sent = ClickChip("1h");

        Assert.Equal(new DateTime(2026, 10, 23, 9, 0, 0, DateTimeKind.Utc), sent.StartUtc);
        Assert.Equal(WindowEnd, sent.EndUtc);
    }

    /// <summary>
    /// A selection that begins inside the strip starts on a bar's left edge, and that bar counts a row stamped on the edge. The grid
    /// reads leave out a row stamped on their start, so the selection hands them a start one microsecond (the store's precision)
    /// earlier and the row on the edge is read.
    /// </summary>
    [Fact]
    public void ASelectionInsideTheStrip_HandsTheGridReadsAStartOneMicrosecondEarlier()
    {
        var sent = ClickChip("1h");

        Assert.True(sent.StartUtc > WindowStart);
        Assert.Equal(sent.StartUtc.AddTicks(-TimeSpan.TicksPerMicrosecond), sent.ReadStartUtc);
    }

    /// <summary>
    /// "All" selects the loaded window, which the grid's own load reads without a row stamped on its start: the selection's read
    /// start is the window's start, so it reads the rows the load read.
    /// </summary>
    [Fact]
    public void ASelectionOfTheWholeStrip_HandsTheGridReadsTheWindowStart()
    {
        var sent = ClickChip("All");

        Assert.Equal(WindowStart, sent.ReadStartUtc);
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
