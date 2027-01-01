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
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Shapes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #6651 (#5644 W7): the Lite time strip breaks its line and area where the collector was off, by the web strip's rule (three times
/// the median spacing, five-minute floor, no break for an irregular cadence or under two spacings), decided from the real buckets
/// before LoadData fills every hour. These run the path the Queries tabs use: a new control, LoadData, then the pieces it draws.
/// </summary>
public sealed class TimeRangeSlicerGapTests
{
    private static List<TimeSliceBucket> Hourly(DateTime start, int count)
        => Enumerable.Range(0, count).Select(i => new TimeSliceBucket { BucketTime = start.AddHours(i), Value = 10 + i }).ToList();

    private static List<(int Start, int Count)> RunsAfterLoad(List<TimeSliceBucket> real, DateTime windowStart, DateTime windowEnd)
        => StaTestThread.Run(() =>
        {
            var slicer = new TimeRangeSlicerControl();
            slicer.LoadData(real, "Sessions", windowStart, windowEnd);
            return slicer.DrawnRuns.ToList();
        });

    /// <summary>The collector was off overnight: LoadData fills every hour of the window (for the bars and the axis), and the line the
    /// strip draws still breaks across the hours the real buckets did not have. Judged on the filled buckets no gap would ever show.</summary>
    [Fact]
    public void Strip_BreaksWhereTheCollectorWasOff_InsteadOfDrawingAcrossIt()
    {
        var evening = Hourly(new DateTime(2026, 10, 22, 18, 0, 0, DateTimeKind.Utc), 4);   // 18:00-21:00
        var morning = Hourly(new DateTime(2026, 10, 23, 7, 0, 0, DateTimeKind.Utc), 4);    // 07:00-10:00
        var start = new DateTime(2026, 10, 22, 18, 0, 0, DateTimeKind.Utc);
        var end = new DateTime(2026, 10, 23, 10, 30, 0, DateTimeKind.Utc);

        var runs = RunsAfterLoad(evening.Concat(morning).ToList(), start, end);

        /* 17 filled hours; indexes 4-12 (22:00-06:00) are the missing stretch and are not drawn. */
        Assert.Equal(new[] { (0, 4), (13, 4) }, runs);
    }

    [Fact]
    public void Strip_WithAShortHole_OrFewBuckets_StaysOneRun()
    {
        var start = new DateTime(2026, 10, 23, 0, 0, 0, DateTimeKind.Utc);
        var holey = Hourly(start, 5).Concat(Hourly(start.AddHours(7), 5)).ToList();   // two missing hours: a 3h jump is not over 3 x the 1h median
        Assert.Equal(new[] { (0, 12) }, RunsAfterLoad(holey, start, start.AddHours(11)));

        /* Fewer than two spacings have no rhythm to be silent against, so two buckets 9 hours apart never break. */
        var two = new List<TimeSliceBucket> { Hourly(start, 1)[0], Hourly(start.AddHours(9), 1)[0] };
        Assert.Equal(new[] { (0, 10) }, RunsAfterLoad(two, start, start.AddHours(9)));

        var steady = Hourly(start, 20);
        Assert.Equal(new[] { (0, 20) }, RunsAfterLoad(steady, start, start.AddHours(19)));
    }

    /// <summary>#13851: a range that ends on the hour has no bucket at its end, one that ends inside an hour keeps that hour, and the hours before the
    /// stored start have no line. Without that start they are quiet hours and keep their zeros.</summary>
    [Fact]
    public void Strip_StartsWithTheStoredRows_AndEndsWithTheRange()
    {
        var noon = new DateTime(2026, 10, 22, 12, 0, 0, DateTimeKind.Utc);
        List<(int, int)> Drawn(DateTime end, DateTime? storedStart = null, DateTime? start = null) => StaTestThread.Run(() =>
        {
            var slicer = new TimeRangeSlicerControl();
            slicer.LoadData(Hourly(noon.AddHours(10), 14), "Sessions", start ?? noon, end, storedStartUtc: storedStart);
            return slicer.DrawnRuns.ToList();
        });

        Assert.Equal(new[] { (0, 24) }, Drawn(noon.AddDays(1)));
        Assert.Equal(new[] { (0, 25) }, Drawn(noon.AddDays(1).AddMinutes(20)));
        Assert.Equal(new[] { (10, 14) }, Drawn(noon.AddDays(1), noon.AddHours(10).AddMinutes(20)));
        Assert.Equal(new[] { (0, 2) }, Drawn(noon.AddDays(1), start: noon.AddHours(23))); // one hour: a lone bucket would have no width
    }

    /// <summary>#13851: a strip takes its start from a read that finished and found the range cut. A failed or stopped read gives none and does not throw.</summary>
    [Fact]
    public async Task AStripsStart_ComesFromAFinishedReadOnly()
    {
        var start = new DateTime(2026, 10, 22, 12, 0, 0, DateTimeKind.Utc);
        Assert.Equal(start.AddHours(10), await ServerTab.StripStoredStartAsync(Task.FromResult<DateTime?>(start.AddHours(10)), start));
        Assert.Null(await ServerTab.StripStoredStartAsync(Task.FromResult<DateTime?>(start.AddMinutes(80)), start));
        Assert.Null(await ServerTab.StripStoredStartAsync(Task.FromException<DateTime?>(new InvalidOperationException("the read failed")), start));
        Assert.Null(await ServerTab.StripStoredStartAsync(Task.FromCanceled<DateTime?>(new CancellationToken(canceled: true)), start));
        Assert.Null(await ServerTab.StripStoredStartAsync(null, start));
    }

    /// <summary>#13798: a picked row's dots reach the end of the loaded range, inside the strip, on strips of any bucket width. None is drawn from outside it.</summary>
    [Theory]
    [InlineData(60, 1)]
    [InlineData(240, 60)]
    [InlineData(1440, 60)]
    [InlineData(99, 5)]
    public void PickedRowDots_CoverTheLoadedRange_AndNothingOutsideIt(int rangeMinutes, int bucketMinutes)
    {
        var start = new DateTime(2026, 10, 22, 10, 20, 30, DateTimeKind.Utc);
        var end = start.AddMinutes(rangeMinutes);
        var (inside, outside, width) = StaTestThread.Run(() =>
        {
            var slicer = new TimeRangeSlicerControl();
            slicer.Measure(new Size(800, 200));
            slicer.Arrange(new Rect(0, 0, 800, 200));
            var bucket = SlicerBuckets.Floor(start.AddMinutes(rangeMinutes / 2), bucketMinutes);
            slicer.LoadData([new TimeSliceBucket { BucketTime = bucket, Value = 5 }], "Sessions", start, end, bucketMinutes);

            List<double> Dots(params DateTime[] times)
            {
                slicer.SetOverlay(times.Select(t => (t, 1.0)).ToList(), "row");
                return ((Canvas)slicer.FindName("SlicerCanvas")).Children.OfType<Ellipse>().Select(Canvas.GetLeft).ToList();
            }

            return (Dots(start.AddSeconds(1), end.AddSeconds(-20), end), Dots(start.AddSeconds(-10), end.AddSeconds(1)),
                ((Border)slicer.FindName("SlicerBorder")).ActualWidth);
        });

        Assert.Equal(3, inside.Count);
        Assert.All(inside, x => Assert.InRange(x, 0, width - 5));
        Assert.Empty(outside);
    }
}
