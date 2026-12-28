/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Shapes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13506: the drags, the snap and the window of the time strip's selection, as the Viewer and Lite both compute them.</summary>
public sealed class StripSelectionTests
{
    /// <summary>One minute of a day, at either end of the strip and inside it: no drag throws, and none leaves the strip or turns over.</summary>
    [Theory]
    [InlineData(0, 1.0 / 1440)]
    [InlineData(0.01, 0.01 + 1.0 / 1440)]
    [InlineData(0.5, 0.5 + 1.0 / 1440)]
    [InlineData(1 - 1.0 / 1440, 1)]
    [InlineData(0, 1)]
    public void EveryDrag_OfASelectionOfAnyWidth_StaysAnOrderedPartOfTheStrip(double start, double end)
    {
        foreach (var delta in new[] { -2, -0.3, -0.001, 0, 0.001, 0.3, 2 })
        {
            var newStart = StripSelection.DragStart(start, end, delta);
            Assert.InRange(newStart, 0, end);
            Assert.True(newStart < end, $"start {newStart} at end {end}");

            var newEnd = StripSelection.DragEnd(start, end, delta);
            Assert.InRange(newEnd, start, 1);
            Assert.True(newEnd > start, $"end {newEnd} at start {start}");
        }

        Assert.Equal(start, StripSelection.DragStart(start, end, 0), 12);
        Assert.Equal(end, StripSelection.DragEnd(start, end, 0), 12);
        Assert.Equal(0, StripSelection.DragStart(start, end, -2));
        Assert.Equal(1, StripSelection.DragEnd(start, end, 2));
    }

    /// <summary>A selection a few pixels wide at the strip's left end, its middle, and its right end offers both handles and the middle.</summary>
    [Theory]
    [InlineData(0, 6)]
    [InlineData(400, 406)]
    [InlineData(794, 800)]
    [InlineData(100, 700)]
    public void BothHandlesAndTheMiddle_AreInReach_AtAnyWidth(double left, double right)
    {
        Assert.Equal(StripGrip.Start, StripSelection.GripAt(left, left, right, 20));
        Assert.Equal(StripGrip.Middle, StripSelection.GripAt((left + right) / 2, left, right, 20));
        Assert.Equal(StripGrip.End, StripSelection.GripAt(right, left, right, 20));
        Assert.Equal(StripGrip.None, StripSelection.GripAt(right + 21, left, right, 20));
    }

    private static readonly DateTime DayStart = new(2026, 10, 22, 10, 37, 20, DateTimeKind.Utc);
    private static readonly DateTime DayEnd = DayStart.AddDays(1);

    private static double At(DateTime at) => (double)(at - DayStart).Ticks / (DayEnd - DayStart).Ticks;

    /// <summary>The last hour of a day that ends at 10:37 holds the 09:00 bucket, so that is where the range starts. A reload of it changes nothing.</summary>
    [Fact]
    public void ASelection_IsTheWholeBucketsThatHoldIt_AndSnapsToItself()
    {
        var nine = new DateTime(2026, 10, 23, 9, 0, 0, DateTimeKind.Utc);
        Assert.Equal((nine, DayEnd), StripSelection.Snap(At(DayEnd.AddHours(-1)), 1, DayStart, DayEnd, 60));
        Assert.Equal((DayStart, DayEnd), StripSelection.Snap(0, 1, DayStart, DayEnd, 60));

        for (var hour = nine.AddHours(-20); hour < nine; hour = hour.AddHours(1))
        {
            Assert.Equal((hour, hour.AddHours(1)), StripSelection.Snap(At(hour), At(hour.AddHours(1)), DayStart, DayEnd, 60));
            Assert.Equal((hour, hour.AddHours(1)), StripSelection.Snap(At(hour.AddMinutes(20)), At(hour.AddMinutes(21)), DayStart, DayEnd, 60));
        }
    }

    /// <summary>A selection of one bucket stays one bucket wherever it is moved, and stops at both ends of the strip.</summary>
    [Fact]
    public void AMove_KeepsTheNumberOfBuckets_AndStaysInTheStrip()
    {
        var noon = new DateTime(2026, 10, 22, 12, 0, 0, DateTimeKind.Utc);
        (DateTime, DateTime) Moved(double hours) => StripSelection.Move(noon, noon.AddHours(1), TimeSpan.FromHours(hours), DayStart, DayEnd, 60);

        Assert.Equal((noon, noon.AddHours(1)), Moved(0.4));
        Assert.Equal((noon.AddHours(3), noon.AddHours(4)), Moved(2.7));
        Assert.Equal((DayStart, noon.AddHours(-1)), Moved(-30));
        Assert.Equal((noon.AddHours(22), DayEnd), Moved(30));
    }

    /// <summary>A jump to 30 minutes around a point ten minutes ago reaches past now, and the strip ends at now. A past range keeps its end.</summary>
    [Fact]
    public void TheStrip_EndsAtNow_WhenThePickedRangeReachesPastIt()
    {
        var now = DayStart.AddHours(5);
        Assert.Equal(now, StripSelection.WindowEnd(now.AddMinutes(-40), now.AddMinutes(20), now));
        Assert.Equal(now.AddMinutes(-5), StripSelection.WindowEnd(now.AddMinutes(-40), now.AddMinutes(-5), now));
    }

    /// <summary>Two hours of minutes with no row from minute 36 to minute 84: a gap when the collector did not run then, and zeros when it did or
    /// when its runs are not known. On a strip of hours the rows alone decide.</summary>
    [Fact]
    public void AGapInCollection_IsATimeWithoutARun_AndAQuietMinuteIsNot()
    {
        var start = new DateTime(2026, 10, 22, 0, 0, 0, DateTimeKind.Utc);
        var minutes = Enumerable.Range(0, 120).Select(i => start.AddMinutes(i)).ToList();
        var rows = minutes.Where((_, i) => i is < 36 or >= 84).ToList();
        System.Collections.Generic.List<(int, int)> Runs(Func<int, bool>? ran) =>
            StripGaps.RunsOverFilledBuckets(minutes, rows, 1, ran is null ? null : minutes.Where((_, i) => ran(i)).Select(t => t.AddSeconds(20)).ToList());

        Assert.Equal(new[] { (0, 36), (84, 36) }, Runs(i => i is < 36 or >= 84));
        Assert.Equal(new[] { (0, 120) }, Runs(_ => true));
        Assert.Equal(new[] { (0, 120) }, Runs(null));

        /* It started at minute 20 and stopped after minute 60: the time before and after is not a quiet one. */
        var middle = minutes.Skip(30).Take(5).ToList();
        Assert.Equal(new[] { (20, 41) }, StripGaps.RunsOverFilledBuckets(minutes, middle, 1, minutes.Skip(20).Take(41).ToList()));

        var hours = Enumerable.Range(0, 120).Select(i => start.AddHours(i)).ToList();
        Assert.Equal(new[] { (0, 36), (84, 36) }, StripGaps.RunsOverFilledBuckets(hours, hours.Where((_, i) => i is < 36 or >= 84).ToList(), 60));
    }

    private static System.Collections.Generic.List<(int, int)> GapRuns(System.Collections.Generic.IEnumerable<int> rows, System.Collections.Generic.IEnumerable<int> runs) =>
        StripGaps.RunsOverFilledBuckets(Enumerable.Range(0, 120).Select(i => DayStart.AddMinutes(i)).ToList(), rows.Select(i => DayStart.AddMinutes(i)).ToList(), 1,
            runs.Select(i => DayStart.AddMinutes(i).AddSeconds(20)).ToList());

    /// <summary>A storm of deadlocks puts a row in every minute, at the time of the event. The gaps still follow how often the collector runs.</summary>
    [Fact]
    public void AStormOfEvents_DoesNotChangeWhatCountsAsAGap()
    {
        var every5 = Enumerable.Range(0, 24).Select(i => 1 + 5 * i).ToList();
        var stopped = every5.Where(m => m <= 56).ToList();

        Assert.Equal(new[] { (0, 57) }, GapRuns(Enumerable.Range(10, 11), stopped));
        Assert.Equal(new[] { (0, 47), (101, 19) }, GapRuns(Enumerable.Range(10, 15), every5.Where(m => m is <= 46 or >= 101)));
        Assert.Equal(new[] { (0, 120) }, GapRuns(Enumerable.Range(20, 25), Enumerable.Range(0, 8).Select(i => 2 + 15 * i)));

        /* A row in a time without runs is still drawn. */
        Assert.Equal(new[] { (0, 57), (90, 1) }, GapRuns([90], stopped));
    }

    /// <summary>Two runs can be a restart or an hourly schedule, so they do not tell how often the collector runs. Three do.</summary>
    [Fact]
    public void FewerThanThreeRuns_MakeNoGap()
    {
        Assert.Equal(new[] { (0, 120) }, GapRuns([3], []));
        Assert.Equal(new[] { (0, 120) }, GapRuns([3], [3]));
        Assert.Equal(new[] { (0, 120) }, GapRuns([3], [3, 4]));
        Assert.Equal(new[] { (0, 120) }, GapRuns([3], [10, 70]));
        Assert.Equal(new[] { (0, 6) }, GapRuns([3], [3, 4, 5]));
    }

    /// <summary>#13645: after a time of runs that did not look, one or two good runs leave the time that no run covers open.</summary>
    [Fact]
    public void RunsThatDidNotLook_TellHowOftenTheCollectorRuns_WhenFewLooked()
    {
        var every5 = Enumerable.Range(0, 24).Select(i => 1 + 5 * i).ToList();
        System.Collections.Generic.List<(int, int)> Runs(params int[] looked) =>
            StripGaps.RunsOverFilledBuckets(Enumerable.Range(0, 120).Select(i => DayStart.AddMinutes(i)).ToList(), [DayStart.AddMinutes(112)], 1,
                looked.Select(i => DayStart.AddMinutes(i)).ToList(), every5.Select(i => DayStart.AddMinutes(i)).ToList());

        Assert.Equal(new[] { (111, 9) }, Runs(111, 116));
        Assert.Equal(new[] { (112, 8) }, Runs(116));
        Assert.Equal(new[] { (0, 120) }, Runs(every5.ToArray()));
    }

    /// <summary>#13834: the newest run failed, so the strip ends at the last good one, as the chart beside it does. Under five minutes is no gap,
    /// and a good newest run keeps its zeros. The time counts to the end of the window, inside the last hour too. When no run looked, only a row is drawn.</summary>
    [Fact]
    public void AFailedNewestRun_EndsTheStripAtTheLastGoodOne()
    {
        static System.Collections.Generic.List<(int, int)> Runs(int lastGood, int newest, int width = 1)
        {
            var buckets = Enumerable.Range(0, 120).Select(i => DayStart.AddMinutes(i * width)).ToList();
            var looked = Enumerable.Range(0, 7).Select(i => DayStart.AddMinutes((lastGood - 15 * i) * width)).ToList();
            return StripGaps.RunsOverFilledBuckets(buckets, [], width, looked, [.. looked, DayStart.AddMinutes(newest * width)]);
        }

        Assert.Equal(new[] { (0, 105) }, Runs(104, 119));
        Assert.Equal(new[] { (0, 120) }, Runs(116, 119));
        Assert.Equal(new[] { (0, 120) }, Runs(104, 104));
        Assert.Equal(new[] { (0, 118) }, Runs(117, 119, width: 60));

        var midnight = DayStart.Date;
        var hours = Enumerable.Range(0, 4).Select(i => midnight.AddHours(i)).ToList();
        var good = Enumerable.Range(0, 180).Select(i => midnight.AddMinutes(i)).ToList();
        System.Collections.Generic.List<(int, int)> EndsAt(int minute) =>
            StripGaps.RunsOverFilledBuckets(hours, [midnight], 60, good, [.. good, midnight.AddMinutes(181)], midnight.AddMinutes(minute));
        Assert.Equal(new[] { (0, 3) }, EndsAt(230));
        Assert.Equal(new[] { (0, 4) }, EndsAt(182));
        Assert.Equal(new[] { (2, 1) }, StripGaps.RunsOverFilledBuckets(hours, [hours[2]], 60, [], good));
    }

    /// <summary>#13851: a day whose first hours are not stored has no line there. The same rows on a server that was watched the whole day keep their zeros,
    /// a row before the stated start is drawn, and a strip of minutes follows its runs alone.</summary>
    [Fact]
    public void HoursBeforeTheStoredStart_HaveNoLine_AndQuietOnesKeepTheirZeros()
    {
        var day = DayStart.Date;
        var hours = Enumerable.Range(0, 24).Select(i => day.AddHours(i)).ToList();
        System.Collections.Generic.List<(int, int)> Runs(DateTime? storedStart, params int[] rows) =>
            StripGaps.RunsOverFilledBuckets(hours, rows.Select(i => day.AddHours(i)).ToList(), 60, storedStartUtc: storedStart);

        var fromTen = Enumerable.Range(10, 14).ToArray();
        Assert.Equal(new[] { (10, 14) }, Runs(day.AddMinutes(620), fromTen));
        Assert.Equal(new[] { (0, 24) }, Runs(null, fromTen));
        Assert.Equal(new[] { (10, 14) }, Runs(day.AddMinutes(620), 15));
        Assert.Equal(new[] { (4, 20) }, Runs(day.AddMinutes(620), 4, 15));

        var minutes = Enumerable.Range(0, 120).Select(i => day.AddMinutes(i)).ToList();
        Assert.Equal(new[] { (0, 120) }, StripGaps.RunsOverFilledBuckets(minutes, [minutes[110]], 1, minutes, minutes, storedStartUtc: minutes[100]));
    }

    /// <summary>#13851: the reports keep failing. The strip goes on while the snapshots still look on their own slower schedule, as the chart does, and it
    /// ends at the last good snapshot once those stopped too, also when the reports stopped right after it. The range ends at 00:08, eight minutes into an hour with no snapshot yet.</summary>
    [Fact]
    public void FailedReports_DoNotEndTheStrip_WhileTheSnapshotsStillLook()
    {
        var day = DayStart.Date;
        var hours = Enumerable.Range(0, 25).Select(i => day.AddHours(i)).ToList();
        System.Collections.Generic.List<(int, int)> Runs(int lastSnapshotMinute, int lastFailedMinute = 1448, DateTime? rangeEnd = null)
        {
            var failed = Enumerable.Range(0, 289).Select(i => day.AddMinutes(5 * i + 4)).Where(t => t <= day.AddMinutes(lastFailedMinute)).ToList();
            var snapshots = Enumerable.Range(0, 96).Select(i => day.AddMinutes(15 * i + 10)).Where(t => t <= day.AddMinutes(lastSnapshotMinute)).ToList();
            var runs = StripRuns.Together([new([], failed), new(snapshots, snapshots)], rangeEnd ?? day.AddMinutes(1448))!;
            return StripGaps.RunsOverFilledBuckets(hours, [hours[2]], 60, runs.Looked, runs.All, day.AddMinutes(1448));
        }

        Assert.Equal(new[] { (0, 25) }, Runs(1435));
        Assert.Equal(new[] { (0, 21) }, Runs(1210));
        Assert.Equal(new[] { (0, 21) }, Runs(1210, 1214));

        /* #13865: a range that ends ahead of now is judged to now, the end its callers pass. Judged to its own end, no collector still looks. */
        var ahead = day.AddDays(2);
        Assert.Equal(new[] { (0, 25) }, Runs(1435, rangeEnd: StripSelection.WindowEnd(day, ahead, day.AddMinutes(1448))));
        Assert.NotEqual(new[] { (0, 25) }, Runs(1435, rangeEnd: ahead));
    }

    /// <summary>#13851: a range that ends on the hour has no bucket at its end, and one that ends inside an hour keeps that hour.</summary>
    [Fact]
    public void AStripThatEndsOnTheHour_HasNoBucketThere()
    {
        var noon = new DateTime(2026, 10, 22, 12, 0, 0, DateTimeKind.Utc);
        System.Collections.Generic.List<(int, int)> Drawn(DateTime end, DateTime? storedStart = null, DateTime? start = null) => StaTestThread.Run(() =>
        {
            var slicer = new TimeRangeSlicerControl();
            slicer.LoadData(Enumerable.Range(10, 14).Select(i => new TimeSliceBucket { BucketTime = noon.AddHours(i), Value = 5 }).ToList(), "Sessions", start ?? noon, end, storedStartUtc: storedStart);
            return slicer.DrawnRuns.ToList();
        });

        Assert.Equal(new[] { (0, 24) }, Drawn(noon.AddDays(1)));
        Assert.Equal(new[] { (0, 25) }, Drawn(noon.AddDays(1).AddMinutes(20)));
        Assert.Equal(new[] { (10, 14) }, Drawn(noon.AddDays(1), noon.AddHours(10).AddMinutes(20)));
        Assert.Equal(new[] { (0, 2) }, Drawn(noon.AddDays(1), start: noon.AddHours(23))); // one hour: a lone bucket would have no width
    }

    /// <summary>#13851: the strip starts where the source it was read from starts, and gets no start for a range the banner does not call cut.</summary>
    [Fact]
    public void AStripStartsWithItsOwnSource()
    {
        var (raw, bucket) = (DayStart.AddDays(4), DayStart.AddDays(2));
        Assert.Equal(raw, ViewerServerTab.StripSourceStart(raw, null));
        Assert.Equal(raw, ViewerServerTab.StripSourceStart(raw, new ViewerServerTab.HourlyServed(bucket)));
        Assert.Equal(bucket, ViewerServerTab.StripSourceStart(raw, new ViewerServerTab.HourlyServed(bucket, SlicerReadsRollup: true)));
        Assert.Equal(bucket, ViewerServerTab.StripSourceStart(null, new ViewerServerTab.HourlyServed(bucket, SlicerReadsRollup: true)));
        Assert.Equal(bucket.AddMinutes(-20), ViewerServerTab.StripSourceStart(bucket.AddMinutes(-20), new ViewerServerTab.HourlyServed(bucket, SlicerReadsRollup: true)));

        Assert.Equal(raw, ViewerServerTab.StripStoredStart(raw, DayStart));
        Assert.Null(ViewerServerTab.StripStoredStart(DayStart.AddMinutes(80), DayStart));
        Assert.Null(ViewerServerTab.StripStoredStart(DayStart.AddDays(-3), DayStart));
    }

    /// <summary>#13905: a strip whose rows sit at their interval's start has no point before the window or in an hour no good run has seen the end of (#13937).</summary>
    [Fact]
    public void AStripByIntervalStart_HasNoPointForABucketItsReadCannotFill()
    {
        var day = new DateTime(2026, 10, 22, 0, 0, 0, DateTimeKind.Utc); // the strip's hours start on the hour
        System.Collections.Generic.List<(int, int)> Drawn(int fromMinute, int lastRunMinute, int[] bucketHours, int[] rowHours, bool byStart = true)
        {
            var ran = new[] { day.AddMinutes(lastRunMinute) };
            return StripGaps.RunsOverFilledBuckets([.. bucketHours.Select(h => day.AddHours(h))], [.. rowHours.Select(h => day.AddHours(h))], 60, ran, ran,
                intervalStartWindowUtc: byStart ? day.AddMinutes(fromMinute) : null);
        }

        Assert.Equal(new[] { (1, 2) }, Drawn(426, 570, [7, 8, 9], [8, 9]));
        Assert.Equal(new[] { (0, 3) }, Drawn(426, 570, [7, 8, 9], [8, 9], byStart: false));
        Assert.Equal(new[] { (0, 3) }, Drawn(420, 570, [7, 8, 9], [7, 8, 9]));
        Assert.Equal(new[] { (0, 1) }, Drawn(360, 418, [6, 7], [6]));
        Assert.Equal(new[] { (0, 1) }, Drawn(360, 425, [6, 7], [6])); // the last run is inside the hour, whose rows can still come
        Assert.Equal(new[] { (0, 2) }, Drawn(360, 480, [6, 7], [6])); // a run after the hour: it was idle
        /* A range of the past reads the runs past its end, on a full hour or inside one. */
        Assert.Equal(day.AddHours(10), StripGaps.RunsEnd(day.AddHours(8)));
        Assert.Equal(day.AddHours(9), StripGaps.RunsEnd(day.AddMinutes(450)));
        Assert.Equal(new[] { (0, 3) }, Drawn(420, 570, [7, 8, 9], [7, 9]));
        Assert.Equal(new[] { (0, 3) }, Drawn(420, 430, [7, 8, 9], [7, 9])); // the last run in the range was before an idle hour that a later run read

        /* A pause longer than a run reads back leaves time that no run read, at the start of the strip, inside it or at its end. */
        System.Collections.Generic.List<(int, int)> Paused(int[] bucketHours, int[] rowHours, params int[] runMinutes)
        {
            var ran = runMinutes.Select(m => day.AddMinutes(m)).ToArray();
            return StripGaps.RunsOverFilledBuckets([.. bucketHours.Select(h => day.AddHours(h))], [.. rowHours.Select(h => day.AddHours(h))], 60, ran, ran,
                intervalStartWindowUtc: day.AddHours(bucketHours[0]), maxCatchup: PerformanceMonitor.Collectors.WatermarkPolicy.MaxCatchup);
        }

        Assert.Equal(new[] { (0, 1) }, Paused([9, 10], [9], 595, 715));
        Assert.Equal(new[] { (0, 1), (2, 1) }, Paused([9, 10, 11], [9, 11], 550, 715, 725));
        Assert.Equal(new[] { (1, 2) }, Paused([10, 11, 12], [12], 715, 720, 725)); // the run before the pause was before the window
        Assert.Equal(new[] { (0, 2) }, Paused([9, 10], [9], 595, 650, 665));
        Assert.Equal(new[] { (0, 2) }, Paused([9, 10], [9], 595, 656, 717)); // a run each 61 minutes is a schedule, not a pause

        /* No run is known: its read failed, or the store holds none. The last row ends the strip. */
        foreach (var none in new DateTime[]?[] { null, [] })
        {
            Assert.Equal(new[] { (0, 1) }, StripGaps.RunsOverFilledBuckets([day.AddHours(9), day.AddHours(10)], [day.AddHours(9)], 60, none, none, intervalStartWindowUtc: day.AddHours(9)));
        }

        /* A strip of minutes over intervals of 5 minutes, with a run each minute: a point at each interval's start and none between. */
        var minutes = Enumerable.Range(0, 11).Select(i => day.AddMinutes(i)).ToList();
        System.Collections.Generic.List<(int, int)> Minutes(DateTime? window) =>
            StripGaps.RunsOverFilledBuckets(minutes, [day.AddMinutes(5), day.AddMinutes(10)], 1, minutes, minutes, intervalStartWindowUtc: window);
        Assert.Equal(new[] { (5, 1), (10, 1) }, Minutes(day.AddSeconds(30)));
        Assert.Equal(new[] { (0, 11) }, Minutes(null));

        /* The selection handles lie over the ends of the strip, so the stem of a lone point there stands beside them. */
        Assert.Equal(new[] { 9.0, 500.0, 991.0, 3.0 }, new[] { StripGaps.StemX(0, 1000, 8), StripGaps.StemX(500, 1000, 8), StripGaps.StemX(1000, 1000, 8), StripGaps.StemX(3, 10, 8) });
    }

    /// <summary>A zoom out and back in keeps the selection, many notches out end at the whole strip, and an empty selection stays as it is.</summary>
    [Fact]
    public void AZoom_StaysAnOrderedPartOfTheStrip()
    {
        var (start, end) = StripSelection.Zoom(0.5, 0.6, 0.55, 1 / 0.85);
        (start, end) = StripSelection.Zoom(start, end, 0.55, 0.85);
        Assert.Equal((0.5, 0.6), (Math.Round(start, 9), Math.Round(end, 9)));

        for (var i = 0; i < 40; i++) (start, end) = StripSelection.Zoom(start, end, 0.1, 1 / 0.85);
        Assert.Equal((0.0, 1.0), (start, end));
        Assert.Equal((0.98, 0.98), StripSelection.Zoom(0.98, 0.98, 0.3, 0.85));
    }

    /// <summary>A range that moves on during a drag leaves the drag's first position outside it: the selection comes back in as whole buckets.</summary>
    [Fact]
    public void AMove_FromBeforeTheWindow_ComesBackIntoIt()
    {
        var before = new DateTime(2026, 10, 22, 7, 0, 0, DateTimeKind.Utc);
        Assert.Equal((DayStart, before.AddHours(4)), StripSelection.Move(before, before.AddHours(1), TimeSpan.Zero, DayStart, DayEnd, 60));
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

    /// <summary>
    /// #13798: an event chart is at 0 beside each event and over watched time, breaks where no collector looked, and hovers its events alone.
    /// Events sit at the start, two in neighbouring minutes, one inside the outage and one at the end.
    /// </summary>
    [Fact]
    public void AnEventLine_IsZeroWhereWatched_BrokenWhereNot_AndHoversOnlyItsEvents()
    {
        var start = new DateTime(2026, 10, 22, 10, 0, 30, DateTimeKind.Utc);
        var end = start.AddHours(4);
        var (off, on) = (start.AddMinutes(90), start.AddMinutes(150));
        List<DateTime> minutes = [.. Enumerable.Range(0, 241).Select(i => start.AddMinutes(i))];
        List<DateTime> runs = [.. minutes.Where(t => t <= off || t >= on)];
        var never = new StripRuns([], [.. runs]);

        Assert.Equal(["blocked_process_report"], EventSeries.BlockingCollectors([BlockingWaits.ReportSource]));
        Assert.Equal(["blocked_process_report", "dmv_blocking_snapshot"], EventSeries.BlockingCollectors([BlockingWaits.SnapshotSource]));
        Assert.Equal(["blocked_process_report", "dmv_blocking_snapshot"], EventSeries.BlockingCollectors([BlockingWaits.ReportSource, BlockingWaits.MixedSource]));

        var nobody = new[] { (double.NegativeInfinity, double.PositiveInfinity) };
        Assert.Equal(nobody, EventSeries.UnwatchedSpans([null], start, end));
        Assert.Equal(nobody, EventSeries.UnwatchedSpans([new StripRuns(runs.Take(2).ToList(), runs.Take(2).ToList())], start, end));
        var alone = EventSeries.Points([(start.ToOADate(), 7), (off.ToOADate(), 9)], start.ToOADate(), end.ToOADate(), nobody);
        Assert.Equal(new[] { 7, double.NaN, 9 }, alone.Ys);
        Assert.Empty(EventSeries.UnwatchedSpans([never, new StripRuns(minutes, runs)], start, end));

        /* Most runs fail: three holes of an hour with one good run between them are three breaks. */
        List<DateTime> good = [.. minutes.Where((_, i) => i is <= 30 or 90 or 150 or >= 210)];
        Assert.Equal(new[] { (30, 90), (90, 150), (150, 210) }.Select(h => (minutes[h.Item1].ToOADate(), minutes[h.Item2].ToOADate())),
            EventSeries.UnwatchedSpans([new StripRuns(good, minutes)], start, end));

        /* The newest hourly run failed: no run has read the time since the last good one, in a range of any age. Under five minutes is no gap. */
        IReadOnlyList<(double, double)> Hourly(double lastGoodMinutesAgo)
        {
            var last = end.AddMinutes(-lastGoodMinutesAgo);
            List<DateTime> looked = [.. Enumerable.Range(0, 5).Select(i => last.AddHours(i - 4))];
            return EventSeries.UnwatchedSpans([new StripRuns(looked, [.. looked, end.AddMinutes(-1)])], looked[0], end);
        }

        Assert.Equal(new[] { (end.AddMinutes(-61).ToOADate(), double.PositiveInfinity) }, Hourly(61));
        Assert.Empty(Hourly(4));

        var spans = EventSeries.UnwatchedSpans([new StripRuns(runs, runs), never], start, end);
        Assert.Equal(new[] { (off.ToOADate(), on.ToOADate()) }, spans);

        (DateTime Time, double Value)[] events = [(start.AddSeconds(-30), 7), (start.AddMinutes(30), 100), (start.AddMinutes(31), 50), (start.AddMinutes(120), 40), (end, 9)];
        var plot = new ScottPlot.Plot();
        var line = EventSeries.Add(plot, events, start, end, spans, "#FF0000", dots: true);
        var points = line.Data.GetScatterPoints();

        double At(DateTime t)
        {
            var x = t.ToOADate();
            var i = points.ToList().FindLastIndex(p => p.X <= x);
            if (points[i].X == x || i + 1 == points.Count) return points[i].Y;
            return points[i].Y + ((points[i + 1].Y - points[i].Y) * (x - points[i].X) / (points[i + 1].X - points[i].X));
        }

        Assert.Equal(new double[] { 7, 100, 50, 40, 9 }, new[] { start, start.AddMinutes(30), start.AddMinutes(31), start.AddMinutes(120), end }.Select(At));
        Assert.All(new[] { 1, 29, 32, 89, 151, 239 }, m => Assert.Equal(0, At(start.AddMinutes(m))));
        Assert.Equal(0, At(start.AddMinutes(30.5)));
        Assert.All(new[] { 91, 119, 121, 149 }, m => Assert.True(double.IsNaN(At(start.AddMinutes(m))), $"minute {m}"));

        plot.Axes.SetLimits(start.ToOADate(), end.ToOADate(), 0, 120);
        plot.GetImage(800, 400);
        Assert.False(line.Data.GetNearest(new(start.AddMinutes(60).ToOADate(), 0), plot.LastRender).IsReal);
        Assert.Equal(40, line.Data.GetNearest(new(start.AddMinutes(120).ToOADate(), 40), plot.LastRender).Y);
        Assert.Equal(events.Select(e => (e.Time.ToOADate(), e.Value)), EventSeries.DataPoints(line).Select(p => (p.X, p.Y)));

        /* A range that begins 5 seconds before the next minute draws its first two events 5 seconds apart. */
        var late = start.AddSeconds(25);
        var close = EventSeries.Points([(start.AddSeconds(-30).ToOADate(), 7), (late.AddSeconds(5).ToOADate(), 9)], late.ToOADate(), end.ToOADate(), []);
        Assert.Equal(new double[] { 7, 0, 9, 0 }, close.Ys.Take(4));
    }

    /// <summary>
    /// #13798: a collector that ran each minute for four days and then every 15 minutes for three was watching all the time but for one outage in
    /// each part. The change itself is no break, in either direction.
    /// </summary>
    [Theory]
    [InlineData(1, 4, 15, 3)]
    [InlineData(15, 3, 1, 4)]
    public void AChangedSchedule_IsNoBreak_AndAnOutageInEitherPartIs(int firstMinutes, int firstDays, int thenMinutes, int thenDays)
    {
        var start = new DateTime(2026, 10, 15, 0, 0, 0, DateTimeKind.Utc);
        var change = start.AddDays(firstDays);
        var end = change.AddDays(thenDays);
        var outages = new[] { (From: start.AddDays(1), To: start.AddDays(1).AddHours(2)), (From: change.AddDays(1), To: change.AddDays(1).AddHours(2)) };
        List<DateTime> runs = [.. Enumerable.Range(0, firstDays * 1440 / firstMinutes).Select(i => start.AddMinutes(i * firstMinutes))
            .Concat(Enumerable.Range(0, (thenDays * 1440 / thenMinutes) + 1).Select(i => change.AddMinutes(i * thenMinutes)))
            .Where(t => !outages.Any(o => t > o.From && t < o.To))];

        Assert.Equal(outages.Select(o => (o.From.ToOADate(), o.To.ToOADate())), EventSeries.UnwatchedSpans([new StripRuns(runs, runs)], start, end));
    }
}
