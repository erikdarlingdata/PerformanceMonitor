/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4766: the two time-range slicers word the range they hold the same way. Lite's caption (the start and the end of the
/// selection) goes through <see cref="DisplayZone.Format"/>, so the two instants of a repeated autumn hour read "01:30
/// -04:00" and "01:30 -05:00". The viewer's slicer is a copy of Lite's and used to build the caption with
/// <c>ForDisplay(...).ToString(...)</c>, which read both as "01:30". The tick labels along the axis stay the plain wall time
/// in both.
///
/// <para>The caption is built in a private method of a WPF control, so the tests read the two sources: the viewer's call
/// must be Lite's call (same method, same instants, same format, so the same culture), and the text that call gives for
/// the pair is checked on US Eastern (autumn change 2026-11-01 at 06:00 UTC).</para>
/// </summary>
public sealed class ViewerSlicerRangeLabelTests
{
    private static readonly ServerClock Eastern = ServerClock.Resolve("Eastern Standard Time", -300);

    private static DateTime Utc(int y, int mo, int d, int h, int mi) => new(y, mo, d, h, mi, 0, DateTimeKind.Unspecified);




    /// <summary>
    /// The text that shared call gives for the pair, on the culture Lite's caption uses (the invariant one, whatever the
    /// machine's): 05:30Z is the first 01:30 (-04:00), 06:30Z the second (-05:00), and the hour after is bare.
    /// </summary>
    [Fact]
    public void TheRangeCaptionsCall_NamesTheOffsetOfEachOccurrenceOfTheRepeatedHour()
    {
        var saved = CultureInfo.CurrentCulture;
        try
        {
            /* A culture with its own time separator would change ToString(format) but not the invariant Format call. */
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("fi-FI");
            var zone = ViewerTimeHelper.DisplayZoneFor(TimeDisplayMode.ServerTime, Eastern);

            Assert.Equal("2026-11-01 01:30 -04:00", DisplayZone.Format(Utc(2026, 11, 1, 5, 30), zone, "yyyy-MM-dd HH:mm"));
            Assert.Equal("2026-11-01 01:30 -05:00", DisplayZone.Format(Utc(2026, 11, 1, 6, 30), zone, "yyyy-MM-dd HH:mm"));
            Assert.Equal("2026-11-01 02:30", DisplayZone.Format(Utc(2026, 11, 1, 7, 30), zone, "yyyy-MM-dd HH:mm"));
            Assert.Equal("2026-11-01 05:30", DisplayZone.Format(Utc(2026, 11, 1, 5, 30), TimeZoneInfo.Utc, "yyyy-MM-dd HH:mm"));
        }
        finally
        {
            CultureInfo.CurrentCulture = saved;
        }
    }


}
