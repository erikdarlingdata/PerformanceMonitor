/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;

namespace PerformanceMonitor.Ui;

/// <summary>Which end of a range a typed bound is (<see cref="DisplayZone.ToUtcBound"/>).</summary>
public enum BoundSide
{
    /// <summary>The start of the range: it reaches back to the earliest instant the typed value can mean.</summary>
    From,

    /// <summary>The end of the range: it reaches forward to the latest instant the typed value can mean.</summary>
    To
}

/// <summary>
/// The display-zone side of a chart or picker (#4766): a time is a naive-UTC instant, and the user's zone applies only
/// when text is drawn or typed text is read back. Every function is pure in the instant and the <see cref="TimeZoneInfo"/>
/// the caller passes, and none reads the machine's zone. A DST change makes one wall time happen twice or never:
/// <list type="bullet">
///   <item><see cref="ToDisplay"/> renders any instant as its own wall clock.</item>
///   <item><see cref="AmbiguousOffsetSuffix"/> tells the two occurrences of a repeated wall time apart.</item>
///   <item><see cref="ToUtcBound"/> turns a typed wall time into the widest instant range it can mean.</item>
///   <item><see cref="WallTicks"/> places ticks at whole wall times: none in a gap, one per occurrence in a repeat.</item>
/// </list>
/// Every DateTime in and out is <see cref="DateTimeKind.Unspecified"/>, the frame the stores keep.
/// </summary>
public static class DisplayZone
{
    /// <summary>
    /// How far, in wall time, a tick search reaches past the visible instants: a change inside the window can put an
    /// instant's wall clock outside the wall clocks of the window's ends, and no real zone shifts by more than this.
    /// </summary>
    private static readonly TimeSpan WallSearchSlack = TimeSpan.FromHours(4);

    /// <summary>
    /// The most wall multiples one <see cref="WallTicks"/> call examines. A caller picks a step that keeps the
    /// visible ticks to a few dozen; this only stops a mistaken step from allocating without bound.
    /// </summary>
    private const long MaxWallMultiples = 200_000;

    /// <summary>The wall-clock time of the instant <paramref name="naiveUtc"/> in <paramref name="zone"/>, Kind Unspecified.</summary>
    /// <remarks>
    /// A shift past <see cref="DateTime.MinValue"/> or <see cref="DateTime.MaxValue"/> is held at that end, not thrown.
    /// </remarks>
    public static DateTime ToDisplay(DateTime naiveUtc, TimeZoneInfo zone)
        => Shift(naiveUtc, OffsetAt(naiveUtc, zone));

    /// <summary>
    /// The UTC offset of <paramref name="naiveUtc"/> as "+hh:mm" or "-hh:mm" when its wall-clock time happens twice in
    /// <paramref name="zone"/>, else <c>null</c>. A hover adds it only when the bare time would be ambiguous.
    /// </summary>
    public static string? AmbiguousOffsetSuffix(DateTime naiveUtc, TimeZoneInfo zone)
    {
        var wall = ToDisplay(naiveUtc, zone);
        return zone.IsAmbiguousTime(wall) ? FormatOffset(OffsetAt(naiveUtc, zone)) : null;
    }

    /// <summary>
    /// The UTC offset of <paramref name="naiveUtc"/> in <paramref name="zone"/> as "+hh:mm" or "-hh:mm" for every instant
    /// ("+00:00" in UTC). A chart CSV export writes it in its own column.
    /// </summary>
    public static string UtcOffsetText(DateTime naiveUtc, TimeZoneInfo zone)
        => FormatOffset(OffsetAt(naiveUtc, zone));

    /// <summary>
    /// <paramref name="format"/> applied to <see cref="ToDisplay"/> with the invariant culture, then a space and
    /// <see cref="AmbiguousOffsetSuffix"/> when the wall time is ambiguous. The one string a hover or crosshair prints.
    /// </summary>
    public static string Format(DateTime naiveUtc, TimeZoneInfo zone, string format)
    {
        var text = ToDisplay(naiveUtc, zone).ToString(format, CultureInfo.InvariantCulture);
        var suffix = AmbiguousOffsetSuffix(naiveUtc, zone);
        return suffix is null ? text : text + " " + suffix;
    }

    /// <summary>
    /// The widest instant range a typed wall-clock bound can name. <see cref="BoundSide.From"/> is the earliest instant whose
    /// wall clock reads at or after the value, <see cref="BoundSide.To"/> the latest at or before it. In a repeated hour From
    /// takes the first occurrence and To the second. A skipped wall time gives the change instant for both sides. A shift
    /// past either end of the calendar is held at that end, not thrown.
    /// </summary>
    /// <param name="wall">The typed wall-clock value.</param>
    /// <param name="zone">The zone the value was typed in.</param>
    /// <param name="side">Which end of the range the value is.</param>
    public static DateTime ToUtcBound(DateTime wall, TimeZoneInfo zone, BoundSide side)
    {
        var local = DateTime.SpecifyKind(wall, DateTimeKind.Unspecified);

        if (zone.IsInvalidTime(local))
        {
            return SkippedChangeInstant(local, zone);
        }

        if (zone.IsAmbiguousTime(local))
        {
            /* An instant is the wall time minus its offset, so the larger offset is the earlier instant: the
               first occurrence. From takes it, To takes the smaller offset, the second occurrence. */
            var offsets = zone.GetAmbiguousTimeOffsets(local);
            var pick = offsets[0];
            foreach (var offset in offsets)
            {
                if (side == BoundSide.From ? offset > pick : offset < pick)
                {
                    pick = offset;
                }
            }

            return Shift(local, -pick);
        }

        return Shift(local, -zone.GetUtcOffset(local));
    }

    /// <summary>
    /// The instant of a wall-clock time by the rule a stored server-local stamp uses (<c>ServerClock.ToUtc</c>): a repeated
    /// time takes the FIRST occurrence and a skipped time moves forward by the gap. For a value already on another day's
    /// clock, such as a comparison line drawn a day later, where there is no typed range to widen.
    /// </summary>
    public static DateTime ToUtcFirstOccurrence(DateTime wall, TimeZoneInfo zone)
    {
        var local = DateTime.SpecifyKind(wall, DateTimeKind.Unspecified);
        if (zone.IsAmbiguousTime(local))
        {
            var offsets = zone.GetAmbiguousTimeOffsets(local);
            var first = offsets[0];
            foreach (var offset in offsets)
            {
                if (offset > first)
                {
                    first = offset;
                }
            }

            return Shift(local, -first);
        }

        /* An invalid (skipped) time answers with the offset from before the change, which lands it on the far
           side of the gap. */
        return Shift(local, -zone.GetUtcOffset(local));
    }

    /// <summary>
    /// The ticks of a time axis over <paramref name="minUtc"/> to <paramref name="maxUtc"/> (both inclusive), at every whole
    /// wall-clock multiple of <paramref name="step"/> in <paramref name="zone"/>, as (instant, wall clock) pairs in instant
    /// order. Multiples count from the start of the calendar, so a zone with a half-hour offset gets whole LOCAL hours
    /// (India's 10:00 sits at 04:30Z). A skipped wall time gets no tick. A repeated one gets a tick per occurrence.
    /// </summary>
    /// <param name="minUtc">The first visible instant.</param>
    /// <param name="maxUtc">The last visible instant.</param>
    /// <param name="step">The wall-clock spacing; positive.</param>
    /// <param name="zone">The zone the ticks are whole in.</param>
    public static IReadOnlyList<(DateTime Utc, DateTime Wall)> WallTicks(
        DateTime minUtc, DateTime maxUtc, TimeSpan step, TimeZoneInfo zone)
    {
        if (step <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(step), step, "The tick step must be positive.");
        }

        var ticks = new List<(DateTime Utc, DateTime Wall)>();
        if (maxUtc < minUtc)
        {
            return ticks;
        }

        var stepTicks = step.Ticks;
        var lowestMultiple = FloorDivide(Shift(ToDisplay(minUtc, zone), -WallSearchSlack).Ticks, stepTicks);
        var highestMultiple = FloorDivide(Shift(ToDisplay(maxUtc, zone), WallSearchSlack).Ticks, stepTicks) + 1;
        var lastMultiple = DateTime.MaxValue.Ticks / stepTicks;
        lowestMultiple = Math.Max(lowestMultiple, 0);
        highestMultiple = Math.Min(highestMultiple, lastMultiple);

        if (highestMultiple - lowestMultiple >= MaxWallMultiples)
        {
            throw new ArgumentOutOfRangeException(
                nameof(step), step, "The step is too small for the span: it would place more ticks than an axis can show.");
        }

        for (var k = lowestMultiple; k <= highestMultiple; k++)
        {
            var wall = new DateTime(k * stepTicks, DateTimeKind.Unspecified);
            if (zone.IsInvalidTime(wall))
            {
                continue;
            }

            if (zone.IsAmbiguousTime(wall))
            {
                foreach (var offset in zone.GetAmbiguousTimeOffsets(wall))
                {
                    AddIfVisible(ticks, Shift(wall, -offset), wall, minUtc, maxUtc);
                }
            }
            else
            {
                AddIfVisible(ticks, Shift(wall, -zone.GetUtcOffset(wall)), wall, minUtc, maxUtc);
            }
        }

        /* The two occurrences of a repeated wall time come out beside each other, an hour apart in real time, with
           the ticks between them still to come: put the list in instant order. */
        ticks.Sort(static (a, b) => a.Utc.CompareTo(b.Utc));
        return ticks;
    }

    private static void AddIfVisible(
        List<(DateTime Utc, DateTime Wall)> ticks, DateTime utc, DateTime wall, DateTime minUtc, DateTime maxUtc)
    {
        if (utc >= minUtc && utc <= maxUtc)
        {
            ticks.Add((utc, wall));
        }
    }

    /// <summary>
    /// The first instant on the far side of the gap a clock change skips. Found by halving the day either side of the
    /// wall time until the offset flips, so it needs no reading of the zone's adjustment rules.
    /// </summary>
    private static DateTime SkippedChangeInstant(DateTime skippedWall, TimeZoneInfo zone)
    {
        var lowTicks = Math.Max(skippedWall.Ticks - TimeSpan.TicksPerDay, DateTime.MinValue.Ticks);
        var highTicks = Math.Min(skippedWall.Ticks + TimeSpan.TicksPerDay, DateTime.MaxValue.Ticks);
        var before = OffsetAtTicks(lowTicks, zone);

        if (OffsetAtTicks(highTicks, zone) == before)
        {
            /* No change within a day of a time the zone calls invalid: not a shape a real zone has. Answer as a
               stored server-local stamp would rather than guess. */
            return ToUtcFirstOccurrence(skippedWall, zone);
        }

        while (highTicks - lowTicks > 1)
        {
            var middle = lowTicks + (highTicks - lowTicks) / 2;
            if (OffsetAtTicks(middle, zone) == before)
            {
                lowTicks = middle;
            }
            else
            {
                highTicks = middle;
            }
        }

        return new DateTime(highTicks, DateTimeKind.Unspecified);
    }

    private static TimeSpan OffsetAt(DateTime naiveUtc, TimeZoneInfo zone)
        => zone.GetUtcOffset(DateTime.SpecifyKind(naiveUtc, DateTimeKind.Utc));

    private static TimeSpan OffsetAtTicks(long utcTicks, TimeZoneInfo zone)
        => zone.GetUtcOffset(new DateTime(utcTicks, DateTimeKind.Utc));

    private static string FormatOffset(TimeSpan offset)
    {
        var magnitude = offset.Duration();
        return string.Create(
            CultureInfo.InvariantCulture,
            $"{(offset < TimeSpan.Zero ? '-' : '+')}{magnitude.Hours:00}:{magnitude.Minutes:00}");
    }

    private static long FloorDivide(long dividend, long divisor)
    {
        var quotient = dividend / divisor;
        return dividend % divisor != 0 && (dividend < 0) != (divisor < 0) ? quotient - 1 : quotient;
    }

    /// <summary>
    /// <paramref name="value"/> moved by <paramref name="by"/>, held at the ends of the calendar rather than
    /// thrown, so a sentinel bound survives the conversion. Kind Unspecified.
    /// </summary>
    internal static DateTime Shift(DateTime value, TimeSpan by)
    {
        var ticks = value.Ticks + by.Ticks;
        if (ticks < DateTime.MinValue.Ticks)
        {
            return DateTime.MinValue;
        }

        if (ticks > DateTime.MaxValue.Ticks)
        {
            return DateTime.MaxValue;
        }

        return new DateTime(ticks, DateTimeKind.Unspecified);
    }
}
