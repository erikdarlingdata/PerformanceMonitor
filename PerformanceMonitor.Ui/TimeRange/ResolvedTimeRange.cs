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

/// <summary>
/// A <see cref="TimeRangeSpec"/> pinned to a now and a display zone (#5562): the naive-UTC start and end a tab
/// reads, whether the end slides with now, and the one-line label the picker shows. Immutable; a live range is
/// re-resolved (<see cref="TimeRangeSpec.TryResolve"/>) on each refresh.
/// </summary>
public sealed class ResolvedTimeRange
{
    internal ResolvedTimeRange(TimeRangeSpec spec, DateTime startUtc, DateTime endUtc, bool isLive, TimeZoneInfo zone, DateTime nowUtc)
    {
        Spec = spec;
        StartUtc = startUtc;
        EndUtc = endUtc;
        IsLive = isLive;
        Zone = zone;
        NowUtc = nowUtc;
    }

    /// <summary>The range as named.</summary>
    public TimeRangeSpec Spec { get; }

    /// <summary>The first instant, naive UTC.</summary>
    public DateTime StartUtc { get; }

    /// <summary>The last instant, naive UTC. For a live range this is the now it was resolved at.</summary>
    public DateTime EndUtc { get; }

    /// <summary>True when the end slides with now: a relative range, Today and the to-date periods, and "since".</summary>
    public bool IsLive { get; }

    /// <summary>The display zone the range was resolved in.</summary>
    public TimeZoneInfo Zone { get; }

    /// <summary>The now the range was resolved at, naive UTC.</summary>
    public DateTime NowUtc { get; }

    /// <summary>The length of the range.</summary>
    public TimeSpan Span => EndUtc - StartUtc;

    /// <summary>The length as the picker words it ("3d", "7h 1m", "45m").</summary>
    public string Length => TimeRangeSpec.FormatLength(Span);

    /// <summary>The start as text in the display zone: "Oct 5, 12:00 am" (the year too when a bound is not in now's year).</summary>
    public string StartText => FormatBound(StartUtc, includeSeconds: Spec.Kind == TimeRangeKind.Fixed);

    /// <summary>The end as text in the display zone, like <see cref="StartText"/>.</summary>
    public string EndText => FormatBound(EndUtc, includeSeconds: Spec.Kind == TimeRangeKind.Fixed);

    /// <summary>
    /// The zone as the label words it: "UTC-04:00", or "UTC-05:00 to UTC-04:00" when a daylight saving change
    /// falls between the two ends.
    /// </summary>
    public string ZoneText
    {
        get
        {
            var a = "UTC" + DisplayZone.UtcOffsetText(StartUtc, Zone);
            var b = "UTC" + DisplayZone.UtcOffsetText(EndUtc, Zone);
            return a == b ? a : a + " to " + b;
        }
    }

    /// <summary>
    /// The parser's echo in the fixed form the web module shares (Fixtures/time-range-cases.json): "3d  Oct 5, 12:00 am -
    /// Oct 8, 7:01 am (UTC-04:00)". The desktop picker shows <see cref="DisplayLabel"/> instead.
    /// </summary>
    public string Label => Length + "  " + StartText + " - " + EndText + " (" + ZoneText + ")";

    /// <summary>
    /// The start and end as the desktop picker shows them (#10559): in <paramref name="culture"/>'s short date and short
    /// time ("05.10 00:00 - 08.10 07:01 (UTC-04:00)" in de-DE), the seconds too on a fixed range that has them.
    /// </summary>
    public string DisplayRange(CultureInfo culture)
        => DisplayStart(culture) + " - " + DisplayBound(EndUtc, Spec.Kind == TimeRangeKind.Fixed, culture) + " (" + ZoneText + ")";

    /// <summary>The length and <see cref="DisplayRange"/>: "3d  05.10 00:00 - 08.10 07:01 (UTC-04:00)" in de-DE.</summary>
    public string DisplayLabel(CultureInfo culture) => Length + "  " + DisplayRange(culture);

    /// <summary>The start alone in <paramref name="culture"/>, like <see cref="DisplayRange"/>.</summary>
    public string DisplayStart(CultureInfo culture) => DisplayBound(StartUtc, Spec.Kind == TimeRangeKind.Fixed, culture);

    /// <summary>
    /// A moment in the shared fixed form: month, day, 12-hour clock with lower-case am/pm, the year when this
    /// range touches a year other than now's, and the UTC offset after a wall time that happens twice.
    /// </summary>
    internal string FormatBound(DateTime utc, bool includeSeconds)
    {
        var wall = DisplayZone.ToDisplay(utc, Zone);
        var wallNow = DisplayZone.ToDisplay(NowUtc, Zone);
        var showYear = DisplayZone.ToDisplay(StartUtc, Zone).Year != wallNow.Year || DisplayZone.ToDisplay(EndUtc, Zone).Year != wallNow.Year;
        var text = TimeRangeFormat.Wall(wall, showYear, includeSeconds);
        var suffix = DisplayZone.AmbiguousOffsetSuffix(utc, Zone);
        return suffix is null ? text : text + " " + suffix;
    }

    /// <summary>
    /// A moment as a person reads it (#10559): the display zone's wall time in <paramref name="culture"/>'s short date and
    /// short time (long time when <paramref name="includeSeconds"/> and the seconds are not zero), the year only when this
    /// range touches a year other than now's, and the UTC offset after a wall time that happens twice. The years compared
    /// are those of the calendar the text is written in (Persian under fa-IR, whose year turns at Nowruz), and a bound that
    /// calendar cannot write counts as another year.
    /// </summary>
    internal string DisplayBound(DateTime utc, bool includeSeconds, CultureInfo culture)
    {
        ArgumentNullException.ThrowIfNull(culture);
        var calendar = culture.DateTimeFormat.Calendar;
        var yearNow = TimeRangeFormat.CalendarYear(DisplayZone.ToDisplay(NowUtc, Zone), calendar);
        var showYear = yearNow is null
            || TimeRangeFormat.CalendarYear(DisplayZone.ToDisplay(StartUtc, Zone), calendar) != yearNow
            || TimeRangeFormat.CalendarYear(DisplayZone.ToDisplay(EndUtc, Zone), calendar) != yearNow;
        var text = TimeRangeFormat.Display(DisplayZone.ToDisplay(utc, Zone), showYear, includeSeconds, culture);
        var suffix = DisplayZone.AmbiguousOffsetSuffix(utc, Zone);
        return suffix is null ? text : text + " " + suffix;
    }
}

/// <summary>The text forms the picker shares with the web module, so the shared fixture can pin them.</summary>
internal static class TimeRangeFormat
{
    /// <summary>"Oct 5, 12:00 am", "Oct 5, 2025, 12:00 am", with ":ss" when asked and the seconds are not zero.</summary>
    internal static string Wall(DateTime wall, bool showYear, bool includeSeconds)
    {
        var hour12 = wall.Hour % 12 == 0 ? 12 : wall.Hour % 12;
        var clock = hour12.ToString(CultureInfo.InvariantCulture) + ":" + wall.Minute.ToString("00", CultureInfo.InvariantCulture);
        if (includeSeconds && wall.Second != 0)
        {
            clock += ":" + wall.Second.ToString("00", CultureInfo.InvariantCulture);
        }

        var day = wall.ToString(showYear ? "MMM d, yyyy" : "MMM d", CultureInfo.InvariantCulture);
        return day + ", " + clock + (wall.Hour < 12 ? " am" : " pm");
    }

    /// <summary>
    /// A wall time in the culture's short date and short time, or its long time when asked and the seconds are not zero. The
    /// year is left out (<see cref="MonthDayPattern"/>) unless <paramref name="showYear"/>, so the text stays as short as the
    /// toolbars at the 900 px minimum need. A wall time outside the range the culture's calendar supports (Um Al Qura runs
    /// 1900-04-30 to 2077-11-16) and a pattern .NET cannot format (a custom OS pattern with an unclosed quote) are written in
    /// the fixed form (<see cref="Wall"/>) rather than throwing out of the picker's refresh.
    /// </summary>
    internal static string Display(DateTime wall, bool showYear, bool includeSeconds, CultureInfo culture)
    {
        var format = culture.DateTimeFormat;
        if (!Supports(format.Calendar, wall))
        {
            return Wall(wall, showYear, includeSeconds);
        }

        var date = showYear ? format.ShortDatePattern : MonthDayPattern(format.ShortDatePattern);
        var time = includeSeconds && wall.Second != 0 ? format.LongTimePattern : format.ShortTimePattern;
        try
        {
            return wall.ToString(date, culture) + " " + wall.ToString(time, culture);
        }
        catch (FormatException)
        {
            return Wall(wall, showYear, includeSeconds);
        }
    }

    /// <summary>The era and year of <paramref name="wall"/> in <paramref name="calendar"/>, or null outside the range it supports.</summary>
    internal static (int Era, int Year)? CalendarYear(DateTime wall, Calendar calendar)
        => Supports(calendar, wall) ? (calendar.GetEra(wall), calendar.GetYear(wall)) : null;

    private static bool Supports(Calendar calendar, DateTime wall)
        => wall >= calendar.MinSupportedDateTime && wall <= calendar.MaxSupportedDateTime;

    /// <summary>
    /// A short date pattern without its year and the separator beside it: "M/d" from "M/d/yyyy", "dd.MM" from "dd.MM.yyyy",
    /// "MM-dd" from "yyyy-MM-dd", "d 'de' MMMM" from "d 'de' MMMM 'de' yyyy". Quoted text ('...', "...") and an escaped
    /// character (\x) are literals, so a d, M or y inside them is never taken for a field. A year after the last day or month
    /// field goes with everything after that field, a year before the first one with everything before it. The pattern as
    /// given when the year sits between the day and the month, or when no day or no month field would be left.
    /// </summary>
    internal static string MonthDayPattern(string shortDatePattern)
    {
        var tokens = PatternTokens(shortDatePattern);
        var firstDayOrMonth = tokens.FindIndex(t => t.Field is 'd' or 'M');
        var lastDayOrMonth = tokens.FindLastIndex(t => t.Field is 'd' or 'M');
        var firstYear = tokens.FindIndex(t => t.Field == 'y');
        var lastYear = tokens.FindLastIndex(t => t.Field == 'y');
        if (firstDayOrMonth < 0 || firstYear < 0)
        {
            return shortDatePattern;
        }

        List<(string Text, char Field)> kept;
        if (firstYear > lastDayOrMonth)
        {
            kept = tokens.GetRange(0, lastDayOrMonth + 1);
        }
        else if (lastYear < firstDayOrMonth)
        {
            kept = tokens.GetRange(firstDayOrMonth, tokens.Count - firstDayOrMonth);
        }
        else
        {
            return shortDatePattern;
        }

        if (!kept.Exists(t => t.Field == 'd') || !kept.Exists(t => t.Field == 'M'))
        {
            return shortDatePattern;
        }

        return string.Concat(kept.ConvertAll(t => t.Text));
    }

    /// <summary>
    /// A date pattern split into runs of one format letter (Field is the letter) and literals (Field is '\0'): a quoted run
    /// with its quotes, a backslash with the character it escapes, or one other character. An unclosed quote runs to the end.
    /// </summary>
    private static List<(string Text, char Field)> PatternTokens(string pattern)
    {
        var tokens = new List<(string Text, char Field)>();
        var i = 0;
        while (i < pattern.Length)
        {
            var start = i;
            var c = pattern[i];
            if (c is '\'' or '"')
            {
                i++;
                while (i < pattern.Length && pattern[i] != c)
                {
                    i += pattern[i] == '\\' ? 2 : 1;
                }

                i = Math.Min(i + 1, pattern.Length);
                tokens.Add((pattern[start..i], '\0'));
            }
            else if (c == '\\')
            {
                i = Math.Min(i + 2, pattern.Length);
                tokens.Add((pattern[start..i], '\0'));
            }
            else if (char.IsAsciiLetter(c))
            {
                while (i < pattern.Length && pattern[i] == c)
                {
                    i++;
                }

                tokens.Add((pattern[start..i], c));
            }
            else
            {
                i++;
                tokens.Add((pattern[start..i], '\0'));
            }
        }

        return tokens;
    }
}
