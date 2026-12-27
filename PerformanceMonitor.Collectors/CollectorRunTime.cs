/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #4938: pure rules for a run time on a daily collector, beside <see cref="CollectorCadence"/>.
///
/// <para>The run time is the monitored server's wall clock: the caller passes a local-to-UTC delegate
/// (<c>ServerClock.ToUtc</c>, or <see cref="LocalIsUtc"/> while unknown), called once per slot with a
/// <see cref="DateTimeKind.Unspecified"/> time. Each slot is computed from its own date, so it keeps its local time
/// across daylight saving.</para>
///
/// <para>A date's slot is the run time plus a per-server <see cref="Spread"/>; a run may start until slot plus
/// <see cref="Grace"/>. A missed day is skipped, never replayed. Only whole days:
/// <see cref="AllowsRunAt"/> takes a positive multiple of 1440 minutes.</para>
/// </summary>
public static class CollectorRunTime
{
    /// <summary>The period the per-server spread is taken over, in seconds: one hour.</summary>
    public const int SpreadSeconds = 3600;

    /// <summary>How long after its slot a run may still start, in minutes.</summary>
    public const int GraceMinutes = 60;

    /// <summary>How long after its slot a run may still start. A run time is a quiet hour, so a run that cannot
    /// start inside it waits for the next slot. A start at exactly the slot, or at exactly the slot plus this, is
    /// inside.</summary>
    public static readonly TimeSpan Grace = TimeSpan.FromMinutes(GraceMinutes);

    /// <summary>The text every editor shows for a run time that is not a 24-hour <c>HH:MM</c> time, so the Darling
    /// viewer, the CLI and Lite show one wording.</summary>
    public const string InvalidRunAtMessage = "Run at must be a 24-hour time from 00:00 to 23:59, such as 02:00.";

    private const int MinutesPerDay = 1440;

    /* The room a run-time stamp gets past its interval before the clock-step check reads it as a step: an hour for
       the spread and an hour for an autumn day that is 25 hours long. The stamps NextDue returns fit in the
       interval plus the autumn hour; the spread hour is slack, so a stamp on either edge is never misread. */
    private const int StampSpreadMinutes = SpreadSeconds / 60;
    private const int StampAutumnHourMinutes = 60;

    /* A last run at the bottom of the calendar is a "never" sentinel, not a date; the date arithmetic below would
       throw on it. */
    private static readonly DateTime s_firstRealRun = DateTime.MinValue.AddDays(7);

    /// <summary>The text an editor shows when a run time is set on a collector whose interval is not a whole number
    /// of days. <paramref name="name"/> is the collector's name and <paramref name="intervalMinutes"/> its interval.</summary>
    public static string IntervalRefusalMessage(string name, int intervalMinutes) =>
        string.Create(CultureInfo.InvariantCulture,
            $"'{name}' runs every {intervalMinutes} minutes. A run time works only for a collector that runs once a day or less often (1440 minutes, or a multiple of 1440). Change the frequency or clear the run time.");

    /// <summary>Whether a collector that runs every <paramref name="intervalMinutes"/> minutes may have a run time:
    /// only a positive multiple of 1440 (once a day, or less often). A collector that runs on load and then daily
    /// is judged by its daily interval.</summary>
    public static bool AllowsRunAt(int intervalMinutes) => intervalMinutes > 0 && intervalMinutes % MinutesPerDay == 0;

    /// <summary>Reads a run time written as 24-hour <c>HH:MM</c> (two digits, a colon, two digits, from 00:00 to
    /// 23:59) into minutes after midnight. Surrounding spaces are ignored. Anything else, such as <c>24:00</c>,
    /// <c>2:5</c> or <c>abc</c>, is refused with <paramref name="minuteOfDay"/> set to 0.</summary>
    public static bool TryParse(string? text, out int minuteOfDay)
    {
        minuteOfDay = 0;
        var span = text.AsSpan().Trim();
        if (span.Length != 5 || span[2] != ':'
            || !char.IsAsciiDigit(span[0]) || !char.IsAsciiDigit(span[1])
            || !char.IsAsciiDigit(span[3]) || !char.IsAsciiDigit(span[4]))
        {
            return false;
        }

        var hour = (span[0] - '0') * 10 + (span[1] - '0');
        var minute = (span[3] - '0') * 10 + (span[4] - '0');
        if (hour > 23 || minute > 59)
        {
            return false;
        }

        minuteOfDay = hour * 60 + minute;
        return true;
    }

    /// <summary>Writes minutes after midnight (0 to 1439) as 24-hour <c>HH:MM</c>, the form <see cref="TryParse"/>
    /// reads back.</summary>
    public static string Format(int minuteOfDay)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(minuteOfDay);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(minuteOfDay, MinutesPerDay);

        return string.Create(CultureInfo.InvariantCulture, $"{minuteOfDay / 60:00}:{minuteOfDay % 60:00}");
    }

    /// <summary>The fixed spread for one server: <see cref="CollectorCadence.CadencePhaseOffset"/> over
    /// <see cref="SpreadSeconds"/>, so from 0 to just under 60 minutes, the same on every restart because it is a
    /// pure function of the id.</summary>
    public static TimeSpan Spread(int serverId) => CollectorCadence.CadencePhaseOffset(serverId, SpreadSeconds);

    /// <summary>The local time is already UTC. The conversion to pass while a server's clock is not known yet.</summary>
    public static DateTime LocalIsUtc(DateTime local) => local;

    /// <summary>The UTC instant of the slot for <paramref name="localDate"/> on the server's clock: that date at
    /// <paramref name="runAtMinute"/> (minutes after local midnight, 0 to 1439) plus the server's
    /// <see cref="Spread"/>, converted by <paramref name="localToUtc"/>. The spread is added to the local time, so
    /// it moves with the run time across a daylight-saving change. The result is <see cref="DateTimeKind.Utc"/>.</summary>
    public static DateTime SlotUtc(DateOnly localDate, int runAtMinute, int serverId, Func<DateTime, DateTime> localToUtc)
    {
        ArgumentNullException.ThrowIfNull(localToUtc);
        ArgumentOutOfRangeException.ThrowIfNegative(runAtMinute);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(runAtMinute, MinutesPerDay);

        var local = localDate.ToDateTime(TimeOnly.MinValue).AddMinutes(runAtMinute) + Spread(serverId);
        return DateTime.SpecifyKind(localToUtc(local), DateTimeKind.Utc);
    }

    /// <summary>
    /// The next time a collector with a run time is due, in UTC.
    ///
    /// <para>A run belongs to the latest date whose slot is at or before it, so a slot spilling past midnight keeps its date
    /// and a run before the day's slot counts for the day before. Candidates are the few dates around the UTC date.</para>
    ///
    /// <para>With no or a long-past <paramref name="lastRunUtc"/> the slots are every day, else every
    /// <c>intervalMinutes / 1440</c> days from that run's date. The latest slot at or before <paramref name="nowUtc"/> is due
    /// within its grace, answering <paramref name="nowUtc"/> (the caller adds jitter), else the next slot.</para>
    ///
    /// <para>Throws <see cref="ArgumentOutOfRangeException"/> for a refused interval or a <paramref name="runAtMinute"/>
    /// outside 0 to 1439.</para>
    /// </summary>
    /// <param name="nowUtc">The current instant, UTC.</param>
    /// <param name="lastRunUtc">When the collector last ran, UTC, or null when it has not.</param>
    /// <param name="runAtMinute">The run time, in minutes after midnight on the server's clock.</param>
    /// <param name="intervalMinutes">The collector's interval: a positive multiple of 1440.</param>
    /// <param name="serverId">The server id the spread is taken from.</param>
    /// <param name="localToUtc">Server-local time to UTC, such as <c>ServerClock.ToUtc</c>, or <see cref="LocalIsUtc"/>.</param>
    public static DateTime NextDue(DateTime nowUtc, DateTime? lastRunUtc, int runAtMinute, int intervalMinutes, int serverId,
        Func<DateTime, DateTime> localToUtc)
    {
        ArgumentNullException.ThrowIfNull(localToUtc);
        if (!AllowsRunAt(intervalMinutes))
        {
            throw new ArgumentOutOfRangeException(nameof(intervalMinutes), intervalMinutes,
                "A run time works only for an interval that is a positive multiple of 1440 minutes.");
        }

        ArgumentOutOfRangeException.ThrowIfNegative(runAtMinute);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(runAtMinute, MinutesPerDay);

        var days = intervalMinutes / MinutesPerDay;
        var nowDate = LatestSlotDate(nowUtc, runAtMinute, serverId, localToUtc);

        if (lastRunUtc is not { } lastRun || lastRun <= s_firstRealRun)
        {
            var today = SlotUtc(nowDate, runAtMinute, serverId, localToUtc);
            return nowUtc <= today + Grace ? nowUtc : SlotUtc(nowDate.AddDays(1), runAtMinute, serverId, localToUtc);
        }

        var lastDate = LatestSlotDate(lastRun, runAtMinute, serverId, localToUtc);
        var dueDate = lastDate.AddDays(days);
        if (dueDate > nowDate)
        {
            return SlotUtc(dueDate, runAtMinute, serverId, localToUtc);
        }

        /* The latest slot on the grid at or before now: whole steps of `days` from the last run's date. */
        var latestDate = lastDate.AddDays((nowDate.DayNumber - lastDate.DayNumber) / days * days);
        var latest = SlotUtc(latestDate, runAtMinute, serverId, localToUtc);
        return nowUtc <= latest + Grace ? nowUtc : SlotUtc(latestDate.AddDays(days), runAtMinute, serverId, localToUtc);
    }

    /// <summary>How far back a last run can still decide the next one: the interval plus a day, the room its slot's spread, grace
    /// and a 25-hour day need. An older run counts as never run (#13609).</summary>
    public static TimeSpan LastRunFloor(int intervalMinutes) => TimeSpan.FromMinutes(intervalMinutes) + TimeSpan.FromDays(1);

    /// <summary>
    /// <see cref="NextDue"/> from a stored last run (#13609). The run counts until the slot one interval after it, plus the grace,
    /// has passed. That slot was then missed, and the next day's slot is due. The answer does not depend on when it is asked, so the
    /// service's seed and a later read of the same run name the same slot.
    /// </summary>
    public static DateTime NextDueFromStoredRun(DateTime nowUtc, DateTime? lastRunUtc, int runAtMinute, int intervalMinutes, int serverId,
        Func<DateTime, DateTime> localToUtc)
    {
        var counts = lastRunUtc is { } lastRun
            && lastRun >= nowUtc - LastRunFloor(intervalMinutes)
            && nowUtc <= NextDue(lastRun, lastRun, runAtMinute, intervalMinutes, serverId, localToUtc) + Grace;
        return NextDue(nowUtc, counts ? lastRunUtc : null, runAtMinute, intervalMinutes, serverId, localToUtc);
    }

    /// <summary>How far ahead of now a due time from <see cref="NextDue"/> can sit, for the clock-step check
    /// (<see cref="CollectorCadence.ClampDue"/>): the interval, plus an hour for the spread, plus an hour for a
    /// 25-hour autumn day. Pass it as the clamp's interval for a collector that has a run time; the plain interval
    /// would read an ordinary wait as a clock that stepped back and run the collector at once.</summary>
    public static TimeSpan MaxStampAhead(int intervalMinutes) =>
        TimeSpan.FromMinutes(intervalMinutes + StampSpreadMinutes + StampAutumnHourMinutes);

    /* The latest local date whose slot is at or before the instant. Slots rise with the date, and an offset from
       UTC is within 14 hours, so the answer is within the UTC date and the date after it; start two dates back,
       where the slot is always behind the instant, and step forward while the next date's slot has also passed. */
    private static DateOnly LatestSlotDate(DateTime utc, int runAtMinute, int serverId, Func<DateTime, DateTime> localToUtc)
    {
        var date = DateOnly.FromDateTime(utc).AddDays(-2);
        for (var step = 0; step < 4; step++)
        {
            var following = date.AddDays(1);
            if (SlotUtc(following, runAtMinute, serverId, localToUtc) > utc)
            {
                break;
            }

            date = following;
        }

        return date;
    }
}
