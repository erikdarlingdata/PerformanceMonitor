using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// #6261: the streak of a recurring alert, "the Nth day in a row at this time": the count of consecutive days, ending the day
/// before the anchor alert, on which the same metric fired inside <see cref="InvestigationAlertRecurrence.WindowMinutes"/>
/// minutes either side of the anchor's clock time. A muted fire counts. Capped at <see cref="InvestigationAlertRecurrence.Days"/>,
/// so a streak that equals it is a floor.
/// <para>A "day" is the occurrence of the anchor's clock time N x 24 hours before the anchor, not the fire's calendar date:
/// for an anchor at 23:50 a fire at 00:10 belongs to the occurrence that began the evening before.</para>
/// <para>Both stores' brief SQL computes the same whole-day number (<c>round((anchor - fire) / 1 day)</c>) over the fires
/// <see cref="DaysAgo"/> accepts, and <c>get_alert_history</c> calls <see cref="DaysAgo"/> per fire.</para>
/// </summary>
public static class InvestigationAlertStreak
{
    /// <summary>
    /// The day number (1 = 24 hours back) a fire counts toward for an alert at <paramref name="anchorUtc"/>, or null when it
    /// is not history: within the window before the anchor (the incident's own rise), after it, older than
    /// <see cref="InvestigationAlertRecurrence.Days"/> days, or farther than the window from the anchor's clock time (circular).
    /// </summary>
    public static int? DaysAgo(DateTime anchorUtc, DateTime fireUtc) => DaysAgo(anchorUtc, fireUtc, null);

    /// <summary>
    /// <see cref="DaysAgo(DateTime, DateTime)"/> with the server's <paramref name="zone"/>. A fire also counts within the window of
    /// the anchor's clock time shifted by the zone's UTC offset difference between the two instants, because a schedule kept in
    /// server-local time (an Agent job at 02:00) moves an hour in UTC across a DST change. A job the change skipped runs at the
    /// instant of the change, so the offset just before the fire's window is read too. A null zone, or one without daylight
    /// rules, takes the plain rule only.
    /// </summary>
    public static int? DaysAgo(DateTime anchorUtc, DateTime fireUtc, TimeZoneInfo? zone)
    {
        var span = anchorUtc - fireUtc;
        var window = TimeSpan.FromMinutes(InvestigationAlertRecurrence.WindowMinutes);
        var lookBack = TimeSpan.FromDays(InvestigationAlertRecurrence.Days);
        if (span <= window)
            return null;

        if (span <= lookBack && OnTheClock(span.Ticks, window.Ticks))
            return WholeDays(span.Ticks);

        if (zone is null || !zone.SupportsDaylightSavingTime)
            return null;

        var anchorOffset = zone.GetUtcOffset(AsUtc(anchorUtc));
        var fireOffset = zone.GetUtcOffset(AsUtc(fireUtc));
        var shift = fireOffset - anchorOffset;
        if (shift == TimeSpan.Zero)
        {
            /* The skipped hour: at a forward jump the clock lands on the far side of the gap, and a job scheduled inside the gap
               runs at that instant, already at the new offset. Only a forward jump within the window before the fire counts;
               at a fall-back nothing is skipped, and a fire just after one is at its own local time. */
            var beforeOffset = zone.GetUtcOffset(AsUtc(fireUtc - window));
            if (fireOffset > beforeOffset)
                shift = beforeOffset - anchorOffset;
        }
        if (shift == TimeSpan.Zero)
            return null;

        /* The same local clock time on the two sides of the change is span = k days + (fire offset - anchor offset). The rise
           and the look-back are judged on the moved span, so a fire the change pushed an hour past Days days back still counts. */
        var moved = span.Ticks - shift.Ticks;
        if (moved <= window.Ticks || moved > lookBack.Ticks || !OnTheClock(moved, window.Ticks))
            return null;

        return WholeDays(moved);
    }

    private static bool OnTheClock(long spanTicks, long windowTicks)
    {
        var day = TimeSpan.TicksPerDay;
        var offset = ((spanTicks % day) + day) % day;
        return Math.Min(offset, day - offset) <= windowTicks;
    }

    private static int WholeDays(long spanTicks) => (int)((spanTicks + TimeSpan.TicksPerDay / 2) / TimeSpan.TicksPerDay);

    private static DateTimeOffset AsUtc(DateTime utc) => new(DateTime.SpecifyKind(utc, DateTimeKind.Utc));

    /// <summary>
    /// The streak over the day numbers a metric fired on (from <see cref="DaysAgo"/>): the run 1, 2, 3, ... from day 1 to the
    /// first day without a fire, capped at <see cref="InvestigationAlertRecurrence.Days"/>. Order, repeats and out-of-range numbers do not matter.
    /// </summary>
    public static int Length(IEnumerable<int> daysAgo)
    {
        var fired = new HashSet<int>(daysAgo);
        var streak = 0;
        while (streak < InvestigationAlertRecurrence.Days && fired.Contains(streak + 1))
            streak++;
        return streak;
    }

    /// <summary>
    /// The streak for one alert at <paramref name="anchorUtc"/> over the times the same metric on the same server fired
    /// (<paramref name="firesUtc"/>, muted or not). What <c>get_alert_history</c> reads per row.
    /// </summary>
    public static int ForAlert(DateTime anchorUtc, IEnumerable<DateTime> firesUtc) => ForAlert(anchorUtc, firesUtc, null);

    /// <summary><see cref="ForAlert(DateTime, IEnumerable{DateTime})"/> in the server's <paramref name="zone"/>, so a fire an hour off across
    /// a DST change counts (<see cref="DaysAgo(DateTime, DateTime, TimeZoneInfo?)"/>).</summary>
    public static int ForAlert(DateTime anchorUtc, IEnumerable<DateTime> firesUtc, TimeZoneInfo? zone) =>
        Length(firesUtc.Select(f => DaysAgo(anchorUtc, f, zone)).Where(d => d.HasValue).Select(d => d!.Value));
}
