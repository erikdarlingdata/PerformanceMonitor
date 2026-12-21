/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;

namespace PerformanceMonitor.Analysis.Baselines;

/// <summary>
/// The monitored target's clock over ONE baseline window, reduced to three numbers the bucket SQL can key on without a time-zone database of its own
/// (#3653 item 12): the single offset transition inside the window (or the window's end when there is none), and the UTC offset before and after it.
///
/// <para>Hour-of-week baselines key on the target's LOCAL clock. Keying on UTC pooled two different local hours across a DST change, so a "Tue 22:00"
/// bucket was a time nobody on that server keeps. The clock comes from <c>server_properties.utc_offset_minutes</c> and <c>time_zone_id</c> (V134,
/// a Windows zone id, NULL on a pre-2022 engine).</para>
///
/// <para>Three numbers and not <c>AT TIME ZONE</c>: a zone name in SQL would need the Windows-to-IANA mapping bound as text, a different tz database per engine
/// and a second statement shape for the offset-only fallback. A zone changes offset at most once in a 30-day window, so over this window it IS a step
/// function: <c>collection_time + (CASE WHEN collection_time &lt; transition THEN before ELSE after END) * INTERVAL '1' MINUTE</c>. That runs byte-identical on
/// PostgreSQL and DuckDB, and <see cref="LocalClockWindow.LocalKey"/> uses the same three numbers, so the key the SQL wrote and the key the provider looks up
/// cannot disagree. No transition, or an offset-only fallback, binds <c>before == after</c>. No <c>server_properties</c> row binds 0/0, which is UTC keying.</para>
///
/// <para>Nothing keyed is stored: the hour and day-of-week key exists only in the query text and the providers' 1-hour cache, so no migration re-buckets.</para>
///
/// <para>Shared by Lite <c>BaselineProvider</c> and Darling <c>PgBaselineProvider</c> so the two cannot drift on how a row's time becomes a bucket.
/// Pure math with no store dependency.</para>
/// </summary>
public sealed class BaselineLocalClock
{
    /// <summary>
    /// The bucket key's time source for BOTH SQL dialects: <c>collection_time</c> shifted to the target's local clock by the piecewise offset. Bound parameters after
    /// the providers' <c>$1 server_id, $2 window start, $3 analysis time</c>: <c>$4</c> the transition instant (naive UTC, the window end when there is none),
    /// <c>$5</c> the offset in minutes before it, <c>$6</c> the offset after it. Parenthesized so it can be cast and EXTRACTed from.
    ///
    /// <para>The shared <c>RobustTierScaffold</c> in each provider extracts hour, dow and date from this. An arm with its own <c>EXTRACT</c> (the two event-family arms)
    /// must extract from THIS and not from bare <c>collection_time</c>. Neither engine enforces that: a statement that references only <c>$1..$3</c> while six
    /// parameters are bound runs without complaint and would key on UTC silently. The census tests in both test projects are the enforcement.</para>
    /// </summary>
    public const string LocalCollectionTimeSql =
        "(collection_time + (CASE WHEN collection_time" + OffsetStepSql;

    /// <summary>
    /// The same expression over <c>analysis_time</c> (#4737) for the finding stores' prior-weeks read: a recurrence slot on the target's clock needs the offset in
    /// force AT EACH ROW, not one offset for the whole 21-day read. Binds <c>$4</c>, <c>$5</c>, <c>$6</c> as <see cref="LocalCollectionTimeSql"/> does, and is built
    /// from the same <see cref="OffsetStepSql"/> so the step cannot drift.
    /// </summary>
    public const string LocalAnalysisTimeSql =
        "(analysis_time + (CASE WHEN analysis_time" + OffsetStepSql;

    /// <summary>The step both local-time expressions share, after the column name has been written twice: <c>&lt; $4</c> picks <c>$5</c> (before the transition) or <c>$6</c> (from it on).</summary>
    private const string OffsetStepSql =
        " < $4 THEN $5 ELSE $6 END) * INTERVAL '1' MINUTE)";

    /// <summary>
    /// The transition search's step. The offset is sampled at this grain across the window and every change is bisected to the second, so only two transitions
    /// inside the same hour could hide from it.
    /// </summary>
    private static readonly TimeSpan ScanStep = TimeSpan.FromHours(1);

    private readonly Action<string>? _log;
    private readonly ConcurrentDictionary<string, bool> _noted = new(StringComparer.Ordinal);

    /// <param name="log">
    /// Where the once-per-process notes go (Information): the stored zone id cannot be resolved here, or a window held more than one transition.
    /// Null discards them.
    /// </param>
    public BaselineLocalClock(Action<string>? log = null)
    {
        _log = log;
    }

    /// <summary>
    /// The target's clock over <c>[windowStartUtc, windowEndUtc)</c>, from the two <c>server_properties</c> columns as the provider read them (newest row with an offset).
    ///
    /// <para>Preference order: the zone id when present and resolvable on this host, because only it knows WHEN the offset changed inside the window. Else the stored
    /// offset as a fixed shift for the whole window (the note says once that the days across a transition are off). Else UTC, the keying before this file existed.
    /// A resolvable id whose offset at the window end disagrees with the stored offset is still the zone's answer, since the snapshot could be from the other side of the transition.</para>
    /// </summary>
    /// <param name="timeZoneId">
    /// <c>server_properties.time_zone_id</c>: a Windows zone id on a 2022+ engine, NULL before. <see cref="TimeZoneInfo.FindSystemTimeZoneById"/> accepts Windows ids on
    /// Linux and macOS when ICU is present. An invariant-globalization host lands on the offset fallback with the note.
    /// </param>
    /// <param name="utcOffsetMinutes"><c>server_properties.utc_offset_minutes</c>: the offset in force at the snapshot.</param>
    /// <param name="windowStartUtc">The baseline window's inclusive start (<c>$2</c>), naive UTC.</param>
    /// <param name="windowEndUtc">The baseline window's exclusive end (<c>$3</c>, the analysis time), naive UTC.</param>
    public LocalClockWindow Resolve(string? timeZoneId, int? utcOffsetMinutes, DateTime windowStartUtc, DateTime windowEndUtc)
    {
        if (windowEndUtc < windowStartUtc)
        {
            throw new ArgumentException("The window ends before it starts.", nameof(windowEndUtc));
        }

        if (!string.IsNullOrWhiteSpace(timeZoneId))
        {
            var zone = TryFindZone(timeZoneId);
            if (zone is not null)
            {
                return FromZone(zone, timeZoneId, windowStartUtc, windowEndUtc);
            }

            NoteOnce(
                "zone:" + timeZoneId,
                string.Create(CultureInfo.InvariantCulture,
                    $"[BaselineLocalClock] zone id '{timeZoneId}' is not resolvable on this host; using the offset in force at the snapshot ({FormatOffset(utcOffsetMinutes ?? 0)}), which is off by an hour across a DST transition. Hour-of-week baselines for this server key on that fixed offset until the host can resolve the zone."));
        }

        return LocalClockWindow.FixedOffset(windowEndUtc, utcOffsetMinutes ?? 0);
    }

    /// <summary>
    /// The zone's offset step inside the window: samples the offset hourly, bisects every change to the second, and returns the ONE step the SQL can express.
    /// More than one step is a zone the tz database says does not exist today. If it ever does, the NEWEST step is kept (the analysis time's own segment stays exact)
    /// and the note says so once rather than pooling silently.
    /// </summary>
    private LocalClockWindow FromZone(TimeZoneInfo zone, string timeZoneId, DateTime windowStartUtc, DateTime windowEndUtc)
    {
        var start = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Utc);
        var end = DateTime.SpecifyKind(windowEndUtc, DateTimeKind.Utc);

        var transitions = new List<(DateTime AtUtc, int Before, int After)>();
        var previous = OffsetMinutes(zone, start);
        var cursor = start;
        while (cursor < end)
        {
            var next = cursor + ScanStep;
            if (next > end)
            {
                next = end;
            }

            var offset = OffsetMinutes(zone, next);
            if (offset != previous)
            {
                transitions.Add((FirstInstantWithOffset(zone, cursor, next, offset), previous, offset));
                previous = offset;
            }

            cursor = next;
        }

        if (transitions.Count == 0)
        {
            return LocalClockWindow.FixedOffset(windowEndUtc, previous);
        }

        if (transitions.Count > 1)
        {
            NoteOnce(
                "steps:" + timeZoneId,
                string.Create(CultureInfo.InvariantCulture,
                    $"[BaselineLocalClock] zone '{timeZoneId}' changed offset {transitions.Count} times inside one {BaselineMath.BaselineWindowDays}-day baseline window; keying on the newest change ({transitions[^1].AtUtc:yyyy-MM-dd HH:mm:ss}Z, {FormatOffset(transitions[^1].Before)} → {FormatOffset(transitions[^1].After)}): rows before the earlier change are off by that earlier shift."));
        }

        var step = transitions[^1];
        return new LocalClockWindow(DateTime.SpecifyKind(step.AtUtc, DateTimeKind.Unspecified), step.Before, step.After);
    }

    /// <summary>
    /// Bisects <c>(before, after]</c> down to one second and returns the first instant with <paramref name="newOffset"/>. Consistent with the SQL's
    /// <c>collection_time &lt; $4 THEN before</c>: a row stamped exactly at the transition is on the new side, as <see cref="TimeZoneInfo.GetUtcOffset(DateTime)"/> says.
    /// </summary>
    private static DateTime FirstInstantWithOffset(TimeZoneInfo zone, DateTime before, DateTime after, int newOffset)
    {
        while (after - before > TimeSpan.FromSeconds(1))
        {
            var mid = before + TimeSpan.FromTicks((after - before).Ticks / 2);
            if (OffsetMinutes(zone, mid) == newOffset)
            {
                after = mid;
            }
            else
            {
                before = mid;
            }
        }

        return after;
    }

    private static int OffsetMinutes(TimeZoneInfo zone, DateTime utc) => (int)zone.GetUtcOffset(utc).TotalMinutes;

    internal static TimeZoneInfo? TryFindZone(string id)
    {
        try
        {
            return TimeZoneInfo.FindSystemTimeZoneById(id);
        }
        catch (TimeZoneNotFoundException)
        {
            return null;
        }
        catch (InvalidTimeZoneException)
        {
            return null;
        }
        catch (ArgumentException)
        {
            // The id is collected text: one the host cannot use as a zone file or registry key name is no zone here.
            return null;
        }
        catch (System.Security.SecurityException)
        {
            // An id that names something the process cannot read (a tz folder on Linux) is no zone here.
            return null;
        }
    }

    private void NoteOnce(string key, string message)
    {
        if (_log is not null && _noted.TryAdd(key, true))
        {
            _log(message);
        }
    }

    private static string FormatOffset(int minutes)
    {
        var sign = minutes < 0 ? "-" : "+";
        var magnitude = Math.Abs(minutes);
        return string.Create(CultureInfo.InvariantCulture, $"UTC offset {sign}{magnitude / 60:00}:{magnitude % 60:00}");
    }
}

/// <summary>
/// One baseline window's clock as the SQL binds it (<c>$4</c>, <c>$5</c>, <c>$6</c> of <see cref="BaselineLocalClock.LocalCollectionTimeSql"/>).
/// <see cref="TransitionAtUtc"/> is naive UTC (Kind Unspecified, so Npgsql maps it to <c>timestamp</c>). A window with no step carries the window end as its
/// transition and equal offsets.
/// </summary>
public sealed record LocalClockWindow(DateTime TransitionAtUtc, int OffsetBeforeMinutes, int OffsetAfterMinutes)
{
    /// <summary>No step in the window: the same offset everywhere. Offset 0 is UTC keying — the pre-Q6 behaviour.</summary>
    public static LocalClockWindow FixedOffset(DateTime windowEndUtc, int offsetMinutes)
        => new(DateTime.SpecifyKind(windowEndUtc, DateTimeKind.Unspecified), offsetMinutes, offsetMinutes);

    /// <summary>UTC keying, for a metric with no baseline query and for a provider that has no clock to read.</summary>
    public static LocalClockWindow Utc(DateTime windowEndUtc) => FixedOffset(windowEndUtc, 0);

    /// <summary>Whether the window straddles an offset change — the case the fixed offset got wrong.</summary>
    public bool HasTransition => OffsetBeforeMinutes != OffsetAfterMinutes;

    /// <summary>The offset the SQL applies to a row stamped at <paramref name="utc"/>: the CASE, in C#.</summary>
    public int OffsetMinutesAt(DateTime utc) => utc < TransitionAtUtc ? OffsetBeforeMinutes : OffsetAfterMinutes;

    /// <summary>The row's local wall-clock time, Kind Unspecified — exactly what the SQL expression yields.</summary>
    public DateTime ToLocal(DateTime utc)
        => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified).AddMinutes(OffsetMinutesAt(utc));

    /// <summary>
    /// The bucket key for an instant: local hour and local day-of-week (Sunday 0, the <c>EXTRACT(DOW)</c> and <see cref="DayOfWeek"/> convention both engines share).
    /// The day is the LOCAL date's (Wednesday 03:00 UTC at UTC-5 is Tuesday 22h), the same key the scaffold's <c>EXTRACT(DOW FROM ...)</c> over the shifted time produces.
    /// </summary>
    public (int HourOfDay, int DayOfWeek) LocalKey(DateTime utc)
    {
        var local = ToLocal(utc);
        return (local.Hour, (int)local.DayOfWeek);
    }
}
