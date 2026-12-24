/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The one route for rendered text timestamps: converts a stored naive-UTC value to the user's <see cref="TimeDisplayMode"/>
/// (<see cref="ForDisplay"/>). Server mode uses the server's <see cref="ServerClock"/>, whose time zone is right across a
/// daylight-saving change (#4766). The visible <see cref="ViewerServerTab"/> sets <see cref="ActiveServerClock"/> before it renders.
/// Charts plot naive UTC as X and label it in <see cref="CurrentDisplayZone"/>, so
/// <see cref="UiTimeContext.ConvertForDisplay"/> stays identity: wiring it would convert twice.
/// </summary>
public static class ViewerTimeHelper
{
    /// <summary>Seeds to the viewer machine's offset so Server mode degrades gracefully to ~Local until a
    /// server's <c>utc_offset_minutes</c> has been collected.</summary>
    private static volatile ServerClock _serverClock =
        ServerClock.FixedOffset((int)TimeZoneInfo.Local.GetUtcOffset(DateTime.UtcNow).TotalMinutes);

    /// <summary>The active server's clock: its time zone where one is known, else its fixed UTC offset.
    /// Server mode converts every time through it (#4766).</summary>
    public static ServerClock ActiveServerClock
    {
        get => _serverClock;
        set => _serverClock = value ?? ServerClock.Utc;
    }

    /// <summary>The active server's UTC offset in minutes right now (UTC + this = the server's local time).
    /// Setting it installs a fixed-offset clock, which is what a server with no time zone id gets.</summary>
    public static int UtcOffsetMinutes
    {
        get => _serverClock.OffsetMinutesAt(DateTime.UtcNow);
        set => _serverClock = ServerClock.FixedOffset(value);
    }

    /// <summary>The global timestamp display mode; the default (Server-time) mirrors Lite's default.</summary>
    public static TimeDisplayMode CurrentDisplayMode { get; set; } = TimeDisplayMode.ServerTime;

    /// <summary>
    /// Converts a stored naive-UTC timestamp to the current display mode and active server offset, the one method every text
    /// timestamp render routes through. A chart's X stays the instant and is drawn in <see cref="CurrentDisplayZone"/> (#4766).
    /// A single overload keeps the many <c>&lt;see cref="ViewerTimeHelper.ForDisplay"/&gt;</c> doc references unambiguous.
    /// </summary>
    public static DateTime ForDisplay(DateTime naiveUtc) => ConvertToDisplay(naiveUtc, CurrentDisplayMode, _serverClock);

    /// <summary>
    /// <paramref name="naiveUtc"/> formatted with <paramref name="format"/> in the current display mode, plus the UTC offset when that
    /// wall time happens twice (#4766). Twin of Lite's <c>ServerTimeHelper.FormatServerTime</c>. Parsed labels, keys, file names and
    /// axis, tick and slicer labels stay on <see cref="ForDisplay"/>.
    /// </summary>
    public static string FormatForDisplay(DateTime naiveUtc, string format) =>
        FormatForDisplay(naiveUtc, CurrentDisplayZone(), format);

    /// <summary>
    /// <paramref name="naiveUtc"/> as text in <paramref name="zone"/> (#4766): <paramref name="format"/> applied to the wall clock
    /// there, plus the UTC offset when that wall time happens twice (<see cref="DisplayZone.AmbiguousOffsetSuffix"/>). The one place
    /// viewer text takes the suffix, twin of Lite's <c>ServerTimeHelper.FormatInstant</c>. A row that converts on its own server's
    /// clock (an alert row, a Manage Servers row) passes <see cref="DisplayZoneFor"/> on that clock.
    /// </summary>
    public static string FormatForDisplay(DateTime naiveUtc, TimeZoneInfo zone, string format)
    {
        var text = DisplayZone.ToDisplay(naiveUtc, zone).ToString(format);
        var suffix = DisplayZone.AmbiguousOffsetSuffix(naiveUtc, zone);
        return suffix is null ? text : text + " " + suffix;
    }

    /// <summary>
    /// <see cref="FormatForDisplay(DateTime, string)"/> for a value that may be missing: an empty string for
    /// <c>null</c>, so a grid cell with no time shows nothing.
    /// </summary>
    public static string FormatForDisplay(DateTime? naiveUtc, string format) =>
        naiveUtc.HasValue ? FormatForDisplay(naiveUtc.Value, format) : "";

    /// <summary>
    /// Text for a fleet-wide row that belongs to no one server (#6457), so "Server" mode has no clock to apply: Local reads this
    /// machine's zone and every other mode reads UTC. The zone label follows the time, in invariant culture.
    /// <see cref="FormatForDisplay(DateTime, string)"/> is the renderer for a one-server row.
    /// </summary>
    public static string FormatFleetWide(DateTime naiveUtc, string format) =>
        FormatFleetWide(naiveUtc, format, CurrentDisplayMode);

    /// <summary><see cref="FormatFleetWide(DateTime, string)"/> for an explicit display mode.</summary>
    public static string FormatFleetWide(DateTime naiveUtc, string format, TimeDisplayMode mode)
    {
        var utc = DateTime.SpecifyKind(naiveUtc, DateTimeKind.Utc);
        var shownMode = mode == TimeDisplayMode.LocalTime ? TimeDisplayMode.LocalTime : TimeDisplayMode.UTC;
        var shown = ConvertToDisplay(utc, shownMode, ServerClock.Utc);
        return shown.ToString(format, System.Globalization.CultureInfo.InvariantCulture) + " " + GetTimezoneLabel(shownMode, ServerClock.Utc, utc);
    }

    /// <summary>
    /// A refresh time for the status bar and a tab's "Last refreshed" strip: now as a fleet-wide time with its zone
    /// (<see cref="FormatFleetWide(DateTime, string)"/>), such as "21:36:20 UTC". The one status bar sits under every tab, so it
    /// stamps on the fleet-wide clock and names the zone.
    /// </summary>
    public static string RefreshedStamp() => RefreshedStamp(DateTime.UtcNow, CurrentDisplayMode);

    /// <summary><see cref="RefreshedStamp()"/> for an explicit instant and display mode, so a test names both.</summary>
    public static string RefreshedStamp(DateTime utcNow, TimeDisplayMode mode) => FormatFleetWide(utcNow, "HH:mm:ss", mode);

    /// <summary>
    /// Pure (static-free) naive-UTC → display conversion for an explicit mode + fixed offset: the same as
    /// the <see cref="ServerClock"/> overload with a clock that never changes offset.
    /// </summary>
    public static DateTime ConvertToDisplay(DateTime naiveUtc, TimeDisplayMode mode, int utcOffsetMinutes) =>
        ConvertToDisplay(naiveUtc, mode, ServerClock.FixedOffset(utcOffsetMinutes));

    /// <summary>
    /// Pure (static-free) naive-UTC → display conversion for an explicit mode + server clock. The testable
    /// core of <see cref="ForDisplay"/>; unit tests exercise it without mutating the process-wide statics.
    /// </summary>
    public static DateTime ConvertToDisplay(DateTime naiveUtc, TimeDisplayMode mode, ServerClock clock) => mode switch
    {
        TimeDisplayMode.LocalTime => DateTime.SpecifyKind(naiveUtc, DateTimeKind.Utc).ToLocalTime(),
        TimeDisplayMode.ServerTime => clock.ToServerLocal(naiveUtc),
        _ => naiveUtc, /* UTC — the store is already naive UTC */
    };

    /// <summary>
    /// Converts a server-clock timestamp (<c>sys.dm_exec_*</c>, msdb job start, ADR cleaner, blocked-process report) to the display
    /// mode. <c>serverLocal - offset</c> gives naive UTC. Exactly one offset step separates the two frames: applying it twice or not
    /// at all is #3207. Lite's <c>ServerTimeHelper.ConvertForDisplay</c> starts from the other frame and adds the offset.
    /// </summary>
    public static DateTime ForServerClockDisplay(DateTime serverLocal) =>
        ConvertServerClockToDisplay(serverLocal, CurrentDisplayMode, _serverClock);

    /// <summary>Pure (static-free) server-clock → display conversion for an explicit mode + fixed offset.</summary>
    public static DateTime ConvertServerClockToDisplay(DateTime serverLocal, TimeDisplayMode mode, int utcOffsetMinutes) =>
        ConvertServerClockToDisplay(serverLocal, mode, ServerClock.FixedOffset(utcOffsetMinutes));

    /// <summary>Pure (static-free) server-clock → display conversion for an explicit mode + server clock. The
    /// testable core of <see cref="ForServerClockDisplay"/>. Server mode is the value itself (it is already
    /// in that frame, so a time in a skipped or repeated hour is not moved); the other modes go through
    /// <see cref="ServerClock.ToUtc"/> first.</summary>
    public static DateTime ConvertServerClockToDisplay(DateTime serverLocal, TimeDisplayMode mode, ServerClock clock) =>
        mode == TimeDisplayMode.ServerTime
            ? serverLocal
            : ConvertToDisplay(clock.ToUtc(serverLocal), mode, clock);

    /// <summary>
    /// The zone a time is drawn in, and typed text is read in, for <paramref name="mode"/> (#4766): UTC, the viewer machine's zone for
    /// Local, or the server's zone for Server-time (<paramref name="clock"/>, a fixed-offset zone where the server reports no zone id).
    /// Pure, so a test names the clock instead of setting the process-wide one (<see cref="CustomRangeState"/>).
    /// </summary>
    public static TimeZoneInfo DisplayZoneFor(TimeDisplayMode mode, ServerClock clock) => mode switch
    {
        TimeDisplayMode.LocalTime => TimeZoneInfo.Local,
        TimeDisplayMode.ServerTime => clock.AsTimeZone(),
        _ => TimeZoneInfo.Utc,
    };

    /// <summary>
    /// The zone a fleet-wide time is drawn and typed in: the zone <see cref="FormatFleetWide(DateTime, string, TimeDisplayMode)"/> prints
    /// in. A fleet-wide view (Fleet Sweeps, a Custom View over all servers) has no server clock, so Server mode reads UTC and Local reads
    /// this machine's zone. The active server's clock would show the times in whichever server tab refreshed last.
    /// </summary>
    public static TimeZoneInfo FleetWideZoneFor(TimeDisplayMode mode) =>
        mode == TimeDisplayMode.LocalTime ? TimeZoneInfo.Local : TimeZoneInfo.Utc;

    /// <summary><see cref="FleetWideZoneFor"/> for the current display mode.</summary>
    public static TimeZoneInfo FleetWideZone() => FleetWideZoneFor(CurrentDisplayMode);

    /// <summary>The zone of the current display mode on the active server's clock. A tab that holds its own
    /// server's clock asks <see cref="DisplayZoneFor"/> with that clock instead, so it never reads another
    /// server's.</summary>
    public static TimeZoneInfo CurrentDisplayZone() => DisplayZoneFor(CurrentDisplayMode, ActiveServerClock);

    /// <summary>
    /// The zone a list that covers every server unless one is picked reads typed times in and words its range in (#8645): the picked
    /// server's clock (<paramref name="rowClocks"/>, from the rows the list read), else the one clock a multi-server view reads on
    /// (<see cref="MultiServerTime.MixedZone(TimeDisplayMode, TimeZoneInfo)"/>). Never <see cref="ActiveServerClock"/>, which is
    /// whichever server tab opened last. The machine's zone is an argument so a test names it.
    /// </summary>
    internal static TimeZoneInfo ListZoneFor(
        TimeDisplayMode mode, int? serverId, IReadOnlyDictionary<int, ServerClock> rowClocks, TimeZoneInfo machine) =>
        serverId is int one && rowClocks.TryGetValue(one, out var clock)
            ? DisplayZoneFor(mode, clock)
            : MultiServerTime.MixedZone(mode, machine);

    /// <summary>The viewer machine's own clock right now, as a fixed offset: what a card or row with no clock of its own is shown in (#8645),
    /// never the active server tab's.</summary>
    internal static ServerClock MachineClock() =>
        ServerClock.FixedOffset((int)TimeZoneInfo.Local.GetUtcOffset(DateTime.UtcNow).TotalMinutes);

    internal static ServerClock ClockForServerOrMachine(
        IReadOnlyDictionary<int, ServerClock> clocks, int serverId, TimeZoneInfo machine, DateTime utcNow)
    {
        return clocks.TryGetValue(serverId, out var known)
            ? known
            : ServerClock.FixedOffset((int)machine.GetUtcOffset(utcNow).TotalMinutes);
    }

    /// <summary>
    /// A short label for the zone a time is shown in under <paramref name="mode"/>: "UTC", the viewer machine's zone name, or the
    /// server's UTC offset (<c>UTC-04:00</c>). Takes the converted instant (<paramref name="naiveUtc"/>) because the offset and the
    /// standard-or-daylight zone name both change across a daylight saving change, so the offset in force now would mislabel a
    /// finding from the other side (#4766). Pure. Twin of Lite's <c>ServerTimeHelper.GetTimezoneLabel</c>.
    /// </summary>
    public static string GetTimezoneLabel(TimeDisplayMode mode, ServerClock clock, DateTime naiveUtc) => mode switch
    {
        TimeDisplayMode.LocalTime => LocalZoneName(naiveUtc),
        TimeDisplayMode.UTC => "UTC",
        _ => OffsetLabel(clock.OffsetMinutesAt(naiveUtc)),
    };

    /// <summary>
    /// <paramref name="text"/>, a time worded on <paramref name="clock"/>, followed in Server Time by that clock's offset at
    /// <paramref name="naiveUtc"/>, "09:30 (UTC-08:00)": a list or row of cards shows several servers, each on its own clock. UTC
    /// and Local Time are one zone for every server and carry no label. A time in the repeated daylight saving hour already ends
    /// with its offset and is left as is. Twin of Lite's <c>ServerTimeHelper.WithServerZoneLabel</c>.
    /// </summary>
    public static string WithServerZoneLabel(string text, TimeDisplayMode mode, ServerClock clock, DateTime naiveUtc)
    {
        if (mode != TimeDisplayMode.ServerTime || text.Length == 0) return text;
        var label = GetTimezoneLabel(mode, clock, naiveUtc);
        return label.Length > 3 && text.EndsWith(label[3..], StringComparison.Ordinal) ? text : text + " (" + label + ")";
    }

    private static string LocalZoneName(DateTime naiveUtc)
    {
        var zone = TimeZoneInfo.Local;
        return zone.IsDaylightSavingTime(DateTime.SpecifyKind(naiveUtc, DateTimeKind.Utc))
            ? zone.DaylightName
            : zone.StandardName;
    }

    /// <summary>The offset as one label, "UTC-04:00" (#6137): the spelling the time range picker and the Settings list use,
    /// so no label reads "UTC-04:00" beside them.</summary>
    private static string OffsetLabel(int utcOffsetMinutes) => PerformanceMonitor.Ui.MultiServerTime.OffsetLabel(utcOffsetMinutes);
}
