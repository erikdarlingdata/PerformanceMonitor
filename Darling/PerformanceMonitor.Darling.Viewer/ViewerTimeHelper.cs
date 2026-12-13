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
/// The viewer's port of Lite's <c>ServerTimeHelper</c>: the single chokepoint every rendered TEXT timestamp
/// (grid columns, captions, tooltips) routes through, converting a stored value to the user's chosen
/// <see cref="TimeDisplayMode"/>. It replaces the viewer's old fixed machine-local conversion (the former
/// <c>ViewerDataService.ToLocalTime</c>, which every call site now reaches as <see cref="ForDisplay"/>). A chart
/// is the other path: it plots the naive-UTC instant as X and draws its labels in <see cref="CurrentDisplayZone"/>.
///
/// <para>
/// The Darling store is naive-UTC (every collected <c>timestamp</c> column is UTC with
/// <see cref="DateTimeKind.Unspecified"/>), so the three modes map on as:
/// <list type="bullet">
///   <item><b>UTC</b> — the raw stored value.</item>
///   <item><b>Local</b> — the viewer machine's local time (<c>SpecifyKind(Utc).ToLocalTime()</c>, the
///   viewer's historical one-and-only convention).</item>
///   <item><b>Server</b> — the monitored server's own wall clock, through a <see cref="ServerClock"/>: the
///   server's time zone (<c>server_properties.time_zone_id</c>, SQL Server 2022 and later) where it resolves,
///   so a time on the far side of a daylight-saving change is not an hour off (#4766); else UTC + the
///   server's UTC offset (<c>server_properties.utc_offset_minutes</c>, collected because a headless viewer
///   can't query the target live the way Lite does at connect), which is fixed for the whole range.</item>
/// </list>
/// </para>
///
/// <para>
/// Process-wide statics mirroring <c>ServerTimeHelper</c>: <see cref="CurrentDisplayMode"/> is the global
/// user preference (persisted in <see cref="ViewerAppSettings.TimeDisplayMode"/>), and
/// <see cref="ActiveServerClock"/> is set by the active <see cref="ViewerServerTab"/> to ITS server's
/// clock before that tab renders — only the visible tab renders (the viewer's visible-only rule), so the
/// visible tab's offset always wins. Charts plot the naive-UTC instant as X (#4766) and draw their tick, hover
/// and crosshair labels in <see cref="CurrentDisplayZone"/>, and the CSV export writes each point's X in that
/// same zone (<c>DisplayZone.ToDisplay</c>), with the point's UTC offset in a column of its own;
/// <see cref="FormatForDisplay(DateTime, string)"/> is the TEXT renderer (grid columns, captions, tooltips) and
/// <see cref="ForDisplay"/> the display time under it for a value that stays a <see cref="DateTime"/>; neither is
/// for a chart's X. <see cref="UiTimeContext.ConvertForDisplay"/> is deliberately left at its
/// identity default in the viewer: every chart label takes the zone directly and never consults it, so wiring it
/// would only put a second conversion on any label that did.
/// </para>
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
        set { StrayProbe?.Invoke("clock"); _serverClock = value ?? ServerClock.Utc; }
    }

    /// <summary>The active server's UTC offset in minutes right now (UTC + this = the server's local time).
    /// Setting it installs a fixed-offset clock, which is what a server with no time zone id gets.</summary>
    public static int UtcOffsetMinutes
    {
        get => _serverClock.OffsetMinutesAt(DateTime.UtcNow);
        set { StrayProbe?.Invoke("offset"); _serverClock = ServerClock.FixedOffset(value); }
    }

    /// <summary>The global timestamp display mode; the default (Server-time) mirrors Lite's default.</summary>
    public static Action<string>? StrayProbe { get; set; }
    private static TimeDisplayMode _mode = TimeDisplayMode.ServerTime;
    public static TimeDisplayMode CurrentDisplayMode { get => _mode; set { StrayProbe?.Invoke("mode"); _mode = value; } }

    /// <summary>
    /// Converts a stored naive-UTC timestamp to the current display mode + active server offset — the one
    /// method every TEXT timestamp render routes through. A chart's X is not one: it stays the instant and is
    /// drawn in <see cref="CurrentDisplayZone"/> (#4766). Single overload on purpose so the many
    /// <c>&lt;see cref="ViewerTimeHelper.ForDisplay"/&gt;</c> doc references stay unambiguous.
    /// </summary>
    public static DateTime ForDisplay(DateTime naiveUtc) => ConvertToDisplay(naiveUtc, CurrentDisplayMode, _serverClock);

    /// <summary>
    /// <paramref name="naiveUtc"/> as TEXT in the current display mode (#4766): <see cref="ForDisplay"/> formatted with
    /// <paramref name="format"/> on the current culture, then a space and the instant's UTC offset when the wall time
    /// happens twice in that zone (<see cref="DisplayZone.AmbiguousOffsetSuffix"/>), so the two rows of a grid that
    /// both read 01:30 in the repeated autumn hour differ by "-04:00" and "-05:00". Every other time is the text
    /// <c>ForDisplay(x).ToString(format)</c> gave, and UTC never gets a suffix. The twin of Lite's
    /// <c>ServerTimeHelper.FormatServerTime</c>: the renderer for text that shows one instant. A label that is parsed
    /// back or used as a key or file name stays on <see cref="ForDisplay"/>, as do axis and tick labels and the
    /// time-range slicer's, which want the plain wall time.
    /// </summary>
    public static string FormatForDisplay(DateTime naiveUtc, string format) =>
        FormatForDisplay(naiveUtc, CurrentDisplayZone(), format);

    /// <summary>
    /// <paramref name="naiveUtc"/> as TEXT in <paramref name="zone"/> (#4766): <paramref name="format"/> applied to
    /// the instant's wall clock there on the current culture, then a space and the instant's UTC offset when that
    /// wall time happens twice in <paramref name="zone"/> (<see cref="DisplayZone.AmbiguousOffsetSuffix"/>). The one
    /// place the viewer's text takes the suffix, and the twin of Lite's <c>ServerTimeHelper.FormatInstant</c>:
    /// <see cref="FormatForDisplay(DateTime, string)"/> asks it for the current display zone, and a row that
    /// converts on its own server's clock (an alert row, a Manage Servers row) asks it for that zone
    /// (<see cref="DisplayZoneFor"/> on the row's <see cref="ServerClock"/>), so no list words the rule again.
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
    /// <paramref name="naiveUtc"/> as TEXT for a row that belongs to the whole fleet and no one server (#6457): a
    /// notification route, a threshold override, a known pattern's last edit, a service host's start. Such a row has
    /// no server clock, so "Server" mode has nothing to apply: applying the active server's offset to it showed a
    /// route saved at 10:07 UTC as 03:07. Local mode reads this machine's zone and every other mode reads UTC, and
    /// the zone's label ("UTC", or this machine's standard or daylight zone name) always follows the time, so a
    /// reader never has to guess which convention a fleet-wide grid used. The invariant culture, so the text is the
    /// same on every machine. <see cref="FormatForDisplay(DateTime, string)"/> stays the renderer for a row that
    /// belongs to one server.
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
    /// The time of a refresh as the status bar and a tab's "Last refreshed" strip stamp it: now as a fleet-wide time with its zone
    /// (<see cref="FormatFleetWide(DateTime, string)"/>), "21:36:20 UTC", or this machine's clock with its zone name in Local mode.
    /// The window has one status bar under every tab, so it stamps on the fleet-wide clock and names it, the same text the strips
    /// above it show; a stamp of this machine's clock with no zone read as a fourth clock beside the grids.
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
    /// Converts a stored SERVER-CLOCK timestamp — one already in the monitored server's own frame, which
    /// is what the <c>sys.dm_exec_*</c> family, msdb Agent's job start time, the ADR cleaner times and
    /// the blocked-process report's attributes hold — to the current display mode.
    ///
    /// <para>It composes out of <see cref="ConvertToDisplay"/>'s existing arms rather than adding new
    /// ones: the naive-UTC twin of a server-clock value is <c>serverLocal - offset</c>, so subtracting
    /// the offset first is the whole difference between the two conversions. Nothing is re-derived — the
    /// Local arm in particular is the same one <see cref="ForDisplay"/> uses, reached with a corrected
    /// input.</para>
    ///
    /// <para>This is the mirror of Lite's pair, which starts from the other frame:
    /// <c>ServerTimeHelper.ConvertForDisplay</c> takes the server's clock and its naive-UTC renderer
    /// ADDS the offset first. Either way there is exactly one offset step between the two frames, and
    /// applying it twice or not at all is the whole of #3207.</para>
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
    /// The zone a time is drawn in, and typed text is read in, for <paramref name="mode"/> (#4766): UTC for UTC,
    /// the viewer machine's zone for Local, and the server's own zone for Server-time (<paramref name="clock"/>,
    /// a fixed-offset zone where the server reports no zone id). The custom-range pickers draw the held instants
    /// through it and read a typed value back through it (<see cref="CustomRangeState"/>); pure, so a test names
    /// the clock instead of setting the process-wide one.
    /// </summary>
    public static TimeZoneInfo DisplayZoneFor(TimeDisplayMode mode, ServerClock clock) => mode switch
    {
        TimeDisplayMode.LocalTime => TimeZoneInfo.Local,
        TimeDisplayMode.ServerTime => clock.AsTimeZone(),
        _ => TimeZoneInfo.Utc,
    };

    /// <summary>
    /// The zone a fleet-wide time is drawn in and typed text is read in: the same zone <see cref="FormatFleetWide(DateTime, string, TimeDisplayMode)"/>
    /// prints in. A fleet-wide view (Fleet Sweeps, a Custom View run over all servers) has no server clock, so Server
    /// mode has nothing to apply and reads UTC; Local reads this machine's zone. Taking the active server's clock here
    /// would show these times in whichever server tab refreshed last.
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
    /// The clock a list row for <paramref name="serverId"/> converts on (#4766): the server's own entry in
    /// <paramref name="clocks"/> (<c>ViewerDataService.GetServerClocksAsync</c>) when it has one, else the viewer
    /// machine's offset at <paramref name="utcNow"/>. That is the offset this helper and a server tab start from
    /// until the server's <c>utc_offset_minutes</c> has been collected, so Server mode shows about the machine's
    /// time for such a server, in every list beside it too. <c>ViewerDataService.ClockFor</c> reads that server as
    /// UTC, which is what the stored-times reads that use it (Job History, system events) want. The machine and the
    /// current time come in as arguments so the choice is unit-testable without depending on the test machine's zone.
    /// </summary>
    /// <summary>
    /// The zone a list that covers every server unless one is picked reads typed times in, and words its range in (#8645): the picked
    /// server's own clock (<paramref name="rowClocks"/>, taken from the rows the list read), else the one clock a view of several servers
    /// reads on (<see cref="MultiServerTime.MixedZone(TimeDisplayMode, TimeZoneInfo)"/>: UTC in UTC mode, this machine's zone otherwise).
    /// Never <see cref="ActiveServerClock"/>: that is whichever server tab was opened last, so a list of every server took one
    /// server's zone. The machine's zone is an argument so a test names it.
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
    /// A short label naming the zone a time is shown in under <paramref name="mode"/>, for the text that sits
    /// next to a rendered time: "UTC", the viewer machine's zone name, or the server's UTC offset (for example
    /// <c>UTC-04:00</c>). The viewer's port of Lite's <c>ServerTimeHelper.GetTimezoneLabel</c>, with one
    /// difference: it takes the instant that was converted (<paramref name="naiveUtc"/>, the stored naive-UTC
    /// value). The server's offset and the machine's standard-or-daylight zone name both change across a
    /// daylight saving change, so a label built from the offset in force now would name a different zone than
    /// the one <see cref="ConvertToDisplay(DateTime, TimeDisplayMode, ServerClock)"/> used for a finding from
    /// the other side of that change (#4766). Pure (static-free).
    /// </summary>
    public static string GetTimezoneLabel(TimeDisplayMode mode, ServerClock clock, DateTime naiveUtc) => mode switch
    {
        TimeDisplayMode.LocalTime => LocalZoneName(naiveUtc),
        TimeDisplayMode.UTC => "UTC",
        _ => OffsetLabel(clock.OffsetMinutesAt(naiveUtc)),
    };

    /// <summary>
    /// The viewer's port of Lite's <c>ServerTimeHelper.WithServerZoneLabel</c>: <paramref name="text"/>, a time worded on <paramref name="clock"/>, with that clock's offset at <paramref name="naiveUtc"/>
    /// after it in Server Time, "09:30 (UTC-08:00)": a list or a row of cards shows several servers, each on its own clock, and the
    /// label says which. UTC and Local Time are one zone for every server and carry none. A time in the hour that repeats after a
    /// daylight saving change already ends with its offset and is left as it is.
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
