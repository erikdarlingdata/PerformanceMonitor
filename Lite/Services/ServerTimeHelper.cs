/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The connected server's clock, so display properties can convert UTC to server-local time. Set by ServerTab on creation
/// and tab selection.
///
/// <para>A <see cref="ServerClock"/> (#4766): the server's time zone where collected (SQL Server 2022 and later), else its
/// fixed UTC offset, so times across a daylight-saving change match the server's wall clock.</para>
/// </summary>
public static class ServerTimeHelper
{
    private static volatile ServerClock _serverClock = MachineClock(TimeZoneInfo.Local, DateTime.UtcNow);

    /// <summary>
    /// The clock of <paramref name="machine"/> at <paramref name="utcNow"/>: a fixed offset. What the active clock starts as,
    /// and what a server with no clock of its own is shown in (<see cref="ClockForServer(ServerClock?, ServerClock?)"/>).
    /// The zone and instant are arguments so a test does not depend on the machine's zone.
    /// </summary>
    private static ServerClock MachineClock(TimeZoneInfo machine, DateTime utcNow) =>
        ServerClock.FixedOffset((int)machine.GetUtcOffset(DateTime.SpecifyKind(utcNow, DateTimeKind.Utc)).TotalMinutes);

    /// <summary>The connected (selected) server's clock. Setting <c>null</c> installs UTC.</summary>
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

    /// <summary>
    /// Converts a server DateTime to local time.
    /// Use this when displaying server timestamps to the user in the UI.
    /// </summary>
    private static DateTime ToLocalTime(DateTime serverTime, ServerClock clock)
    {
        /* Convert server time to UTC, then to local */
        var utcTime = DateTime.SpecifyKind(clock.ToUtc(serverTime), DateTimeKind.Utc);
        return utcTime.ToLocalTime();
    }

    /// <summary>
    /// The current display mode preference. Read from App settings at startup.
    /// </summary>
    public static TimeDisplayMode CurrentDisplayMode
    {
        get => _currentDisplayMode;
        set
        {
            if (_currentDisplayMode == value) return;
            _currentDisplayMode = value;
            DisplayModeChanged?.Invoke(null, EventArgs.Empty);
        }
    }

    private static TimeDisplayMode _currentDisplayMode = TimeDisplayMode.ServerTime;

    /// <summary>
    /// Raised after <see cref="CurrentDisplayMode"/> changes, on the thread that set it. A grid whose rows word their own times
    /// (computed text with no change notification) listens and refreshes, so its cells follow the setting at once.
    /// </summary>
    public static event EventHandler? DisplayModeChanged;

    /// <summary>
    /// Converts a server DateTime for display based on the selected display mode.
    /// </summary>
    public static DateTime ConvertForDisplay(DateTime serverTime, TimeDisplayMode mode) =>
        ConvertForDisplay(serverTime, mode, _serverClock);

    /// <summary>
    /// <see cref="ConvertForDisplay(DateTime, TimeDisplayMode)"/> for an explicit server clock: the pure core a test drives
    /// without touching the process-wide clock. Server mode is the value itself, the other two go through
    /// <see cref="ServerClock.ToUtc"/>, which never throws on a skipped or repeated hour.
    /// </summary>
    public static DateTime ConvertForDisplay(DateTime serverTime, TimeDisplayMode mode, ServerClock clock) => mode switch
    {
        TimeDisplayMode.LocalTime => ToLocalTime(serverTime, clock),
        TimeDisplayMode.UTC => clock.ToUtc(serverTime),
        _ => serverTime
    };

    /// <summary>
    /// The zone the process-wide display mode shows times in (#5562): UTC, this machine's zone, or the active server's clock.
    /// The History tabs and FinOps pickers read typed times and calendar periods in it. The Viewer's twin is
    /// <c>ViewerTimeHelper.CurrentDisplayZone</c>.
    /// </summary>
    internal static TimeZoneInfo CurrentDisplayZone => DisplayZoneFor(CurrentDisplayMode, _serverClock);

    /// <summary>
    /// The zone a time is shown in for <paramref name="mode"/> (#4766): UTC, this machine's zone, or the server's own clock
    /// (<paramref name="clock"/>). Pure, so a caller holding its own server's clock names it instead of reading the active
    /// one. <c>DisplayZone.ToDisplay</c> turns a naive-UTC instant into the wall clock of the zone this returns.
    /// </summary>
    internal static TimeZoneInfo DisplayZoneFor(TimeDisplayMode mode, ServerClock clock) => mode switch
    {
        TimeDisplayMode.UTC => TimeZoneInfo.Utc,
        TimeDisplayMode.LocalTime => TimeZoneInfo.Local,
        _ => clock.AsTimeZone()
    };

    /// <summary>
    /// The clock one server's rows show on (#4766): its collected clock, else the open tab's, else this machine's offset now.
    /// Never UTC, so it agrees with other lists in Server mode (MCP tools keep a UTC fallback). Never the active tab's clock
    /// for another server's row: the time would be off by an hour or more.
    /// </summary>
    internal static ServerClock ClockForServer(ServerClock? collected, ServerClock? openTabClock) =>
        ClockForServer(collected, openTabClock, TimeZoneInfo.Local, DateTime.UtcNow);

    /// <inheritdoc cref="ClockForServer(ServerClock?, ServerClock?)"/>
    /// <param name="machine">This machine's zone; a test names one instead of depending on the zone it runs in.</param>
    /// <param name="utcNow">The instant the machine's offset is read at.</param>
    internal static ServerClock ClockForServer(
        ServerClock? collected, ServerClock? openTabClock, TimeZoneInfo machine, DateTime utcNow) =>
        collected ?? openTabClock ?? MachineClock(machine, utcNow);

    /// <summary>
    /// Short zone label for the instant <paramref name="naiveUtc"/> in <paramref name="mode"/> (#4766): "UTC", this machine's
    /// zone name, or the server's offset such as "UTC-04:00". Takes the instant because both change across daylight saving.
    /// Twin of the Darling viewer's <c>ViewerTimeHelper.GetTimezoneLabel</c>.
    /// </summary>
    public static string GetTimezoneLabel(TimeDisplayMode mode, ServerClock clock, DateTime naiveUtc) => mode switch
    {
        TimeDisplayMode.LocalTime => LocalZoneName(naiveUtc),
        TimeDisplayMode.UTC => "UTC",
        _ => OffsetLabel(clock.OffsetMinutesAt(naiveUtc))
    };

    /// <summary>
    /// <paramref name="text"/>, a time worded on <paramref name="clock"/>, with that clock's offset at
    /// <paramref name="naiveUtc"/> after it in Server Time, "09:30 (UTC-08:00)", because a list shows several servers each on
    /// its own clock. UTC and Local Time carry none. A time in the repeated hour after a fall-back already ends with its
    /// offset and is left as it is.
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

    /// <summary>
    /// Formats a naive-UTC timestamp in the display mode's zone (#4766) in one conversion, since going through the server's
    /// wall clock loses which occurrence of a repeated hour it was. A repeated-hour time carries its UTC offset
    /// (<see cref="FormatInstant"/>). Use <see cref="FormatServerClock"/> for a value already on the server's clock.
    /// </summary>
    public static string FormatServerTime(DateTime utcTime, string format = "yyyy-MM-dd HH:mm:ss")
        => FormatInstant(utcTime, DisplayZoneFor(CurrentDisplayMode, _serverClock), format);

    /// <inheritdoc cref="FormatServerTime(DateTime, string)"/>
    public static string FormatServerTime(DateTime? utcTime, string format = "yyyy-MM-dd HH:mm:ss")
        => utcTime.HasValue ? FormatServerTime(utcTime.Value, format) : "";

    /// <summary>
    /// The instant <paramref name="utcTime"/> (naive UTC) as <paramref name="format"/> applied to its wall clock in
    /// <paramref name="zone"/> (#4766), then <see cref="DisplayZone.AmbiguousOffsetSuffix"/> when that wall time happens
    /// twice there. The format uses the current culture, as the grids do, while the invariant-culture
    /// <see cref="DisplayZone.Format"/> is for chart and window text. The one place a grid's time text takes the suffix.
    /// </summary>
    internal static string FormatInstant(DateTime utcTime, TimeZoneInfo zone, string format)
    {
        var text = DisplayZone.ToDisplay(utcTime, zone).ToString(format);
        var suffix = DisplayZone.AmbiguousOffsetSuffix(utcTime, zone);
        return suffix is null ? text : text + " " + suffix;
    }

    /// <summary>
    /// Formats a timestamp that is already the server's wall clock: the <c>sys.dm_exec_*</c> family, blocked-process report
    /// transaction and batch attributes, <c>query_snapshots.tran_start_time</c>, ADR cleaner times and msdb Agent's
    /// <c>start_execution_date</c>. <c>plan_correction</c> stamps are UTC and take <see cref="FormatServerTime"/>.
    ///
    /// <para>This is <see cref="ConvertForDisplay"/> of the value as it stands. <see cref="FormatServerTime"/> would apply
    /// the offset a second time and skew it. Darling's <c>ViewerDataService.FormatServerClock</c> has the same input
    /// contract but converts through <c>ServerClock.ToUtc</c> first.</para>
    /// </summary>
    public static string FormatServerClock(DateTime serverLocal, string format = "yyyy-MM-dd HH:mm:ss")
        => ConvertForDisplay(serverLocal, CurrentDisplayMode).ToString(format);

    /// <inheritdoc cref="FormatServerClock(DateTime, string)"/>
    public static string FormatServerClock(DateTime? serverLocal, string format = "yyyy-MM-dd HH:mm:ss")
        => serverLocal.HasValue ? ConvertForDisplay(serverLocal.Value, CurrentDisplayMode).ToString(format) : "";

    /// <summary>
    /// <see cref="FormatServerClock(DateTime?, string)"/> on an explicit server clock (#4766), for a row that knows which
    /// server it came from, so a window left open while another server's tab is selected still words the value on its own
    /// server's clock in UTC and Local modes. Server mode shows the value as it stands.
    /// </summary>
    public static string FormatServerClock(DateTime? serverLocal, ServerClock clock, string format = "yyyy-MM-dd HH:mm:ss")
        => serverLocal.HasValue ? ConvertForDisplay(serverLocal.Value, CurrentDisplayMode, clock).ToString(format) : "";
}
