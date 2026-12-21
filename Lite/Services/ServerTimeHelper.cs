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
/// Holds the connected server's clock so model display properties can convert UTC timestamps to server-local time without
/// per-instance wiring. Set by ServerTab on creation and on tab selection.
///
/// <para>The clock is a <see cref="ServerClock"/> (#4766): the server's time zone where collected
/// (<c>server_properties.time_zone_id</c>, SQL Server 2022 and later), else its fixed UTC offset, so a time across a
/// daylight-saving change matches the server's wall clock. The <c>int</c> offset overloads delegate to a fixed-offset clock
/// for a caller that names a server's offset itself.</para>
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
    /// The clock one server's rows are shown on (#4766), in trust order: the server's own collected clock
    /// (<paramref name="collected"/>), else the open tab's clock (<paramref name="openTabClock"/>, the fixed offset its connect
    /// probe read), else this machine's offset right now. The machine comes last, never UTC, so a server with no clock agrees
    /// with every other list in Server mode. The MCP tools keep their own UTC fallback
    /// (<c>McpServerLocalWindow.ClockForAsync</c>). Never the active tab's clock for another server's row: its zone would put
    /// the time off by an hour or more.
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
    /// A short label for the zone <paramref name="mode"/> shows the instant <paramref name="naiveUtc"/> in (#4766): "UTC",
    /// this machine's zone name at that instant (daylight name in summer, standard name in winter), or the server's UTC offset
    /// at that instant (for example "UTC-04:00" in July). It takes the converted instant because the offset and the zone
    /// name both change across a daylight-saving change. The twin of the Darling viewer's
    /// <c>ViewerTimeHelper.GetTimezoneLabel</c>. The clock is an argument, so a tab labels its text with its own clock.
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
    /// Formats a naive-UTC timestamp for display (#4766): one conversion from the instant to the wall clock of the selected
    /// display mode's zone on the active server's clock (<see cref="DisplayZoneFor"/>). Going through the server's wall clock
    /// first cannot say which occurrence of a repeated hour it was: 06:30Z on 2026-11-01 on a US Eastern server read 05:30 in
    /// UTC mode. A time in the repeated hour takes a space and its UTC offset (<see cref="FormatInstant"/>), for example
    /// "2026-11-01 01:30:00 -04:00". Use <see cref="FormatServerClock"/> for a value that is already the server's clock.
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
    /// Formats a timestamp that is already the monitored server's own wall clock: the <c>sys.dm_exec_*</c> family
    /// (<c>creation_time</c>, <c>cached_time</c>, <c>last_execution_time</c>), the blocked-process report's
    /// <c>*_last_tran_started</c> / <c>*_last_batch_*</c> attributes, <c>query_snapshots.tran_start_time</c>, the ADR cleaner
    /// times and msdb Agent's <c>start_execution_date</c>.
    ///
    /// <para><c>plan_correction</c>'s stamps are not in that list: <c>sys.dm_db_tuning_recommendations</c> reports them in
    /// UTC, so they take <see cref="FormatServerTime"/>. The frame is measured against the UTC <c>collection_time</c>.</para>
    ///
    /// <para>This is <see cref="ConvertForDisplay"/> of the value as it stands. <see cref="FormatServerTime"/> shifts an
    /// instant into the display zone, so applied to a server-frame value it skews it by the collected offset a second time
    /// (a -240 offset renders four hours early in every display mode).</para>
    ///
    /// <para>Darling's <c>ViewerDataService.FormatServerClock</c> mirrors this with the same input contract: its
    /// <c>ViewerTimeHelper.ConvertToDisplay</c> takes naive UTC, so it goes to UTC through <c>ServerClock.ToUtc</c> first.
    /// Either way there is one conversion through the server's clock, and both honour the display preference.</para>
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
