/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// The alert body's clock-frame primitive: the one conversion from a monitored server's wall clock to UTC, and
/// the only two renderings a timestamp may reach an alert body in. Both name the frame the value is in.
/// <para>
/// Every stamp carries a marker because an alert body is not delivered whole: <c>PerEventNotification.Split</c>
/// emits one message per incident, <see cref="IncidentDeliveryFilter"/> narrows copies, each channel re-sections
/// <see cref="AlertContext.Details"/>, and the flattened text is re-read by the MCP alert reader, the triage
/// page, the Viewer's detail pane and <c>AlertMuteContext.PopulateFromDetailText</c>. A frame declared once at
/// the top survives none of that.
/// </para>
/// <para>
/// UTC, because <c>alert_time</c> and every instant the engine produces itself ("Incident Since", the analysis
/// "Window") are UTC. Mixing in a server wall clock on a fleet reporting -240 makes a two-minute-old failure
/// read as four hours old. Converting makes the reader's arithmetic right without knowing where the server is.
/// </para>
/// <para>
/// The second rendering exists because a server-local instant converts only with that server's measured UTC
/// offset, and a server monitored for less than one <c>server_properties</c> cycle, or a store with snapshots
/// that predate the column, has none. An unconvertible instant renders with
/// <see cref="UnknownOffsetMarker"/> rather than acquiring a <see cref="UtcMarker"/> it has not earned. The
/// store-side de-skews take <c>COALESCE(utc_offset_minutes, 0)</c>, which is fine for a grid the reader can
/// cross-check but not for a notification that is the reader's only copy.
/// </para>
/// </summary>
public static class AlertTimestamp
{
    /// <summary>
    /// The instant format every alert-body timestamp shares, frame marker excluded. Second resolution:
    /// these are read by someone deciding whether something has just happened.
    /// </summary>
    public const string Format = "yyyy-MM-dd HH:mm:ss";

    /// <summary>Declares a rendered instant as naive UTC — the alert's own frame.</summary>
    public const string UtcMarker = "Z";

    /// <summary>
    /// Declares a rendered instant as the monitored server's own wall clock, unconverted because no UTC offset is
    /// available for that server. Says why it is not UTC, so a reader who cannot look the offset up still knows.
    /// </summary>
    public const string UnknownOffsetMarker = " (server clock, UTC offset not collected)";

    /// <summary>
    /// Converts an instant on a monitored server's wall clock to naive UTC, given that server's collected offset
    /// (<c>DATEDIFF(MINUTE, GETUTCDATE(), GETDATE())</c>, negative west of UTC). Null when
    /// <paramref name="utcOffsetMinutes"/> is null, and null when the shift would leave <see cref="DateTime"/>'s
    /// range, as a sentinel such as <see cref="DateTime.MinValue"/> does. One null outcome for "cannot be stated
    /// in UTC", which <see cref="ForServerInstant"/> renders honestly.
    /// <para>The bound is checked rather than an overflow caught: an <see cref="int"/> offset shifts at most ~1.3e18
    /// ticks, and the sum with a tick count of at most ~3.2e18 stays inside <see cref="long"/>.</para>
    /// </summary>
    public static DateTime? ToUtc(DateTime serverLocal, int? utcOffsetMinutes)
    {
        if (utcOffsetMinutes is not int offset)
        {
            return null;
        }

        long ticks = serverLocal.Ticks - ((long)offset * TimeSpan.TicksPerMinute);
        if (ticks < DateTime.MinValue.Ticks || ticks > DateTime.MaxValue.Ticks)
        {
            return null;
        }

        return new DateTime(ticks, serverLocal.Kind);
    }

    /// <summary>Renders a naive-UTC instant with the UTC marker.</summary>
    public static string Utc(DateTime utc) =>
        utc.ToString(Format, CultureInfo.InvariantCulture) + UtcMarker;

    /// <summary>
    /// Renders an instant in the monitored server's own clock, marked as unconverted. Only for when the offset
    /// needed to reach UTC is unavailable.
    /// </summary>
    public static string ServerClockUnconverted(DateTime serverLocal) =>
        serverLocal.ToString(Format, CultureInfo.InvariantCulture) + UnknownOffsetMarker;

    /// <summary>
    /// The rendering a server-sourced instant takes: UTC when the conversion succeeded, otherwise the marked
    /// server-clock rendering. One call, so a caller cannot reach the fallback without its marker.
    /// </summary>
    public static string ForServerInstant(DateTime serverLocal, int? utcOffsetMinutes)
    {
        var utc = ToUtc(serverLocal, utcOffsetMinutes);
        return utc.HasValue ? Utc(utc.Value) : ServerClockUnconverted(serverLocal);
    }
}
