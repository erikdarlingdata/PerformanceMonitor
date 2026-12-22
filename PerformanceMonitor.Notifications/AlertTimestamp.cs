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
/// The only server-local to UTC conversion for alert bodies, and the only two timestamp renderings. Every stamp names its frame, because a
/// body
/// is split, filtered and re-read downstream, so a frame declared once at the top is lost.
/// <para>UTC, because <c>alert_time</c> and the engine's own instants are UTC.</para>
/// <para>With no measured <c>utc_offset_minutes</c> for the server, an instant renders with <see cref="UnknownOffsetMarker"/>, never
/// <see cref="UtcMarker"/>. Do not <c>COALESCE</c> the offset to 0 here: the notification is the reader's only copy.</para>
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
    /// A monitored server's wall-clock instant as naive UTC, given its offset (<c>DATEDIFF(MINUTE, GETUTCDATE(), GETDATE())</c>, negative
    /// west of
    /// UTC). Null when the offset is null or the shift leaves <see cref="DateTime"/>'s range (a <see cref="DateTime.MinValue"/> sentinel).
    /// <para>The range is checked rather than caught: the sum cannot overflow <see cref="long"/>.</para>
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
