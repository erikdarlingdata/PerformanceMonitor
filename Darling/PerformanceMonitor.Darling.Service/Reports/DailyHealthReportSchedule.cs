/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Service.Reports;

/// <summary>
/// When the Daily Health Report (#7041) is due, as pure arithmetic over a UTC instant. It is due at the first check at or after
/// <see cref="SendAt"/> on the local day in <see cref="Zone"/>, and the delivered-today stamp stops a second one. A send time in a
/// spring-forward gap is due where the gap ends. One in a fall-back repeat is due at its first occurrence and stays due through the
/// second pass (#7201).
/// </summary>
public readonly record struct DailyHealthReportSchedule(bool Enabled, TimeOnly SendAt, TimeZoneInfo Zone, string Title)
{
    /// <summary>The local wall-clock time in the report's zone for a UTC instant.</summary>
    public DateTime LocalNow(DateTime nowUtc) =>
        TimeZoneInfo.ConvertTimeFromUtc(DateTime.SpecifyKind(nowUtc, DateTimeKind.Utc), Zone);

    /// <summary>True when the report is enabled and today's period end (<see cref="SendAt"/> on the local date) has passed.</summary>
    public bool IsDue(DateTime nowUtc) => Enabled && DailyHealthReportPeriod.EndUtcFor(LocalDate(nowUtc), SendAt, Zone) <= nowUtc;

    /// <summary>The local calendar date an instant belongs to, the key the delivered-today gate compares.</summary>
    public DateOnly LocalDate(DateTime utc) => DateOnly.FromDateTime(LocalNow(utc));

    /// <summary>
    /// The UTC instant of the most recent <see cref="SendAt"/> at or before <paramref name="nowUtc"/>, which ends the 24-hour
    /// period the report covers. A send time in a spring-forward gap ends where the gap ends, the same instant
    /// <see cref="IsDue"/> turns true (#7201).
    /// </summary>
    public DateTime MostRecentSendAtUtc(DateTime nowUtc) =>
        DailyHealthReportPeriod.EndUtcFor(DailyHealthReportPeriod.LatestEndedDate(nowUtc, SendAt, Zone), SendAt, Zone);
}
