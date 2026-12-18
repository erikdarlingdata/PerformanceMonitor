/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>What one sequence's headroom reads as: <see cref="PgSequenceHeadroom.Evaluate"/> over one stored row.</summary>
/// <param name="Status"><c>ok</c> (a figure follows), <c>not_readable</c> (the monitoring role cannot read the last value),
/// <c>cycling</c> (the sequence wraps, so it never runs out) or <c>unbounded</c> (a zero increment).</param>
/// <param name="LimitedBy"><c>sequence</c> or <c>column</c>: whose end the values run out at, the sequence's own maximum or the owning column's type.</param>
public sealed record PgSequenceHeadroomResult(
    string Status,
    double? PercentUsed,
    decimal? ValuesRemaining,
    string? LimitedBy,
    string? Band,
    string? BandReason,
    double? RatePerDay,
    double? DaysToExhaustion);

/// <summary>
/// #12052: the headroom of a PostgreSQL sequence and of the key column it feeds. Pure, so the read and its tests say the same figures.
/// Percent is of the values from the start to the end the increment moves toward, where the end is the sequence's own bound or the owning column's type
/// bound, whichever is nearer: an <c>int4</c> key ends at 2,147,483,647 whatever its sequence allows. The start is the sequence's minimum
/// (ascending) or maximum (descending), because the stored row carries bounds and not the START value.
/// </summary>
public static class PgSequenceHeadroom
{
    public const string BandOk = "ok";
    public const string BandWarning = "warning";
    public const string BandCritical = "critical";

    /// <summary>Percent used from which a sequence is a warning, and from which it is critical (the issue's 85 and 95).</summary>
    public const double WarningPercent = 85;
    public const double CriticalPercent = 95;

    /// <summary>Days to exhaustion under which a sequence is a warning, and under which it is critical (the identity capacity grades).</summary>
    public const double WarningDays = 30;
    public const double CriticalDays = 7;

    /// <summary>The smallest span between two samples a rate is taken over, so two reads minutes apart never project.</summary>
    private static readonly TimeSpan MinRateSpan = TimeSpan.FromHours(12);

    /// <summary>The inclusive range of a column type as <c>format_type</c> prints it, or null for a type with no fixed limit here (numeric, or anything else).</summary>
    public static (long Min, long Max)? ColumnTypeRange(string? columnType) => columnType switch
    {
        "smallint" => (short.MinValue, short.MaxValue),
        "integer" => (int.MinValue, int.MaxValue),
        "bigint" => (long.MinValue, long.MaxValue),
        _ => null,
    };

    public static int Rank(string? band) => band switch { BandCritical => 2, BandWarning => 1, _ => 0 };

    public static PgSequenceHeadroomResult Evaluate(
        long? lastValue, long? minValue, long? maxValue, long? incrementBy, bool? cycle, bool? readable, string? columnType,
        long? firstValue, DateTime? firstAt, DateTime capturedAt)
    {
        if (cycle == true) return new("cycling", null, null, null, null, null, null, null);
        if (readable == false) return new("not_readable", null, null, null, null, null, null, null);
        if (minValue is not { } min || maxValue is not { } max || incrementBy is not { } inc || inc == 0)
            return new("unbounded", null, null, null, null, null, null, null);

        var ascending = inc > 0;
        var limitedBy = "sequence";
        decimal start = ascending ? min : max;
        decimal end = ascending ? max : min;
        if (ColumnTypeRange(columnType) is { } range)
        {
            if (ascending && range.Max < max) { end = range.Max; limitedBy = "column"; }
            else if (!ascending && range.Min > min) { end = range.Min; limitedBy = "column"; }
        }

        var span = Math.Abs(end - start);
        if (span == 0) return new("unbounded", null, null, null, null, null, null, null);

        /* A sequence nobody has drawn from has used nothing: its next value is the start. */
        decimal at0 = lastValue is { } last ? last : start;
        var used = Math.Abs(at0 - start);
        var distance = Math.Max(0, Math.Abs(end - at0));
        var percent = Math.Min(100d, Math.Max(0d, (double)(used / span * 100m)));
        var remaining = Math.Floor(distance / Math.Abs((decimal)inc));

        double? rate = null;
        double? days = null;
        if (lastValue is { } now && firstValue is { } before && firstAt is { } at && capturedAt - at >= MinRateSpan)
        {
            var moved = ascending ? (decimal)now - before : (decimal)before - now;
            if (moved > 0)
            {
                rate = (double)moved / (capturedAt - at).TotalDays;
                days = (double)distance / rate;
            }
        }

        string? band = BandOk;
        string? reason = null;
        if (percent >= CriticalPercent) { band = BandCritical; reason = "percent"; }
        else if (percent >= WarningPercent) { band = BandWarning; reason = "percent"; }
        if (days is { } d)
        {
            if (d < CriticalDays && Rank(BandCritical) > Rank(band)) { band = BandCritical; reason = "days"; }
            else if (d < WarningDays && Rank(BandWarning) > Rank(band)) { band = BandWarning; reason = "days"; }
        }

        return new("ok", percent, remaining, limitedBy, band, reason, rate, days);
    }
}
