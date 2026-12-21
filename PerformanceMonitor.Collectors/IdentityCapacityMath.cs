/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Numerics;

namespace PerformanceMonitor.Collectors;

/// <summary>How full one identity column is.</summary>
/// <param name="Used">Values issued so far, counting the seed. 0 for a column with no row inserted yet.</param>
/// <param name="Total">Values the column can issue from its seed to the end its increment moves toward.</param>
/// <param name="Remaining"><c>Total - Used</c>: inserts left before an arithmetic overflow.</param>
/// <param name="PercentUsed"><c>Used / Total * 100</c>, 0 to 100, to four decimals.</param>
public readonly record struct IdentityCapacity(BigInteger Used, BigInteger Total, BigInteger Remaining, double PercentUsed);

/// <summary>The graded band of one column and the bar that set it (#8818).</summary>
/// <param name="Band">ok, warning or critical.</param>
/// <param name="Reason">"percent" or "days", the grade that set the band. Null when the band is ok.</param>
public readonly record struct IdentityBand(string Band, string? Reason);

/// <summary>
/// How fast a column is filling, from two stored samples of its last value: <see cref="StepsPerDay"/> identity values
/// issued per day (one step is one increment, the unit of <see cref="IdentityCapacity.Remaining"/>) and
/// <see cref="DaysLeft"/>, the days until the values left are issued at that rate. 0 when the column is full.
/// </summary>
public readonly record struct IdentityExhaustion(double StepsPerDay, double DaysLeft);

/// <summary>
/// The identity capacity arithmetic for #6875 (<c>identity_capacity</c>), pure so the collector's filter and the
/// readers share one definition.
///
/// <para>A column issues values from its seed toward the end its increment moves to: the type's maximum for a positive
/// increment, its minimum for a negative one. An <c>int</c> seeded at 1 has 2,147,483,647 values, one seeded at
/// -2,147,483,648 has 4,294,967,296, and a <c>smallint</c> counting down from -1 has 32,768. The percent is against
/// that and not the whole type range.</para>
///
/// <para><c>last_value</c> is NULL until the first insert: nothing is used, whatever the seed.</para>
///
/// <para><c>tinyint</c> is 0 to 255, <c>smallint</c>, <c>int</c> and <c>bigint</c> are their signed ranges, and
/// <c>decimal(p,0)</c> and <c>numeric(p,0)</c> are -(10^p - 1) to 10^p - 1. Any other type returns null.</para>
/// </summary>
public static class IdentityCapacityMath
{
    /// <summary>A column is kept only when more than this percent of it is used.</summary>
    public const double MinimumPercentKept = 10.0;

    /// <summary>The percent used at which a column reads as warning (the default the alert uses, #6875).</summary>
    public const double WarningPercent = 70.0;

    /// <summary>The percent used at which a column reads as critical (the default the alert uses, #6875).</summary>
    public const double CriticalPercent = 90.0;

    /// <summary>Band word under <see cref="WarningPercent"/>.</summary>
    public const string BandOk = "ok";

    /// <summary>Band word from <see cref="WarningPercent"/> up to <see cref="CriticalPercent"/>.</summary>
    public const string BandWarning = "warning";

    /// <summary>Band word from <see cref="CriticalPercent"/> up.</summary>
    public const string BandCritical = "critical";

    /// <summary>The band of a percent used: ok under 70, warning from 70, critical from 90.</summary>
    public static string Band(double percentUsed) => Band(percentUsed, WarningPercent, CriticalPercent);

    /// <summary>The band against bars other than the defaults: the Identity Capacity alert uses the bars that apply to a column's server and database (a threshold override). Critical from <paramref name="criticalPercent"/> up, warning from <paramref name="warningPercent"/>.</summary>
    public static string Band(double percentUsed, double warningPercent, double criticalPercent) =>
        percentUsed >= criticalPercent ? BandCritical : percentUsed >= warningPercent ? BandWarning : BandOk;

    /// <summary>The days left under which a column reads as warning (#8818). Fixed: the days bars are not settings.</summary>
    public const double WarningDays = 30.0;

    /// <summary>The days left under which a column reads as critical (#8818). Fixed: the days bars are not settings.</summary>
    public const double CriticalDays = 7.0;

    /// <summary><see cref="IdentityBand.Reason"/> when the percent used set the band.</summary>
    public const string ReasonPercent = "percent";

    /// <summary><see cref="IdentityBand.Reason"/> when the days left set the band.</summary>
    public const string ReasonDays = "days";

    /// <summary>
    /// The band of a column from both grades, the worse one winning (#8818): the percent used against
    /// <paramref name="warningPercent"/> and <paramref name="criticalPercent"/>, and the days left against
    /// <see cref="WarningDays"/> and <see cref="CriticalDays"/>. A column filling fast is near the end whatever its
    /// percent. A null <paramref name="daysLeft"/> (one sample, no movement, a reseed) grades the percent alone. The reason
    /// is "percent" or "days" (percent when both set the band), and null when the band is ok.
    /// </summary>
    public static IdentityBand Grade(double percentUsed, double? daysLeft, double warningPercent = WarningPercent, double criticalPercent = CriticalPercent)
    {
        var byPercent = Band(percentUsed, warningPercent, criticalPercent);
        var byDays = daysLeft is double days
            ? days < CriticalDays ? BandCritical : days < WarningDays ? BandWarning : BandOk
            : BandOk;

        if (Rank(byDays) > Rank(byPercent))
        {
            return new IdentityBand(byDays, ReasonDays);
        }

        return new IdentityBand(byPercent, byPercent == BandOk ? null : ReasonPercent);
    }

    /// <summary>How bad a band word is: ok 0, warning 1, critical 2. For comparing columns, never shown.</summary>
    public static int Rank(string? band) => band switch
    {
        BandCritical => 2,
        BandWarning => 1,
        _ => 0,
    };

    /// <summary>The most columns kept per database per pass.</summary>
    public const int MaxColumnsPerDatabase = 20;

    /// <summary>The smallest and largest value a column of this type can hold; false for a type with no capacity here.</summary>
    public static bool TryGetRange(string? dataType, int precision, out BigInteger minimum, out BigInteger maximum)
    {
        minimum = BigInteger.Zero;
        maximum = BigInteger.Zero;

        switch (dataType?.Trim().ToLowerInvariant())
        {
            case "tinyint":
                maximum = 255;
                return true;
            case "smallint":
                minimum = short.MinValue;
                maximum = short.MaxValue;
                return true;
            case "int":
                minimum = int.MinValue;
                maximum = int.MaxValue;
                return true;
            case "bigint":
                minimum = long.MinValue;
                maximum = long.MaxValue;
                return true;
            case "decimal":
            case "numeric":
                if (precision is < 1 or > 38)
                {
                    return false;
                }

                maximum = BigInteger.Pow(10, precision) - 1;
                minimum = -maximum;
                return true;
            default:
                return false;
        }
    }

    /// <summary>
    /// The capacity of one column, or null when the type has no capacity here or the increment is 0.
    /// A NULL <paramref name="lastValue"/> means nothing used. A value on the wrong side of the seed (a reseed backwards)
    /// counts as nothing used, and one past the end counts as full.
    /// </summary>
    public static IdentityCapacity? Calculate(string? dataType, int precision, BigInteger seed, BigInteger increment, BigInteger? lastValue)
    {
        if (increment.IsZero || !TryGetRange(dataType, precision, out var minimum, out var maximum))
        {
            return null;
        }

        var step = BigInteger.Abs(increment);
        var distanceToEnd = increment.Sign > 0 ? maximum - seed : seed - minimum;
        if (distanceToEnd.Sign < 0)
        {
            /* A seed outside the type's range: the engine does not allow it, so there is no capacity to report. */
            return null;
        }

        var total = (distanceToEnd / step) + 1;

        BigInteger used;
        if (lastValue is null)
        {
            used = BigInteger.Zero;
        }
        else
        {
            var distanceIssued = increment.Sign > 0 ? lastValue.Value - seed : seed - lastValue.Value;
            used = distanceIssued.Sign < 0 ? BigInteger.Zero : (distanceIssued / step) + 1;
            if (used > total)
            {
                used = total;
            }
        }

        /* Four decimals through integer division: exact for any magnitude, where a double division of two 10^38 values is not. */
        var percent = (double)(used * 1_000_000 / total) / 10_000d;
        return new IdentityCapacity(used, total, total - used, percent);
    }

    /// <summary>
    /// Days until the column is full, from two samples of <c>last_value</c> (#6875). The rate is the values issued per day
    /// toward the end the increment moves to, <c>(new - old) / |increment| / days</c>, and the days left are
    /// <see cref="IdentityCapacity.Remaining"/> at the newer sample over that rate. The arithmetic is integer
    /// (<see cref="BigInteger"/>, to the tick) until the final division, so a <c>decimal(38,0)</c> value is exact.
    ///
    /// <para>Null when there is nothing to divide: a missing sample, no time between samples, a value that did not move,
    /// one that moved away from the end (a reseed, or the other increment sign), or a type with no capacity.</para>
    /// </summary>
    public static IdentityExhaustion? EstimateExhaustion(
        string? dataType, int precision, BigInteger seed, BigInteger increment,
        BigInteger? oldValue, DateTime oldTime, BigInteger? newValue, DateTime newTime)
    {
        if (oldValue is null || newValue is null || newTime <= oldTime)
        {
            return null;
        }

        var steps = ((newValue.Value - oldValue.Value) * increment.Sign);
        if (steps.Sign <= 0 || increment.IsZero)
        {
            return null;
        }

        steps /= BigInteger.Abs(increment);
        if (steps.IsZero)
        {
            return null;
        }

        if (Calculate(dataType, precision, seed, increment, newValue) is not { } capacity)
        {
            return null;
        }

        var spanTicks = new BigInteger((newTime - oldTime).Ticks);
        var ticksPerDay = new BigInteger(TimeSpan.TicksPerDay);
        var stepsPerDay = (double)(steps * ticksPerDay) / (double)spanTicks;
        var ticksLeft = capacity.Remaining * spanTicks / steps;
        return new IdentityExhaustion(stepsPerDay, (double)ticksLeft / (double)ticksPerDay);
    }
}
