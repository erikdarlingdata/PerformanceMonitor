/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The predicate of a read that takes whole periods (hours or days) from a summary table: one half-open range per unbroken run of periods.
/// A list (<c>= ANY</c>) can be read one heap page after the other, and ranges keep the bitmap read that fetches ahead (#14229).
/// </summary>
public static class PeriodRuns
{
    /// <summary>The most runs written as ranges. More of them are read as the list.</summary>
    internal const int MaxRuns = 8;

    /// <summary>The predicate on <paramref name="column"/> for <paramref name="periods"/>, whose values <see cref="Values"/> gives for the
    /// <c>timestamp[]</c> parameter <paramref name="parameter"/>. The bounds are elements of the array, so the text holds no value.</summary>
    public static string Predicate(string column, int parameter, IReadOnlyCollection<DateTime> periods, TimeSpan length)
    {
        var array = $"${parameter}::timestamp[]";
        var runs = Runs(periods, length);
        return runs.Count is 0 or > MaxRuns
            ? $"{column} = ANY({array})"
            : "(" + string.Join(" OR ", Enumerable.Range(0, runs.Count).Select(i =>
                $"{column} >= ({array})[{(2 * i) + 1}] AND {column} < ({array})[{(2 * i) + 2}]")) + ")";
    }

    /// <summary>The parameter's values: each run's start and its exclusive end, or the periods where <see cref="Predicate"/> is the list.</summary>
    public static DateTime[] Values(IReadOnlyCollection<DateTime> periods, TimeSpan length)
    {
        var runs = Runs(periods, length);
        return runs.Count is 0 or > MaxRuns
            ? [.. periods.Select(Unspecified)]
            : [.. runs.SelectMany(run => new[] { run.Start, run.End })];
    }

    private static List<(DateTime Start, DateTime End)> Runs(IReadOnlyCollection<DateTime> periods, TimeSpan length)
    {
        ArgumentNullException.ThrowIfNull(periods);
        var runs = new List<(DateTime Start, DateTime End)>();
        foreach (var period in periods.Select(Unspecified).Distinct().Order())
        {
            if (runs.Count > 0 && runs[^1].End == period)
            {
                runs[^1] = (runs[^1].Start, period + length);
            }
            else
            {
                runs.Add((period, period + length));
            }
        }

        return runs;
    }

    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
}
