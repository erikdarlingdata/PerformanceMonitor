/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// A wall-clock ceiling for one whole per-database pass, and the rotation that lets the next pass pick up where this one
/// stopped (#6875).
///
/// <para><see cref="ICollectorSchemaInfo.PerItemWallClockBudget"/> bounds ONE database, which leaves the sum unbounded on a
/// server with hundreds. A collector that declares <see cref="ICollectorSchemaInfo.PassWallClockBudget"/> stops starting new
/// databases once the pass has spent it. Unreached databases are not read and write no "scanned, nothing found" marker. The
/// pass remembers the last database it started (<see cref="ResumeOrder"/> consumes it), so the next pass starts after it and
/// wraps.</para>
///
/// <para>The check runs BEFORE a database starts, never inside one: a started database finishes or fails on its own per-item
/// budget, and a started flush is never abandoned. At least one database always runs, so the rotation moves forward even when
/// the budget is smaller than one database's read.</para>
/// </summary>
public sealed class PassBudget
{
    private readonly TimeSpan? _budget;
    private readonly TimeProvider _clock;
    private readonly long _start;

    /// <param name="budget">Null (a collector that declares none) never spends.</param>
    /// <param name="clock">The clock the budget is measured on. Tests pass a fake that advances by hand.</param>
    public PassBudget(TimeSpan? budget, TimeProvider? clock = null)
    {
        _budget = budget;
        _clock = clock ?? TimeProvider.System;
        _start = _clock.GetTimestamp();
    }

    /// <summary>True once the pass has used its whole budget.</summary>
    public bool Spent => _budget is { } budget && _clock.GetElapsedTime(_start) >= budget;

    /// <summary>The ceiling in whole seconds, for the note.</summary>
    public int BudgetSeconds => (int)(_budget?.TotalSeconds ?? 0);

    /// <summary>
    /// The databases in the order this pass reads them: the sorted order, rotated to start at the first name after
    /// <paramref name="resumeAfter"/> (the last database the previous pass started) and wrapping. Null, or one past every name,
    /// starts at the first. Compared by ordinal value, not position, so a database dropped or added since moves the start by at
    /// most one place.
    /// </summary>
    public static List<string> ResumeOrder(IReadOnlyList<string> items, string? resumeAfter)
    {
        ArgumentNullException.ThrowIfNull(items);

        var sorted = new List<string>(items);
        sorted.Sort(StringComparer.Ordinal);
        if (resumeAfter is null)
        {
            return sorted;
        }

        var start = sorted.FindIndex(name => string.CompareOrdinal(name, resumeAfter) > 0);
        if (start <= 0)
        {
            return sorted;
        }

        var rotated = new List<string>(sorted.Count);
        rotated.AddRange(sorted.GetRange(start, sorted.Count - start));
        rotated.AddRange(sorted.GetRange(0, start));
        return rotated;
    }

    /// <summary>The collection_log note for a pass that stopped on its budget.</summary>
    public static string StopNote(int budgetSeconds, int reached, int total) =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"pass budget ({budgetSeconds} s) spent after {reached} of {CountText.Plural(total, "database")}; the rest were not read and have no marker, the next pass resumes after the last one read");
}
