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
using System.Text.RegularExpressions;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// A wall-clock ceiling for a whole per-database pass, with rotation so the next pass resumes (#6875), since
/// <see cref="ICollectorSchemaInfo.PerItemWallClockBudget"/> leaves the sum unbounded.
/// <para>A collector declaring <see cref="ICollectorSchemaInfo.PassWallClockBudget"/> stops starting databases once it is
/// spent. Unreached ones write no "scanned, nothing found" marker, and the next pass starts after the last one started
/// (<see cref="ResumeOrder"/>) and wraps.</para>
/// <para>The check runs before a database starts, never inside: a started database and flush are never abandoned. At least
/// one always runs, so the rotation advances.</para>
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

    private static readonly Regex StopNoteCounts = new(
        @"pass budget \([0-9]+ s\) spent after ([0-9]+) of ([0-9,]+) databases?;", RegexOptions.CultureInvariant);

    /// <summary>
    /// The counts of a <see cref="StopNote"/> inside a run's collection_log note, which can hold other notes too (#13682). Null when
    /// the note has none.
    /// </summary>
    public static (int Reached, int Total)? ReadStopNote(string? note)
    {
        var match = StopNoteCounts.Match(note ?? "");
        return match.Success
            && int.TryParse(match.Groups[1].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var reached)
            && int.TryParse(match.Groups[2].Value, NumberStyles.AllowThousands, CultureInfo.InvariantCulture, out var total)
            ? (reached, total)
            : null;
    }
}
