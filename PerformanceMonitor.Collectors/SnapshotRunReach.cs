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
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// What the run behind one stored query snapshot did not read on a server that is read database by database (#13682, #13703): it can stop
/// for time (<paramref name="Stop"/>), and databases can fail (<paramref name="Failed"/> of <paramref name="Attempted"/>).
/// <paramref name="FailedNames"/> are the failed databases the note names for certain, so it can hold fewer than failed.
/// </summary>
public sealed record SnapshotRunReach((int Reached, int Total)? Stop, int Failed, int Attempted, IReadOnlyList<string> FailedNames)
{
    /// <summary>The reach a run's collection_log note tells, null when the note says nothing was left out.</summary>
    public static SnapshotRunReach? Parse(string? note)
    {
        var stop = PassBudget.ReadStopNote(note);
        if (!PartialDatabaseFailureNote.TryParse(note, out var failed, out var attempted))
        {
            return stop is null ? null : new SnapshotRunReach(stop, 0, 0, []);
        }

        /* A database name that holds the note's own separator reads as several names, so another count than the writer's proves none of them. */
        var names = PartialDatabaseFailureNote.NamedDatabases(note);
        return new SnapshotRunReach(stop, failed, attempted, names.Count == Math.Min(failed, EnumeratedCollectorDriver.MaxNamedFailedDatabases) ? names : []);
    }

    /// <summary>The databases of <paramref name="picked"/> that the note names as failed.</summary>
    public IReadOnlyList<string> NotRead(IReadOnlyList<string> picked) =>
        picked.Where(name => FailedNames.Contains(name, StringComparer.OrdinalIgnoreCase)).ToList();

    /// <summary>
    /// How many databases failed, as text, when that can matter to <paramref name="picked"/> (empty = every database): null when none failed,
    /// or when every failed one is named and so each picked one is known.
    /// </summary>
    public string? FailedCountText(IReadOnlyList<string> picked) =>
        Failed > 0 && (picked.Count == 0 || (FailedNames.Count < Failed && NotRead(picked).Count < picked.Count))
            ? string.Create(CultureInfo.InvariantCulture, $"{Failed:N0} of {Attempted:N0} databases could not be read")
            : null;

    /// <summary>How far a run that stopped for time came, as text, else null.</summary>
    public string? StopText =>
        Stop is { } at ? string.Create(CultureInfo.InvariantCulture, $"its run reached {at.Reached:N0} of {at.Total:N0} databases") : null;

    /// <summary>What is missing for <paramref name="picked"/> (empty = every database), without a full stop. Null when nothing is.</summary>
    public string? MissingText(IReadOnlyList<string> picked)
    {
        var notRead = NotRead(picked);
        var parts = new[]
        {
            notRead.Count == 0 ? null : $"{string.Join(", ", notRead)} {(notRead.Count == 1 ? "was" : "were")} not read",
            FailedCountText(picked),
            StopText,
        }.OfType<string>().ToList();
        return parts.Count == 0 ? null : string.Join(", ", parts);
    }
}
