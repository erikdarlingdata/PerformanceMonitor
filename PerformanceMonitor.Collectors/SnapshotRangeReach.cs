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
using System.Text.Json;
using System.Text.Json.Nodes;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// What the query snapshot runs of a time range did not read on a server that is read database by database (#13720).
/// </summary>
/// <param name="EveryRunMissed">Each run names every picked database as failed. Never true when no database is picked.</param>
/// <param name="Text">What the runs left out, as a sentence, or null when they left nothing out.</param>
public sealed record SnapshotRangeReach(bool EveryRunMissed, string? Text)
{
    private const int MaxNamed = 3;

    /// <summary>Nothing is known to be missing.</summary>
    public static SnapshotRangeReach Complete { get; } = new(false, null);

    /// <summary>
    /// get_active_queries' answer for a range with no row to show: <c>unavailable</c> when no run read the picked databases, else
    /// <c>empty</c>. <paramref name="hints"/> keeps its keys and gains <c>snapshot_incomplete</c>.
    /// </summary>
    public string EmptyAnswer(string message, object? hints = null)
    {
        if (Text is null) return McpHelpers.Status("empty", message, hints);

        var all = hints is null ? new JsonObject() : JsonSerializer.SerializeToNode(hints, McpHelpers.JsonOptions)!.AsObject();
        all["snapshot_incomplete"] = Text;
        return EveryRunMissed
            ? McpHelpers.Status("unavailable", $"{Text} {message}", all)
            : McpHelpers.Status("empty", $"{message} {Text}", all);
    }

    /// <summary>
    /// What an empty grid or strip over the range says. <paramref name="note"/> is why the range is no all-clear, or null, and
    /// <paramref name="ownText"/> is the surface's own sentence.
    /// </summary>
    public string EmptyText(string? note, string ownText) =>
        Text is null ? note ?? ownText : EveryRunMissed ? Text : $"{note ?? ownText} {Text}";

    /// <summary>
    /// The reach of the runs in <paramref name="notes"/>, each distinct collection_log note with its number of runs, for the
    /// <paramref name="picked"/> databases (empty = every database).
    /// </summary>
    public static SnapshotRangeReach Of(IEnumerable<(string? Note, long Runs)> notes, IReadOnlyList<string> picked)
    {
        ArgumentNullException.ThrowIfNull(notes);
        ArgumentNullException.ThrowIfNull(picked);

        var names = picked.Distinct(StringComparer.OrdinalIgnoreCase).ToList();
        var missedBy = new Dictionary<string, long>(StringComparer.OrdinalIgnoreCase);
        long total = 0, missedAll = 0, unnamed = 0;
        foreach (var (note, runs) in notes)
        {
            total += runs;
            if (SnapshotRunReach.Parse(note) is not { } reach) continue;

            var notRead = reach.NotRead(names);
            foreach (var name in notRead) missedBy[name] = missedBy.GetValueOrDefault(name) + runs;
            if (names.Count > 0 && notRead.Count == names.Count) missedAll += runs;
            if (notRead.Count == 0 && reach.MissingText(names) is not null) unnamed += runs;
        }

        var of = string.Create(CultureInfo.InvariantCulture, $"of {total:N0} {(total == 1 ? "snapshot" : "snapshots")} of this range");
        var sentences = new List<string>();
        if (missedBy.Count > 0)
        {
            var parts = missedBy.OrderByDescending(m => m.Value).ThenBy(m => m.Key, StringComparer.OrdinalIgnoreCase).Take(MaxNamed)
                .Select((m, i) => string.Create(CultureInfo.InvariantCulture, $"{m.Key} {(i == 0 ? "was not read " : "")}in {m.Value:N0}")).ToList();
            if (missedBy.Count > MaxNamed) parts.Add(string.Create(CultureInfo.InvariantCulture, $"{missedBy.Count - MaxNamed:N0} more of the chosen databases in some"));
            sentences.Add($"{string.Join(", ", parts)} {of}.");
        }

        if (unnamed > 0) sentences.Add(string.Create(CultureInfo.InvariantCulture, $"{unnamed:N0} {of} did not read every database."));
        return sentences.Count == 0 ? Complete : new(total > 0 && missedAll == total, string.Join(" ", sentences));
    }
}
