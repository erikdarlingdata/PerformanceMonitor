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

namespace PerformanceMonitor.Common;

/// <summary>
/// #7706: what <c>get_pvs_stats</c> and the version store grids of both apps say about a database with no PVS row in the snapshot.
/// #13738: a distributed group's forwarder reports PRIMARY and is not in <see cref="AgReplicaScope"/>, so its databases come separately.
/// </summary>
public static class PvsSecondaryNote
{
    /// <summary>The JSON key the note travels under on <c>get_pvs_stats</c>, on its rows reply and on its empty reply.</summary>
    public const string Key = "secondary_replica_note";

    /// <summary>
    /// The instant the replica roles are judged at: the snapshot's time, so an hours-old snapshot is judged against the roles
    /// it was taken under. <paramref name="snapshotUtc"/> is the newest row's collection time, or null for an empty reply,
    /// which is judged now.
    /// </summary>
    public static DateTime ScopeTimeUtc(DateTime? snapshotUtc) =>
        snapshotUtc is { } snapshot ? DateTime.SpecifyKind(snapshot, DateTimeKind.Utc) : DateTime.UtcNow;

    /// <summary>
    /// The sentence for the secondary copies among the chosen databases with no row, null when none. Names match exactly. A forwarder's copies
    /// (<paramref name="forwarderDatabases"/>) get their own sentence: their version store is on the global primary.
    /// </summary>
    public static string? WithoutRow(
        IEnumerable<string> secondaryDatabases,
        IEnumerable<string> rowDatabases,
        IReadOnlyList<string>? chosenNames = null,
        IReadOnlyList<string>? excludedNames = null,
        IEnumerable<string>? forwarderDatabases = null)
    {
        var secondary = new HashSet<string>(secondaryDatabases, StringComparer.Ordinal);
        var withRow = new HashSet<string>(rowDatabases, StringComparer.Ordinal);
        bool Missing(string d) => !withRow.Contains(d)
            && (chosenNames is not { Count: > 0 } || chosenNames.Contains(d, StringComparer.Ordinal))
            && (excludedNames is null || !excludedNames.Contains(d, StringComparer.Ordinal));
        var plain = SecondarySentence(secondary.Count(Missing));
        var forwarder = ForwarderSentence((forwarderDatabases ?? []).Distinct(StringComparer.Ordinal).Count(d => !secondary.Contains(d) && Missing(d)));
        return plain is null ? forwarder : forwarder is null ? plain : plain + " " + forwarder;
    }

    private static string? SecondarySentence(int count) => count switch
    {
        0 => null,
        1 => "1 database has no row here: this server holds a secondary copy of it in an availability group. Check the primary replica for its persistent version store.",
        _ => string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"{count} databases have no row here: this server holds a secondary copy of them in an availability group. Check the primary replica for their persistent version store."),
    };

    private static string? ForwarderSentence(int count) => count switch
    {
        0 => null,
        1 => "1 database has no row here: this server holds a secondary copy of it in a distributed availability group. Check the global primary for its persistent version store.",
        _ => string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"{count} databases have no row here: this server holds a secondary copy of them in a distributed availability group. Check the global primary for their persistent version store."),
    };

    /// <summary>
    /// #13738: what the <c>empty</c> reply says after "No PVS rows for ...". Only a name that is in none of <paramref name="listed"/>,
    /// <paramref name="copies"/> and <paramref name="notCollected"/> (names on the exclusion list, when the caller knows it) is questioned.
    /// </summary>
    public static string EmptyReason(
        IReadOnlyList<string> chosenNames, IReadOnlyList<PvsListedDatabase> listed, IReadOnlyCollection<string> copies,
        IReadOnlyCollection<string>? notCollected = null)
    {
        const string NoRowLooksMissing = "the filter matches exactly, and a database with no row at that snapshot looks identical to one that does not exist.";
        bool IsCopy(string n) => copies.Contains(n, StringComparer.Ordinal);
        bool IsNotCollected(string n) => notCollected?.Contains(n, StringComparer.Ordinal) == true;
        PvsListedDatabase? Listed(string n) => listed.FirstOrDefault(l => string.Equals(l.DatabaseName, n, StringComparison.Ordinal));

        var known = chosenNames.Where(n => IsNotCollected(n) || IsCopy(n) || Listed(n) is not null).ToList();
        if (known.Count == 0)
        {
            return $"Check the database {(chosenNames.Count == 1 ? "name" : "names")}: {NoRowLooksMissing}";
        }

        if (chosenNames.Count > 1)
        {
            var unknown = chosenNames.Except(known, StringComparer.Ordinal).ToList();
            var reason = $"That snapshot has no version store row for {Quoted(known)}.";
            if (unknown.Count == 0) return reason;

            /* An empty list can be a list that was not read, so only a list with a row says that a name is not on it. */
            return reason + $" Check the database {(unknown.Count == 1 ? "name" : "names")} {Quoted(unknown)}: "
                + (listed.Count == 0
                    ? NoRowLooksMissing
                    : string.Create(System.Globalization.CultureInfo.InvariantCulture,
                        $"the filter matches exactly, and the list of databases captured at {listed[0].CaptureTime:o} does not have {(unknown.Count == 1 ? "it" : "them")}."));
        }

        if (IsNotCollected(known[0]))
        {
            return "This server's list of excluded databases covers that name, so no version store row is collected for it.";
        }

        if (IsCopy(known[0]))
        {
            return "This server holds a secondary copy of the database, and that snapshot has no version store row for it.";
        }

        /* The recovery setting is a fact, not the reason: databases with it off can have a row. A state other than ONLINE is told alone. */
        var row = Listed(known[0])!;
        var fact = row.StateDesc is { Length: > 0 } state && !string.Equals(state, "ONLINE", StringComparison.OrdinalIgnoreCase)
            ? $", in the state {state}"
            : row.IsAdrOn == false ? ", and accelerated database recovery is off for it" : "";
        return string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"The database is on this server's list of databases captured at {row.CaptureTime:o}{fact}. The version store snapshot has no row for it.");
    }

    private static string Quoted(IEnumerable<string> names) => string.Join(", ", names.Select(n => $"'{n}'"));
}
