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
/// #7706: the one sentence for a database this server holds only as an availability group secondary copy and that has no
/// PVS row in the snapshot, so the Version Store grid does not look as if it forgot the database. One copy for the MCP tool
/// (<c>secondary_replica_note</c> on <c>get_pvs_stats</c>) and the desktop grid strip, in Darling and in Lite. It sits beside
/// <see cref="AgReplicaScope"/> because that class decides the set of secondary databases.
/// <para>#13738: a distributed availability group's forwarder reports PRIMARY, so <see cref="AgReplicaScope"/> leaves its databases out.
/// Each app reads them from the newest <c>dag_link_states</c> snapshot (its own link row has the role SECONDARY) and passes them here.</para>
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
    /// The sentence for the secondary databases that have no row in <paramref name="rowDatabases"/> and are among the databases the
    /// caller chose. <paramref name="chosenNames"/> null or empty means every database; <paramref name="excludedNames"/> are left out
    /// whatever was chosen. A name is matched exactly, as <see cref="AgReplicaScope"/> does. Null when none.
    /// <paramref name="forwarderDatabases"/> are the copies a distributed group's forwarder holds: they get a sentence of their own, because
    /// the server that has their version store is the global primary, not this group's primary.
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
    /// #13738: what the <c>empty</c> reply says after "No PVS rows for ...", for <paramref name="chosenNames"/> of which none has a row in the
    /// snapshot. A name in <paramref name="listed"/> (the newest list of databases) or in <paramref name="copies"/> (this server's secondary
    /// copies) exists, so its sentence gives the reason that is known and only a name in neither is questioned.
    /// </summary>
    public static string EmptyReason(IReadOnlyList<string> chosenNames, IReadOnlyList<PvsListedDatabase> listed, IReadOnlyCollection<string> copies)
    {
        var known = chosenNames.Where(n => copies.Contains(n, StringComparer.Ordinal) || listed.Any(l => string.Equals(l.DatabaseName, n, StringComparison.Ordinal))).ToList();
        if (known.Count == 0)
        {
            return $"Check the database {(chosenNames.Count == 1 ? "name" : "names")}: the filter matches exactly, and a database with no row at that "
                + "snapshot looks identical to one that does not exist.";
        }

        if (chosenNames.Count > 1)
        {
            var unknown = chosenNames.Except(known, StringComparer.Ordinal).ToList();
            return "SQL Server returned no version store row in that snapshot for " + string.Join(", ", known.Select(n => $"'{n}'")) + "."
                + (unknown.Count == 0 ? "" : $" Check the database {(unknown.Count == 1 ? "name" : "names")} {string.Join(", ", unknown.Select(n => $"'{n}'"))}: "
                    + "the filter matches exactly, and the newest list of databases does not have " + (unknown.Count == 1 ? "it." : "them."));
        }

        if (copies.Contains(known[0], StringComparer.Ordinal))
        {
            return "This server holds a secondary copy of the database, and SQL Server returned no version store row for it here.";
        }

        var row = listed.First(l => string.Equals(l.DatabaseName, known[0], StringComparison.Ordinal));
        return string.Create(System.Globalization.CultureInfo.InvariantCulture, $"The database is on this server's list of databases captured at {row.CaptureTime:o}")
            + (row.IsAdrOn == false
                ? ", with accelerated database recovery off, so it normally has no persistent version store. SQL Server returned no version store row for it in that snapshot."
                : ". SQL Server returned no version store row for it in that snapshot.");
    }
}

/// <summary>#13738: one chosen database as the newest <c>database_config</c> capture has it. <paramref name="IsAdrOn"/> is null when the capture does not say.</summary>
public sealed record PvsListedDatabase(string DatabaseName, bool? IsAdrOn, DateTime CaptureTime);
