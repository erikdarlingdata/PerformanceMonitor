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

/// <summary>#13735: what every index usage and index cleanup surface says about a database that is a readable secondary here.</summary>
public static class ReadableSecondaryIndexUsage
{
    /// <summary>The one sentence, the same words in both apps, the web page and the MCP replies.</summary>
    public const string Note =
        "Index usage for a database that is a readable secondary here counts only this replica's reads, "
        + "so check the primary before you disable or drop an index.";

    /// <summary>How long after its last secondary moment a database's counters do not yet stand for a primary's reads (#13760).</summary>
    public const int RecentDays = 14;

    /// <summary>The sentence for a database that is primary here and was a secondary copy in the last <see cref="RecentDays"/> days (#13760).</summary>
    public const string RecentNote =
        "Index usage for a database that was a secondary copy here in the last 14 days does not yet hold enough of the primary's reads, "
        + "so wait before you disable or drop an index.";

    /// <summary>The sentence when the role could not be read (#13879).</summary>
    public const string NotKnownNote =
        "Whether a database here is a readable secondary could not be read, so its index usage may leave out another replica's reads. "
        + "Check the other replicas before you disable or drop an index.";

    /// <summary>The reply member that carries <see cref="Note"/>, <see cref="RecentNote"/>, both, or <see cref="NotKnownNote"/>. A reply without such a database has no such member.</summary>
    public const string NoteKey = "readable_secondary_note";

    /// <summary>The sentence of each kind that is present, joined with a space, or null.</summary>
    public static string? NoteOf(bool secondary, bool recentSecondary) =>
        secondary && recentSecondary ? Note + " " + RecentNote
        : secondary ? Note
        : recentSecondary ? RecentNote
        : null;

    /// <summary>Whether a last secondary moment is less than <see cref="RecentDays"/> days before the time the counters were read.</summary>
    public static bool IsRecent(DateTime lastSecondaryUtc, DateTime takenUtc) => lastSecondaryUtc > takenUtc.AddDays(-RecentDays);

    /// <summary>
    /// Whether an index row of <paramref name="database"/> holds a secondary copy's reads: the roles now or at the index snapshot say so,
    /// or, where the group rows do not answer, the server's Query Store does.
    /// </summary>
    /// <param name="atSnapshot">The roles at the time of the index snapshot, null for a live read.</param>
    /// <param name="queryStoreSaysSecondary">The answer of the Query Store tools' readable-secondary test for the server.</param>
    public static bool IsSecondaryCopy(string database, LocalReplicaRoles now, LocalReplicaRoles? atSnapshot, bool queryStoreSaysSecondary = false) =>
        now.IsSecondaryCopy(database)
        || atSnapshot?.IsSecondaryCopy(database) == true
        || (queryStoreSaysSecondary && !now.GroupsAnswer(database));

    /// <summary>What Lite adds to <see cref="Note"/> where the summary rows of sp_IndexCleanup are on screen.</summary>
    public const string ProcedureTotalsNote =
        "The summary's removable indexes and saved space still include them, as sp_IndexCleanup counted them.";
}

/// <summary>The databases asked about whose index usage is a secondary copy's (<paramref name="Now"/>), and those that were one until
/// shortly before their counters were read (<paramref name="Recent"/>, #13760). No name is in both.</summary>
public sealed record SecondaryCopies(IReadOnlySet<string> Now, IReadOnlySet<string> Recent)
{
    public static SecondaryCopies None { get; } = new(new HashSet<string>(StringComparer.Ordinal), new HashSet<string>(StringComparer.Ordinal));

    /// <summary>The role could not be read: every database asked about gets <see cref="ReadableSecondaryIndexUsage.NotKnownNote"/>. Only for reads
    /// that show the sentence beside the rows. A read that decides on a script from the two sets must fail instead.</summary>
    public static SecondaryCopies NotKnown { get; } = None with { RoleKnown = false };

    /// <summary>False when the role could not be read. Both sets are empty then, which does not mean that no database is a secondary copy.</summary>
    public bool RoleKnown { get; private init; } = true;

    /// <summary>Sorts the databases asked about. A last secondary moment without a database is every database's.</summary>
    /// <param name="asked">Each database, the time its counters were read, and whether <see cref="ReadableSecondaryIndexUsage.IsSecondaryCopy"/> holds.</param>
    /// <param name="lastSecondary">The last secondary moments, more than one per database allowed.</param>
    public static SecondaryCopies Of(
        IEnumerable<(string Database, DateTime TakenUtc, bool IsSecondary)> asked, IReadOnlyList<(string? Database, DateTime LastUtc)> lastSecondary)
    {
        var now = new HashSet<string>(StringComparer.Ordinal);
        var recent = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (database, takenUtc, isSecondary) in asked)
        {
            if (isSecondary)
            {
                now.Add(database);
            }
            else if (lastSecondary.Any(l => (l.Database is null || l.Database == database) && ReadableSecondaryIndexUsage.IsRecent(l.LastUtc, takenUtc)))
            {
                recent.Add(database);
            }
        }

        recent.ExceptWith(now);
        return new SecondaryCopies(now, recent);
    }

    /// <summary>The sentence for one database, or null.</summary>
    public string? NoteOf(string? database) => NoteFor([database]);

    /// <summary>The sentences for the databases of one reply, or null.</summary>
    public string? NoteFor(IEnumerable<string?> names)
    {
        var asked = names.OfType<string>().ToList();
        if (!RoleKnown)
        {
            return asked.Count == 0 ? null : ReadableSecondaryIndexUsage.NotKnownNote;
        }

        return ReadableSecondaryIndexUsage.NoteOf(asked.Any(Now.Contains), asked.Any(Recent.Contains));
    }
}
