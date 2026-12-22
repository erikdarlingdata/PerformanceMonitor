/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text;
using System.Text.Json.Serialization;

namespace PerformanceMonitor.Common;

/// <summary>
/// Whether one server's deadlock count read a deadlock source, and if not, why (#3017). Serialized by name, so reordering
/// moves no ordinal. Covered is split by instrument (#3539): extended-event graphs on SQL Server,
/// <c>pg_stat_database.deadlocks</c> differenced on PostgreSQL. Uncovered is split because the two need opposite actions.
/// </summary>
public enum FleetDeadlockSource
{
    /// <summary>The <c>deadlocks</c> collector read this server over the health window, so this server's
    /// deadlocks — however many that is, including none — are in the total. Its band may still be FAILING,
    /// STALE or WARNING: those collectors succeeded on some cycles, and their rows are in the total.</summary>
    Read,

    /// <summary>A PostgreSQL target whose deadlocks are in the total, counted from <c>pg_stat_database.deadlocks</c> (#3539): the
    /// <c>pg_database_stats</c> per-database series, differenced between samples, clamped at zero across a statistics reset and
    /// summed across the cluster's databases. Covered, and bucketed apart from <see cref="Read"/> only because the instrument
    /// differs: a graph capture can miss an event the server still counted, and a counter difference has no graph to show
    /// (<c>get_pg_deadlocks</c> has those, from the server log). <see cref="FleetDeadlockCoverage.ServersRead"/> counts them.</summary>
    PostgresTarget,

    /// <summary>The engine's deadlock-source collector is not being invoked: STOPPED, NEVER_RUN, or no row in the health window.
    /// Silence, not failure, since a collector that runs and errors every cycle bands FAILING and counts as covered. Check
    /// <c>get_collection_health</c>. The collector is <c>deadlocks</c> on SQL Server and <c>pg_database_stats</c> on PostgreSQL
    /// (#3539).</summary>
    CollectorSilent,

    /// <summary>Every one of the engine's deadlock-source collector's attempts was refused for permissions
    /// (NO_PERMISSIONS). The one cause a grant fixes, which is why it is not folded in with
    /// <see cref="CollectorSilent"/> despite both meaning nothing was read.</summary>
    CollectorDenied,
}

/// <summary>
/// The denominator beside <c>total_deadlocks</c> (#3017): servers the total read a deadlock source for, how many through the
/// PostgreSQL counter (#3539), and why the rest were not. A stopped or denied collector contributes zero like a quiet server,
/// so the bare number cannot say the fleet is covered. Deliberately not a new band.
/// <para>In Common because the service's fleet reader and the viewer's Overview (#3029) compute the same total. Each keeps its
/// own prose, since <see cref="Note"/> names JSON fields and MCP tools.</para>
/// </summary>
public sealed class FleetDeadlockCoverage
{
    /// <summary>Servers the total read a deadlock source for: the numerator of the coverage, not a count of servers that had
    /// deadlocks. Both covered arms count, so <see cref="PostgresServers"/> is a subset of this figure (#3539).</summary>
    [JsonPropertyName("servers_read")] public int ServersRead { get; init; }

    /// <summary>Enabled servers in the fleet — the same population as
    /// <c>total_servers</c>, repeated here so the denominator travels with its
    /// numerator and a consumer reading only this object is never one field short of the ratio.</summary>
    [JsonPropertyName("servers_total")] public int ServersTotal { get; init; }

    /// <summary>Of <see cref="ServersRead"/>, how many are PostgreSQL targets counted from <c>pg_stat_database.deadlocks</c> rather
    /// than captured graphs (#3539), kept because the instruments differ (see <see cref="FleetDeadlockSource.PostgresTarget"/>).
    /// A consumer summing the counts to the total sums three: read, silent, denied.</summary>
    [JsonPropertyName("postgres_servers")] public int PostgresServers { get; init; }

    /// <summary>Uncovered because the engine's deadlock-source collector (<c>deadlocks</c> or
    /// <c>pg_database_stats</c>) is not being invoked (STOPPED, NEVER_RUN, or no row in the health window) —
    /// check the collector.</summary>
    [JsonPropertyName("servers_collector_silent")] public int ServersCollectorSilent { get; init; }

    /// <summary>Uncovered because every one of the engine's deadlock-source collector's attempts was refused
    /// for permissions — these need a grant.</summary>
    [JsonPropertyName("servers_collector_denied")] public int ServersCollectorDenied { get; init; }

    /// <summary>
    /// Keeps the two figures from reading as one measurement: <c>total_deadlocks</c> counts the caller's window, coverage bands
    /// collection health over a fixed trailing window and claims nothing about the caller's.
    /// </summary>
    public const string WindowNote =
        "Coverage bands each server's deadlock reader over the fixed trailing seven days of collection "
        + "health - whether the reader works at all, which is a durable fact - while total_deadlocks counts "
        + "only between window_start and window_end. The two windows differ deliberately, and this coverage "
        + "figure therefore makes no claim about what was read inside window_start..window_end.";

    /// <summary>How the PostgreSQL arm was counted, appended after its count. Not a "what to do" — these
    /// servers are in the total — but a reader is owed the instrument, because a counter difference and a
    /// graph capture are not the same measurement and <c>get_pg_deadlocks</c> is where the graphs
    /// are.</summary>
    public const string PostgresCause =
        "of those are PostgreSQL targets counted from the server's own pg_stat_database.deadlocks counter "
        + "(differenced per database over the window) rather than from captured deadlock graphs; "
        + "get_pg_deadlocks serves the graphs.";

    /// <summary>What to do about the silent arm, appended after its count.</summary>
    public const string CollectorSilentCause =
        "have no current deadlock collection - the collector has stopped being invoked, or has never run; "
        + "check it with get_collection_health.";

    /// <summary>What to do about the denied arm, appended after its count.</summary>
    public const string CollectorDeniedCause =
        "had every deadlock-collector attempt refused for permissions - those need a grant.";

    /// <summary>
    /// The coverage in a sentence, with <see cref="WindowNote"/> and only the causes that apply. Derived, not assigned, so the
    /// numbers and the sentence cannot disagree.
    /// </summary>
    [JsonPropertyName("note")]
    public string Note
    {
        get
        {
            var note = new StringBuilder();

            note.Append("total_deadlocks read a deadlock source for ")
                .Append(ServersRead)
                .Append(" of ")
                .Append(ServersTotal)
                .Append(" enabled servers. ")
                .Append(WindowNote);

            if (PostgresServers > 0)
            {
                note.Append(' ').Append(PostgresServers).Append(' ').Append(PostgresCause);
            }

            if (ServersCollectorSilent > 0)
            {
                note.Append(' ').Append(ServersCollectorSilent).Append(' ').Append(CollectorSilentCause);
            }

            if (ServersCollectorDenied > 0)
            {
                note.Append(' ').Append(ServersCollectorDenied).Append(' ').Append(CollectorDeniedCause);
            }

            return note.ToString();
        }
    }

    /// <summary>
    /// Whether one server's deadlock count read a deadlock source, by which instrument, and if not, which cause (#3017, #3539):
    /// not invoked (look at the collector) or refused (a grant). The band is <c>deadlocks</c> for SQL Server,
    /// <c>pg_database_stats</c> for PostgreSQL.
    /// <para>A null band is uncovered, never defaulted to read. FAILING, STALE and WARNING count as read because their rows are
    /// in the total.</para>
    /// </summary>
    /// <param name="isPostgres">Whether the store says this target is PostgreSQL, which selects the covered arm.</param>
    /// <param name="deadlockCollectorBand">The band of the engine's deadlock-source collector, or null when it left no row
    /// in the health window.</param>
    public static FleetDeadlockSource ClassifyDeadlockSource(bool isPostgres, string? deadlockCollectorBand)
    {
        /* Tested ahead of the general set below rather than as part of it: NO_PERMISSIONS is IN
           NothingReadBands, so asking the set first would swallow the one cause with a different fix. */
        if (string.Equals(deadlockCollectorBand, CollectorHealthClassifier.NoPermissions, StringComparison.Ordinal))
        {
            return FleetDeadlockSource.CollectorDenied;
        }

        if (deadlockCollectorBand is null || CollectorHealthClassifier.ReadNothing(deadlockCollectorBand))
        {
            return FleetDeadlockSource.CollectorSilent;
        }

        return isPostgres ? FleetDeadlockSource.PostgresTarget : FleetDeadlockSource.Read;
    }

    /// <summary>Whether a source arm means the server's deadlocks are in the total (#3539), the one predicate both roll-ups reduce
    /// <see cref="ServersRead"/> with. An enum value a later build adds is not covered, the default that cannot inflate the
    /// figure.</summary>
    public static bool IsCovered(FleetDeadlockSource source) =>
        source is FleetDeadlockSource.Read or FleetDeadlockSource.PostgresTarget;
}
