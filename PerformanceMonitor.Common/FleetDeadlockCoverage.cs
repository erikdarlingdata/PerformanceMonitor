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
/// Whether one server's deadlock count read a deadlock source at all, and when it did not, which cause (#3017). Serialized as
/// its string name (the fleet DTOs' <c>JsonStringEnumConverter</c>), so a reordering never moves an ordinal under a consumer.
///
/// <para>Two covered arms and two uncovered ones. The covered pair is split because the engines count with different
/// instruments (#3539): a SQL Server's count is deadlock graphs captured by an extended event, a PostgreSQL target's is
/// <c>pg_stat_database.deadlocks</c> differenced over the window. The uncovered pair is split because they take opposite
/// actions.</para>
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
/// The denominator beside <c>total_deadlocks</c> (#3017): how many of the fleet's servers the total read a deadlock source for,
/// how many of those came from the PostgreSQL server counter rather than deadlock graphs (#3539), and for the rest, which of
/// the two uncovered causes it was.
///
/// <para>A server whose collector is stopped or permission-denied contributes zero, the same as a genuinely quiet server, so the
/// bare number cannot say whether the fleet is covered. This follows <c>get_pg_blocking</c>'s <c>captures_total</c> beside
/// <c>captures_with_blocking</c> and #1852's <c>target_has_user_databases</c>: a count, a denominator, named causes and a
/// note, and deliberately not a new band, since a quiet fully covered SQL Server fleet is healthy.</para>
///
/// <para>It sits in Common because two assemblies that do not reference each other compute the same fleet total from
/// <c>v_deadlocks</c> and <c>pg_database_stats</c>: the service's <c>get_fleet_overview</c> / <c>/api/fleet</c> reader and the
/// WPF viewer's Overview roll-up (#3029). The buckets, the enum and <see cref="ClassifyDeadlockSource"/> live once so a new
/// cause gets one decision. Each surface keeps its own prose: the <see cref="Note"/> below names JSON fields and MCP tools for
/// an API consumer, which a desktop tile cannot use.</para>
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
    /// The sentence that keeps the two figures from being read as one measurement.
    ///
    /// <para><c>total_deadlocks</c> is counted between the caller's <c>window_start</c> and <c>window_end</c> (one hour by
    /// default). Coverage is banded over the fixed trailing seven days of collection health, because whether a reader works is a
    /// durable fact and the banding thresholds are defined in days. The note names each window against its figure and says
    /// coverage makes no claim about the caller's window.</para>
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
    /// Whether one server's deadlock count, and so the fleet total, read a deadlock source, through which instrument, and when it
    /// did not, which of the two causes (#3017, #3539). They take opposite actions: a collector to look at for one not being
    /// invoked, a grant for one that was refused.
    ///
    /// <para>The band is the engine's deadlock-source collector's (#3539): <c>deadlocks</c> for SQL Server,
    /// <c>pg_database_stats</c> for a PostgreSQL target, chosen by the caller. Silent and denied mean the same on both engines. Only
    /// the covered arm splits, into <see cref="FleetDeadlockSource.Read"/> and <see cref="FleetDeadlockSource.PostgresTarget"/>.</para>
    ///
    /// <para>A null band is uncovered: the collector left no row in the health window, and defaulting an absent band to "read" would
    /// make the coverage figure untrustworthy. It is folded in with STOPPED and NEVER_RUN because all three take the same action.</para>
    ///
    /// <para>FAILING, STALE and WARNING count as read. Those collectors succeeded on some cycles, so their rows are in the total.
    /// <c>servers_with_collection_failures</c>, each card's <c>failed_collector_count</c> and its <c>deadlock_collector_band</c>
    /// show a degraded collector.</para>
    /// </summary>
    /// <param name="isPostgres">Whether the store says this target is PostgreSQL, which selects the covered arm.</param>
    /// <param name="deadlockCollectorBand">The 7-day band of the engine's deadlock-source collector
    /// (<c>deadlocks</c> or <c>pg_database_stats</c>), or null when it left no row in the health window.</param>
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
