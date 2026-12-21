/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The vacuum chain: <c>PG_WRAPAROUND_TREND</c>, <c>PG_AUTOVACUUM_BACKLOG</c> and <c>PG_XMIN_HOLD</c> as a MESH, with
/// <c>CONFIG_PG_AUTOVACUUM_OFF</c> and <c>CONFIG_PG_MAINT_WORK_MEM</c> as config leaves under the backlog.
///
/// <para>The mesh is declared in both directions because which of the three ranks highest after amplification is not
/// fixed. A one-directional chain would root at the wrong one, form a one-fact story and leave the others unreachable,
/// so one incident would become three cards. Edge descriptions name the hop's mechanism, not cause or effect.</para>
///
/// <para>No edge from <c>PG_XMIN_HOLD</c> to idle-in-transaction or slot xmin: the hold fact carries
/// <c>holder_source</c> metadata and the advice names the fix per source. The two <c>pg_config</c>-sourced leaves are
/// one-directional. <c>maintenance_work_mem</c> stays under the story threshold on its own base, and the backlog
/// co-fire amplifier (<c>PgTargetScorer.Vacuum.cs</c>) lifts it. The bars live in <see cref="PgTargetScorer"/>.</para>
///
/// <para><c>CONFIG_PG_AUTOVACUUM_DISABLED</c> (#3691) is the one config key here that can root (it is
/// <c>pg_vacuum</c>-sourced and sits at 0.9), so its edge with the backlog runs both ways. Both are gated on naming
/// the SAME table (database and <c>schema.table</c>), because the graph cannot assume the backlog read's ordering.
/// <c>CONFIG_PG_AUTOVACUUM_OFF</c> ↔ the disabled card runs both ways too: the server-wide setting subsumes every
/// per-table reloption.</para>
/// </summary>
public sealed partial class PgTargetRelationshipGraph
{
    private const string VacuumCategory = "vacuum_starvation";

    private partial void BuildVacuumEdges()
    {
        /* wraparound ↔ backlog: the forced freeze vacuum queues behind tables autovacuum is already losing. */
        AddEdge(PgTargetFactKeys.WraparoundTrend, PgTargetFactKeys.AutovacuumBacklog, VacuumCategory,
            "PG_AUTOVACUUM_BACKLOG fired: tables are persistently past their own trigger line, so the forced anti-wraparound vacuum queues behind work autovacuum is already losing",
            facts => Fired(facts, PgTargetFactKeys.AutovacuumBacklog));
        AddEdge(PgTargetFactKeys.AutovacuumBacklog, PgTargetFactKeys.WraparoundTrend, VacuumCategory,
            "PG_WRAPAROUND_TREND fired: the backlog is already showing as a freeze age at or past the engine's own line",
            facts => Fired(facts, PgTargetFactKeys.WraparoundTrend));

        /* backlog ↔ hold: dead tuples newer than the held horizon are unremovable, however often autovacuum runs. */
        AddEdge(PgTargetFactKeys.AutovacuumBacklog, PgTargetFactKeys.XminHold, VacuumCategory,
            "PG_XMIN_HOLD fired: dead tuples newer than the held horizon are unremovable, so the backlog cannot clear however often autovacuum runs",
            facts => Fired(facts, PgTargetFactKeys.XminHold));
        AddEdge(PgTargetFactKeys.XminHold, PgTargetFactKeys.AutovacuumBacklog, VacuumCategory,
            "PG_AUTOVACUUM_BACKLOG fired, the damage the hold is doing: tables past their line and staying there",
            facts => Fired(facts, PgTargetFactKeys.AutovacuumBacklog));

        /* wraparound ↔ hold: a held horizon stops freezing outright — VACUUM freezes only what is older than it. */
        AddEdge(PgTargetFactKeys.WraparoundTrend, PgTargetFactKeys.XminHold, VacuumCategory,
            "PG_XMIN_HOLD fired: a held horizon stops freezing outright, so the forced vacuum cannot advance relfrozenxid past the holder",
            facts => Fired(facts, PgTargetFactKeys.XminHold));
        AddEdge(PgTargetFactKeys.XminHold, PgTargetFactKeys.WraparoundTrend, VacuumCategory,
            "PG_WRAPAROUND_TREND fired: the held horizon is already showing as a freeze age autovacuum cannot bring down",
            facts => Fired(facts, PgTargetFactKeys.WraparoundTrend));

        /* config leaves under the backlog. */
        AddEdge(PgTargetFactKeys.AutovacuumBacklog, PgTargetFactKeys.ConfigAutovacuumOff, VacuumCategory,
            "CONFIG_PG_AUTOVACUUM_OFF: autovacuum is off server-wide; the backlog is by configuration",
            facts => Fired(facts, PgTargetFactKeys.ConfigAutovacuumOff));
        AddEdge(PgTargetFactKeys.AutovacuumBacklog, PgTargetFactKeys.ConfigMaintWorkMem, VacuumCategory,
            "CONFIG_PG_MAINT_WORK_MEM: the dead-tuple memory each autovacuum pass may use bounds how much of the backlog one run can clear",
            facts => Fired(facts, PgTargetFactKeys.ConfigMaintWorkMem));

        /* the per-table disable ↔ the backlog it causes (#3691 step 22): both directions, gated on the SAME table. */
        AddEdge(PgTargetFactKeys.AutovacuumBacklog, PgTargetFactKeys.ConfigAutovacuumDisabled, VacuumCategory,
            "CONFIG_PG_AUTOVACUUM_DISABLED: this table has autovacuum_enabled = off; the engine computed the line and was told not to act on it",
            facts => Fired(facts, PgTargetFactKeys.ConfigAutovacuumDisabled)
                && SameTable(facts, PgTargetFactKeys.AutovacuumBacklog, PgTargetFactKeys.ConfigAutovacuumDisabled));
        AddEdge(PgTargetFactKeys.ConfigAutovacuumDisabled, PgTargetFactKeys.AutovacuumBacklog, VacuumCategory,
            "PG_AUTOVACUUM_BACKLOG fired on the same table, the damage the reloption is doing: past its own line and staying there",
            facts => Fired(facts, PgTargetFactKeys.AutovacuumBacklog)
                && SameTable(facts, PgTargetFactKeys.AutovacuumBacklog, PgTargetFactKeys.ConfigAutovacuumDisabled));

        /* server-wide off ↔ per-table off: the launcher being off subsumes the reloption. */
        AddEdge(PgTargetFactKeys.ConfigAutovacuumOff, PgTargetFactKeys.ConfigAutovacuumDisabled, VacuumCategory,
            "CONFIG_PG_AUTOVACUUM_DISABLED: a table with its own reloption off, moot while the launcher is off server-wide; the server setting subsumes it",
            facts => Fired(facts, PgTargetFactKeys.ConfigAutovacuumDisabled));
        AddEdge(PgTargetFactKeys.ConfigAutovacuumDisabled, PgTargetFactKeys.ConfigAutovacuumOff, VacuumCategory,
            "CONFIG_PG_AUTOVACUUM_OFF fired: autovacuum is off server-wide as well, so re-enabling the table alone changes nothing until the launcher runs",
            facts => Fired(facts, PgTargetFactKeys.ConfigAutovacuumOff));

        /* #12132: the busy share against its own hour-of-week normal → the saturation it is the statistical reading of. */
        AddEdge(PgTargetFactKeys.MaintenanceShapeShift, PgTargetFactKeys.AutovacuumWorkersSaturated, VacuumCategory,
            "PG_AUTOVACUUM_WORKERS_SATURATED fired: the workers' busy share this window is unusual for this hour of the week, and the saturated run is the same shift measured by its length",
            facts => Fired(facts, PgTargetFactKeys.AutovacuumWorkersSaturated));
    }

    /// <summary>Whether the two facts name the SAME table — <see cref="Fact.DatabaseName"/> and
    /// <see cref="Fact.ObjectName"/> (<c>schema.table</c>) equal, ordinal, both present. Two facts about
    /// different tables share no edge: a disabled table and a backlog on an unrelated one are two findings.</summary>
    private static bool SameTable(IReadOnlyDictionary<string, Fact> facts, string keyA, string keyB) =>
        facts.TryGetValue(keyA, out var a) && facts.TryGetValue(keyB, out var b)
        && !string.IsNullOrEmpty(a.ObjectName)
        && string.Equals(a.ObjectName, b.ObjectName, StringComparison.Ordinal)
        && string.Equals(a.DatabaseName, b.DatabaseName, StringComparison.Ordinal);

    /// <summary>Whether <paramref name="key"/> is in the scored set with a positive severity — the one
    /// predicate shape this chain uses. (<see cref="RelationshipGraph"/>'s <c>HasFact</c> is private to it.)</summary>
    private static bool Fired(IReadOnlyDictionary<string, Fact> facts, string key) =>
        facts.TryGetValue(key, out var fact) && fact.Severity > 0;
}
