/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The write chain: <c>PG_CHECKPOINT_PRESSURE</c> → <c>CONFIG_PG_MAX_WAL_SIZE</c>, plus <c>IO:WALSync</c> and
/// <c>LWLock:WALWrite</c> waits into the same chain. The WAL-volume leading edge is not an edge here (see the member
/// summary).
/// </summary>
public sealed partial class PgTargetRelationshipGraph
{
    /// <summary>
    /// Every predicate asks whether the destination FIRED (<c>BaseSeverity &gt; 0</c>), so an amplifier cannot open an edge
    /// it would then corroborate. The bars live in <c>PgTargetScorer.Write.cs</c>.
    ///
    /// <para>On Aurora neither <c>PG_CHECKPOINT_PRESSURE</c> nor <c>CONFIG_PG_MAX_WAL_SIZE</c> can fire (both are
    /// <c>not_applicable</c>, base 0, #3691), so the predicate is false there. The scorer holds that gate.</para>
    ///
    /// <para>No <c>PG_WAL_VOLUME_SHIFT → PG_CHECKPOINT_PRESSURE</c> edge: the shift is a context fact at base 0 (graded only
    /// through <c>ANOMALY_PG_WAL_VOLUME</c>), and a base-0 fact can neither root a story nor be walked to. Keying the
    /// edge on the anomaly would root the story on the anomaly, cap it at the 1.49 tuning-class ceiling however hard
    /// the pressure paged, and flip the root key between passes. The relationship lives in
    /// <c>PgTargetFactKeys.AnomalyToFamilies</c> (the fold onto the checkpoint incident) and the trigger amplifier in
    /// <c>PgTargetScorer.Write.cs</c>.</para>
    /// </summary>
    private partial void BuildWriteEdges()
    {
        AddEdge(PgTargetFactKeys.CheckpointPressure, PgTargetFactKeys.ConfigMaxWalSize, "checkpoint_pressure",
            "max_wal_size at the shipped default: the ceiling the requested checkpoints are hitting was never sized",
            facts => facts.TryGetValue(PgTargetFactKeys.ConfigMaxWalSize, out var knob) && knob.BaseSeverity > 0);

        /* Lane 5's wait edges into this chain (#3542 step 5). The WAL waits are the SYMPTOM a backend feels of
           the pressure above: IO:WALSync is fsync on the segment, LWLock:WALWrite is the queue behind the WAL
           writer, and both inflate with the full-page images every forced checkpoint re-arms — so a fired WAL
           wait leads to PG_CHECKPOINT_PRESSURE, which leads to the ceiling: IO:WALSync → PG_CHECKPOINT_PRESSURE
           → CONFIG_PG_MAX_WAL_SIZE. The IO and LWLock ROLLUPS have no edge here: a rollup scores 0 whenever its
           named standout fired (PgTargetScorer.Waits.cs — one wait is graded once), so the standout is the
           root and the rollup never competes with it. The edges run symptom → cause only: when the pressure
           OUTRANKS the wait (a near-total requested share amplified by its knob), the pressure roots first,
           walks to the knob, and the wait roots a one-fact story whose advice names the co-fire — accepted
           and pinned, because a reverse pressure → wait edge would make the walk prefer the higher-severity
           wait over the knob and leave the knob to root a third card. Predicates read the destination's verdict
           (BaseSeverity > 0 — a PostgreSQL wait fact scores 0 below its concerning bar, so "fired" means "a
           finding"); the bars are PgTargetScorer.Waits.cs's with their lineage. */
        AddEdge(PgTargetFactKeys.WaitKey("IO", "WALSync"), PgTargetFactKeys.CheckpointPressure, "checkpoint_pressure",
            "Requested checkpoints dominate: the full-page images forced checkpoints re-arm are the WAL these fsyncs are waiting on",
            facts => facts.TryGetValue(PgTargetFactKeys.CheckpointPressure, out var pressure) && pressure.BaseSeverity > 0);
        AddEdge(PgTargetFactKeys.WaitKey("LWLock", "WALWrite"), PgTargetFactKeys.CheckpointPressure, "checkpoint_pressure",
            "Requested checkpoints dominate: WAL volume is forcing checkpoints, and every commit is queued behind the same WAL",
            facts => facts.TryGetValue(PgTargetFactKeys.CheckpointPressure, out var pressure) && pressure.BaseSeverity > 0);
    }
}
