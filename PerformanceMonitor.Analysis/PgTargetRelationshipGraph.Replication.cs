/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The replication chain: <c>PG_SLOT_XMIN</c> ↔ <c>PG_XMIN_HOLD</c> (a mesh, so whichever roots first reaches the
/// other and the incident stays one card), <c>PG_REPLICATION_LAG</c> → <c>PG_SLOT_RETENTION</c> → <c>PG_SLOT_XMIN</c>,
/// and <c>ANOMALY_PG_REPLICATION_LAG</c> → <c>PG_REPLICATION_LAG</c>.
///
/// <para>No <c>PG_WAL_VOLUME_SHIFT</c> edge: that fact is context at base severity 0, and <c>InferenceEngine</c> walks
/// edges only from fired facts. The co-fire is an amplifier on the slot-retention fact
/// (<c>PgTargetScorer.Replication.cs</c>) reading <c>ANOMALY_PG_WAL_VOLUME</c>. The anomaly folds onto
/// <c>PG_CHECKPOINT_PRESSURE</c> (<c>PgTargetFactKeys.AnomalyToFamilies</c>) and <c>PgTargetWriteTests</c> pins that it
/// has no edges.</para>
///
/// <para>Predicates read the destination's <see cref="Fact.BaseSeverity"/>, never <see cref="Fact.Severity"/>, so an
/// amplifier cannot open the edge it would then corroborate. The bars live in <see cref="PgTargetScorer"/>.</para>
/// </summary>
public sealed partial class PgTargetRelationshipGraph
{
    private const string ReplicationCategory = "replication_risk";

    private partial void BuildReplicationEdges()
    {
        /* slot xmin ↔ xmin hold: one horizon, two reads of it (the slot's own row, the cluster's winning holder). */
        AddEdge(PgTargetFactKeys.SlotXmin, PgTargetFactKeys.XminHold, ReplicationCategory,
            "PG_XMIN_HOLD fired: the cluster's winning horizon holder is graded chronic; vacuum cannot advance past what this slot exports",
            facts => FiredBase(facts, PgTargetFactKeys.XminHold));
        AddEdge(PgTargetFactKeys.XminHold, PgTargetFactKeys.SlotXmin, ReplicationCategory,
            "PG_SLOT_XMIN fired: a replication slot's xmin or catalog_xmin is the horizon being held, read from the slot's own rows",
            facts => FiredBase(facts, PgTargetFactKeys.SlotXmin));

        /* lag → retention → slot xmin: the standby's unreplayed WAL is retained WAL; a retaining slot may also pin the horizon. */
        AddEdge(PgTargetFactKeys.ReplicationLag, PgTargetFactKeys.SlotRetention, ReplicationCategory,
            "PG_SLOT_RETENTION fired: the WAL this standby has not replayed is WAL its slot makes the primary keep; the lag is also a disk-fill path",
            facts => FiredBase(facts, PgTargetFactKeys.SlotRetention));
        AddEdge(PgTargetFactKeys.SlotRetention, PgTargetFactKeys.SlotXmin, ReplicationCategory,
            "PG_SLOT_XMIN fired, a slot is pinning the vacuum horizon as well as the disk: the second independent harm of an abandoned slot",
            facts => FiredBase(facts, PgTargetFactKeys.SlotXmin));

        /* a slot holding WAL while its decoding spills is one consumer falling behind (#12755); only when it is the same slot. */
        AddEdge(PgTargetFactKeys.SlotRetention, PgTargetFactKeys.SlotDecodingSpill, ReplicationCategory,
            "PG_SLOT_DECODING_SPILL fired on the same slot: its decoding spills to disk, so the consumer is slower than the changes arrive",
            facts => FiredBase(facts, PgTargetFactKeys.SlotDecodingSpill)
                && facts.TryGetValue(PgTargetFactKeys.SlotRetention, out var held)
                && held.ObjectName == facts[PgTargetFactKeys.SlotDecodingSpill].ObjectName);

        /* anomaly → the fact it folds into: the baseline-relative judgment leads to the standby and stage. */
        AddEdge(PgTargetFactKeys.AnomalyReplicationLag, PgTargetFactKeys.ReplicationLag, ReplicationCategory,
            "PG_REPLICATION_LAG fired: the anomalous lag is a named standby's drift or a peak past the slot alert's bar, not only a statistical shift",
            facts => FiredBase(facts, PgTargetFactKeys.ReplicationLag));
    }

    /// <summary>Whether <paramref name="key"/> is in the scored set with a positive BASE severity — the write
    /// chain's predicate shape (<see cref="Fact.BaseSeverity"/>, so an amplifier cannot open the edge that would
    /// corroborate it). The vacuum chain's <c>Fired</c> reads <see cref="Fact.Severity"/>; this family keeps to
    /// the stricter reading because two of its edges point at a fact its own amplifiers lift.</summary>
    private static bool FiredBase(System.Collections.Generic.IReadOnlyDictionary<string, Fact> facts, string key) =>
        facts.TryGetValue(key, out var fact) && fact.BaseSeverity > 0;
}
