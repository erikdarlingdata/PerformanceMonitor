/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// <c>pg_blocking</c>: <c>PG_BLOCKING_CHAIN</c> from sampled <c>pg_blocking_edges</c>, <c>PG_LOCK_WAIT_EVENTS</c> from the
/// <c>lock_wait</c> log events, <c>PG_LONG_RUNNING_QUERY</c> from active <c>pg_session_states</c> rows. Gates are rates or
/// fractions of OBSERVED time. The chain grade says its source is a sample: a shorter chain was never seen.
/// <para>Durations are the session's own clock, never captures times cadence. Persistence is an amplifier, never a bar.
/// Chain and event share the two duration bars. <c>deadlock_timeout</c> is metadata, not a bar: at its default it would
/// page on routine lock handoffs.</para>
/// <para>Every bar here is UNMEASURED, and every fact carries <c>threshold_lineage = 0</c>.</para>
/// </summary>
public static partial class PgTargetScorer
{
    /* filled by lane 17 of #3691 — the family's bars, keys, base grade and amplifiers; the marker stays, as v1's did. */

    /* ── Metadata keys the collector writes and the scorer / advice / graph read, by constant. ── */

    /// <summary>Metadata key: the longest lock wait (<c>blocked_wait_ms</c>, else <c>blocked_query_duration_ms</c>) of any blocked edge in the window — the
    /// number the chain fact is GRADED on (<see cref="Fact.Value"/> carries the same figure in seconds).</summary>
    public const string BlockingMaxBlockedQueryMsKey = "max_blocked_query_ms";
    /// <summary>Metadata key: the longest lock wait behind the NAMED head, stated and not graded. Absent when no wait behind it was measured.</summary>
    public const string BlockingHeadMaxBlockedQueryMsKey = "head_max_blocked_query_ms";
    /// <summary>Metadata key: the longest <c>blocked_xact_duration_ms</c> of any blocked edge in the window — stated,
    /// not graded (a transaction can be old for reasons other than this wait).</summary>
    public const string BlockingMaxBlockedXactMsKey = "max_blocked_xact_ms";
    /// <summary>Metadata key: the captures in the window the NAMED head (the one <see cref="Fact.ObjectName"/> carries)
    /// was the root of.</summary>
    public const string BlockingHeadCapturesKey = "head_captures";
    /// <summary>Metadata key: the most captures in the window any ONE head blocker (pid + application + role) was the
    /// root of — the persistence witness the recurrence amplifier reads (the chronic head need not be the most-blocked
    /// one, the sessions family's recurrence rule).</summary>
    public const string BlockingRecurringHeadCapturesKey = "recurring_head_captures";
    /// <summary>Metadata key: 1 when the named head was <c>idle in transaction</c> at its worst sighting — the
    /// application-defect root the graph routes to <c>PG_IDLE_IN_TRANSACTION</c>; 0 when it was running a statement.</summary>
    public const string BlockingHeadIsIdleInTransactionKey = "head_is_idle_in_transaction";
    /// <summary>Metadata key: the named head's backend pid (the join to <c>PG_LONG_RUNNING_QUERY</c>'s
    /// <see cref="LongRunningQueryPidKey"/> — same pid in the same window is the same backend).</summary>
    public const string BlockingHeadPidKey = "head_pid";
    /// <summary>Metadata key: the total sessions the named head had behind it, summed over the captures it headed
    /// (the "most-blocked head" ranking key).</summary>
    public const string BlockingHeadBlockedSessionsKey = "head_blocked_sessions";
    /// <summary>Metadata key: the most sessions the named head had behind it in any one capture.</summary>
    public const string BlockingHeadPeakBlockedSessionsKey = "head_peak_blocked_sessions";
    /// <summary>Metadata key: the deepest chain (edges from head to the furthest waiter) any capture recorded.</summary>
    public const string BlockingLongestChainDepthKey = "longest_chain_depth";
    /// <summary>Metadata key: the most distinct blocked sessions any one capture recorded.</summary>
    public const string BlockingPeakBlockedSessionsKey = "peak_blocked_sessions";
    /// <summary>Metadata key: captures in the window that recorded at least one edge.</summary>
    public const string BlockingCapturesWithBlockingKey = "captures_with_blocking";
    /// <summary>Metadata key: SUCCESS captures of the <c>pg_blocking</c> collector in the window (from
    /// <c>collection_log</c>) — the sample's honest denominator; 0 when the log has none.</summary>
    public const string BlockingCapturesTotalKey = "captures_total";
    /// <summary>Metadata key: captures whose edge set contained a component with no head — a cycle in flight, which
    /// the deadlock detector resolves within <c>deadlock_timeout</c>; counted, never attributed to a head.</summary>
    public const string BlockingCycleCapturesKey = "cycle_captures";
    /// <summary>Metadata key: 1 when the named head's stored statement text was truncated by the collector.</summary>
    public const string BlockingHeadQueryTruncatedKey = "head_query_truncated";
    /// <summary>Metadata key: <c>deadlock_timeout</c> in milliseconds from the latest <c>pg_server_config</c> snapshot
    /// at or before the window's end; the engine default (1000) when no snapshot names it, and
    /// <see cref="BlockingDeadlockTimeoutFromSnapshotKey"/> says which.</summary>
    public const string BlockingDeadlockTimeoutMsKey = "deadlock_timeout_ms";
    /// <summary>Metadata key: 1 when <see cref="BlockingDeadlockTimeoutMsKey"/> came from a snapshot, 0 when it is the
    /// engine default assumed.</summary>
    public const string BlockingDeadlockTimeoutFromSnapshotKey = "deadlock_timeout_from_snapshot";

    /// <summary>Metadata key: the count of lock WAITS that outlived <c>deadlock_timeout</c> in the window's
    /// <c>lock_wait</c> events. A wait the engine re-logs while it continues (several <c>still waiting</c> lines) counts
    /// once, and a line stored by two collection passes counts once, in the window of its first sighting.</summary>
    public const string LockWaitEventsCountKey = "wait_events";
    /// <summary>Metadata key: the longest <c>after N ms</c> any <c>lock_wait</c> line in the window carried — the
    /// engine's own end-to-end length of a wait (the <c>acquired … after N ms</c> line), GRADED on the chain's bars.</summary>
    public const string LockWaitEventsMaxMsKey = "max_event_ms";
    /// <summary>Metadata key: the sum of <c>after N ms</c> over the <c>acquired</c> lines — waited time the engine
    /// wrote down, stated beside observed time; never a gate.</summary>
    public const string LockWaitEventsAcquiredMsKey = "acquired_wait_ms";
    /// <summary>Metadata key: <c>detected deadlock</c> lines in the window's <c>lock_wait</c> family.</summary>
    public const string LockWaitEventsDeadlocksKey = "deadlocks_detected";
    /// <summary>Metadata key: lock waits (see <see cref="LockWaitEventsCountKey"/>) per OBSERVED hour (<c>context.ObservedDurationMs</c>).</summary>
    public const string LockWaitEventsPerHourKey = "wait_events_per_hour";
    /// <summary>Metadata key: 1 when the family cannot know (see the two reason flags); the fact then makes no claim.</summary>
    public const string LockWaitUnavailableKey = "unavailable";
    /// <summary>Reason flag: the latest <c>pg_server_config</c> snapshot says <c>log_lock_waits = off</c> — the engine
    /// writes nothing, so "no events" is not "no waits".</summary>
    public const string LockWaitReasonLogLockWaitsOffKey = "reason_log_lock_waits_off";
    /// <summary>Reason flag: no <c>pg_server_config</c> snapshot names <c>log_lock_waits</c> AND no event arrived, so
    /// whether the engine was writing cannot be told apart from whether anything waited.</summary>
    public const string LockWaitReasonSettingUnknownKey = "reason_log_lock_waits_unknown";
    /// <summary>Reason flag: <c>log_lock_waits</c> is on but the <c>pg_log_events</c> collector recorded no SUCCESS run
    /// in the window (<c>collection_log</c>) — the log was not being read, so its silence is the collector's.</summary>
    public const string LockWaitReasonLogCollectorSilentKey = "reason_log_collector_silent";
    /// <summary>Reason flag: the log was last read less than <c>deadlock_timeout</c> after the last sampled blocking, so a line about it can still be unread.</summary>
    public const string LockWaitReasonLogReadTooEarlyKey = "reason_log_read_before_blocking";
    /// <summary>Reason flag: a log read in the window left out lines, so a line about a lock wait can be in the part nobody read.</summary>
    public const string LockWaitReasonLogReadIncompleteKey = "reason_log_read_incomplete";
    /// <summary>Unix seconds of the last successful log read in the window. Absent when there was none.</summary>
    public const string LockWaitLogReadAtKey = "log_last_read_unix";
    /// <summary>1 when <c>log_lock_waits</c> is on, the collector read the log after the last sampled blocking, and no <c>lock_wait</c> line arrived — a measured
    /// zero, which is a fact and not an absence.</summary>
    public const string LockWaitNoEventsKey = "no_events";
    /// <summary>Metadata key: 1 when <c>log_lock_waits</c> read <c>on</c> in the snapshot, 0 when <c>off</c>, absent when unknown.</summary>
    public const string LockWaitLogLockWaitsOnKey = "log_lock_waits_on";

    /// <summary>Metadata key: the longest <c>query_duration_ms</c> of any qualifying active client row in the window —
    /// the number <c>PG_LONG_RUNNING_QUERY</c> is graded on (<see cref="Fact.Value"/> is the same in seconds).</summary>
    public const string LongRunningQueryMaxMsKey = "max_query_ms";
    /// <summary>Metadata key: the longest runner's backend pid (see <see cref="BlockingHeadPidKey"/>).</summary>
    public const string LongRunningQueryPidKey = "runner_pid";
    /// <summary>Metadata key: the most captures any ONE runner (pid + query_id) was seen over the floor in — the
    /// persistence witness.</summary>
    public const string LongRunningQueryCapturesKey = "runner_captures";
    /// <summary>Metadata key: 1 when the longest runner's latest sighting had a wait event (<c>wait_event_type</c>
    /// other than <c>Lock</c> — Lock waits are the chain's and are excluded from this fact by the read).</summary>
    public const string LongRunningQueryWaitingKey = "runner_waiting";

    /* ── Bars. Every one unmeasured; every fact stamps threshold_lineage = 0. ── */

    /// <summary>
    /// The longest blocked wait at which the chain or event fact is CONCERNING (0.5) and CRITICAL (1.0).
    /// unmeasured: chosen, not measured. Calibrate against <c>pg_blocking_edges.blocked_wait_ms</c> and the
    /// <c>lock_wait</c> family before the next release. The fact carries threshold_lineage = 0.
    /// </summary>
    public const double BlockingWaitWarningMs = 30_000;
    public const double BlockingWaitCriticalMs = 300_000;

    /// <summary>
    /// The number of captures one head blocker (pid + application + role) must have rooted for the PERSISTENCE amplifier
    /// to fire (<c>head_captures ≥ 3</c>): the same backend heading a chain across three samples is a holder, not a handoff.
    /// unmeasured: chosen, not measured. Calibrate against pg_blocking_edges before the next release. An amplifier GATE,
    /// not a bar the base is graded on. The same gate serves the long runner (one pid + query_id over the floor).
    /// </summary>
    public const double BlockingPersistenceCaptures = 3;

    /// <summary>The boost persistence and each corroborating sibling add (×1.2). unmeasured: chosen, not measured —
    /// calibrate against analysis_findings co-fire rates before the next release; not a bar, lineage unaffected.</summary>
    public const double BlockingCoFireBoost = 0.2;

    /// <summary>
    /// The longest ACTIVE, not lock-waiting statement at which <c>PG_LONG_RUNNING_QUERY</c> is CONCERNING and CRITICAL.
    /// unmeasured: chosen, not measured. Calibrate against pg_session_states.query_duration_ms where state = 'active'
    /// before the next release. A per-row duration, not a window total. The fact carries threshold_lineage = 0.
    /// The collector passes the WARNING value as the read's floor (<c>$4</c>).
    /// </summary>
    public const double LongRunningQueryWarningMs = 600_000;
    public const double LongRunningQueryCriticalMs = 6 * LongRunningQueryWarningMs;

    /// <summary>The engine default for <c>deadlock_timeout</c> (one second), assumed when no snapshot names it —
    /// engine-defined: PostgreSQL's own shipped value, stated on the fact with the from-snapshot flag at 0.</summary>
    public const double DeadlockTimeoutDefaultMs = 1_000;

    /// <summary>
    /// Base severity for <c>pg_blocking</c>. Each fact is ZERO below its warning bar, so a sibling predicate can test presence.
    /// An <c>unavailable</c> or <c>no_events</c> event fact scores 0. Every fact stamps <c>threshold_lineage = 0</c>.
    /// </summary>
    private static partial double ScoreBlockingFact(Fact fact)
    {
        switch (fact.Key)
        {
            case PgTargetFactKeys.BlockingChain:
            {
                /* unmeasured: BlockingWaitWarningMs / BlockingWaitCriticalMs (see the constants); threshold_lineage = 0. */
                fact.Metadata["threshold_lineage"] = 0;
                if (!fact.Metadata.TryGetValue(BlockingMaxBlockedQueryMsKey, out var blockedMs) || blockedMs <= 0)
                    return 0.0;
                if (blockedMs < BlockingWaitWarningMs)
                    return 0.0;
                return FactScorer.ApplyThresholdFormula(blockedMs, BlockingWaitWarningMs, BlockingWaitCriticalMs);
            }

            case PgTargetFactKeys.LockWaitEvents:
            {
                /* unmeasured: the chain's two bars, reused by name (one vocabulary); threshold_lineage = 0. */
                fact.Metadata["threshold_lineage"] = 0;
                if (fact.Metadata.GetValueOrDefault(LockWaitUnavailableKey) >= 1 || fact.Metadata.GetValueOrDefault(LockWaitNoEventsKey) >= 1)
                    return 0.0;
                if (!fact.Metadata.TryGetValue(LockWaitEventsMaxMsKey, out var eventMs) || eventMs <= 0)
                    return 0.0;
                if (eventMs < BlockingWaitWarningMs)
                    return 0.0;
                return FactScorer.ApplyThresholdFormula(eventMs, BlockingWaitWarningMs, BlockingWaitCriticalMs);
            }

            case PgTargetFactKeys.LongRunningQuery:
            {
                /* unmeasured: LongRunningQueryWarningMs / LongRunningQueryCriticalMs (see the constants); threshold_lineage = 0. */
                fact.Metadata["threshold_lineage"] = 0;
                if (!fact.Metadata.TryGetValue(LongRunningQueryMaxMsKey, out var queryMs) || queryMs <= 0)
                    return 0.0;
                if (queryMs < LongRunningQueryWarningMs)
                    return 0.0;
                return FactScorer.ApplyThresholdFormula(queryMs, LongRunningQueryWarningMs, LongRunningQueryCriticalMs);
            }

            default:
                return 0.0;
        }
    }

    /// <summary>
    /// Amplifiers. Predicates read a sibling's <see cref="Fact.BaseSeverity"/>, never the amplified <see cref="Fact.Severity"/>,
    /// so emission order does not matter. Persistence amplifies rather than bars because a sample cannot turn sightings into a
    /// duration.
    /// </summary>
    private static partial List<AmplifierDefinition> BlockingAmplifiers(string key)
    {
        switch (key)
        {
            case PgTargetFactKeys.BlockingChain:
                return
                [
                    new()
                    {
                        Description = "The same head blocker was the root of a chain in three or more captures of the window: a holder, not a lock handoff",
                        /* unmeasured: BlockingCoFireBoost and BlockingPersistenceCaptures, chosen, not measured — see the declarations. */
                        Boost = BlockingCoFireBoost,
                        Predicate = facts =>
                            facts.TryGetValue(key, out var self)
                            && self.Metadata.GetValueOrDefault(BlockingRecurringHeadCapturesKey) >= BlockingPersistenceCaptures,
                    },
                    new()
                    {
                        Description = "The engine's own log_lock_waits lines fired past the same bar: the written record agrees with the sample",
                        /* unmeasured: BlockingCoFireBoost, chosen, not measured — see its declaration. */
                        Boost = BlockingCoFireBoost,
                        Predicate = facts =>
                            facts.TryGetValue(PgTargetFactKeys.LockWaitEvents, out var events) && events.BaseSeverity > 0,
                    },
                    new()
                    {
                        Description = "More sessions were blocked per capture than this server's hour-of-week baseline: the chain is unusual for this server, not its routine",
                        /* unmeasured: BlockingCoFireBoost, chosen, not measured — see its declaration. */
                        Boost = BlockingCoFireBoost,
                        Predicate = facts =>
                            facts.TryGetValue(PgTargetFactKeys.AnomalyBlocking, out var anomaly) && anomaly.BaseSeverity > 0,
                    },
                ];

            case PgTargetFactKeys.LockWaitEvents:
                return
                [
                    new()
                    {
                        Description = "A sampled blocking chain fired in the same window: the sample names the root the log line cannot",
                        /* unmeasured: BlockingCoFireBoost, chosen, not measured — see its declaration. */
                        Boost = BlockingCoFireBoost,
                        Predicate = facts =>
                            facts.TryGetValue(PgTargetFactKeys.BlockingChain, out var chain) && chain.BaseSeverity > 0,
                    },
                ];

            case PgTargetFactKeys.LongRunningQuery:
                return
                [
                    new()
                    {
                        Description = "The same backend was still running the same statement over the floor in three or more captures: one statement, not a series",
                        /* unmeasured: BlockingCoFireBoost and BlockingPersistenceCaptures, chosen, not measured — see the declarations. */
                        Boost = BlockingCoFireBoost,
                        Predicate = facts =>
                            facts.TryGetValue(key, out var self)
                            && self.Metadata.GetValueOrDefault(LongRunningQueryCapturesKey) >= BlockingPersistenceCaptures,
                    },
                ];

            default:
                return [];
        }
    }
}
