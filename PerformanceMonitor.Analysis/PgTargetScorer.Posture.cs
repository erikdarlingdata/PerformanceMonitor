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
/// <c>pg_posture</c>: durability posture (#3542). <c>fsync</c> / <c>full_page_writes</c> off score the CRITICAL band
/// (1.5, which <c>FactScorer</c> reads as CRITICAL and the notify floor), <c>synchronous_commit</c> off the 0.4
/// advisory band. No amplifier partial exists for this source: <c>PgTargetPostureIsolationTests</c> pins that no
/// amplifier or edge references a posture key.
///
/// <para>The bands are categorical because a durability setting is a switch, not a measurement. The method follows
/// <c>CONFIG_PRIORITY_BOOST</c> (a flat band when wrong, 0 otherwise). The CRITICAL band for <c>fsync = off</c> is
/// engine-defined: it is a documented path to an unrecoverable cluster after a crash.</para>
///
/// <para>Aurora owns <c>fsync</c> and <c>full_page_writes</c>, so the collector stamps <c>managed_by_platform = 1</c>
/// and the fact grades 0: visible in <c>get_analysis_facts</c>, never a card. <c>synchronous_commit</c> is exposed
/// on Aurora and keeps its grade.</para>
///
/// <para>The scorer reads no other fact and no rate. A posture key is not in <c>FactScorer.IsTuningClassKey</c>, so
/// CRITICAL is not capped to WARNING and a server with <c>fsync = off</c> can notify.</para>
/// </summary>
public static partial class PgTargetScorer
{
    /// <summary>
    /// CRITICAL band for <c>fsync = off</c> and <c>full_page_writes = off</c>. Engine-defined: PostgreSQL documents
    /// unrecoverable corruption after an OS crash (<c>fsync</c>) or a torn page the WAL cannot repair
    /// (<c>full_page_writes</c>). 1.5 is the house scale's CRITICAL and notify floor (<c>FactScorer</c>).
    /// </summary>
    private const double PostureCriticalBand = 1.5;

    /// <summary>
    /// Advisory band for <c>synchronous_commit = off</c>. Engine-defined: the documented consequence is a bounded
    /// window of lost commits (at most three times <c>wal_writer_delay</c>) with no corruption, so it sits at the 0.4
    /// convention band (<c>ConfigAdvisoryRoots</c> lets it root a card at any positive grade).
    /// </summary>
    private const double PostureAdvisoryBand = 0.4;

    private static partial double ScorePostureFact(Fact fact)
    {
        /* Platform-owned on Aurora: the value is not the operator's policy, so it is not graded (D6). */
        if (fact.Metadata.GetValueOrDefault("managed_by_platform") == 1)
            return 0.0;

        /* The finding condition is the setting being OFF (Value = 1, the collector's categorical encoding);
           on / local / remote_* keep local durability and score 0. */
        if (fact.Value != 1)
            return 0.0;

        return fact.Key switch
        {
            /* engine-defined: PostgreSQL's documented default (on) turned off; the documented consequence is
               unrecoverable corruption — see PostureCriticalBand. */
            PgTargetFactKeys.PostureFsync => PostureCriticalBand,
            PgTargetFactKeys.PostureFullPageWrites => PostureCriticalBand,
            /* engine-defined: default on; documented consequence is a bounded loss window, no corruption —
               see PostureAdvisoryBand. */
            PgTargetFactKeys.PostureSynchronousCommit => PostureAdvisoryBand,
            /* #12130, engine-defined: data_checksums is off when the cluster was initialised without page checksums
               (PostgreSQL 18's initdb turns them on). Off costs no data by itself: it removes the engine's ability
               to DETECT a corrupted page, so it is a posture statement at the advisory band. */
            PgTargetFactKeys.PostureDataChecksums => PostureAdvisoryBand,
            _ => 0.0,
        };
    }
}
