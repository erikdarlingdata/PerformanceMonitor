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
/// <c>pg_bloat</c>: table and index bloat TRENDS. <c>PG_BLOAT_TREND</c> reads the hourly <c>pg_table_bloat_stats</c>
/// samples and <c>PG_INDEX_BLOAT_TREND</c> the daily <c>pg_index_bloat</c> samples. The bar is on GROWTH of the estimate
/// across a lookback, never a point estimate, and a sparse series states its sample count in metadata.
///
/// <para>A spot percentage is never graded. The fleet calibration (#3691) showed small heaps and indexes dominate the
/// high estimates, because the column-width arithmetic is noise against a handful of pages, so a percentage without a
/// size floor would page on most servers (the trap of #2542). Heaps and indexes under the size floor are never graded,
/// and a percentage is spoken only as growth of the BYTES estimate against its own earlier value.</para>
///
/// <para>Lineage: the growth line, size floors and lookback are <b>measured</b> from that calibration, which used
/// Aurora PostgreSQL. Growth of a bytes estimate is engine-neutral, so it stands in for stock PostgreSQL. The CRITICAL
/// line sits above anything routine. A fact graded through these carries <c>threshold_lineage = 1</c>. The three-sample
/// minimum for a daily-cadence trend is <b>unmeasured</b>, and an index fact held back by it carries
/// <c>threshold_lineage = 0</c>.</para>
///
/// <para>Metadata contract with the collector (<c>PgTargetFactCollector.Bloat.cs</c>): the keys below are the whole
/// interface between the read and the grade, and the advice partial reads the same names. A missing key reads as 0
/// through <c>GetValueOrDefault</c>, which every gate here treats as "does not fire". The top-3 objects ride on
/// <see cref="Fact.Ranked"/>, each with its own <c>growth_bytes</c> / <c>growth_pct</c> / <c>dead_tuples</c>.
/// <see cref="Fact.Metadata"/> stays doubles-only.</para>
/// </summary>
public static partial class PgTargetScorer
{
    /* ── shared by both bloat facts ── */

    /// <summary>
    /// Days the trend reads back from the window END, regardless of the pass window. The analysis window is hours but
    /// bloat moves in days, so the fact reads a longer span and stamps <see cref="BloatLookbackDaysKey"/> with it.
    /// Lineage: <b>measured</b>, the fleet calibration's own window (#3691), so the growth line and its span agree.
    /// Both bloat tables keep 90 days by default.
    /// </summary>
    public const int BloatLookbackDays = 14;

    /// <summary>
    /// Growth of the bloat-bytes estimate at which the trend is a finding. Lineage: <b>measured</b>, the fleet p90 of
    /// worst-table 14-day growth (#3691). Both this AND <see cref="BloatGrowthConcerningFraction"/> must hold: the bytes
    /// line keeps a small table's doubling out, the fraction keeps a huge table's routine churn out.
    /// </summary>
    public const long BloatGrowthConcerningBytes = 256L * 1024 * 1024;

    /// <summary>
    /// Growth as a fraction of the EARLIER estimate that must accompany the bytes line. Lineage: <b>measured</b>, the same
    /// read as <see cref="BloatGrowthConcerningBytes"/>. It sits well under the p90, so the bytes line is the one that
    /// discriminates. An earlier estimate of ZERO satisfies this arm trivially, so the bytes line alone decides, and the
    /// fact says the percentage is not computable rather than carrying an infinity.
    /// </summary>
    public const double BloatGrowthConcerningFraction = 0.25;

    /// <summary>
    /// Growth at which the trend grades 1.0. Lineage: <b>measured</b> (empty interval), above anything the fleet
    /// calibration saw routinely (#3691).
    /// </summary>
    public const long BloatGrowthCriticalBytes = 1024L * 1024 * 1024;

    /// <summary>
    /// Heap size (table) or index size (index) at the window end below which NO percentage is spoken and no grade is made.
    /// Lineage: <b>measured</b>. The small objects carry the extreme spot estimates, because below this size the
    /// column-width arithmetic is noise (#3691). The collector binds this into both reads.
    /// </summary>
    public const long BloatSizeFloorBytes = 64L * 1024 * 1024;

    /// <summary>
    /// Samples an INDEX needs inside the lookback before its trend is graded. The index collector is daily, and three is
    /// the first count with a middle to disagree with the ends. Lineage: <b>unmeasured</b>, chosen, not measured. Calibrate
    /// against <c>pg_index_bloat</c> before the next release. An index fact held back by this gate carries
    /// <c>threshold_lineage = 0</c> and <see cref="BloatUnavailableReasonKey"/> = <see cref="BloatReasonInsufficientSamples"/>.
    /// The hourly table read has no such gate, and the fact states its sample count either way.
    /// </summary>
    public const int IndexBloatMinimumSamples = 3;

    /// <summary>How many objects the fact names (the worst in <see cref="Fact.ObjectName"/>, all of them by
    /// name in metadata). Three, because the advice leads with one and mentions the others; the read's own
    /// bound, not a bar.</summary>
    public const int BloatTopObjects = 3;

    /* metadata: the graded object */

    /// <summary>Metadata key: growth of the bloat-bytes estimate (table) or reclaimable-bytes estimate (index)
    /// across the lookback, latest minus earliest sample, for the worst object. The fact's Value.</summary>
    public const string BloatGrowthBytesKey = "growth_bytes";
    /// <summary>Metadata key: that growth as a percentage of the earlier estimate. ABSENT when the earlier
    /// estimate was zero; <see cref="BloatGrowthPctComputableKey"/> carries the branch.</summary>
    public const string BloatGrowthPctKey = "growth_pct";
    public const string BloatGrowthPctComputableKey = "growth_pct_computable";
    /// <summary>Metadata key: the estimate at the EARLIEST sample inside the lookback.</summary>
    public const string BloatEarlierBytesKey = "earlier_estimate_bytes";
    /// <summary>Metadata key: the estimate at the LATEST sample.</summary>
    public const string BloatLatestBytesKey = "latest_estimate_bytes";
    /// <summary>Metadata key: the object's MEASURED size at the latest sample — <c>heap_bytes</c> for a table,
    /// <c>index_bytes</c> for an index; the size floor is applied to it.</summary>
    public const string BloatObjectBytesKey = "object_bytes";
    /// <summary>Metadata key: the object's spot estimate percentage at the latest sample — carried so the
    /// reader can see what was NOT graded, never used by the grade.</summary>
    public const string BloatSpotPctKey = "spot_pct_estimate";
    public const string BloatDeadTuplesKey = "dead_tuples";
    public const string BloatLiveTuplesKey = "live_tuples";
    /// <summary>Metadata key: samples of the worst object inside the lookback (after the availability
    /// filter). The fact's own coverage statement — it never borrows the one-minute coverage fraction.</summary>
    public const string BloatSamplesKey = "samples";
    /// <summary>Metadata key: hours between the worst object's earliest and latest usable sample.</summary>
    public const string BloatSpanHoursKey = "span_hours";
    public const string BloatLookbackDaysKey = "lookback_days";
    /// <summary>Metadata key: distinct collection times any row in the lookback carried, for the whole
    /// server — how many times the collector looked, not how many the object was usable.</summary>
    public const string BloatSamplesInLookbackKey = "samples_in_lookback";

    /* metadata: the population */

    /// <summary>Metadata key: distinct objects seen in the lookback, usable or not.</summary>
    public const string BloatObjectsSeenKey = "objects_seen";
    /// <summary>Metadata key: distinct objects with at least one usable estimate in the lookback (table:
    /// <c>estimate_unavailable = false</c>; index: <c>skipped_reason IS NULL</c>).</summary>
    public const string BloatObjectsEstimableKey = "objects_estimable";
    /// <summary>Metadata key: objects that passed the size floor (and, for indexes, the sample minimum) and were
    /// therefore graded.</summary>
    public const string BloatObjectsConsideredKey = "objects_considered";
    /// <summary>Metadata key: how many considered objects crossed the growth line — the fact names the worst.</summary>
    public const string BloatObjectsOverLineKey = "objects_over_line";
    /// <summary>Metadata key (index fact): share of indexes seen whose LATEST row was skipped, 0–1. "A majority
    /// skipped" is what the advice says when this is at or past one half.</summary>
    public const string IndexBloatSkippedShareKey = "skipped_share";
    /// <summary>Metadata key (index fact): how many DISTINCT skip reasons the skipped indexes carried — counts,
    /// never the prose; <c>get_pg_index_bloat</c> shows the reasons.</summary>
    public const string IndexBloatSkipReasonsKey = "skip_reasons";
    /// <summary>Metadata key (index fact): 1 when any row in the lookback reported the pgstattuple extension
    /// installed in its database — whether the exact-measurement route the skip reasons point at is open.</summary>
    public const string IndexBloatPgstattupleAvailableKey = "pgstattuple_available";

    /* metadata: availability */

    /// <summary>Metadata key: 1 when the fact carries a graded object, 0 when it is an <c>unavailable</c> /
    /// <c>insufficient</c> statement and <see cref="BloatUnavailableReasonKey"/> says why.</summary>
    public const string BloatEstimateAvailableKey = "estimate_available";
    /// <summary>Metadata key: why no object was graded, one of the <c>BloatReason*</c> codes. Absent when graded.</summary>
    public const string BloatUnavailableReasonKey = "unavailable_reason";
    /// <summary>Table: every row in the lookback said <c>estimate_unavailable</c> — the monitoring role cannot
    /// see <c>pg_stats</c> (the #2542 grant), or nothing was analysed.</summary>
    public const int BloatReasonEstimateUnavailable = 1;
    /// <summary>Index: every index in the lookback was skipped and pgstattuple is not installed anywhere the
    /// collector looked — neither the estimate nor the exact route is open.</summary>
    public const int BloatReasonPgstattupleUnavailable = 2;
    /// <summary>Index: every index was skipped, but pgstattuple IS installed — the exact route is open.</summary>
    public const int BloatReasonAllSkipped = 3;
    /// <summary>Objects were estimable but none passed the size floor, so no percentage may be spoken.</summary>
    public const int BloatReasonBelowSizeFloor = 4;
    /// <summary>Index: estimable indexes over the floor exist, but none has <see cref="IndexBloatMinimumSamples"/>
    /// in the lookback yet.</summary>
    public const int BloatReasonInsufficientSamples = 5;

    /* The top-3 objects used to ride as three metadata key PREFIXES with the object's name appended —
       growth_bytes_<schema.table>, growth_pct_<…>, dead_tuples_<…> — and BloatNamedObjects recovered the names
       with a StartsWith test over every metadata key. #3691 lane 43 moved them onto Fact.Ranked, where an entry
       is a typed (name, database, value, figures) record and the figures keep those same names WITHOUT the
       prefix. The prefixes are deleted rather than kept beside the list: while both existed, an object could be
       named in one and not the other, and the graph predicate reading one would disagree with the advice reading
       the other. */

    /// <summary>
    /// Layer-1 base severity for the bloat family. One arm per key; an unknown key under this source is 0.
    /// </summary>
    private static partial double ScoreBloatFact(Fact fact) => fact.Key switch
    {
        PgTargetFactKeys.BloatTrend => ScoreBloatTrend(fact, isIndex: false),
        PgTargetFactKeys.IndexBloatTrend => ScoreBloatTrend(fact, isIndex: true),
        _ => 0.0,
    };

    /// <summary>
    /// The trend grade, shared by both facts: nothing without a graded object, nothing under the size floor (re-applied so
    /// a hand-built fact cannot bypass the collector's bind), nothing under the growth line on EITHER arm. Then the shared
    /// ramp from 0.5 at the bytes line to 1.0 at the critical line. An earlier estimate of zero passes the fraction arm, so
    /// the bytes line decides alone. Stamps <c>threshold_lineage = 1</c> on a graded fact and <c>0</c> on an index fact
    /// held back by the chosen sample minimum.
    /// </summary>
    private static double ScoreBloatTrend(Fact fact, bool isIndex)
    {
        if (fact.Metadata.GetValueOrDefault(BloatEstimateAvailableKey) < 1)
        {
            /* unmeasured: IndexBloatMinimumSamples is the one chosen gate; when it is what withheld the grade the
               flag says so. Every other withholding reason is a measured floor or an absence of data. */
            if (isIndex && (int)fact.Metadata.GetValueOrDefault(BloatUnavailableReasonKey) == BloatReasonInsufficientSamples)
                fact.Metadata["threshold_lineage"] = 0;
            return 0.0;
        }

        var growth = fact.Metadata.GetValueOrDefault(BloatGrowthBytesKey, fact.Value);
        var earlier = fact.Metadata.GetValueOrDefault(BloatEarlierBytesKey);
        var objectBytes = fact.Metadata.GetValueOrDefault(BloatObjectBytesKey);

        /* measured: BloatSizeFloorBytes — below it the estimate is arithmetic noise (fleet read of 2026-09-19). */
        if (objectBytes < BloatSizeFloorBytes)
            return 0.0;

        /* unmeasured: IndexBloatMinimumSamples — the daily series needs three points before it is a trend. */
        if (isIndex && fact.Metadata.GetValueOrDefault(BloatSamplesKey) < IndexBloatMinimumSamples)
        {
            fact.Metadata["threshold_lineage"] = 0;
            return 0.0;
        }

        /* measured: fleet p90 of worst-table 14-day growth over 14 days × 50 Aurora PostgreSQL clusters of the
           dogfood fleet, 2026-09-19 — both arms of the line, bytes AND fraction of the earlier estimate. */
        if (growth < BloatGrowthConcerningBytes || growth < earlier * BloatGrowthConcerningFraction)
        {
            fact.Metadata["threshold_lineage"] = 1;
            return 0.0;
        }

        /* measured: the ramp's ends are the concerning line above and the critical line inside the measured
           empty interval (fleet max 6.8 GB, 2026-09-19). */
        fact.Metadata["threshold_lineage"] = 1;
        return FactScorer.ApplyThresholdFormula(growth, BloatGrowthConcerningBytes, BloatGrowthCriticalBytes);
    }

    /// <summary>
    /// The object names a bloat fact carries (the worst in <see cref="Fact.ObjectName"/> and every object on
    /// <see cref="Fact.Ranked"/>), for the same-object co-fire predicates. Public because the graph and the advice read
    /// the same set. An index fact's names are <c>schema.table.index</c>, and <paramref name="parentTables"/> returns their
    /// <c>schema.table</c> prefix so an index can be matched to its table's fact.
    ///
    /// <para><see cref="Fact.ObjectName"/> is unioned in rather than assumed to be <c>Ranked[0]</c>, because a hand-built
    /// fact can name an object without ranking anything.</para>
    /// </summary>
    public static HashSet<string> BloatNamedObjects(Fact fact, bool parentTables = false)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        if (!string.IsNullOrEmpty(fact.ObjectName))
            names.Add(fact.ObjectName);
        foreach (var ranked in fact.Ranked)
        {
            if (!string.IsNullOrEmpty(ranked.ObjectName))
                names.Add(ranked.ObjectName);
        }

        if (!parentTables)
            return names;

        var parents = new HashSet<string>(StringComparer.Ordinal);
        foreach (var name in names)
        {
            /* schema.table.index → schema.table; a name without three parts is kept as it is. */
            var lastDot = name.LastIndexOf('.');
            var firstDot = name.IndexOf('.');
            parents.Add(lastDot > firstDot && firstDot >= 0 ? name[..lastDot] : name);
        }
        return parents;
    }

    /// <summary>
    /// Whether the backlog fact and the bloat fact name the same table. The intersection is tested on the backlog fact's
    /// <see cref="Fact.ObjectName"/> (its subject), not its ranked companions: two facts agreeing about some third table is
    /// not the same claim. With no name on the backlog fact the answer is co-presence, which the amplifier and edge
    /// description state.
    /// </summary>
    public static bool BloatAndBacklogShareATable(Fact bloat, Fact backlog) =>
        string.IsNullOrEmpty(backlog.ObjectName) || BloatNamedObjects(bloat).Contains(backlog.ObjectName);

    /// <summary>
    /// Layer-2 amplifiers for the bloat family: bloat is the DAMAGE whose cause is the backlog (dead tuples autovacuum did
    /// not reclaim), and a held horizon makes them unreclaimable. Boost values are <b>unmeasured</b>, chosen, not measured.
    /// Calibrate against co-fire rates before the next release. Every predicate reads the sibling's
    /// <see cref="Fact.BaseSeverity"/>, never <see cref="Fact.Severity"/>. No config co-fire: <c>fillfactor</c> is per-object
    /// and no server knob makes a table bloat.
    /// </summary>
    private static partial List<AmplifierDefinition> BloatAmplifiers(string key) => key switch
    {
        PgTargetFactKeys.BloatTrend => BloatTrendAmplifiers(),
        PgTargetFactKeys.IndexBloatTrend => IndexBloatTrendAmplifiers(),
        _ => [],
    };

    private static List<AmplifierDefinition> BloatTrendAmplifiers() =>
    [
        new()
        {
            Description = "PG_AUTOVACUUM_BACKLOG co-fired on a table this trend names: the dead tuples autovacuum is not clearing are where the growth is coming from",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.BloatTrend, out var bloat)
                && facts.TryGetValue(PgTargetFactKeys.AutovacuumBacklog, out var backlog)
                && backlog.BaseSeverity > 0
                && BloatAndBacklogShareATable(bloat, backlog),
        },
        new()
        {
            Description = "PG_XMIN_HOLD co-fired: a held xmin horizon makes dead tuples unremovable, so the space they hold cannot be reused and the heap grows around them",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.XminHold, out var hold) && hold.BaseSeverity > 0,
        },
    ];

    private static List<AmplifierDefinition> IndexBloatTrendAmplifiers() =>
    [
        new()
        {
            Description = "PG_BLOAT_TREND co-fired on this index's table: the heap and its index are growing together, which is churn, not a one-off",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.IndexBloatTrend, out var index)
                && facts.TryGetValue(PgTargetFactKeys.BloatTrend, out var table)
                && table.BaseSeverity > 0
                && BloatNamedObjects(index, parentTables: true).Overlaps(BloatNamedObjects(table)),
        },
    ];
}
