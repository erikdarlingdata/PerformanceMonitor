/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Why one <c>pg_index_bloat</c> row carries a reason instead of an answer, as a short stable key (#3278).
/// The collector stores a full explanatory paragraph on every row, so a summary grouping on that text would repeat it per bucket and a consumer
/// would match prose. The bucket is keyed here and the prose travels once.
/// </summary>
public enum PgIndexBloatSuppression
{
    /// <summary>
    /// The reason text is not one this build recognises. Not an error: the store holds 90 days of rows, so a reason written by another collector version lands here
    /// and still counts toward the suppressed totals, since dropping its bytes would understate the gap.
    ///
    /// <para>First so <c>default</c> means "we do not know which" and not a named cause with a remedy.</para>
    /// </summary>
    Unrecognized,

    /// <summary>
    /// The index carries a predicate, so the model's parent <c>reltuples</c> describes a superset of the rows the index holds.
    /// Structural: no grant and no <c>ANALYZE</c> reaches it.
    /// </summary>
    Partial,

    /// <summary>
    /// The parent table has never been analyzed (<c>reltuples = -1</c>), so there is no row count to model from. Remediable with one <c>ANALYZE</c>.
    /// The byte weighting demotes this bucket, which is large by rows and small by footprint.
    /// </summary>
    ParentNeverAnalyzed,

    /// <summary>
    /// A key column is <c>name</c>-typed, whose <c>pg_stats</c> width is the padded 64 bytes rather than the
    /// stored text. Structural: the statistic exists and is the wrong quantity, so no grant improves it.
    /// </summary>
    NameTypedKey,

    /// <summary>
    /// <c>pg_stats</c> did not yield a width for every key column. Remediable. <c>pg_stats</c> filters on <c>has_column_privilege</c>, so the commonest cause
    /// is a monitoring login without SELECT.
    /// </summary>
    ColumnWidthsNotVisible,

    /// <summary>
    /// The index occupies no pages yet, so there is nothing for it to be holding. Nothing to fix and nothing
    /// to grant — the one suppression bucket that is a measurement rather than a gap.
    /// </summary>
    NoPagesYet,

    /// <summary>
    /// The model predicts more pages than the index occupies. Structural on PostgreSQL 13 and above, where duplicate keys are stored once in a posting list,
    /// so a CORRECT model still over-predicts.
    /// </summary>
    NegativeBloat,
}

/// <summary>
/// One suppression bucket: which reason, how many indexes, how many BYTES they hold, and the collector's prose for it carried once.
/// </summary>
/// <param name="Reason">The stable key. <see cref="PgIndexBloatSuppression.Unrecognized"/> when the stored prose matches no marker this build knows.</param>
/// <param name="IndexCount">Indexes in this bucket.</param>
/// <param name="IndexBytes">Their combined <c>index_bytes</c>. Required: the row ranking and the byte ranking of the buckets disagree, so counts alone point at the wrong bucket.</param>
/// <param name="Detail">The collector's stored explanation, once. Null when nothing supplied one.</param>
public readonly record struct PgIndexBloatSuppressionBucket(
    PgIndexBloatSuppression Reason,
    long IndexCount,
    long IndexBytes,
    string? Detail);

/// <summary>
/// A count and the bytes it accounts for, as one value — so a caller cannot pass or print the one without
/// the other, which is the defect <see cref="PgIndexBloatCoverage"/> exists to close.
/// </summary>
public readonly record struct PgIndexBloatTally(long IndexCount, long IndexBytes)
{
    /// <summary>The two figures added, for composing a total out of its parts.</summary>
    public static PgIndexBloatTally operator +(PgIndexBloatTally left, PgIndexBloatTally right) =>
        new(left.IndexCount + right.IndexCount, left.IndexBytes + right.IndexBytes);
}

/// <summary>
/// What a <c>get_pg_index_bloat</c> read's coverage IS, over the server rather than the page returned (#3278). Named arms, not a ratio,
/// because the population figures and the rows are measured over different spans.
/// </summary>
public enum PgIndexBloatCoverageArm
{
    /// <summary>
    /// No usable evidence for this server in the evidence window, so no arm can be selected. Without it a collector that errored every cycle
    /// would present as a server with no indexes, a confident all-clear built on no measurement.
    /// </summary>
    Undetermined,

    /// <summary>
    /// The collector ran and the window holds no candidate index at all. The census is correct and empty,
    /// and there is nothing for an operator to do.
    /// </summary>
    NoCandidates,

    /// <summary>
    /// Candidates exist and NOT ONE has a trusted answer, as when the monitoring login cannot read <c>pg_stats</c>. A truncated page of all-skipped rows
    /// has been misread as this arm's opposite.
    /// </summary>
    NothingTrusted,

    /// <summary>
    /// Some candidates have an answer and some do not. The ranking covers a subset of the server's index footprint, so the grid looks complete and is not.
    /// </summary>
    PartialCoverage,

    /// <summary>Every candidate index has a trusted answer. The ranking describes the whole server.</summary>
    FullyTrusted,

    /// <summary>
    /// The read returned rows and the evidence window holds no candidate index, so the two describe different populations and neither a coverage ratio
    /// nor an emptiness verdict can be claimed.
    ///
    /// <para>The spans differ: evidence is a fixed <see cref="PgIndexBloatCoverage.EvidenceHoursDescription"/> lookback while the rows cover the caller's
    /// window (default seven days). A dropped index, a removed database or a collector that has errored longer than the window leaves rows with no candidate.
    /// Without this arm that took <see cref="NoCandidates"/> and printed "nothing to do" beside a non-empty result.</para>
    /// </summary>
    EvidenceStale,
}

/// <summary>
/// One <see cref="PgIndexBloatCoverageArm"/>, the population figures it was decided from, the verdict sentence and the suppression breakdown as one value,
/// so no surface prints the arm without its figures.
///
/// <para><see cref="Census"/> and <see cref="Cause"/> are separate on purpose. The census is the figures, in one shape for every arm. The cause is the
/// verdict with no figures. A guard that the arms are distinguishable must compare the CAUSE, since the composed message always differs on the figures.</para>
/// </summary>
/// <param name="Suppressed">The buckets, ranked BY BYTES descending, so the MCP payload and the WPF note rank them identically.</param>
public readonly record struct PgIndexBloatCoverageVerdict(
    PgIndexBloatCoverageArm Arm,
    string Census,
    string Cause,
    PgIndexBloatTally Candidates,
    PgIndexBloatTally Estimated,
    PgIndexBloatTally ExactlyMeasured,
    IReadOnlyList<PgIndexBloatSuppressionBucket> Suppressed)
{
    /// <summary>Estimated plus exactly measured, derived rather than passed — see the classifier.</summary>
    public PgIndexBloatTally Trusted => Estimated + ExactlyMeasured;

    /// <summary>The census then the cause, for the surfaces that print one string.</summary>
    public string Message => Census + " " + Cause;
}

/// <summary>
/// What share of a server's index footprint <c>get_pg_index_bloat</c> has an answer for, and the one sentence that says so (#3278).
///
/// <para>The reader sorts rows carrying a reason FIRST, because an index too large or too odd to model is the likeliest big win. So any <c>LIMIT</c> smaller
/// than the suppressed population returns 100% suppressed rows, structurally, and raising the limit does not fix it. Several readers misread that surface.</para>
///
/// <para>Bytes are mandatory. By rows the never-analyzed bucket is among the largest, but by footprint it is the smallest, while the partial bucket is the reverse.
/// A census of counts alone points an operator at the bucket that cannot matter (#3278).</para>
///
/// <para><c>skipped_reason IS NULL</c> is the only trust predicate and no column name says so. <c>est_tuple_bytes</c> is populated on every suppressed row
/// while <c>est_bloat_pct</c> is populated on none, so a reader who filters on the intermediate gets every row and believes coverage is complete.</para>
///
/// <para>Pure policy, no clock and no I/O, as <c>PgColumnStatsCoverage</c> is, so arm selection can be asserted without a store and one classifier serves
/// the MCP tool and the WPF panel.</para>
/// </summary>
public static class PgIndexBloatCoverage
{
    /// <summary>
    /// What the census prints where a figure should be when nothing was measured. A word, never a zero: "0 candidate indexes" is a finding and
    /// "we did not look" is not.
    /// </summary>
    public const string NotMeasured = "not measured";

    /// <summary>
    /// What the census prints where a RATIO should be when the population was measured but has no footprint to take a share of. Distinct from
    /// <see cref="NotMeasured"/>: 0 of 0 bytes is undefined arithmetic over a real measurement, and "we did not look" would be wrong for an arm that has evidence.
    /// </summary>
    public const string NotApplicable = "not applicable";

    /// <summary>
    /// How far back the population figures are measured. The store reader applies this rather than holding a copy, because the figure appears in
    /// operator-facing text.
    ///
    /// <para>Two of the collector's own cadences, not one. <c>pg_index_bloat</c> runs every 1440 minutes, so a one-cadence lookback straddles zero or one run
    /// and any jitter or single failed cycle (the 300-second command deadline stores nothing) would produce <see cref="PgIndexBloatCoverageArm.Undetermined"/>
    /// on a server holding a week of evidence. Two cadences survive one lost cycle.</para>
    ///
    /// <para>It is not the caller's window: see the store reader's <c>EvidenceStart</c> and <see cref="PgIndexBloatCoverageArm.EvidenceStale"/>.</para>
    /// </summary>
    public const int EvidenceHours = 48;

    /// <summary>
    /// How the census labels the span of its population figures, derived from <see cref="EvidenceHours"/>. The returned row count is measured over a DIFFERENT
    /// span (the caller's window and limit), and a reader drawing a ratio across them has to know that.
    /// </summary>
    public static readonly string EvidenceHoursDescription =
        "measured over the last " + EvidenceHours.ToString(CultureInfo.InvariantCulture) + "h";

    /// <summary>
    /// The <c>GRANT</c> remedy, one copy. It names the PostgreSQL 14+ role because that grant restores agreement with a superuser's numbers (#2542),
    /// and the explicit GRANT beside it because 13 has no such role.
    /// </summary>
    public const string PrivilegeRemedy =
        "Remedy: grant the monitoring login read access - GRANT pg_read_all_data TO <login> on PostgreSQL 14 "
        + "and above, or GRANT SELECT on the parent tables on 13. Row-level security empties pg_stats by the "
        + "same filter, so check for policies on these tables if the grant is already in place.";

    /// <summary>
    /// The prose prefix the collector writes for each bucket, and the key it maps to. Prefixes, not substring probes. A marker that drifts from the shipped SQL
    /// sends every row of that bucket to <see cref="PgIndexBloatSuppression.Unrecognized"/>, so a pin asserts each one still appears in the issued query.
    ///
    /// <para>Sorted longest-marker-first by construction, so a marker that starts another cannot make declaration order load-bearing.</para>
    /// </summary>
    public static readonly IReadOnlyList<(string Marker, PgIndexBloatSuppression Reason)> Markers =
    [
        .. new (string Marker, PgIndexBloatSuppression Reason)[]
        {
            ("partial index:", PgIndexBloatSuppression.Partial),
            ("the parent table has never been analyzed", PgIndexBloatSuppression.ParentNeverAnalyzed),
            ("a key column is name-typed", PgIndexBloatSuppression.NameTypedKey),
            ("column widths are not visible for every key", PgIndexBloatSuppression.ColumnWidthsNotVisible),
            ("the index occupies no pages yet", PgIndexBloatSuppression.NoPagesYet),
            ("the model predicts more pages than the index occupies", PgIndexBloatSuppression.NegativeBloat),
        }.OrderByDescending(entry => entry.Marker.Length),
    ];

    /// <summary>
    /// Which bucket a stored <c>skipped_reason</c> belongs to. Unknown prose answers <see cref="PgIndexBloatSuppression.Unrecognized"/> rather than throwing:
    /// the store holds 90 days of rows and the text is not a contract, so the bytes stay in the census.
    /// </summary>
    public static PgIndexBloatSuppression Bucket(string? skippedReason)
    {
        if (string.IsNullOrWhiteSpace(skippedReason))
        {
            return PgIndexBloatSuppression.Unrecognized;
        }

        var reason = skippedReason.TrimStart();

        foreach (var (marker, bucket) in Markers)
        {
            if (reason.StartsWith(marker, StringComparison.OrdinalIgnoreCase))
            {
                return bucket;
            }
        }

        return PgIndexBloatSuppression.Unrecognized;
    }

    /// <summary>
    /// What to DO about one bucket, and whether anything can be. Separate from the prose the collector
    /// stores, which explains the modelling rather than naming the action.
    /// </summary>
    public static string Remedy(PgIndexBloatSuppression reason) =>
        reason switch
        {
            PgIndexBloatSuppression.ColumnWidthsNotVisible =>
                "pg_stats yielded no width for at least one key column, and on a managed fleet the usual "
                + "cause is the monitoring login rather than the index: pg_stats filters on "
                + "has_column_privilege and pg_monitor does not confer SELECT. " + PrivilegeRemedy
                + " A never-analyzed parent empties the same view, so ANALYZE the parents that stay dark "
                + "after the grant lands.",
            PgIndexBloatSuppression.ParentNeverAnalyzed =>
                "Remedy: ANALYZE the parent tables. reltuples is -1 until the first analyze, so there is no "
                + "row count to model from and one pass makes these estimable.",
            PgIndexBloatSuppression.Partial =>
                "STRUCTURAL, not remediable: the model scales the parent's row count and the index holds "
                + "only the rows matching its predicate. No grant and no ANALYZE reaches these - "
                + "exact_measurement_command is the only route to a figure.",
            PgIndexBloatSuppression.NegativeBloat =>
                "STRUCTURAL, not remediable: PostgreSQL 13 and above store duplicate keys once in a posting "
                + "list, so real storage is denser than per-tuple arithmetic predicts and a CORRECT model "
                + "still over-predicts. exact_measurement_command is the only route to a figure.",
            PgIndexBloatSuppression.NameTypedKey =>
                "STRUCTURAL, not remediable: a name-typed key column's pg_stats width is the padded 64 "
                + "bytes rather than the stored text, so the statistic exists and is the wrong quantity. "
                + "exact_measurement_command is the only route to a figure.",
            PgIndexBloatSuppression.NoPagesYet =>
                "Nothing to fix: these indexes occupy no pages, so there is no space in them to reclaim. "
                + "They are here because the trust predicate is the presence of a reason, and this is the "
                + "one reason that is a measurement rather than a gap.",
            _ =>
                "UNATTRIBUTED: the stored reason text is not one this build recognises, so its bytes are "
                + "counted in the suppressed total and its cause is not named. A collector newer or older "
                + "than this read produces exactly this; check the collector and this read are the same "
                + "build before reading anything else into it.",
        };

    /// <summary>
    /// The arm this server's coverage falls in, the population figures it was decided from, and the sentence for it.
    ///
    /// <para>The candidate total is DERIVED from the parts, because <c>skipped_reason IS NULL</c> partitions the population exhaustively and a separately queried
    /// total could only disagree with the breakdown printed to explain it.</para>
    ///
    /// <para>Order is load-bearing. <paramref name="evidenceCollectorRan"/> is asked FIRST, since every other arm infers from figures that mean nothing until the
    /// collector has run, and asking later lets an absent collector answer <see cref="PgIndexBloatCoverageArm.NoCandidates"/>. Then the candidate count, then the arms
    /// that need the trusted tally.</para>
    /// </summary>
    /// <param name="evidenceCollectorRan">
    /// Whether <c>pg_index_bloat</c> recorded a SUCCEEDING run for this server in the evidence window. A run that hit its command deadline stores nothing
    /// but still writes a log row, so an unfiltered probe would answer <see cref="PgIndexBloatCoverageArm.NoCandidates"/> for a collector that is timing out.
    /// </param>
    /// <param name="estimated">Candidates whose latest row in the window carries a statistics estimate.</param>
    /// <param name="exactlyMeasured">Candidates whose latest row is an older <c>pgstatindex</c> measurement still inside retention. Separate from
    /// <paramref name="estimated"/> because the two differ in how far the number can be trusted.</param>
    /// <param name="suppressed">One bucket per distinct stored reason. Merged by key and ranked by bytes here so two surfaces cannot rank them two ways.</param>
    /// <param name="returnedRows">Rows the caller's read returned, over the caller's window and limit, so it is never divided into a population figure.</param>
    public static PgIndexBloatCoverageVerdict Classify(
        bool evidenceCollectorRan,
        PgIndexBloatTally estimated,
        PgIndexBloatTally exactlyMeasured,
        IReadOnlyList<PgIndexBloatSuppressionBucket>? suppressed,
        int returnedRows)
    {
        var buckets = Merge(suppressed);
        var trusted = estimated + exactlyMeasured;
        var candidates = buckets.Aggregate(
            trusted,
            (running, bucket) => running + new PgIndexBloatTally(bucket.IndexCount, bucket.IndexBytes));

        if (!evidenceCollectorRan)
        {
            return new PgIndexBloatCoverageVerdict(
                PgIndexBloatCoverageArm.Undetermined,
                Census(null, null, null, [], returnedRows),
                "WHAT SHARE of this server's indexes have an answer cannot be established: pg_index_bloat "
                + "recorded no succeeding run here in this window. It collects DAILY and only off a writer, "
                + "so a read replica, a window shorter than a cycle, and a collector erroring on every "
                + "cycle all legitimately leave no evidence - and this read will not guess which. Do not "
                + "read the rows beside this as a coverage claim in either direction.",
                default,
                default,
                default,
                []);
        }

        var census = Census(candidates, estimated, exactlyMeasured, buckets, returnedRows);

        if (candidates.IndexCount <= 0)
        {
            /* The RETURNED ROW COUNT is asked before the emptiness verdict is claimed, because the two are
               measured over different spans and can therefore disagree. Rows in hand say candidate indexes
               DID exist when they were collected, whatever the evidence window says about now - so "there
               is nothing here" is a statement the data printed beside it contradicts. */
            if (returnedRows > 0)
            {
                return new PgIndexBloatCoverageVerdict(
                    PgIndexBloatCoverageArm.EvidenceStale,
                    census,
                    "COVERAGE CANNOT BE ATTRIBUTED - the evidence and the rows describe different "
                    + "populations. Rows were returned, so candidate indexes DID exist when they were "
                    + "collected, yet the evidence window holds none. The two are measured over different "
                    + "spans, so an index dropped since, a database gone from the enumeration, or a "
                    + "collector erroring for longer than the evidence window produces exactly this. Read "
                    + "the rows as describing indexes that may no longer exist, and do not read this as "
                    + "full coverage or as an absence of bloat.",
                    candidates,
                    estimated,
                    exactlyMeasured,
                    buckets);
            }

            return new PgIndexBloatCoverageVerdict(
                PgIndexBloatCoverageArm.NoCandidates,
                census,
                "NO CANDIDATES: the collector ran and this server has no btree index for it to model. This "
                + "census has no size floor, so that is a genuinely empty schema rather than a floor "
                + "filtering small indexes out. Nothing to fix.",
                candidates,
                estimated,
                exactlyMeasured,
                buckets);
        }

        if (trusted.IndexCount <= 0)
        {
            return new PgIndexBloatCoverageVerdict(
                PgIndexBloatCoverageArm.NothingTrusted,
                census,
                "NO COVERAGE AT ALL: every candidate index on this server carries a reason instead of an "
                + "answer, so nothing here ranks anything. A page of rows from this server is 100% "
                + "suppressed because that is ALL there is, not because the limit truncated a ranking - and "
                + "raising the limit cannot change it. The largest bucket by BYTES, which is the one worth "
                + "acting on: " + Dominant(buckets),
                candidates,
                estimated,
                exactlyMeasured,
                buckets);
        }

        if (buckets.Count > 0)
        {
            return new PgIndexBloatCoverageVerdict(
                PgIndexBloatCoverageArm.PartialCoverage,
                census,
                "PARTIAL COVERAGE, not a clean bill of health. Indexes with no answer are ABSENT from the "
                + "ranking rather than unremarkable in it, and they sort FIRST, so a truncated read shows "
                + "them and not the answers behind them. Judge the gap by the byte share above and never by "
                + "the row share - the two rank these buckets differently. The largest bucket by BYTES: "
                + Dominant(buckets),
                candidates,
                estimated,
                exactlyMeasured,
                buckets);
        }

        return new PgIndexBloatCoverageVerdict(
            PgIndexBloatCoverageArm.FullyTrusted,
            census,
            "FULL COVERAGE: every candidate index on this server has an answer, with none withheld by a "
            + "modelling limit or a missing grant. The ranking describes the whole of this server's btree "
            + "footprint.",
            candidates,
            estimated,
            exactlyMeasured,
            buckets);
    }

    /// <summary>
    /// The verdict when the evidence read itself failed: <see cref="PgIndexBloatCoverageArm.Undetermined"/> with its OWN wording, because "the monitoring store
    /// could not be read" and "this collector does not run on this target" are different situations. Here so every operator-facing sentence about this
    /// collector's coverage lives in one file.
    /// </summary>
    public static PgIndexBloatCoverageVerdict EvidenceUnreadable(int returnedRows) =>
        new(PgIndexBloatCoverageArm.Undetermined,
            Census(null, null, null, [], returnedRows),
            "WHAT SHARE of this server's indexes have an answer cannot be established: the monitoring store "
            + "read that supplies the figures above FAILED. That is a monitoring-side fault rather than "
            + "anything about the target, so check collection health for THIS store - and read nothing "
            + "about the target's indexes into it either way.",
            default,
            default,
            default,
            []);

    /// <summary>
    /// The buckets merged by key and ranked by BYTES descending. Merged because two stored prose strings can map to one key, and two entries under one key
    /// would let a reader add a bucket to itself.
    /// </summary>
    private static IReadOnlyList<PgIndexBloatSuppressionBucket> Merge(
        IReadOnlyList<PgIndexBloatSuppressionBucket>? suppressed)
    {
        if (suppressed is null || suppressed.Count == 0)
        {
            return [];
        }

        return
        [
            .. suppressed
                .GroupBy(bucket => bucket.Reason)
                .Select(group => new PgIndexBloatSuppressionBucket(
                    group.Key,
                    group.Sum(bucket => bucket.IndexCount),
                    group.Sum(bucket => bucket.IndexBytes),
                    group.Select(bucket => bucket.Detail).FirstOrDefault(detail => detail is not null)))
                /* Bytes, then count, then the key itself - a total order, so the dominant bucket a verdict
                   names is the same one on every call rather than whatever the grouping happened to emit. */
                .OrderByDescending(bucket => bucket.IndexBytes)
                .ThenByDescending(bucket => bucket.IndexCount)
                .ThenBy(bucket => bucket.Reason),
        ];
    }

    /// <summary>
    /// The largest bucket by bytes, named with its remedy and no figures. Its FIGURES are in the census;
    /// repeating them here would make the cause a function of the numbers rather than of the verdict.
    /// </summary>
    private static string Dominant(IReadOnlyList<PgIndexBloatSuppressionBucket> buckets) =>
        buckets.Count == 0
            ? string.Empty
            : Label(buckets[0].Reason) + ". " + Remedy(buckets[0].Reason);

    /// <summary>
    /// One bucket's short operator-facing label. Distinct from the enum name, which is a programming
    /// identifier, and from the collector's stored prose, which is a paragraph.
    /// </summary>
    public static string Label(PgIndexBloatSuppression reason) =>
        reason switch
        {
            PgIndexBloatSuppression.ColumnWidthsNotVisible => "column widths not visible for every key",
            PgIndexBloatSuppression.ParentNeverAnalyzed => "parent table never analyzed",
            PgIndexBloatSuppression.Partial => "partial index",
            PgIndexBloatSuppression.NegativeBloat => "negative bloat (deduplicated index)",
            PgIndexBloatSuppression.NameTypedKey => "name-typed key column",
            PgIndexBloatSuppression.NoPagesYet => "index occupies no pages",
            _ => "reason not recognised by this build",
        };

    /// <summary>
    /// The population figures and the returned row count, labelled, in the one format every arm uses. Nulls render as <see cref="NotMeasured"/>.
    /// Figures are formatted invariantly, because the viewer runs on any desktop locale and the MCP answer is parsed by machines.
    /// </summary>
    private static string Census(
        PgIndexBloatTally? candidates,
        PgIndexBloatTally? estimated,
        PgIndexBloatTally? exactlyMeasured,
        IReadOnlyList<PgIndexBloatSuppressionBucket> buckets,
        int returnedRows)
    {
        /* No figure has a value (no evidence, or the evidence read failed): say so ONCE. The full census below
           would print the same unmeasured word beside every figure, about eight times, which reads as eight
           findings when it is one. Still a word rather than a zero, and the row count the caller's read really
           returned is kept when there is one to report. */
        if (candidates is null && estimated is null && exactlyMeasured is null)
        {
            return "Index coverage was " + NotMeasured + " in this window, so there are no candidate, trusted or withheld index counts to report."
                + (returnedRows > 0
                    ? " Rows returned (over the window you asked for, and capped by your row limit): "
                      + Count(returnedRows) + "."
                    : string.Empty);
        }

        var trusted = candidates is null || estimated is null || exactlyMeasured is null
            ? (PgIndexBloatTally?)null
            : estimated.Value + exactlyMeasured.Value;

        var suppressedCount = candidates is null
            ? (long?)null
            : candidates.Value.IndexCount - (trusted?.IndexCount ?? 0);
        var suppressedBytes = candidates is null
            ? (long?)null
            : candidates.Value.IndexBytes - (trusted?.IndexBytes ?? 0);

        return "Candidate btree indexes on this server (" + EvidenceHoursDescription
            + ", independently of your row limit): " + Tally(candidates)
            + ". WITH a trusted answer: " + Tally(trusted) + " - " + BytePercent(trusted, candidates)
            + " (from the statistics model: " + Tally(estimated)
            + "; older exact measurements still in retention: " + Tally(exactlyMeasured)
            + "). WITH NO answer: " + Count(suppressedCount) + " holding " + Bytes(suppressedBytes)
            + ", by reason and ranked BY BYTES because the row ranking and the byte ranking disagree"
            + Breakdown(buckets)
            + ". Rows returned (over the window you asked for, and capped by your row limit): "
            + Count(returnedRows) + ".";
    }

    private static string Breakdown(IReadOnlyList<PgIndexBloatSuppressionBucket> buckets) =>
        buckets.Count == 0
            ? string.Empty
            : " - " + string.Join(
                "; ",
                buckets.Select(bucket =>
                    Label(bucket.Reason) + " " + Count(bucket.IndexCount) + " / " + Bytes(bucket.IndexBytes)));

    private static string Tally(PgIndexBloatTally? tally) =>
        tally is { } present
            ? Count(present.IndexCount) + " holding " + Bytes(present.IndexBytes)
            : NotMeasured;

    /// <summary>
    /// The BYTE-weighted coverage share, which the row share gets wrong because the suppressed indexes are the big ones.
    ///
    /// <para>A zero denominator over a MEASURED population is undefined arithmetic, so it answers <see cref="NotApplicable"/>. <see cref="NotMeasured"/> there
    /// would print the no-evidence word on the one arm that has evidence.</para>
    /// </summary>
    private static string BytePercent(PgIndexBloatTally? trusted, PgIndexBloatTally? candidates)
    {
        if (trusted is not { } part || candidates is not { } whole)
        {
            return NotMeasured + " as a share of the candidate footprint";
        }

        return whole.IndexBytes > 0
            ? (100.0 * part.IndexBytes / whole.IndexBytes).ToString("0.00", CultureInfo.InvariantCulture)
              + "% of the candidate footprint"
            : NotApplicable + " as a share of the candidate footprint, which is zero bytes";
    }

    private static string Count(long? value) =>
        value is { } present ? present.ToString("N0", CultureInfo.InvariantCulture) : NotMeasured;

    /// <summary>
    /// Bytes in a unit a person can read, chosen per figure. A fixed unit would print a ZERO beside a non-zero index count for a small bucket next to a large one,
    /// which is the "none" versus "a small amount" confusion this class prevents. Comparison across buckets is served by the ORDERING.
    /// </summary>
    private static string Bytes(long? value)
    {
        if (value is not { } bytes)
        {
            return NotMeasured;
        }

        const long Kib = 1024L;
        const long Mib = Kib * 1024L;
        const long Gib = Mib * 1024L;

        return bytes switch
        {
            < Kib => bytes.ToString("N0", CultureInfo.InvariantCulture) + " B",
            < Mib => (bytes / (double)Kib).ToString("N1", CultureInfo.InvariantCulture) + " KB",
            < Gib => (bytes / (double)Mib).ToString("N1", CultureInfo.InvariantCulture) + " MB",
            _ => (bytes / (double)Gib).ToString("N1", CultureInfo.InvariantCulture) + " GB",
        };
    }
}
