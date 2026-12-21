/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Which of <see cref="PgColumnStatsCollector"/>'s outcomes produced the row count a read is looking at (#3154).
/// Named arms because a zero row count can mean four different situations.
/// </summary>
public enum PgColumnStatsCoverageArm
{
    /// <summary>
    /// No per-table evidence for this server in the window, so no arm can be selected. Keeps "the evidence
    /// collector never ran here" apart from "nothing on this target is large enough".
    /// </summary>
    Undetermined,

    /// <summary>
    /// Nothing on the target reaches <see cref="PgColumnStatsCollector.MinimumRelPages"/>. The collector had
    /// nothing to read, the empty is correct, and there is nothing for an operator to fix.
    /// </summary>
    BelowSizeFloor,

    /// <summary>
    /// Tables clear the floor and none has column statistics this login can read. <c>pg_stats</c> filters on
    /// <c>has_column_privilege</c>, so a login without SELECT gets an empty view and no error. The only arm
    /// carrying a remedy.
    /// </summary>
    StatisticsNotVisible,

    /// <summary>
    /// Tables clear the floor, some statistics are readable by this login, and the collector stored nothing.
    /// Neither legitimate cause applies, so this is a collection fault.
    /// </summary>
    CollectionFault,

    /// <summary>
    /// Statistics were stored for fewer tables than clear the floor. A ranking over a partial view is not a
    /// ranking over the target (same rule as #3114).
    /// </summary>
    PartialVisibility,

    /// <summary>Statistics were stored, and they cover every table that clears the floor.</summary>
    FullyMeasured,

    /// <summary>
    /// Statistics were stored, and the evidence says nothing on the target clears the floor, so neither the floor
    /// arm nor a coverage ratio can be claimed.
    ///
    /// <para>Reachable because the evidence spans <see cref="PgColumnStatsCoverage.EvidenceHoursDescription"/>
    /// while the row count spans the caller's window. A table that shrank below the floor or got dropped leaves
    /// rows with no candidate to match. Without this arm the combination took <see cref="BelowSizeFloor"/> and
    /// printed "nothing to fix" beside a non-empty result set.</para>
    /// </summary>
    EvidenceStale,
}

/// <summary>
/// One <see cref="PgColumnStatsCoverageArm"/>, the figures it was decided from, and the verdict sentence, as one
/// value.
///
/// <para><see cref="Census"/> (the two counts, one format for every arm) and <see cref="Cause"/> (the verdict,
/// no figures) are separate so a guard that arms are distinguishable can compare the cause. Comparing the
/// composed message would pass on the counts differing.</para>
/// </summary>
/// <param name="Census">The figures, labelled, in the same shape whatever the arm.</param>
/// <param name="Cause">The verdict and its remedy, carrying no counts.</param>
public readonly record struct PgColumnStatsCoverageVerdict(
    PgColumnStatsCoverageArm Arm,
    string Census,
    string Cause)
{
    /// <summary>The census then the cause, for the surfaces that print one string.</summary>
    public string Message => Census + " " + Cause;
}

/// <summary>
/// Which of <c>pg_column_stats</c>' outcomes produced a given row count, and the one sentence that says so
/// (#3154). The collector had two legitimate empties, the size floor and <c>pg_stats</c>' privilege filter,
/// and the reads recited both without selecting either. The store measurements are on #3154.
///
/// <para>The evidence is already in the store, from <c>pg_table_bloat_stats</c>: it measures every table at or
/// above 1 MB and carries <c>estimate_unavailable</c>, TRUE whenever a column has no <c>pg_stats</c> row (same
/// filter, view and login). So the arm is answered at read time and no monitored server is touched.</para>
///
/// <para><c>estimate_unavailable = false</c> is sufficient proof of visibility, which is what
/// <see cref="PgColumnStatsCoverageArm.CollectionFault"/> rests on. The converse is weaker: the flag is also set
/// by a <c>name</c>-typed column and by <c>reltuples &lt; 0</c>. Those were negligible on measured stores, so
/// <see cref="PgColumnStatsCoverageArm.StatisticsNotVisible"/> names the privilege filter and says "confirmed
/// readable" rather than claiming certainty.</para>
///
/// <para>Pure policy with no clock or I/O, so one classifier serves the MCP tool and the WPF panel and the arm
/// selection is assertable without a store.</para>
/// </summary>
public static class PgColumnStatsCoverage
{
    /// <summary>
    /// The remedy sentence, one copy. The PostgreSQL 14+ role restores agreement with a superuser's numbers
    /// (#2542). The explicit GRANT covers 13, which has no such role.
    /// </summary>
    public const string PrivilegeRemedy =
        "Remedy: grant the monitoring login read access to the tables - GRANT pg_read_all_data TO <login> on "
        + "PostgreSQL 14 and above, or GRANT SELECT on the tables themselves on 13, both verified to restore "
        + "the statistics in full. Row-level security empties the same view by the same filter, so check for "
        + "policies on these tables if the grant is already in place.";

    /// <summary>
    /// What the census prints where a count should be and there is no measurement. A word, never a zero: "0
    /// tables above the floor" is a finding and "we did not look" is not.
    /// </summary>
    public const string NotMeasured = "not measured";

    /// <summary>
    /// How far back the evidence counts are measured. The store reader applies this rather than holding its own
    /// copy, because the figure appears in operator-facing text.
    ///
    /// <para>A day because <c>pg_column_stats</c> runs daily. Deliberately not the caller's window (see the store
    /// reader's <c>EvidenceStart</c> and <see cref="PgColumnStatsCoverageArm.EvidenceStale"/>).</para>
    /// </summary>
    public const int EvidenceHours = 24;

    /// <summary>
    /// The census label for the span the two counts are measured over, derived from
    /// <see cref="EvidenceHours"/>. The row count spans the caller's window instead, so a reader drawing a ratio
    /// has to know that (see <see cref="PgColumnStatsCoverageArm.EvidenceStale"/>).
    /// </summary>
    public static readonly string EvidenceHoursDescription =
        "measured over the last " + EvidenceHours.ToString(CultureInfo.InvariantCulture) + "h";

    /// <summary>
    /// The arm that produced <paramref name="storedColumnRows"/>, the counts it was decided from, and the
    /// sentence for it.
    ///
    /// <para>Order is load-bearing. <paramref name="evidenceCollectorRan"/> is asked first, because an absent
    /// evidence collector would otherwise answer <see cref="PgColumnStatsCoverageArm.BelowSizeFloor"/>, an
    /// all-clear built on no measurement. The floor comes next, then the two arms that need the visible count.</para>
    /// </summary>
    /// <param name="evidenceCollectorRan">
    /// Whether <c>pg_table_bloat_stats</c> ran for this server in the evidence window. A run, not a row count: a
    /// run that stored no rows is what establishes <see cref="PgColumnStatsCoverageArm.BelowSizeFloor"/>.
    /// </param>
    /// <param name="candidateTables">
    /// Distinct tables whose latest measurement in the window is at or above
    /// <see cref="PgColumnStatsCollector.MinimumRelPages"/>.
    /// </param>
    /// <param name="tablesWithVisibleStatistics">
    /// How many of <paramref name="candidateTables"/> had every column's <c>pg_stats</c> row readable by this
    /// login (<c>estimate_unavailable = false</c>).
    /// </param>
    /// <param name="storedColumnRows">Column statistic rows the read actually returned.</param>
    public static PgColumnStatsCoverageVerdict Classify(
        bool evidenceCollectorRan,
        int candidateTables,
        int tablesWithVisibleStatistics,
        int storedColumnRows)
    {
        if (!evidenceCollectorRan)
        {
            return new PgColumnStatsCoverageVerdict(
                PgColumnStatsCoverageArm.Undetermined,
                Census(null, null, storedColumnRows),
                "WHICH cause produced this cannot be established. pg_table_bloat_stats supplies both counts "
                + "above and recorded no run for this server in this window; it collects on WRITERS only "
                + "and hourly, so a read replica - where pg_column_stats does run - and a window shorter "
                + "than an hour both legitimately have no evidence here. So this read will not say whether "
                + "the size floor, the pg_stats privilege filter or a collection fault is responsible, and "
                + "it will not guess.");
        }

        var census = Census(candidateTables, tablesWithVisibleStatistics, storedColumnRows);

        if (candidateTables <= 0)
        {
            /* The ROW COUNT is asked before the floor verdict is claimed, because the two figures are
               measured over different spans and can therefore disagree. Rows in hand say tables DID clear
               the floor when they were collected, whatever the evidence says about now - so "nothing is
               large enough" is a statement the data sitting beside it contradicts. */
            if (storedColumnRows > 0)
            {
                return new PgColumnStatsCoverageVerdict(
                    PgColumnStatsCoverageArm.EvidenceStale,
                    census,
                    "CAUSE: cannot be attributed - the evidence and the rows describe different "
                    + "populations. Statistics were stored, so tables DID clear the floor when they were "
                    + "collected, yet no table clears it in the evidence window. The two are measured over "
                    + "different spans, so a table that has since shrunk below the floor, been truncated or "
                    + "been dropped produces exactly this. Read the rows as describing tables that may no "
                    + "longer qualify, and do not read this as full coverage or as an absence of problems.");
            }

            return new PgColumnStatsCoverageVerdict(
                PgColumnStatsCoverageArm.BelowSizeFloor,
                census,
                "CAUSE: the size floor. No table on this server is large enough for this collector to read, "
                + "so there was nothing to collect - statistics on a table that small cannot produce a "
                + "misestimate worth reading. Not a privilege problem, and nothing to fix.");
        }

        if (storedColumnRows <= 0)
        {
            if (tablesWithVisibleStatistics <= 0)
            {
                return new PgColumnStatsCoverageVerdict(
                    PgColumnStatsCoverageArm.StatisticsNotVisible,
                    census,
                    "CAUSE: the privilege filter, not the size floor. Tables clear the floor and not one of "
                    + "them has column statistics confirmed readable by this monitoring login, so pg_stats - "
                    + "a view over pg_statistic filtered by has_column_privilege - returned an empty result "
                    + "and no error at all. The statistics exist on the target; this login cannot see them. "
                    + PrivilegeRemedy);
            }

            return new PgColumnStatsCoverageVerdict(
                PgColumnStatsCoverageArm.CollectionFault,
                census,
                "CAUSE: neither legitimate one - this is a COLLECTION FAULT. Tables clear the floor AND some "
                + "of them have column statistics this login CAN read, and nothing was stored anyway. The "
                + "floor does not explain it and the privilege filter does not explain it, so the collector "
                + "or its query is wrong. Raise it rather than reading the empty as healthy statistics.");
        }

        if (tablesWithVisibleStatistics < candidateTables)
        {
            return new PgColumnStatsCoverageVerdict(
                PgColumnStatsCoverageArm.PartialVisibility,
                census,
                "PARTIAL COVERAGE, not a clean bill of health. Fewer tables have statistics confirmed "
                + "readable by this monitoring login than clear the floor, so the columns of the rest are "
                + "ABSENT from the ranking rather than unremarkable in it. "
                + PrivilegeRemedy);
        }

        return new PgColumnStatsCoverageVerdict(
            PgColumnStatsCoverageArm.FullyMeasured,
            census,
            "FULL COVERAGE: every table above the floor is represented, with none withheld by the pg_stats "
            + "privilege filter. The ranking describes the whole of what this collector reads. That is a "
            + "statement about the collected census, not about the page in front of you: a page cut at its "
            + "limit shows only the first columns of it.");
    }

    /// <summary>
    /// The verdict when the evidence read itself failed. <see cref="PgColumnStatsCoverageArm.Undetermined"/> with
    /// its own wording, because an unreadable store is a monitoring-side fault and an absent evidence collector is
    /// the design working. Kept here so every coverage sentence is pinned in one file.
    /// </summary>
    public static PgColumnStatsCoverageVerdict EvidenceUnreadable(int storedColumnRows) =>
        new(PgColumnStatsCoverageArm.Undetermined,
            Census(null, null, storedColumnRows),
            "WHICH cause produced this cannot be established: the monitoring store read that supplies the "
            + "counts above FAILED. That is a monitoring-side fault rather than anything about the target, so "
            + "check collection health for THIS store - and read nothing about the target's statistics into "
            + "it either way.");

    /// <summary>
    /// The two counts and the row count, labelled, in the one format every arm uses. Nulls render as
    /// <see cref="NotMeasured"/>.
    ///
    /// <para>The floor is quoted from <see cref="PgColumnStatsCollector.MinimumRelPages"/> so it matches the
    /// query. Figures are formatted invariantly because the MCP answer is parsed by machines and the viewer
    /// runs under any host locale.</para>
    /// </summary>
    private static string Census(int? candidateTables, int? tablesWithVisibleStatistics, int storedColumnRows) =>
        "Tables at or above the " + Figure(PgColumnStatsCollector.MinimumRelPages) + " page floor ("
        + EvidenceHoursDescription + "): " + Figure(candidateTables)
        + ". Of those, with column statistics this monitoring login can read: "
        + Figure(tablesWithVisibleStatistics)
        + ". Column statistic rows returned (over the window you asked for): "
        + Figure(storedColumnRows) + ".";

    private static string Figure(long? value) =>
        value is { } present ? present.ToString("N0", CultureInfo.InvariantCulture) : NotMeasured;
}
