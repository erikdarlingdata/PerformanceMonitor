/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// What a capped read's ordering means (#3435). A ranking cut leaves the tail of the ranking. A grouping cut leaves
/// some groups and not others, and counts alone cannot tell the two apart, so the surface declares which it has.
/// <see cref="Grouped"/> is first so a <c>default</c> verdict claims the weaker label.
/// </summary>
public enum PgOrderSemantics
{
    /// <summary>
    /// The order partitions the rows into groups. <c>get_pg_extensions</c> (relevance band, state, database) is this:
    /// a cut removes whole databases, so an install census from the surviving rows can report an extension as
    /// installed nowhere. Classifies as <see cref="PgCappedReach.Partial"/>, never
    /// <see cref="PgCappedReach.RankedTail"/>.
    /// </summary>
    Grouped,

    /// <summary>
    /// The order ranks the wanted population by something worth acting on, so everything cut off ranks below the rows
    /// returned. <c>get_pg_index_bloat</c> (reclaimable bytes descending) is this, and the only order
    /// <see cref="PgCappedReach.RankedTail"/> may be claimed from.
    /// </summary>
    Ranked,
}

/// <summary>
/// Whether a capped read shows the rows the reader came for, and if not, whether raising the limit would help
/// (#3424, #3425, #3435).
///
/// <para>An ordering that places one population ahead of another can push the wanted rows past every permitted
/// limit. "Truncated" cannot tell that from "you saw the top 25 of 726". Measurements are on #3424 and #3425:
/// <c>get_pg_index_bloat</c> sorts answerless rows first by design (#3278), and <c>get_pg_extensions</c> sorts
/// non-relevant rows last.</para>
///
/// <para>It fails toward the worse label. A response sitting exactly on its limit cannot show whether there was
/// one more row, so <see cref="PgCappedReach.Complete"/> needs the read to come back short of its limit.</para>
///
/// <para>Pure policy with no clock or I/O, so the arm selection is assertable without a store and both tools
/// share one classifier.</para>
/// </summary>
public enum PgCappedReach
{
    /// <summary>
    /// The population the reader wants is entirely inside the response: nothing the ordering placed ahead of
    /// it displaced any of it, and the read came back short of its own limit.
    /// </summary>
    Complete,

    /// <summary>
    /// The response starts at the top of the wanted population and is cut at the limit, so everything missing ranks
    /// below everything present. The page is a smaller answer, not a different one, and the denominator still
    /// shows it is a top-N.
    ///
    /// <para>Reachable only from <see cref="PgOrderSemantics.Ranked"/> (#3435). <see cref="PgCappedReachVerdict.Reach"/>
    /// is derived from the verdict's figures and declared order, so a grouped verdict cannot name this arm.</para>
    /// </summary>
    RankedTail,

    /// <summary>
    /// Part of the wanted population is outside the response, and a larger permitted limit would reach more of it.
    ///
    /// <para>Reachable with zero rows shown: a limit of 25 behind a leading block of 40 shows none of the wanted
    /// rows while the maximum of 1,000 would show all. Its remedy differs from <see cref="Unreachable"/>.</para>
    ///
    /// <para>A grouped read's capped page lands here (#3435). The arm claims only that some rows are missing, not that
    /// they rank lower. <see cref="PgCappedReachVerdict.Order"/> carries what the order is.</para>
    /// </summary>
    Partial,

    /// <summary>
    /// The rows the ordering places ahead of the wanted population are at least as many as the maximum permitted
    /// limit, so no response this surface produces can contain a wanted row. Only a filter, a different order or an
    /// aggregate reaches the data. Its own arm for the same reason as <c>EXTENSION_MISSING</c> (#3240).
    /// </summary>
    Unreachable,
}

/// <summary>
/// One <see cref="PgCappedReach"/> with every figure it was decided from and the sentence that says so, so no
/// surface can print the arm without its figures.
///
/// <para>The arm is derived, not stored (#3435): <see cref="Reach"/>, <see cref="Cause"/>,
/// <see cref="ReachableRows"/> and <see cref="ReachableAtMaxRows"/> are computed from the figures and
/// <see cref="Order"/>, so no construction, <c>with</c> expression or <c>default</c> yields a contradictory
/// verdict. <c>default</c> lands on <see cref="PgCappedReach.Unreachable"/>, the pessimistic answer.</para>
/// </summary>
/// <param name="Order">What this read's ordering means. Declared by the surface, and the gate on
/// <see cref="PgCappedReach.RankedTail"/>.</param>
/// <param name="RowsAhead">How many rows the ordering places ahead of the wanted population. Zero when the
/// response starts at the top of it.</param>
/// <param name="WantedRows">The wanted population size, measured over the server rather than the page.</param>
/// <param name="ReturnedRows">How many rows the read returned. Tells a response that stopped short of its limit
/// from one sitting exactly on it.</param>
/// <param name="Limit">The caller's row limit, as supplied.</param>
/// <param name="MaxLimit">The surface's maximum permitted row limit.</param>
/// <param name="Remedy">The filter, order or aggregate that reaches the data. Appended to <see cref="Cause"/> on
/// the two arms where the caller has to act.</param>
public readonly record struct PgCappedReachVerdict(
    PgOrderSemantics Order,
    long RowsAhead,
    long WantedRows,
    int ReturnedRows,
    int Limit,
    int MaxLimit,
    string Remedy)
{
    /// <summary>
    /// The arm, read off the figures and the declared order. Each test is the pessimistic one, in this order:
    /// <list type="number">
    /// <item><description>Complete only when the population figures agree and the read came back short of its limit,
    /// not merely equal to it.</description></item>
    /// <item><description>Nothing ahead and a ranking: the cut follows the ranking. Checked before the displaced arms
    /// because <see cref="ReachableRows"/> can equal <see cref="WantedRows"/> while the read still sits on its limit.
    /// A grouped read fails this test and falls through (#3435).</description></item>
    /// <item><description><see cref="RowsAhead"/> at least <see cref="MaxLimit"/> means no permitted limit reaches the
    /// first wanted row. <c>&gt;=</c> because a leading block of exactly <see cref="MaxLimit"/> rows fills the largest
    /// response.</description></item>
    /// </list>
    /// </summary>
    public PgCappedReach Reach =>
        ReachableRows >= WantedRows && ReturnedRows < Limit ? PgCappedReach.Complete
        : RowsAhead == 0 && Order == PgOrderSemantics.Ranked ? PgCappedReach.RankedTail
        : RowsAhead >= MaxLimit ? PgCappedReach.Unreachable
        : PgCappedReach.Partial;

    /// <summary>
    /// How many of <see cref="WantedRows"/> this caller's <see cref="Limit"/> can show. Zero is a legitimate
    /// answer and is NOT the same as <see cref="WantedRows"/> being zero.
    /// </summary>
    public long ReachableRows => ReachableAt(Limit);

    /// <summary>
    /// How many of <see cref="WantedRows"/> the maximum permitted limit could show. Separates "raise the limit" from
    /// "raising the limit cannot help" (#3278).
    /// </summary>
    public long ReachableAtMaxRows => ReachableAt(MaxLimit);

    /// <summary>
    /// What the arm means and what closes the gap. Carries no figures, so a guard comparing causes does not pass
    /// merely because figures differ.
    ///
    /// <para>One sentence per arm, saying only what that arm asserts on every order it is reachable from.</para>
    /// </summary>
    public string Cause =>
        Reach switch
        {
            PgCappedReach.Complete =>
                "COMPLETE: every row of the population you asked for is in this response.",

            PgCappedReach.RankedTail =>
                "RANKED TAIL: this response starts at the top of the population you asked for and stops at "
                + "your row limit, so nothing displaced it - these are the FIRST rows of it in this read's "
                + "own RANKING, and every row you cannot see ranks below every row you can. This arm is "
                + "reachable only from a read that declares its order a ranking, so that is the type's "
                + "guarantee rather than this sentence's. It is still a page and not the population - read "
                + "the figures above before treating it as one.",

            PgCappedReach.Unreachable =>
                "UNREACHABLE at every permitted row limit: the rows this read's ordering places ahead of the "
                + "population you asked for already fill the largest response this surface will return, so "
                + "not one row of that population can appear in it. Raising the limit is not a fix and does "
                + "not become one as the server grows. " + Remedy,

            _ =>
                "PARTIAL: part of the population you asked for is outside this response, either displaced by "
                + "rows this read's ordering places ahead of it or cut off by your row limit. WHICH rows are "
                + "missing follows this read's own order, so read the order beside these figures before "
                + "assuming the ones you have are the ones that matter. A larger limit reaches more of it, "
                + "up to the surface maximum. " + Remedy,
        };

    /// <summary>
    /// What this read's order means, true on every arm. Separate from <see cref="Cause"/> so arms compare on the
    /// cause alone, and a property of the read rather than of this response.
    /// </summary>
    public string OrderNote =>
        Order == PgOrderSemantics.Ranked
            ? "This read's order is a RANKING, so a cut follows it and what it withholds ranks below what it "
              + "returns."
            : "This read's order is a GROUPING rather than a ranking, so a cut falls BETWEEN groups: what it "
              + "withholds is other groups and not the lower-ranked remainder of the rows you have.";

    /// <summary>
    /// Whether the response is a complete statement about the wanted population. False on every arm but
    /// <see cref="PgCappedReach.Complete"/>, including a correct top-N. A new arm is incomplete unless someone says
    /// otherwise here.
    /// </summary>
    public bool IsComplete => Reach == PgCappedReach.Complete;

    /// <summary>
    /// Whether a larger permitted limit would show more of the wanted population than this caller's limit does.
    /// False on <see cref="PgCappedReach.Unreachable"/> and <see cref="PgCappedReach.Complete"/>.
    /// </summary>
    public bool ARaisedLimitWouldHelp => ReachableAtMaxRows > ReachableRows;

    /// <summary>How many rows of the wanted population this caller cannot see at all.</summary>
    public long WithheldRows => WantedRows - ReachableRows;

    /// <summary>The figures then the cause, for the surfaces that print one string.</summary>
    public string Message => Census + " " + Cause;

    /// <summary>
    /// The figures and what the order means, in one shape for every arm. Separate from <see cref="Cause"/>
    /// so the arms can be asserted distinguishable on the cause alone.
    /// </summary>
    public string Census =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"Rows the ordering places ahead of what you asked for: {RowsAhead:N0}. Rows in that population: "
            + $"{WantedRows:N0}. Of those, reachable at your limit of {Limit:N0}: {ReachableRows:N0}; "
            + $"reachable at the maximum limit of {MaxLimit:N0}: {ReachableAtMaxRows:N0}. {OrderNote}");

    /// <summary>
    /// How many wanted rows a given limit can show: the budget left after the leading block, capped by the
    /// population and floored at zero.
    ///
    /// <para>A floored minimum rather than a clamp, because a clamp throws when its bounds cross, which a negative
    /// <see cref="WantedRows"/> would do. <see cref="PgCappedRead.Classify"/> clamps figures on the way in.</para>
    /// </summary>
    private long ReachableAt(long limit) => Math.Max(0, Math.Min(limit - RowsAhead, WantedRows));
}

/// <summary>
/// Classifies whether a capped read reaches the population its reader came for (#3424, #3425). See
/// <see cref="PgCappedReach"/> and <see cref="PgOrderSemantics"/> (#3435).
/// </summary>
public static class PgCappedRead
{
    /// <summary>
    /// The arm, its figures, and what closes the gap.
    /// </summary>
    /// <param name="rowsAhead">How many rows this read's ordering places ahead of the wanted population, over the
    /// server. Negative is treated as unknown and therefore large, not as zero.</param>
    /// <param name="wantedRows">How big the wanted population is, over the server.</param>
    /// <param name="returnedRows">How many rows the read returned. Tells a response that stopped short of its
    /// limit from one sitting exactly on it.</param>
    /// <param name="limit">The caller's row limit.</param>
    /// <param name="maxLimit">The surface's maximum permitted row limit. Pass the shared constant, never a
    /// literal, so "raise the limit" is judged against the number the surface enforces.</param>
    /// <param name="order">Whether this read's ordering ranks or groups the wanted population. Pass what the
    /// read's own ORDER BY does.</param>
    /// <param name="remedy">The filter, order or aggregate that reaches the data. Appended to the cause on the
    /// two arms where the caller has to act.</param>
    public static PgCappedReachVerdict Classify(
        long rowsAhead,
        long wantedRows,
        int returnedRows,
        int limit,
        int maxLimit,
        PgOrderSemantics order,
        string remedy) =>
        /* CLAMPED, not trusted. Every one of these is a count read out of a store or handed in by a caller,
           and a negative rowsAhead would make the subtraction behind ReachableRows hand back MORE reachable
           rows than the limit allows - the arithmetic failing toward "you can see it all", which is the
           direction this whole class exists to refuse. A negative wantedRows would do the same via
           WithheldRows. Clamped HERE and only here, so the figures a verdict reports are the figures its arm
           was read from. */
        new PgCappedReachVerdict(
            order,
            Math.Max(0, rowsAhead),
            Math.Max(0, wantedRows),
            returnedRows,
            Math.Max(0, limit),
            Math.Max(0, maxLimit),
            remedy);
}
