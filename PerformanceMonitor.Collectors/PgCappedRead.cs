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
/// Whether a capped read shows the rows the reader came for, and if not, whether a higher limit would help (#3424,
/// #3425, #3435). "Truncated" cannot tell a top-N cut from wanted rows pushed past every permitted limit (#3278).
/// <para>Fails toward the worse label: a response exactly on its limit cannot show a further row, so
/// <see cref="PgCappedReach.Complete"/> needs it to come back short.</para>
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
    /// below everything present.
    /// <para>Only from <see cref="PgOrderSemantics.Ranked"/> (#3435).</para>
    /// </summary>
    RankedTail,

    /// <summary>
    /// Part of the wanted population is outside the response and a higher permitted limit would reach more. It can show
    /// zero wanted rows. A grouped read's capped page lands here (#3435), so it claims only that rows are missing.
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
/// A <see cref="PgCappedReach"/> with the figures and sentence. The arm is derived from the figures and
/// <see cref="Order"/> (#3435), so no construction is contradictory, and <c>default</c> is
/// <see cref="PgCappedReach.Unreachable"/>.
/// </summary>
/// <param name="Order">What the read's ordering means, gating <see cref="PgCappedReach.RankedTail"/>.</param>
/// <param name="RowsAhead">Rows ordered ahead of the wanted population.</param>
/// <param name="WantedRows">The wanted population size over the server, not the page.</param>
/// <param name="ReturnedRows">Rows returned, to tell short of the limit from exactly on it.</param>
/// <param name="Limit">The caller's row limit.</param>
/// <param name="MaxLimit">The surface's maximum row limit.</param>
/// <param name="Remedy">What reaches the data, appended to <see cref="Cause"/> when the caller must act.</param>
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
    /// The arm. Complete needs the read to come back short of its limit. RankedTail is checked first, since
    /// <see cref="ReachableRows"/> can equal <see cref="WantedRows"/> while the read sits on its limit (#3435). A leading
    /// block of exactly <see cref="MaxLimit"/> fills the largest response, hence <c>&gt;=</c>.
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
    /// How many wanted rows a limit can show. Min then floor, not a clamp, which throws if bounds cross on a negative
    /// <see cref="WantedRows"/>.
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
    /// <param name="rowsAhead">Rows ordered ahead of the wanted population. Negative is unknown, so large, not zero.</param>
    /// <param name="wantedRows">The wanted population size over the server.</param>
    /// <param name="returnedRows">Rows returned, to tell short of the limit from exactly on it.</param>
    /// <param name="limit">The caller's row limit.</param>
    /// <param name="maxLimit">The surface's maximum. Pass the shared constant, never a literal.</param>
    /// <param name="order">Whether the read's ORDER BY ranks or groups the wanted population.</param>
    /// <param name="remedy">What reaches the data, appended to the cause when the caller must act.</param>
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
