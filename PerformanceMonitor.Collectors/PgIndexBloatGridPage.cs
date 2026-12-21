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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// One graphical grid of <c>pg_index_bloat</c> rows, composed so the answered indexes are REACHED without the answerless ones losing the lead (#3434).
///
/// <para>A grid that fetches one capped page in the read's own order shows 100% answerless rows whenever that population outnumbers the cap, because answerless
/// rows sort FIRST by design (#3278: the index nobody can model is the likeliest big win). #3431 gave the read an <c>answered_only</c> filter, and this grid uses it.</para>
///
/// <para>Reach, not order. The grid keeps the read's order (answerless first, then answered by reclaimable bytes) and truncates the LEADING block, reserving a
/// fraction for the answered ranking. Changing the sort would hide the gaps, which is #3278's defect the other way.</para>
///
/// <para>Disjoint by PREDICATE, not by key comparison. The leading page contributes only the rows <c>hasNoAnswer</c> accepts and the answered page only the
/// rows it rejects, so no index appears twice however the reads overlap. A caller that forgot <c>answered_only</c> loses rows from the trailing block instead
/// of duplicating them.</para>
///
/// <para>Pure policy: no clock, no I/O, no knowledge of the row, so the composition and its sentence can be asserted without a store or a UI thread
/// (the WPF surface cannot be rendered on the build hosts).</para>
/// </summary>
/// <param name="Rows">What the grid shows, in order: the answerless block, then the answered ranking.</param>
/// <param name="AnswerlessShown">How many rows of <paramref name="Rows"/> have no answer. They are its leading entries.</param>
/// <param name="AnsweredShown">How many rows of <paramref name="Rows"/> carry an answer. They are its trailing entries.</param>
/// <param name="AnswerlessNotShown">Answerless rows THE READS RETURNED that the grid does not show. A page figure, never a population one,
/// since both reads are capped. The coverage census states the population.</param>
/// <param name="AnsweredNotShown">Answered rows THE READS RETURNED that the grid does not show, on the same terms.</param>
/// <param name="ReclaimableBytesShown">The ranked figure summed over <paramref name="Rows"/>, so the grid and its sentence cannot be summed over two row sets.</param>
/// <param name="GridLimit">The caller's row cap, as applied.</param>
public readonly record struct PgIndexBloatGridPage<TRow>(
    IReadOnlyList<TRow> Rows,
    int AnswerlessShown,
    int AnsweredShown,
    int AnswerlessNotShown,
    int AnsweredNotShown,
    long ReclaimableBytesShown,
    int GridLimit)
{
    /// <summary>
    /// Whether the grid reaches an answered index at all. The one property this composition exists to make
    /// true, exposed so a consumer branches on it rather than re-deriving it from the counts.
    /// </summary>
    public bool ReachesAnAnswer => AnsweredShown > 0;

    /// <summary>
    /// Whether the answered ranking cost the answerless block any of its rows — true only when the
    /// answerless population would otherwise have filled the grid on its own.
    /// </summary>
    public bool TheLeadWasTruncatedForTheAnswers => AnswerlessNotShown > 0 && AnsweredShown > 0;

    /// <summary>
    /// What THIS GRID is, in figures, for the panel note to print beside the coverage census.
    ///
    /// <para>Every number is a count of <see cref="Rows"/> and nothing else, composed in the same value as the rows so a note cannot describe a different
    /// population than the grid beside it (#3434). The sentence points at the census for the server's population, because both reads are capped.</para>
    ///
    /// <para>The cut is explained by what the answered ranking ACTUALLY took, never by the reserve share. <see cref="PgIndexBloatGridBudget.AnsweredReserveFor"/>
    /// is a ceiling, so where the answered population is smaller than the share, the block withheld from the lead is the population. Printing the share would
    /// state a number the reader's arithmetic contradicts (200-row grid, 1 answered index, 50 reserved beside a cut at 199). <c>GridLimit - AnsweredShown ==
    /// AnswerlessShown</c> holds wherever this branch prints.</para>
    /// </summary>
    public string Composition =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"THIS GRID holds {CountText.Plural(AnswerlessShown, "index", "indexes")} with NO answer, listed first, and "
            + $"{CountText.Plural(AnsweredShown, "answered index", "answered indexes")} behind {(AnswerlessShown == 1 ? "it" : "them")} ranked by reclaimable bytes. Those are "
            + $"counts of the grid and not of the server - the census above is the population, and this "
            + $"grid is two capped reads of it.")
        + (TheLeadWasTruncatedForTheAnswers
            ? string.Create(
                CultureInfo.InvariantCulture,
                $"  The answerless block is CUT at {AnswerlessShown:N0} of the "
                + $"{AnswerlessShown + AnswerlessNotShown:N0} this read returned, because the answered "
                + $"ranking behind it took {AnsweredShown:N0} of the {CountText.Plural(GridLimit, "row")}. A SHARE of "
                + $"every grid is reserved for that ranking, or the answerless rows fill the grid at "
                + $"their own population size - they sort first by design - and no answer appears at any "
                + $"row cap.")
            : string.Empty)
        + (AnsweredNotShown > 0
            ? string.Create(
                CultureInfo.InvariantCulture,
                $"  {CountText.Plural(AnsweredNotShown, "further answered index", "further answered indexes")} this read returned {(AnsweredNotShown == 1 ? "ranks" : "rank")} below the "
                + $"ones shown and {(AnsweredNotShown == 1 ? "is" : "are")} not in the grid.")
            : string.Empty);
}

/// <summary>
/// Composes a <c>pg_index_bloat</c> grid from the read's default page and its <c>answered_only</c> page (#3434). See <see cref="PgIndexBloatGridPage{TRow}"/>.
/// </summary>
public static class PgIndexBloatGridBudget
{
    /// <summary>
    /// The share of a grid reserved for the answered ranking, as a divisor: one quarter.
    ///
    /// <para>A share and not a count, because the surfaces cap at different sizes (200 rows in the desktop viewer, 25 on the web dashboard), so a fixed reserve is
    /// most of the smaller grid or a rounding error in the larger.</para>
    ///
    /// <para>A quarter keeps three quarters for the answerless block, so the gaps still lead (#3278), while the answers get a page large enough to be a ranking.</para>
    /// </summary>
    public const int AnsweredReserveDivisor = 4;

    /// <summary>
    /// How many rows of a grid of <paramref name="gridLimit"/> are reserved for the answered ranking.
    ///
    /// <para>Floored at one for any non-empty grid, which makes "an answered index is reachable" true at every limit. Without it a grid of three rows
    /// reserves nothing and reproduces the defect at a smaller cap.</para>
    ///
    /// <para>At a one-row grid the floor is the whole grid, so that row is the top answer rather than a gap. The shipped caps are 200 and 25.</para>
    /// </summary>
    public static int AnsweredReserveFor(int gridLimit) =>
        gridLimit <= 0 ? 0 : Math.Max(1, gridLimit / AnsweredReserveDivisor);

    /// <summary>
    /// The grid, its figures and the sentence describing them as ONE value, so no surface renders the rows without the figures.
    /// </summary>
    /// <param name="leadingPage">The read's DEFAULT page, in #3278's answerless-first order. Only the rows with no answer are taken from it, since its answered tail
    /// is a prefix of <paramref name="answeredPage"/>'s ranking and would duplicate rows.</param>
    /// <param name="answeredPage">The same read under <c>answered_only</c>: the answered population ranked by reclaimable bytes, with nothing ahead of it.</param>
    /// <param name="hasNoAnswer">Whether a row carries a reason instead of an answer. The ONLY trust predicate is the absence of a stored reason. The <c>est_</c>
    /// intermediates are populated on every answerless row, so keying on one would accept them all (#3278).</param>
    /// <param name="reclaimableBytes">The figure the grid is ranked by, per row, for the total the note prints. Zero for a row that has none.</param>
    /// <param name="gridLimit">The grid's row cap. Bounded because a WPF DataGrid asked to realise a fleet-sized census hangs the UI thread.</param>
    public static PgIndexBloatGridPage<TRow> Compose<TRow>(
        IReadOnlyList<TRow> leadingPage,
        IReadOnlyList<TRow> answeredPage,
        Func<TRow, bool> hasNoAnswer,
        Func<TRow, long> reclaimableBytes,
        int gridLimit)
    {
        ArgumentNullException.ThrowIfNull(leadingPage);
        ArgumentNullException.ThrowIfNull(answeredPage);
        ArgumentNullException.ThrowIfNull(hasNoAnswer);
        ArgumentNullException.ThrowIfNull(reclaimableBytes);

        var limit = Math.Max(0, gridLimit);

        /* FILTERED ON BOTH SIDES, so disjointness is a property of this function rather than of the
           parameters it was handed. The leading page keeps only what has no answer and the answered page
           only what has one, so an index cannot appear twice however the two reads overlap - and a caller
           that forgot answered_only loses rows from the trailing block instead of duplicating them. */
        var answerless = new List<TRow>(leadingPage.Count);
        foreach (var row in leadingPage)
        {
            if (hasNoAnswer(row))
            {
                answerless.Add(row);
            }
        }

        var answered = new List<TRow>(answeredPage.Count);
        foreach (var row in answeredPage)
        {
            if (!hasNoAnswer(row))
            {
                answered.Add(row);
            }
        }

        /* THE RESERVE IS SPENT ONLY ON ANSWERS THAT EXIST, so a server with none gives the whole grid to
           the answerless rows and the composition is the unmodified read. And the answered side then takes
           whatever the answerless block did not need, so a small answerless population still shows the
           same long ranking it does today - the reserve is a floor under the answers, never a ceiling. */
        var answerlessShown = Math.Min(answerless.Count, Math.Max(0, limit - Math.Min(answered.Count, AnsweredReserveFor(limit))));
        var answeredShown = Math.Min(answered.Count, Math.Max(0, limit - answerlessShown));

        var rows = new List<TRow>(answerlessShown + answeredShown);
        for (var i = 0; i < answerlessShown; i++)
        {
            rows.Add(answerless[i]);
        }

        for (var i = 0; i < answeredShown; i++)
        {
            rows.Add(answered[i]);
        }

        var bytes = 0L;
        foreach (var row in rows)
        {
            bytes += reclaimableBytes(row);
        }

        return new PgIndexBloatGridPage<TRow>(
            rows,
            answerlessShown,
            answeredShown,
            answerless.Count - answerlessShown,
            answered.Count - answeredShown,
            bytes,
            limit);
    }
}
