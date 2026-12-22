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
/// One graphical grid of <c>pg_index_bloat</c> rows, composed so answered indexes are reached without the answerless
/// ones losing the lead (#3434). Answerless rows sort first by design (#3278), so one capped page could show nothing
/// else. The grid keeps that order and truncates the leading block, reserving a share for the answered ranking.
/// <para>The blocks are disjoint by predicate: the leading page gives only <c>hasNoAnswer</c> rows and the answered
/// page only the rest.</para>
/// <para>Pure, so it can be tested without a store or UI thread.</para>
/// </summary>
/// <param name="Rows">What the grid shows: the answerless block, then the answered ranking.</param>
/// <param name="AnswerlessShown">Rows of <paramref name="Rows"/> with no answer, the leading ones.</param>
/// <param name="AnsweredShown">Rows of <paramref name="Rows"/> with an answer, the trailing ones.</param>
/// <param name="AnswerlessNotShown">Answerless rows the reads returned but the grid does not show. A page figure,
/// since both reads are capped. The coverage census states the population.</param>
/// <param name="AnsweredNotShown">Answered rows returned but not shown, on the same terms.</param>
/// <param name="ReclaimableBytesShown">The ranked figure summed over <paramref name="Rows"/>.</param>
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
    /// The grid's own figures, printed beside the coverage census, which states the population.
    /// <para>Counts of <see cref="Rows"/> only (#3434). The cut is explained by what the answered ranking took, not the
    /// reserve share, which is only a ceiling (<see cref="PgIndexBloatGridBudget.AnsweredReserveFor"/>).</para>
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
    /// The share of a grid reserved for the answered ranking, as a divisor. A share, not a count, because the surfaces
    /// cap at different sizes. The answerless block keeps the lead (#3278).
    /// </summary>
    public const int AnsweredReserveDivisor = 4;

    /// <summary>
    /// Rows of a <paramref name="gridLimit"/> grid reserved for the answered ranking. At least one for a non-empty grid,
    /// so an answered index is reachable at every limit (a one-row grid then shows the top answer).
    /// </summary>
    public static int AnsweredReserveFor(int gridLimit) =>
        gridLimit <= 0 ? 0 : Math.Max(1, gridLimit / AnsweredReserveDivisor);

    /// <summary>
    /// The grid, its figures and its sentence as ONE value, so no surface renders rows without figures.
    /// </summary>
    /// <param name="leadingPage">The default page, answerless first (#3278). Only answerless rows are taken, since its
    /// answered tail would duplicate <paramref name="answeredPage"/>'s.</param>
    /// <param name="answeredPage">The same read under <c>answered_only</c>, ranked by reclaimable bytes.</param>
    /// <param name="hasNoAnswer">Whether a row carries a reason instead of an answer. Test only the stored reason: the
    /// <c>est_</c> intermediates are filled on answerless rows too (#3278).</param>
    /// <param name="reclaimableBytes">The ranking figure per row, zero for none.</param>
    /// <param name="gridLimit">The row cap, bounded so a WPF DataGrid does not hang the UI thread.</param>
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
