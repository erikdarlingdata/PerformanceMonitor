/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #5313: the bounded fill behind the Top Queries reads, which drop WAITFOR shells after ranking and can come up short. It
/// re-asks with a larger candidate limit while the page is short and the last round filled its limit, for at most
/// <see cref="MaxRounds"/> rounds and never past <c>top + </c><see cref="MaxExtraCandidates"/>.
/// <para>The candidate count comes on its own row (<see cref="ReadPageAsync{T}"/>), so a round with all candidates trimmed does
/// not read as exhausted: <c>page_ord</c>, the last column, is NULL on that row.</para>
/// </summary>
public static class TopFill
{
    /// <summary>Round one's over-fetch, the value the statements used before the fill (#5313).</summary>
    public const int FirstExtra = 5;

    /// <summary>Most rounds one read may run, the first included.</summary>
    public const int MaxRounds = 3;

    /// <summary>Each later round asks for this many times the previous candidate limit.</summary>
    public const int Growth = 4;

    /// <summary>The candidate limit never passes <c>top + MaxExtraCandidates</c>.</summary>
    public const int MaxExtraCandidates = 200;

    /// <summary>The first round's candidate limit.</summary>
    public static int FirstCandidates(int top) => Clamp((long)top + FirstExtra);

    /// <summary>
    /// #5815: the largest candidate limit <see cref="RunAsync{T}"/> could reach for <paramref name="top"/>. One run at it equals
    /// the rounds, since candidates are a prefix of one fixed order. The Query Store read runs once at it, because batch text
    /// resolution measured cheaper than the per-row lookup (#10417).
    /// </summary>
    public static int FinalCandidates(int top)
    {
        var candidates = FirstCandidates(top);
        for (var round = 1; ; round++)
        {
            var next = NextCandidates(top, round, candidates, returned: 0, candidateCount: candidates);
            if (next is null)
            {
                return candidates;
            }

            candidates = next.Value;
        }
    }

    /// <summary>
    /// The next round's candidate limit, or null when the page is full, candidates ran out, rounds are used up or it cannot grow.
    /// </summary>
    /// <param name="top">Rows the caller asked for.</param>
    /// <param name="round">The round just run, 1-based.</param>
    /// <param name="candidates">That round's candidate limit.</param>
    /// <param name="returned">Rows it returned after the WAITFOR trim.</param>
    /// <param name="candidateCount">Candidates pass 1 produced, as reported (0 when none).</param>
    public static int? NextCandidates(int top, int round, int candidates, int returned, int candidateCount)
    {
        if (returned >= top || round >= MaxRounds || candidateCount < candidates)
        {
            return null;
        }

        var cap = Clamp((long)top + MaxExtraCandidates);
        var next = Math.Min(cap, Clamp((long)candidates * Growth));
        return next > candidates ? next : null;
    }

    /// <summary>
    /// Runs <paramref name="round"/> with each candidate limit in turn and returns the last round's rows. The
    /// delegate returns that round's rows and its candidate count (<see cref="NextCandidates"/>).
    /// </summary>
    public static async Task<List<T>> RunAsync<T>(int top, Func<int, Task<(List<T> Rows, int CandidateCount)>> round)
    {
        ArgumentNullException.ThrowIfNull(round);
        var candidates = FirstCandidates(top);
        for (var n = 1; ; n++)
        {
            var (rows, candidateCount) = await round(candidates).ConfigureAwait(false);
            var next = NextCandidates(top, n, candidates, rows.Count, candidateCount);
            if (next is null)
            {
                return rows;
            }

            candidates = next.Value;
        }
    }

    /// <summary>
    /// Reads one round's result: every row whose <paramref name="pageOrdinal"/> column (<c>page_ord</c>) is not NULL is a
    /// page row, mapped by <paramref name="map"/>. The column after it is <c>candidate_count</c>, which every row carries.
    /// </summary>
    public static async Task<(List<T> Rows, int CandidateCount)> ReadPageAsync<T>(
        DbDataReader reader, int pageOrdinal, Func<DbDataReader, T> map, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(reader);
        ArgumentNullException.ThrowIfNull(map);
        var rows = new List<T>();
        var candidateCount = 0;
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            candidateCount = reader.IsDBNull(pageOrdinal + 1)
                ? 0
                : Convert.ToInt32(reader.GetValue(pageOrdinal + 1), CultureInfo.InvariantCulture);
            if (!reader.IsDBNull(pageOrdinal))
            {
                rows.Add(map(reader));
            }
        }

        return (rows, candidateCount);
    }

    private static int Clamp(long value) => (int)Math.Min(value, int.MaxValue);
}
