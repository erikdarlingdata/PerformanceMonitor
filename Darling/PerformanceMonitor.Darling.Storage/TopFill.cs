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
/// #5313: the bounded fill behind the Top Queries reads. They rank candidate groups, look up each one's latest text,
/// drop the WAITFOR shells and cap at <c>top</c>. A fixed over-fetch of five returns a short page when a window's
/// top groups hold more shells, so this asks again with a larger candidate limit while the page is short and the
/// last round filled its whole candidate limit. At most <see cref="MaxRounds"/> rounds, and the limit never passes
/// <c>top + </c><see cref="MaxExtraCandidates"/>.
/// <para>Each round reports its candidate count on its own row, not on the page rows (<see cref="ReadPageAsync{T}"/>):
/// a round whose candidates were all trimmed returns no page row and would read as exhausted. Each statement ends
/// <c>SELECT p.*, c.candidate_count FROM (count) AS c LEFT JOIN page AS p ON TRUE</c>, so <c>page_ord</c> (the
/// page's last column) is NULL on the row that carries only the count.</para>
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
    /// #5815: the candidate limit the last round of <see cref="RunAsync{T}"/> could reach for <paramref name="top"/>:
    /// <see cref="FirstCandidates"/> grown by <see cref="NextCandidates"/> until it stops. One run at this limit returns
    /// what the rounds return, because the candidates are a prefix of one fixed order and a page is the first
    /// <c>top</c> candidates the WAITFOR trim keeps. The Query Store read resolves text for every candidate key in one
    /// batch (#10417), which measured cheaper than the per-row lookup, so it runs once at this limit.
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
    /// The next round's candidate limit, or null when the page holds <paramref name="top"/> rows, the candidates ran
    /// out, the round bound is reached, or the limit cannot grow.
    /// </summary>
    /// <param name="top">Rows the caller asked for.</param>
    /// <param name="round">The round just run, 1-based.</param>
    /// <param name="candidates">The candidate limit that round ran with.</param>
    /// <param name="returned">Rows that round returned after the WAITFOR trim.</param>
    /// <param name="candidateCount">How many candidates pass 1 produced, as the round reported it (0 when it found none).</param>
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
