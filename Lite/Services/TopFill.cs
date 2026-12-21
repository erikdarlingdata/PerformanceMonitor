/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// #5313: the bounded fill behind Lite's Top Queries and Query Store top reads, the twin of Darling's <c>TopFill</c>. Those
/// statements rank candidate groups, look up each one's newest text, drop the WAITFOR shells, then cap at <c>top</c>. When a
/// window's top groups hold more shells than the over-fetch of five covers (a WAITFOR runs long, so the Query Store duration
/// ranking puts them high), the page comes up short. This asks again with a larger candidate limit while the page is short and
/// the last round filled its candidate limit, up to <see cref="MaxRounds"/> rounds and <c>top + </c>
/// <see cref="MaxExtraCandidates"/> candidates. Round one is <c>top + 5</c>.
/// <para>Each round reports how many candidates its ranking produced, so a round whose candidates were all trimmed still says
/// whether more exist.</para>
/// </summary>
internal static class TopFill
{
    /// <summary>Round one's over-fetch, the value the statements used before the fill.</summary>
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
    /// The next round's candidate limit, or null when the page is done: it holds <paramref name="top"/> rows, the last round did
    /// not fill its limit, the round bound is reached, or the limit cannot grow.
    /// </summary>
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

    /// <summary>Runs <paramref name="round"/> with each candidate limit in turn and returns the last round's rows.</summary>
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
    /// #8570: the same fill with no round or candidate bound, for an existence test. It grows the limit by
    /// <see cref="Growth"/> until the page holds <paramref name="top"/> rows or a round ranks fewer candidates than its limit,
    /// so an empty page means no showable group exists. The bounded <see cref="RunAsync{T}"/> stops after
    /// <see cref="MaxRounds"/>, where a short page can still leave showable groups unranked.
    /// </summary>
    public static async Task<List<T>> RunUntilExhaustedAsync<T>(int top, Func<int, Task<(List<T> Rows, int CandidateCount)>> round)
    {
        ArgumentNullException.ThrowIfNull(round);
        var candidates = FirstCandidates(top);
        while (true)
        {
            var (rows, candidateCount) = await round(candidates).ConfigureAwait(false);
            if (rows.Count >= top || candidateCount < candidates || candidates == int.MaxValue)
            {
                return rows;
            }

            candidates = Clamp((long)candidates * Growth);
        }
    }

    private static int Clamp(long value) => (int)Math.Min(value, int.MaxValue);
}
