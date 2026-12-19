/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The decision behind <see cref="PgTargetFactKeys.JitShare"/> (#12054): a statement whose JIT compile time is a large share of its
/// execution plus JIT time in the window. JIT is on by default through PostgreSQL 18 and, when its cost threshold sits below a statement's real cost, it
/// adds compile time to every execution that nothing else shows. The remedy is a setting: raise <c>jit_above_cost</c>, or turn <c>jit</c> off
/// for the statement's role or database.
///
/// <para>The share is JIT time over execution time plus JIT time, a lower bound that never passes 100 percent: generation is not part of the extension's
/// <c>total_exec_time</c> while optimization and emission are, so JIT time over execution time alone can pass 100 (#12054). A statement counts when its
/// share is at least <see cref="MinShare"/> AND at least <see cref="MinJitMs"/>
/// in the window. The share alone would fire on a statement that ran once and compiled for 30 ms against a 100 ms run, which costs nothing
/// worth a setting change, so the absolute floor keeps the finding for compile time that adds up. A statement with no JIT figure (a target
/// below PostgreSQL 15, or a window of rows stored before the columns existed) is not counted: no figure is not a zero share and is not a
/// high one.</para>
///
/// <para>unmeasured: both bars are chosen, not measured. Calibrate against the fired rate of <c>PG_JIT_SHARE</c> and the JIT share
/// distribution of the top statements before relying on them.</para>
/// </summary>
public static class JitShareFinding
{
    /// <summary>JIT time over execution plus JIT time at or above which a statement counts. unmeasured: chosen, a quarter of the statement's time.</summary>
    public const double MinShare = 0.25;

    /// <summary>JIT compile time, in milliseconds over the window, at or above which a statement counts. unmeasured: chosen, five seconds.</summary>
    public const double MinJitMs = 5000;

    /// <summary>The fact metadata key carrying how many statements met both bars.</summary>
    public const string StatementsKey = "statements";

    /// <summary>The fact metadata key carrying the worst statement's JIT time in milliseconds.</summary>
    public const string JitTimeMsKey = "jit_time_ms";

    /// <summary>The fact metadata key carrying the worst statement's execution time in milliseconds.</summary>
    public const string TotalExecMsKey = "total_exec_ms";

    /// <summary>One statement's window figures. <paramref name="JitTimeMs"/> is null when the source reported no JIT columns.</summary>
    public readonly record struct Statement(long QueryId, long TotalExecMs, double? JitTimeMs);

    /// <summary>The statements that met both bars and the worst of them, the one with the largest share.</summary>
    public sealed record Verdict(int Count, Statement Worst, double WorstShare);

    /// <summary>Null when no statement meets both bars.</summary>
    public static Verdict? Decide(IEnumerable<Statement> statements)
    {
        var count = 0;
        Statement worst = default;
        var worstShare = 0d;
        foreach (var s in statements)
        {
            if (s.JitTimeMs is not { } jit || s.TotalExecMs <= 0) continue;
            var share = jit / (s.TotalExecMs + jit);
            if (share < MinShare || jit < MinJitMs) continue;
            count++;
            if (share > worstShare)
            {
                worst = s;
                worstShare = share;
            }
        }

        return count == 0 ? null : new Verdict(count, worst, worstShare);
    }
}
