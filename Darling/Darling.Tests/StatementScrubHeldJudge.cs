/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;

namespace Darling.Tests;

/// <summary>
/// A statement filter session no host load can withhold a value from (#10306), for a test that runs real scrubbing and
/// asserts a value is NOT withheld. The judge is the production pattern and split with a one-minute match timeout and a
/// clock that never advances, the session budget is charged on that same held clock, and the session has a timed-out
/// memo of its own, so a value another test timed out on is not withheld here. Every verdict is the pattern's alone.
/// The product judge, its 250 ms match timeout and its withhold-on-timeout behaviour are not touched: a test that
/// asserts a value IS withheld on a timeout forces that timeout itself.
/// </summary>
internal static class StatementScrubHeldJudge
{
    private static readonly Lazy<Func<string, SensitiveStatements.Verdict>> Judge = new(() =>
        SensitiveStatements.CreateJudge(
            SensitiveStatements.Pattern,
            TimeSpan.FromMinutes(1),
            headAlternatives: SensitiveStatements.JudgeHeadAlternatives,
            clock: static () => TimeSpan.Zero));

    /// <summary>A new session on the held judge and clock, for <c>CollectorContext.ScrubSessionFactory</c>.</summary>
    internal static SensitiveStatements.Session NewSession() =>
        new(Judge.Value, static () => TimeSpan.Zero, null, new SensitiveStatements.TimedOutMemo());
}
