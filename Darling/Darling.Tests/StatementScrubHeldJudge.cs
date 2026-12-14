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
/// The statement filter on a judge no host load can time out (#5369, #10306), for a test that runs real scrubbing and
/// asserts a value is NOT withheld, or asserts a verdict of the pattern itself. The judge is the production pattern and
/// split with a one-minute match timeout and a clock that never advances. A session on it charges its budget to that
/// same held clock and has a timed-out memo of its own, so a value another test timed out on is not withheld here.
/// Every verdict is the pattern's alone. The product judge, its 250 ms match timeout and its withhold-on-timeout
/// behaviour are not touched: a test that asserts a value IS withheld on a timeout forces that timeout itself.
/// </summary>
internal static class StatementScrubHeldJudge
{
    /// <summary>The held judge: the production pattern and split, a one-minute match timeout and a clock that never
    /// advances, so a verdict asserted through it cannot flake.</summary>
    internal static readonly Lazy<Func<string, SensitiveStatements.Verdict>> Judge = new(() =>
        SensitiveStatements.CreateJudge(
            SensitiveStatements.Pattern,
            TimeSpan.FromMinutes(1),
            headAlternatives: SensitiveStatements.JudgeHeadAlternatives,
            clock: static () => TimeSpan.Zero));

    /// <summary>A new session on the held judge and clock, for <c>CollectorContext.ScrubSessionFactory</c> or a
    /// direct read.</summary>
    internal static SensitiveStatements.Session NewSession() =>
        new(Judge.Value, static () => TimeSpan.Zero, null, new SensitiveStatements.TimedOutMemo());
}
