/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Net;
using PerformanceMonitor.Common;

namespace Darling.Tests;

/// <summary>
/// #10822: the one judge both McpProseSurvivesStatementFilterTests classes (Darling.Tests and the Lite.Tests twin,
/// which links this file) put a guide tail through. It is the production pattern and split with a 30 second match
/// timeout, not <see cref="SensitiveStatements.Text"/> with its 250 ms one. The production judge gives up at 250 ms and
/// fails closed, so a busy CI runner turned a slow but clean tail into a withheld one (#10806). The question those
/// tests ask is whether the pattern names the wording, not how fast a loaded machine judges it. A verdict that is
/// still <c>TimedOut</c> at 30 seconds is reported as such, because a judgement that slow is a real defect.
/// </summary>
internal static class StatementFilterProseJudge
{
    private static readonly Lazy<Func<string, SensitiveStatements.Verdict>> Judge = new(() =>
        SensitiveStatements.CreateJudge(
            SensitiveStatements.Pattern,
            TimeSpan.FromSeconds(30),
            headAlternatives: SensitiveStatements.JudgeHeadAlternatives));

    /// <summary>The verdict for a tail: the judge's answer for the text, and for its HTML-decoded form when it holds
    /// an ampersand, the two judgements <c>SensitiveStatements.Text</c> makes. The first answer that is not Clean
    /// wins, so a failure message can name it (<c>Named</c>, <c>TimedOut</c>). Clean means both judgements were.</summary>
    internal static SensitiveStatements.Verdict Verdict(string text)
    {
        var verdict = Judge.Value(text);
        if (verdict != SensitiveStatements.Verdict.Clean || !text.Contains('&', StringComparison.Ordinal))
            return verdict;
        return Judge.Value(WebUtility.HtmlDecode(text));
    }

    /// <summary>A budget on this judge whose own clock never moves (#12724), for a host whose answers a test compares.</summary>
    internal static SensitiveStatements.JudgeBudget PatientBudget() =>
        new(
            SensitiveStatements.ReadBudget,
            judge: static text => string.IsNullOrEmpty(text) ? SensitiveStatements.Verdict.Clean : Judge.Value(text),
            clock: static () => TimeSpan.Zero);
}
