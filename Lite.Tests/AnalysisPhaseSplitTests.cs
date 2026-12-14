/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Darling.Tests;
using System.Diagnostics;
using System.Text.RegularExpressions;
using PerformanceMonitor.Analysis;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11246: the one line an <c>analyze_server</c> call logs says where its time went. The first three facts read the line's text only, with marks run back to back. The restart fact holds the pass for
/// 300 ms of the test's own clock and reads how much of it the tail's phase carries. It runs in the timing collection for that.
/// </summary>
[Collection("timing")]
public sealed class AnalysisPhaseSplitTests
{
    private static AnalysisPhaseSplit Pass(bool reachedFindings)
    {
        var pass = new AnalysisPhaseSplit { ReachedFindings = reachedFindings };
        pass.Mark("fact pass");
        pass.Mark("graph");
        return pass;
    }

    private static AnalysisPhaseSplit Tail()
    {
        var tail = new AnalysisPhaseSplit();
        tail.Mark("remediation state read");
        return tail;
    }

    [Fact]
    public void DescribeCall_PassReachedFindings_NamesPassAndTailPhases()
    {
        var line = AnalysisPhaseSplit.DescribeCall("analyze_server", TimeSpan.FromSeconds(10), Pass(true), Tail());

        Assert.StartsWith("analyze_server took 10000 ms", line);
        Assert.Contains("fact pass", line);
        Assert.Contains("graph", line);
        Assert.Contains("remediation state read", line);
        Assert.DoesNotContain("did not run", line);
    }

    [Fact]
    public void DescribeCall_PassStoppedEarlyOrAbsent_SaysSoAndHidesPassPhases()
    {
        foreach (var pass in new AnalysisPhaseSplit?[] { Pass(false), null })
        {
            var line = AnalysisPhaseSplit.DescribeCall("analyze_server", TimeSpan.FromSeconds(10), pass, Tail());

            Assert.Contains("pass did not run or stopped before its findings", line);
            Assert.DoesNotContain("fact pass", line);
            Assert.DoesNotContain("graph", line);
            Assert.Contains("remediation state read", line);
            Assert.Contains("other", line);
        }
    }

    [Fact]
    public void DescribeCall_TotalBelowTheMarks_OtherNeverGoesNegative()
    {
        var line = AnalysisPhaseSplit.DescribeCall("analyze_server", TimeSpan.Zero, null, Tail());

        Assert.EndsWith("other 0 ms", line);
    }

    /// <summary>The call's own clock for one phase of a described line, in whole milliseconds.</summary>
    private static long PhaseMs(string line, string phase) =>
        long.Parse(Regex.Match(line, Regex.Escape(phase) + @" (\d+) ms").Groups[1].Value);

    /// <summary>
    /// #11246: the call makes its tail split before the pass runs, so the call's <c>finally</c> has one on every way out, and restarts it when
    /// the pass returns. Without the restart the tail's first phase holds the whole pass, the line counts the pass twice and "other" is 0.
    /// </summary>
    [Fact]
    public void DescribeCall_TailRestartedWhenThePassReturns_CountsThePassOnce()
    {
        var callStarted = Stopwatch.GetTimestamp();
        var pass = new AnalysisPhaseSplit();
        var tail = new AnalysisPhaseSplit();

        TestWait.Elapse(TimeSpan.FromMilliseconds(300));
        pass.Mark("fact pass");
        pass.ReachedFindings = true;
        var passTime = Stopwatch.GetElapsedTime(callStarted);

        tail.Restart();
        tail.Mark("remediation state read");

        var line = AnalysisPhaseSplit.DescribeCall("analyze_server", Stopwatch.GetElapsedTime(callStarted), pass, tail);

        Assert.True(PhaseMs(line, "fact pass") >= 250, line);
        Assert.True(PhaseMs(line, "remediation state read") < passTime.TotalMilliseconds / 2, line);
        Assert.True(tail.Total < passTime / 2, line);
        /* Each millisecond once: the pass and the tail add up to nearly the whole call, so what is left is small. */
        Assert.True(PhaseMs(line, "other") < passTime.TotalMilliseconds / 2, line);
    }

    /// <summary>A total below the marks by more than a millisecond: the negative would print as "-N", so "other" is held at 0.</summary>
    [Fact]
    public void DescribeCall_TotalBelowTheMarksByMoreThanAMillisecond_OtherIsZeroNotNegative()
    {
        var tail = new AnalysisPhaseSplit();
        TestWait.Elapse(TimeSpan.FromMilliseconds(30));
        tail.Mark("remediation state read");

        var line = AnalysisPhaseSplit.DescribeCall("analyze_server", TimeSpan.Zero, null, tail);

        Assert.EndsWith("other 0 ms", line);
        Assert.DoesNotContain("-", line.Replace("pass did not run or stopped before its findings", ""));
    }
}
