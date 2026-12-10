/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Analysis;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11246: the one line an <c>analyze_server</c> call logs says where its time went. These facts read the line's text only. The
/// marks run back to back so their times are near zero, and no assert reads a measured time.
/// </summary>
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
}
