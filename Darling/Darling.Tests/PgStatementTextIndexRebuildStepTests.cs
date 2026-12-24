/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12208: the step row the one-time statement text index rebuild records for each outcome of a run. The recorder reads a failed count above zero
/// as outcome failed (<c>StorePassStepRecorderLiveTests</c>), so these tests read the count the run hands it.
/// </summary>
public sealed class PgStatementTextIndexRebuildStepTests
{
    private const string Leftover = "leftover detail";

    private static PgStatementTextIndexRebuild.Result Run(
        PgStatementTextIndexRebuild.Outcome outcome, int rebuilt = 0, int dropped = 0, int failed = 0, string? detail = null) =>
        new(outcome, new StoreIndexRebuild.Result(rebuilt, dropped, failed, 0, 0, detail));

    /// <summary>A retry over a leftover copy reports no failed rebuild, yet the pass did not finish: the step counts a failure and keeps the leftover detail.</summary>
    [Fact]
    public void ARetryWhoseRebuildsDidNotFail_IsRecordedAsFailed_WithTheLeftoverDetail()
    {
        var counts = PgStatementTextIndexRebuild.StepCountsFor(Run(PgStatementTextIndexRebuild.Outcome.Retry, rebuilt: 2, dropped: 1, detail: Leftover));

        Assert.True(counts.Failed >= 1, $"a retry must record a failed count of at least 1, it recorded {counts.Failed}");
        Assert.False(counts.Skipped);
        Assert.Equal(Leftover, counts.Detail);
        Assert.Equal(2, counts.Built);
        Assert.Equal(1, counts.Removed);
    }

    /// <summary>A retry because a rebuild failed keeps the rebuild's own failed count.</summary>
    [Fact]
    public void ARetryWhoseRebuildFailed_KeepsTheRebuildsFailedCount()
    {
        var counts = PgStatementTextIndexRebuild.StepCountsFor(Run(PgStatementTextIndexRebuild.Outcome.Retry, failed: 3, detail: Leftover));

        Assert.Equal(3, counts.Failed);
        Assert.False(counts.Skipped);
    }

    /// <summary>A finished pass is not a failure, and a pass with nothing to do is skipped.</summary>
    [Fact]
    public void AFinishedRun_IsNotFailed_AndARunWithNothingToDo_IsSkipped()
    {
        var finished = PgStatementTextIndexRebuild.StepCountsFor(Run(PgStatementTextIndexRebuild.Outcome.Finished, rebuilt: 3, dropped: 1, detail: Leftover));

        Assert.Equal(0, finished.Failed);
        Assert.False(finished.Skipped);
        Assert.Equal(3, finished.Built);
        Assert.Equal(1, finished.Removed);
        Assert.Equal(Leftover, finished.Detail);

        foreach (var outcome in new[] { PgStatementTextIndexRebuild.Outcome.NotDue, PgStatementTextIndexRebuild.Outcome.NotReady })
        {
            var skipped = PgStatementTextIndexRebuild.StepCountsFor(Run(outcome));

            Assert.True(skipped.Skipped);
            Assert.Equal(0, skipped.Failed);
        }
    }
}
