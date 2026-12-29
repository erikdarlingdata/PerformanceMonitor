/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13976: a cancel from the UI thread returns while the read's cancel callback still runs, and the callback always runs.</summary>
public sealed class BackgroundCancelSourceTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task ANewClaim_ReturnsWhileTheOlderReadsCancelBlocks_AndTheCancelRuns()
    {
        using var release = new ManualResetEventSlim();
        var entered = 0;
        var ended = 0;
        var loads = new ScopedLoadGenerations();
        var (_, older) = loads.ClaimCancelling("grid");
        older.Register(() =>
        {
            Volatile.Write(ref entered, 1);
            release.Wait(Bound);
            Volatile.Write(ref ended, 1);
        });
        try
        {
            loads.ClaimCancelling("grid");
            Assert.Equal(0, Volatile.Read(ref ended));
            Assert.True(older.IsCancellationRequested);
            await TestWait.UntilAsync(() => Volatile.Read(ref entered) == 1, "the older read's cancel to start", Bound, TestContext.Current.CancellationToken);
        }
        finally
        {
            release.Set();
            await TestWait.UntilAsync(() => Volatile.Read(ref entered) == 0 || Volatile.Read(ref ended) == 1, "the older read's cancel to end", Bound, TestContext.Current.CancellationToken);
        }
    }

    /* A dispose that does not wait for the cancel drops the callbacks no pool thread has taken up yet. */
    [Fact]
    public async Task ADisposeRightAfterTheCancel_DropsNoCallback()
    {
        const int sources = 500;
        var ran = 0;
        for (var i = 0; i < sources; i++)
        {
            using var source = new BackgroundCancelSource();
            source.Token.Register(() => Interlocked.Increment(ref ran));
            source.Cancel();
            source.Cancel();
        }

        await TestWait.UntilAsync(() => Volatile.Read(ref ran) == sources, "every callback to run", Bound, TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task AnAnswerThatComesAfterTheCancel_IsNotUsed()
    {
        using var source = new BackgroundCancelSource();
        var answer = new TaskCompletionSource<string>();
        var read = source.ReadAsync(_ => answer.Task);
        source.Cancel();
        answer.SetResult("<ShowPlanXML/>");
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read);
    }

    [Fact]
    public async Task ACallbackThatThrows_IsReported()
    {
        var warnings = new ConcurrentQueue<string>();
        var before = BackgroundCancelSource.LogWarning;
        BackgroundCancelSource.LogWarning = warnings.Enqueue;
        try
        {
            using var source = new BackgroundCancelSource();
            source.Token.Register(() => throw new InvalidOperationException("the cancel broke"));
            source.Cancel();
            await TestWait.UntilAsync(() => !warnings.IsEmpty, "the failed cancel to be reported", Bound, TestContext.Current.CancellationToken);
            Assert.Contains(warnings, w => w.Contains("the cancel broke", StringComparison.Ordinal));
        }
        finally
        {
            BackgroundCancelSource.LogWarning = before;
        }
    }
}
