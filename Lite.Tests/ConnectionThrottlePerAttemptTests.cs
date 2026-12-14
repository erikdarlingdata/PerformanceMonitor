/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #4722: the connection throttle is held for one connect ATTEMPT, never across the backoff between
/// attempts.
///
/// <para><b>Why it matters.</b> The dead-server errors (-2, -1, 2, 53, 10060, 10061) are on the transient
/// list, so a server that went down since its last status check is retried: four opens, each up to the
/// connect timeout, with 1 + 2 + 4 seconds of backoff between them. Holding a slot across that whole loop
/// meant one dead server tied up a slot for the full length of it, for every collector that tried it, and
/// seven of them at once stopped collection for every other server.</para>
///
/// <para><b>How it is pinned without a server.</b> The throttle and the retry loop live in
/// <c>RemoteCollectorService.ExecuteThrottledWithRetryAsync</c>, which takes the semaphore as a parameter.
/// These tests hand it a semaphore of their own (the production one is process-wide and the suite runs
/// classes in parallel, so exact-count assertions against it would be a flake), a logger that reads the
/// semaphore at the moment <c>RetryHelper</c> announces its backoff, and attempts that fail the way a dead
/// server does. A source pin then ties <c>CreateConnectionAsync</c> to the seam and to the ordering the
/// issue asks for: the interactive sign-in lock first, the throttle inside it.</para>
///
/// <para>The same source pin covers what an attempt does with the connection it built when its open fails:
/// it disposes it, for every kind of server, so a run of failed attempts against a server that is down does
/// not leave a run of undisposed connections behind.</para>
/// </summary>
public class ConnectionThrottlePerAttemptTests
{
    /// <summary>The width of <c>RemoteCollectorService.s_connectionThrottle</c>.</summary>
    private const int Width = 7;

    private const string Operation = "Connect to test";

    [Fact]
    public void TheTestException_IsATransientSqlError()
    {
        /* Guards the factory below: if the driver's internals move and the number stops reaching
           SqlException.Errors, every retry test in this class would exercise the wrong branch. */
        foreach (var number in new[] { -2, -1, 2, 53, 10060, 10061 })
        {
            var ex = SqlExceptionFactory.Create(number);
            Assert.Equal(number, ex.Number);
            Assert.True(RetryHelper.IsTransient(ex), $"error {number} must be on the transient list");
        }

        Assert.False(RetryHelper.IsTransient(SqlExceptionFactory.Create(18456)));
    }

    [Fact]
    public async Task TheSlotIsFree_WhileTheRetryBackoffWaits()
    {
        var throttle = new SemaphoreSlim(Width, Width);
        using var cancel = new CancellationTokenSource();
        var log = new BackoffProbeLog(throttle, cancel);
        var attempts = 0;

        Task<int> DeadServer()
        {
            attempts++;
            return Task.FromException<int>(SqlExceptionFactory.Create(-2));
        }

        /* The probe cancels as it reads, so RetryHelper's Task.Delay ends at once and the test does not
           wait out the second of backoff it is inspecting. */
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            RemoteCollectorService.ExecuteThrottledWithRetryAsync<int>(throttle, DeadServer, log, Operation, cancel.Token));

        Assert.Equal(1, attempts);
        var freeAtBackoff = Assert.Single(log.FreeSlotsAtBackoff);
        Assert.True(freeAtBackoff == Width,
            $"the throttle read {freeAtBackoff} of {Width} free while RetryHelper waited out its backoff; " +
            "a slot is held across the delay");
        Assert.Equal(Width, throttle.CurrentCount);
    }

    [Fact]
    public async Task EveryAttempt_RunsHoldingASlot()
    {
        var throttle = new SemaphoreSlim(Width, Width);
        var freeInsideAttempt = new List<int>();

        async Task<string> RefusedOnceThenOpens()
        {
            freeInsideAttempt.Add(throttle.CurrentCount);
            if (freeInsideAttempt.Count == 1)
            {
                throw SqlExceptionFactory.Create(10061);
            }

            await Task.Yield();
            return "opened";
        }

        /* One real backoff second: the retried attempt is the case a fix that took the throttle once and
           then let go of it would get wrong, and RetryHelper has no clock to fake. */
        var result = await RemoteCollectorService.ExecuteThrottledWithRetryAsync<string>(
            throttle, RefusedOnceThenOpens, logger: null, Operation, CancellationToken.None);

        Assert.Equal("opened", result);
        Assert.Equal(new[] { Width - 1, Width - 1 }, freeInsideAttempt);
        Assert.Equal(Width, throttle.CurrentCount);
    }

    [Fact]
    public async Task ASuccessfulAttempt_HoldsASlotWhileItRuns_AndReleasesItOnReturn()
    {
        var throttle = new SemaphoreSlim(Width, Width);
        var freeInsideAttempt = -1;

        var result = await RemoteCollectorService.ExecuteThrottledWithRetryAsync<int>(
            throttle,
            async () =>
            {
                freeInsideAttempt = throttle.CurrentCount;
                await Task.Yield();
                return 42;
            },
            logger: null, Operation, CancellationToken.None);

        Assert.Equal(42, result);
        /* Read inside the attempt: this is what fails a fix that stops taking the throttle at all, which the
           backoff test above cannot see - a semaphore nobody touches also reads 7 of 7. */
        Assert.Equal(Width - 1, freeInsideAttempt);
        Assert.Equal(Width, throttle.CurrentCount);
    }

    [Fact]
    public async Task ACancelledAttempt_ReleasesItsSlot()
    {
        var throttle = new SemaphoreSlim(Width, Width);
        using var cancel = new CancellationTokenSource();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var run = RemoteCollectorService.ExecuteThrottledWithRetryAsync<int>(
            throttle,
            async () =>
            {
                started.SetResult();
                await Task.Delay(Timeout.Infinite, cancel.Token);
                return 0;
            },
            logger: null, Operation, cancel.Token);

        await started.Task.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.Equal(Width - 1, throttle.CurrentCount);

        cancel.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run);
        Assert.Equal(Width, throttle.CurrentCount);
    }

    [Fact]
    public async Task APermanentFailure_ReleasesItsSlot_AndIsNotRetried()
    {
        var throttle = new SemaphoreSlim(Width, Width);
        var attempts = 0;

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            RemoteCollectorService.ExecuteThrottledWithRetryAsync<int>(
                throttle,
                () =>
                {
                    attempts++;
                    return Task.FromException<int>(new InvalidOperationException("bad credentials"));
                },
                logger: null, Operation, CancellationToken.None));

        Assert.Equal(1, attempts);
        Assert.Equal(Width, throttle.CurrentCount);
    }

    [Fact]
    public async Task ACancelledWaitForASlot_ReleasesNothing()
    {
        var throttle = new SemaphoreSlim(Width, Width);
        for (var i = 0; i < Width; i++)
        {
            await throttle.WaitAsync();
        }

        using var cancel = new CancellationTokenSource();
        var attempts = 0;

        var run = RemoteCollectorService.ExecuteThrottledWithRetryAsync<int>(
            throttle,
            () =>
            {
                attempts++;
                return Task.FromResult(1);
            },
            logger: null, Operation, cancel.Token);

        Assert.False(run.IsCompleted, "every slot is taken, so the attempt must queue");
        cancel.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run);
        Assert.Equal(0, attempts);
        /* 0, not 1: a slot the attempt never held must not be handed back to the pool. */
        Assert.Equal(0, throttle.CurrentCount);

        throttle.Release(Width);
        Assert.Equal(Width, throttle.CurrentCount);
    }





    /// <summary>
    /// Records how many slots are free the moment <c>RetryHelper</c> announces a backoff, then cancels so the
    /// test does not sit through the delay it is inspecting.
    /// </summary>
    private sealed class BackoffProbeLog : ILogger
    {
        private readonly SemaphoreSlim _throttle;
        private readonly CancellationTokenSource _cancel;

        public BackoffProbeLog(SemaphoreSlim throttle, CancellationTokenSource cancel)
        {
            _throttle = throttle;
            _cancel = cancel;
        }

        public List<int> FreeSlotsAtBackoff { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (formatter(state, exception).Contains("Retrying in", StringComparison.Ordinal))
            {
                FreeSlotsAtBackoff.Add(_throttle.CurrentCount);
                _cancel.Cancel();
            }
        }
    }
}
