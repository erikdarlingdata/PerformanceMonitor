/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#14180: the Viewer's first connection tries again while the store cannot be reached, and only then.</summary>
public sealed class StoreConnectRetryTests
{
    private int _attempts;
    private int _delays;
    private int _firstFailures;

    [Fact]
    public async Task RecoversAfterTwoUnreachableAnswers_AndReportsTheFailureOnce()
    {
        var result = await RunAsync(
            attempt => attempt <= 2 ? throw Unreachable() : "connected",
            onDelay: () => { },
            CancellationToken.None);

        Assert.Equal("connected", result);
        Assert.Equal((3, 2, 1), (_attempts, _delays, _firstFailures));
    }

    [Fact]
    public async Task StopsOnAFailureOfAnotherKind()
    {
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => RunAsync(
            attempt => attempt == 1 ? throw Unreachable() : throw new UnauthorizedAccessException("wrong password"),
            onDelay: () => { },
            CancellationToken.None));

        Assert.Equal((2, 1, 1), (_attempts, _delays, _firstFailures));
    }

    [Fact]
    public async Task StopsWhenCancelledDuringTheWait()
    {
        using var closing = new CancellationTokenSource();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => RunAsync(
            _ => throw Unreachable(),
            onDelay: closing.Cancel,
            closing.Token));

        Assert.Equal((1, 1, 1), (_attempts, _delays, _firstFailures));
    }

    [Fact]
    public async Task ReturnsNoResultWhenCancelledDuringAnAttemptThatSucceeds()
    {
        using var closing = new CancellationTokenSource();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => RunAsync(
            _ =>
            {
                closing.Cancel();
                return "connected";
            },
            onDelay: () => { },
            closing.Token));

        Assert.Equal((1, 0, 0), (_attempts, _delays, _firstFailures));
    }

    private Task<string> RunAsync(Func<int, string> attempt, Action onDelay, CancellationToken cancellationToken) =>
        StoreConnectRetry.RunAsync(
            async _ =>
            {
                await Task.Yield();
                return attempt(++_attempts);
            },
            ct =>
            {
                _delays++;
                onDelay();
                return Task.Delay(TimeSpan.Zero, ct);
            },
            _ => _firstFailures++,
            cancellationToken);

    private static ViewerStoreUnreachableException Unreachable() => new(new TimeoutException("no answer"));
}
