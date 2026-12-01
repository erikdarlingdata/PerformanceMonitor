/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10112: the service's hourly relation-size measurement loop (<c>StoreRelationSizesWriter.RunLoopAsync</c>). It runs a pass on each check, never
/// two at once, goes on after a failed pass (one warning for each failure), stops with the service, and takes no pass while a store retention pass is
/// running (<c>StoreMaintenanceBusy</c>). The pass and the delays are handed in, so no store and no real hour is needed.
/// </summary>
public sealed class StoreRelationSizesLoopTests
{
    private static readonly TimeSpan Tick = TimeSpan.FromMilliseconds(5);
    private static readonly TimeSpan Long = TimeSpan.FromHours(1);

    private sealed class CapturingLogger : ILogger
    {
        public List<string> Warnings { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Warning)
            {
                lock (Warnings)
                {
                    Warnings.Add(formatter(state, exception));
                }
            }
        }
    }

    private static async Task UntilAsync(Func<bool> condition)
    {
        for (var i = 0; i < 400 && !condition(); i++)
        {
            await Task.Delay(10);
        }

        Assert.True(condition());
    }

    [Fact]
    public async Task ThePassRunsOnEachCheck_NeverTwiceAtOnce_AndStopsWithTheService()
    {
        using var stop = new CancellationTokenSource();
        var inFlight = 0;
        var maxInFlight = 0;
        var passes = 0;
        var loop = StoreRelationSizesWriter.RunLoopAsync(
            static () => true,
            async _ =>
            {
                var now = Interlocked.Increment(ref inFlight);
                maxInFlight = Math.Max(maxInFlight, now);
                await Task.Delay(30);
                Interlocked.Decrement(ref inFlight);
                Interlocked.Increment(ref passes);
                return true;
            },
            static _ => Task.FromResult(false), Long, Tick, Tick, new CapturingLogger(), stop.Token);

        await UntilAsync(() => Volatile.Read(ref passes) >= 3);
        await stop.CancelAsync();
        await loop;

        Assert.Equal(1, maxInFlight);
        var atStop = Volatile.Read(ref passes);
        await Task.Delay(60);
        Assert.Equal(atStop, Volatile.Read(ref passes));
    }

    [Fact]
    public async Task AFailedPass_IsLoggedOncePerFailure_AndTheLoopGoesOn()
    {
        using var stop = new CancellationTokenSource();
        var logger = new CapturingLogger();
        var calls = 0;
        var loop = StoreRelationSizesWriter.RunLoopAsync(
            static () => true,
            _ => Interlocked.Increment(ref calls) <= 2 ? throw new InvalidOperationException("scripted") : Task.FromResult(true),
            static _ => Task.FromResult(false), Long, Tick, Tick, logger, stop.Token);

        await UntilAsync(() => Volatile.Read(ref calls) >= 5);
        await stop.CancelAsync();
        await loop;

        lock (logger.Warnings)
        {
            Assert.Equal(2, logger.Warnings.Count);
        }
    }

    [Fact]
    public async Task WhileAStoreRetentionPassRuns_NoPassStarts_AndTheNextCheckAfterItRuns()
    {
        using var stop = new CancellationTokenSource();
        var passes = 0;
        var retentionRunning = true;
        var loop = StoreRelationSizesWriter.RunLoopAsync(
            static () => true,
            _ => { Interlocked.Increment(ref passes); return Task.FromResult(true); },
            _ => Task.FromResult(Volatile.Read(ref retentionRunning)), Long, Tick, Tick, new CapturingLogger(), stop.Token);

        await Task.Delay(100);
        Assert.Equal(0, Volatile.Read(ref passes));

        Volatile.Write(ref retentionRunning, false);
        await UntilAsync(() => Volatile.Read(ref passes) >= 1);
        await stop.CancelAsync();
        await loop;
    }

    [Fact]
    public async Task ARunningPolicyJob_DefersThePass_UntilItEnds()
    {
        using var stop = new CancellationTokenSource();
        var passes = 0;
        var jobRunning = true;
        var loop = StoreRelationSizesWriter.RunLoopAsync(
            static () => true,
            _ => { Interlocked.Increment(ref passes); return Task.FromResult(true); },
            async _ => { await Task.Yield(); return Volatile.Read(ref jobRunning); }, Long, Tick, Tick, new CapturingLogger(), stop.Token);

        await Task.Delay(100);
        Assert.Equal(0, Volatile.Read(ref passes));

        Volatile.Write(ref jobRunning, false);
        await UntilAsync(() => Volatile.Read(ref passes) >= 1);
        await stop.CancelAsync();
        await loop;
    }

    [Fact]
    public async Task AJobThatNeverEnds_DefersThePassOnlyUpToTheCap_AndTheLoopLogsItOnce()
    {
        using var stop = new CancellationTokenSource();
        var logger = new CapturingLogger();
        var passes = 0;
        var loop = StoreRelationSizesWriter.RunLoopAsync(
            static () => true,
            _ => { Interlocked.Increment(ref passes); return Task.FromResult(true); },
            static _ => Task.FromResult(true), TimeSpan.FromMilliseconds(150), Tick, Tick, logger, stop.Token);

        await Task.Delay(80);
        Assert.Equal(0, Volatile.Read(ref passes));

        await UntilAsync(() => Volatile.Read(ref passes) >= 1);
        await stop.CancelAsync();
        await loop;

        lock (logger.Warnings)
        {
            Assert.Single(logger.Warnings, w => w.Contains("stayed busy", StringComparison.Ordinal));
        }
    }

    [Fact]
    public async Task ABusyCheckThatFails_DoesNotStopTheLoop_AndThePassGoesAhead()
    {
        using var stop = new CancellationTokenSource();
        var logger = new CapturingLogger();
        var passes = 0;
        var loop = StoreRelationSizesWriter.RunLoopAsync(
            static () => true,
            _ => { Interlocked.Increment(ref passes); return Task.FromResult(true); },
            static _ => throw new InvalidOperationException("scripted"), Long, Tick, Tick, logger, stop.Token);

        await UntilAsync(() => Volatile.Read(ref passes) >= 3);
        await stop.CancelAsync();
        await loop;

        lock (logger.Warnings)
        {
            Assert.Single(logger.Warnings);
        }
    }

    [Fact]
    public async Task WhileNoPassIsDue_TheBusyCheckIsNeverAsked_AndOnceAPassIsDueItIs()
    {
        using var stop = new CancellationTokenSource();
        var due = false;
        var busyCalls = 0;
        var passes = 0;
        var loop = StoreRelationSizesWriter.RunLoopAsync(
            () => Volatile.Read(ref due),
            _ => { Interlocked.Increment(ref passes); return Task.FromResult(true); },
            _ => { Interlocked.Increment(ref busyCalls); return Task.FromResult(false); },
            Long, Tick, Tick, new CapturingLogger(), stop.Token);

        await Task.Delay(150);
        Assert.Equal(0, Volatile.Read(ref busyCalls));
        Assert.Equal(0, Volatile.Read(ref passes));

        Volatile.Write(ref due, true);
        await UntilAsync(() => Volatile.Read(ref passes) >= 1);
        await stop.CancelAsync();
        await loop;

        Assert.True(Volatile.Read(ref busyCalls) >= 1);
    }

    [Fact]
    public async Task ANoPassDueCheck_EndsTheBusyStreak_SoTheCapCountsFromTheNextDueCheck()
    {
        using var stop = new CancellationTokenSource();
        var due = true;
        var passes = 0;
        var cap = TimeSpan.FromMilliseconds(400);
        var loop = StoreRelationSizesWriter.RunLoopAsync(
            () => Volatile.Read(ref due),
            _ => { Interlocked.Increment(ref passes); return Task.FromResult(true); },
            static _ => Task.FromResult(true), cap, Tick, Tick, new CapturingLogger(), stop.Token);

        await Task.Delay(150);
        Volatile.Write(ref due, false);
        await Task.Delay(150);
        Volatile.Write(ref due, true);

        /* Without the cleared streak the cap would be reached 400 ms after the start, 100 ms after this point. */
        await Task.Delay(200);
        Assert.Equal(0, Volatile.Read(ref passes));

        await UntilAsync(() => Volatile.Read(ref passes) >= 1);
        await stop.CancelAsync();
        await loop;
    }

    [Fact]
    public void ARetentionPassThatEnteredTheBusyMark_IsBusyUntilItsScopeEnds()
    {
        /* Other tests may hold the mark too, so only the span of this scope is asserted. */
        var scope = StoreMaintenanceBusy.Enter();
        Assert.True(StoreMaintenanceBusy.IsBusy);
        scope.Dispose();
        scope.Dispose();
    }
}
