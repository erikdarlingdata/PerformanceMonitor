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
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12170: a retention catalog write that loses PostgreSQL's <c>tuple concurrently updated</c> race (SQLSTATE
/// XX000) is run again, a bounded number of times, before the retention pass logs its "failed" Warning. A start
/// logged that Warning for a policy that would have been written a moment later. The seam is the retry helper
/// the sweep wraps its catalog writes in: the race itself cannot be forced from a test, but the exception it
/// throws can.
/// </summary>
public sealed class RetentionCatalogRaceRetryTests
{
    private static PostgresException Race()
        => new("tuple concurrently updated", "ERROR", "ERROR", "XX000");

    /// <summary>The seam tests raise the race from a delegate, so no server is involved and the connection is never opened.</summary>
    private static readonly NpgsqlConnection Unconnected = new();

    private static Task NoWait(TimeSpan _, CancellationToken __) => Task.CompletedTask;

    [Fact]
    public async Task ARaceThatClearsOnTheSecondTry_IsRetriedAndReturnsTheResult()
    {
        var calls = 0;
        var waits = new List<TimeSpan>();

        var result = await TimescaleSupport.RetryCatalogRaceAsync(
            Unconnected,
            () =>
            {
                calls++;
                return calls < 3 ? Task.FromException<int>(Race()) : Task.FromResult(42);
            },
            logger: null, "query_stats", CancellationToken.None,
            delay: (wait, _) => { waits.Add(wait); return Task.CompletedTask; });

        Assert.Equal(42, result);
        Assert.Equal(3, calls);
        Assert.Equal(2, waits.Count);
        Assert.All(waits, wait => Assert.InRange(wait, TimeSpan.FromMilliseconds(1), TimeSpan.FromSeconds(2)));
    }

    [Fact]
    public async Task ARaceThatNeverClears_IsThrownAfterTheLastRetry()
    {
        var calls = 0;

        var thrown = await Assert.ThrowsAsync<PostgresException>(() => TimescaleSupport.RetryCatalogRaceAsync(
            Unconnected,
            () => { calls++; return Task.FromException(Race()); },
            logger: null, "query_stats", CancellationToken.None, NoWait));

        Assert.Equal("XX000", thrown.SqlState);
        Assert.Equal(1 + TimescaleSupport.CatalogRaceRetries, calls);
    }

    [Theory]
    [InlineData("XX000", "internal error with another cause")]
    [InlineData("42P01", "tuple concurrently updated")]
    [InlineData("40001", "could not serialize access due to concurrent update")]
    public async Task AnyOtherServerError_IsNotRetried(string sqlState, string message)
    {
        var calls = 0;

        await Assert.ThrowsAsync<PostgresException>(() => TimescaleSupport.RetryCatalogRaceAsync(
            Unconnected,
            () => { calls++; return Task.FromException(new PostgresException(message, "ERROR", "ERROR", sqlState)); },
            logger: null, "query_stats", CancellationToken.None, NoWait));

        Assert.Equal(1, calls);
    }
}
