/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fact only opens connections and touches no table, so the class is deliberately NOT [Collection("live-postgres")]. */
public sealed class OneConnectionWatchLiveTests
{
    /// <summary>The watch knows a full pool by the words of the driver's message: a driver that words it differently would make every test on the watch pass.</summary>
    [Fact]
    public async Task ASecondConnectionOnAPoolOfOne_IsSeen()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the one connection watch test.");
        var ct = TestContext.Current.CancellationToken;

        using var watch = new OneConnectionWatch(timeoutSeconds: 2);
        await using var store = NpgsqlDataSource.Create(watch.PoolOfOne(connectionString!));
        await using (await store.OpenConnectionAsync(ct))
        {
            await Assert.ThrowsAsync<NpgsqlException>(async () => await store.OpenConnectionAsync(ct));
        }

        Assert.Single(watch.TakeFailures());
        await using (await store.OpenConnectionAsync(ct))
        {
        }

        Assert.Empty(watch.TakeFailures());
    }
}
