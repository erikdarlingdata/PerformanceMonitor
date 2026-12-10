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
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10112: the service's check for a running store policy job (<c>StoreMaintenanceBusy.PolicyJobRunningAsync</c>). A backend named like a TimescaleDB
/// retention, compression or refresh job makes it true for as long as the backend lives, a backend with any other name does not, and a store with no
/// such backend answers false, which is also what a store without TimescaleDB gives.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to
   CREATE and DROP its own database through ScratchPostgres and works entirely inside it. */
public sealed class StoreMaintenanceBusyLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ABackendNamedLikeAPolicyJob_MakesTheCheckTrue_OnlyWhileItLives()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10112 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
            Assert.False(await StoreMaintenanceBusy.PolicyJobRunningAsync(store, ct));

            foreach (var name in new[] { "Retention Policy [1001]", "Compression Policy [1002]", "Refresh Continuous Aggregate Policy [1003]", "Columnstore Policy [1004]" })
            {
                var cs = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { ApplicationName = name, Pooling = false }.ConnectionString;
                await using (var job = new NpgsqlConnection(cs))
                {
                    await job.OpenAsync(ct);
                    Assert.True(await StoreMaintenanceBusy.PolicyJobRunningAsync(store, ct), name);
                }

                /* The server ends a closed session's backend a moment after the client's last message. */
                var ended = false;
                for (var i = 0; i < 100 && !ended; i++)
                {
                    ended = !await StoreMaintenanceBusy.PolicyJobRunningAsync(store, ct);
                    if (!ended)
                    {
                        await Task.Delay(50, ct);
                    }
                }

                Assert.True(ended, name + " ended");
            }

            var other = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { ApplicationName = "User-Defined Action [1005]", Pooling = false }.ConnectionString;
            await using (var action = new NpgsqlConnection(other))
            {
                await action.OpenAsync(ct);
                Assert.False(await StoreMaintenanceBusy.PolicyJobRunningAsync(store, ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
