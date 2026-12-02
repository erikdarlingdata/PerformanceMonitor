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
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The closed-hours clutter statements (#10222) read the hours at each edge of a window from the hourly rollup's day partitions, and run in a
/// transaction that turns index scans off for them alone: on a day partition the planner estimates fewer than one row for every server of the
/// read and prices an index scan over the hour-ordered heap below the sequential scan. A route that reads no hourly rollup runs as it did.
/// </summary>
/* #1776 own-store: the test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
public sealed class QueryStoreClutterClosedHoursScanLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to run the #10222 closed-hours clutter scan fact (it mints its own scratch database).";

    private static readonly DateTime D = new(2026, 12, 10, 0, 0, 0, DateTimeKind.Unspecified);

    private static async Task<string> ShowAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SHOW enable_indexscan;", connection, transaction);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    [Fact]
    public async Task AClosedHoursRoute_ReadsInATransactionWithIndexScansOff_AndNoOtherRouteDoes()
    {
        var baseConnection = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnection), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnection!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            var hours = new DarlingQueryStoreClutterReader.ClutterRoute(D.AddHours(18), D.AddDays(1), D.AddDays(5), D.AddDays(5).AddHours(6), Hours: true);
            await using (var transaction = await DarlingQueryStoreClutterReader.BeginRouteReadAsync(connection, hours, ct))
            {
                Assert.NotNull(transaction);
                Assert.Equal("off", await ShowAsync(connection, transaction, ct));
            }

            /* The setting ends with the transaction. */
            Assert.Equal("on", await ShowAsync(connection, null, ct));

            /* A route of whole days, and a read of raw alone, take no transaction and leave the setting where it is. */
            var days = new DarlingQueryStoreClutterReader.ClutterRoute(D, D, D.AddDays(5), D.AddDays(5), Hours: false);
            Assert.Null(await DarlingQueryStoreClutterReader.BeginRouteReadAsync(connection, days, ct));
            Assert.Null(await DarlingQueryStoreClutterReader.BeginRouteReadAsync(connection, null, ct));
            Assert.Equal("on", await ShowAsync(connection, null, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
