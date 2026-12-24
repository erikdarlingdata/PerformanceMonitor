/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

[Collection("live-postgres")]
public sealed class LatestCollectorOutcomeOrderLiveTests
{
    private const int ServerId = -497400;
    private const string ServerName = "latest-outcome-4974";
    private const string Collector = "running_jobs";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task NewestRunByTimeWins_EvenWhenAnOlderChunkRowHasTheHigherLogId()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live latest-outcome test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);
        var ok = false;
        try
        {
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            /* The newest run succeeded and holds the LOWER id; two older-chunk rows hold higher ids and say
               PERMISSIONS. Time order answers "succeeded" (no precondition); id order would not. */
            await SeedAsync(connection, ct, 100, now.AddMinutes(-1), "SUCCESS");
            await SeedAsync(connection, ct, 200, now.AddDays(-60), "PERMISSIONS");
            await SeedAsync(connection, ct, 300, now.AddDays(-120), "PERMISSIONS");

            await using var postgres = NpgsqlDataSource.Create(cs!);
            Assert.Null(await DarlingRuntimePrecondition.StatusAsync(postgres, ServerId, ServerName, Collector, ct));
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, ok, DeleteAsync);
        }
    }

    [Fact]
    public async Task TwoRunsSharingATimestamp_TheHigherLogIdWins()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live latest-outcome test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);
        var ok = false;
        try
        {
            var tied = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-2));
            await SeedAsync(connection, ct, 100, tied.AddDays(-60), "SUCCESS");
            await SeedAsync(connection, ct, 200, tied, "SUCCESS");
            await SeedAsync(connection, ct, 300, tied, "PERMISSIONS");

            await using var postgres = NpgsqlDataSource.Create(cs!);
            var message = await DarlingRuntimePrecondition.StatusAsync(postgres, ServerId, ServerName, Collector, ct);
            Assert.NotNull(message);

            /* Swap the ids' insertion order, not just the statuses: here the higher id (300) is inserted FIRST,
               so one half expects the tied row inserted first and the other the one inserted last, and no
               physical order can pass both without the log_id tiebreak. */
            await DeleteAsync(connection, ct);
            await SeedAsync(connection, ct, 300, tied, "SUCCESS");
            await SeedAsync(connection, ct, 200, tied, "PERMISSIONS");
            Assert.Null(await DarlingRuntimePrecondition.StatusAsync(postgres, ServerId, ServerName, Collector, ct));
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, ok, DeleteAsync);
        }
    }

    private static Task SeedAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct, long logId, DateTime timeUtc, string status) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status)
VALUES ($1, $2, $3, $4, $5, $6)",
            logId, ServerId, ServerName, Collector, DarlingMcpTestData.Naive(timeUtc), status);

    private static Task DeleteAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
}
