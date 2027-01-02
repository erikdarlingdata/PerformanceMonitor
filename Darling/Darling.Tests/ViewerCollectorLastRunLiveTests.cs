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
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ViewerCollectorLastRunLiveTests
{
    private const int ServerId = 14686;
    private const int OtherServerId = 14687;

    [Fact]
    public async Task TheLastRun_IsTheServersNewestRunOfThatCollector_NotTheLastOneWritten()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live collector last run read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var start = new DateTime(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);
        foreach (var (server, collector, minute, logId) in new[]
        {
            (ServerId, "running_jobs", 10, 1L), (ServerId, "running_jobs", 20, 2L), (ServerId, "running_jobs", 5, 9L),
            (ServerId, "wait_stats", 30, 3L), (OtherServerId, "running_jobs", 40, 4L), (OtherServerId, "running_jobs", 0, 5L),
        })
        {
            await StoreRowSeed.InsertAsync(connection, "collection_log", server, "viewer14673-" + server, start.AddMinutes(minute), ct,
                ("log_id", logId), ("collector_name", collector), ("status", "SUCCESS"));
        }

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        Assert.Equal((start.AddMinutes(20), start.AddMinutes(30), start.AddMinutes(5)), await viewer.GetCollectorLastRunAsync(ServerId, "running_jobs", ct));
    }
}
