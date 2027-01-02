/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>Which stored agent job runs the viewer lists.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ViewerJobHistoryRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;

    private static readonly DateTime SpringForward = new(2026, 3, 29, 1, 0, 0, DateTimeKind.Utc);

    /// <summary>The server's newest offset is an hour more than the one in force when the first runs began.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ARunBeforeTheClockChange_IsPlacedByItsOwnOffset(bool oneServer)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await StoreRowSeed.InsertAsync(connection, "server_properties", ServerId, "pm14673", SpringForward.AddHours(6), ct, ("utc_offset_minutes", 120), ("time_zone_id", "W. Europe Standard Time"));
        await StoreRowSeed.InsertAsync(connection, "server_properties", OtherServerId, "pm14674", SpringForward.AddHours(6), ct, ("utc_offset_minutes", 0), ("time_zone_id", "UTC"));

        Task Add(int instance, int server, DateTime localRun) =>
            StoreRowSeed.InsertAsync(connection, "job_history", server, "pm14673-" + server, SpringForward.AddHours(1), ct,
                ("instance_id", instance), ("job_id", "job"), ("job_name", "job"), ("run_status", 1), ("run_datetime", DateTime.SpecifyKind(localRun, DateTimeKind.Unspecified)));

        await Add(1, ServerId, SpringForward.AddMinutes(-35 + 60));    /* 00:25, before the range */
        await Add(2, ServerId, SpringForward.AddMinutes(-15 + 60));    /* 00:45 */
        await Add(3, ServerId, SpringForward.AddMinutes(15 + 120));    /* 01:15 */
        await Add(4, OtherServerId, SpringForward.AddMinutes(5));

        var rows = await viewer.GetJobHistoryAsync(SpringForward.AddMinutes(-30), oneServer ? ServerId : null, cancellationToken: ct);

        (long, DateTime?)[] own = [(3, SpringForward.AddMinutes(15)), (2, SpringForward.AddMinutes(-15))];
        Assert.Equal(oneServer ? own : [own[0], (4, SpringForward.AddMinutes(5)), own[1]], rows.Select(r => (r.InstanceId, r.RunDateTimeUtc)).OrderByDescending(r => r.RunDateTimeUtc));
    }

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live viewer reads.");
        return await ScratchPostgres.CreateAsync(connectionString!, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }
}
