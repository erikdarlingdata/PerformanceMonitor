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
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>Which stored copy a plan read opens when earlier copies of the same event have no plan.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class StoredPlanReadsRowsLiveTests
{
    private const int ServerId = 14673;
    private static readonly DateTime At = new(2026, 11, 13, 12, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task AnEarlierCopyWithoutAPlan_IsPassedOver()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        string?[] plans = [null, "", "<kept />"];
        for (var i = 0; i < plans.Length; i++)
        {
            await StoreRowSeed.InsertAsync(connection, "blocked_process_reports", ServerId, "pm14673", At.AddMinutes(i), ct,
                ("blocked_report_id", i + 1), ("event_time", At), ("blocked_spid", 52), ("blocked_ecid", 0), ("blocking_spid", 53), ("blocking_ecid", 0),
                ("blocked_query_plan_xml", plans[i]), ("blocking_query_plan_xml", plans[i]));
            await StoreRowSeed.InsertAsync(connection, "deadlocks", ServerId, "pm14673", At, ct,
                ("deadlock_id", i + 1), ("victim_process_id", "victim"), ("victim_query_plan_xml", plans[i]));
        }

        foreach (var blockingSide in new[] { false, true })
        {
            Assert.Contains("kept", await DarlingStoredPlanReader.GetBlockingPlanXmlAsync(postgres, ServerId, At, 52, 0, 53, 0, blockingSide, cancellationToken: ct), StringComparison.Ordinal);
        }

        Assert.Contains("kept", (await DarlingStoredPlanReader.GetDeadlockVictimPlanXmlAsync(postgres, ServerId, At, At, null, cancellationToken: ct)).PlanXml, StringComparison.Ordinal);
    }

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live reads.");
        return await ScratchPostgres.CreateAsync(connectionString!, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }
}
