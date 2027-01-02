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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>The retention hold read covers only this product's own retention policies, on any session time zone (#2813).</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so the class is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class RetentionHoldOwnPoliciesLiveTests
{
    [Fact]
    public async Task AForeignPolicyAndAnotherKindOfJob_AreLeftOut_AndTheSpanIsInUtc()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var hasTimescale = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!hasTimescale, "The retention hold read needs TimescaleDB.");
        await ScratchPostgres.StopSchedulerAsync(connection, ct);

        foreach (var table in new[] { "collect.held_own", "public.held_foreign" })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, $"CREATE TABLE {table} (at timestamp NOT NULL)");
            await DarlingMcpTestData.ExecAsync(connection, ct, $"SELECT create_hypertable('{table}', 'at', chunk_time_interval => interval '1 day')");
            await DarlingMcpTestData.ExecAsync(connection, ct, $"INSERT INTO {table} VALUES ((now() AT TIME ZONE 'UTC') - interval '10 days')");
            await DarlingMcpTestData.ExecAsync(connection, ct, $"SELECT alter_job(add_retention_policy('{table}', drop_after => interval '4 days'), scheduled => false)");
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT add_reorder_policy('collect.held_own', 'held_own_at_idx')");

        await DarlingMcpTestData.ExecAsync(connection, ct, "SET TimeZone = 'Etc/GMT-14'");
        await using var oldest = new NpgsqlCommand(
            "SELECT EXTRACT(EPOCH FROM now() - min(range_start))::bigint FROM timescaledb_information.chunks WHERE hypertable_name = 'held_own'", connection);
        var span = (long)(await oldest.ExecuteScalarAsync(ct))!;

        var reading = Assert.Single(await TimescaleSupport.ReadRetentionHoldReadingsAsync(connection, null, ct), r => r.HypertableName.StartsWith("held_", StringComparison.Ordinal));

        Assert.Equal(("held_own", false, 1L, 4L * 86_400), (reading.HypertableName, reading.Armed, reading.ChunkCount, reading.HorizonSeconds!.Value));
        Assert.InRange(reading.SpanSeconds!.Value, span, span + 600);
    }
}
