/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The jobs the retention create and pause statements leave in TimescaleDB.
/// <para><b>#1776 own-store</b>: each test mints its own scratch database, so the class is not in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class RetentionPolicyCreateRowsLiveTests
{
    [Fact]
    public async Task ANewPolicy_IsPausedByItsJobId_AndASecondCreateLeavesItAsItIs()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run this live test.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var timescale = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescale, "Retention policies need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await ScratchPostgres.StopSchedulerAsync(connection, ct);

        /* Another table's policy, which the pause must leave running. */
        Assert.True(await CreateAsync("procedure_stats", "9 days") > 0);

        int jobId;
        await using (var transaction = await connection.BeginTransactionAsync(ct))
        {
            jobId = await CreateAsync("query_stats", TimescaleSupport.RawRetentionInterval);
            await using var pause = new NpgsqlCommand(TimescaleSupport.PauseJobSql, connection);
            pause.Parameters.AddWithValue(jobId);
            await pause.ExecuteNonQueryAsync(ct);
            await transaction.CommitAsync(ct);
        }

        Assert.True(jobId > 0);
        List<(string, bool, string)> expected = [("procedure_stats", true, "9 days"), ("query_stats", false, "4 days")];
        Assert.Equal(expected, await ReadPoliciesAsync());

        /* A restart: no second job, and the paused one stays paused. */
        Assert.Equal(-1, await CreateAsync("query_stats", TimescaleSupport.RawRetentionInterval));
        Assert.Equal(expected, await ReadPoliciesAsync());

        async Task<int> CreateAsync(string table, string dropAfter)
        {
            await using var create = new NpgsqlCommand(TimescaleSupport.AddRetentionPolicySql(table, dropAfter), connection);
            return Assert.IsType<int>(await create.ExecuteScalarAsync(ct));
        }

        async Task<List<(string, bool, string)>> ReadPoliciesAsync()
        {
            await using var read = new NpgsqlCommand("""
                SELECT hypertable_name::text, scheduled, config ->> 'drop_after'
                FROM timescaledb_information.jobs
                WHERE proc_name = 'policy_retention' AND hypertable_schema = 'collect' AND hypertable_name IN ('query_stats', 'procedure_stats')
                ORDER BY 1, 2
                """, connection);
            await using var reader = await read.ExecuteReaderAsync(ct);
            var rows = new List<(string, bool, string)>();
            while (await reader.ReadAsync(ct))
            {
                rows.Add((reader.GetString(0), reader.GetBoolean(1), reader.GetString(2)));
            }

            return rows;
        }
    }
}
