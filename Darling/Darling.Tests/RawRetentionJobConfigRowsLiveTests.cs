/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test works inside the scratch database it creates and drops. */

/// <summary>
/// The two statements that write a key into a raw table's retention job (<see cref="TimescaleSupport.ConvergeRawArmedStateSql"/> and
/// <see cref="TimescaleSupport.RawRepairEpochStampSql"/>), read back from every job of the store.
/// </summary>
public sealed class RawRetentionJobConfigRowsLiveTests
{
    private sealed record Job(int Id, string Policy, string Table, bool Scheduled, string OtherKeys, string? Value);

    [Fact]
    public async Task EachWrite_AddsItsKeyToTheNamedTablesRetentionJob_AndChangesNothingElse()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var enabled = await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        Assert.SkipWhen(!enabled, "This live test needs TimescaleDB.");
        await ScratchPostgres.StopSchedulerAsync(connection, ct);

        /* Beside the named table's retention job: its compression job, another table's retention job, and a table of the same name elsewhere. */
        await ExecAsync(connection, """
            CREATE SCHEMA IF NOT EXISTS collect;
            CREATE SCHEMA other;
            CREATE TABLE collect.job_rows (collection_time timestamp NOT NULL, server_id integer);
            CREATE TABLE collect.other_rows (collection_time timestamp NOT NULL, server_id integer);
            CREATE TABLE other.job_rows (collection_time timestamp NOT NULL, server_id integer);
            SELECT create_hypertable('collect.job_rows', 'collection_time');
            SELECT create_hypertable('collect.other_rows', 'collection_time');
            SELECT create_hypertable('other.job_rows', 'collection_time');
            ALTER TABLE collect.job_rows SET (timescaledb.compress);
            SELECT add_compression_policy('collect.job_rows', interval '1 day');
            SELECT add_retention_policy('collect.job_rows', drop_after => interval '4 days');
            SELECT add_retention_policy('collect.other_rows', drop_after => interval '4 days');
            SELECT add_retention_policy('other.job_rows', drop_after => interval '4 days');
            """, ct);

        const string Armed = "darling_armed";
        var before = await ReadAsync(connection, Armed, ct);
        Assert.Equal(4, before.Count);
        var target = Assert.Single(before, j => j.Policy == "policy_retention" && j.Table == "collect.job_rows");
        Assert.Contains("drop_after", target.OtherKeys, StringComparison.Ordinal);

        await WriteAsync(connection, TimescaleSupport.ConvergeRawArmedStateSql("job_rows"), true, ct);
        Assert.Equal(before.Select(j => j == target ? j with { Scheduled = false, Value = "true" } : j), await ReadAsync(connection, Armed, ct));

        const string Epoch = "darling_repair_epoch";
        before = await ReadAsync(connection, Epoch, ct);
        target = Assert.Single(before, j => j.Id == target.Id);
        await WriteAsync(connection, TimescaleSupport.RawRepairEpochStampSql("job_rows"), 14673L, ct);
        Assert.Equal(before.Select(j => j == target ? j with { Value = "14673" } : j), await ReadAsync(connection, Epoch, ct));
    }

    /// <summary>Every policy job, with <paramref name="key"/> taken out of its config and read on its own.</summary>
    private static async Task<List<Job>> ReadAsync(NpgsqlConnection connection, string key, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("""
            SELECT job_id, proc_name::text, hypertable_schema || '.' || hypertable_name, scheduled, (config - $1)::text, config->>$1
            FROM timescaledb_information.jobs
            WHERE hypertable_name IS NOT NULL
            ORDER BY job_id
            """, connection);
        command.Parameters.AddWithValue(key);
        var jobs = new List<Job>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            jobs.Add(new(reader.GetInt32(0), reader.GetString(1), reader.GetString(2), reader.GetBoolean(3), reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5)));
        }

        return jobs;
    }

    private static async Task WriteAsync(NpgsqlConnection connection, string sql, object value, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(value);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
