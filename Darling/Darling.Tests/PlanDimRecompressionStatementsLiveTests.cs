/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>Which rows the plan recompression (#2076) takes, and which it leaves alone.</summary>
/* #1776 own-store: every database here is this class's own, made through ScratchPostgres. */
public sealed class PlanDimRecompressionStatementsLiveTests
{
    private static readonly byte[] KeptGzip = Encoding.UTF8.GetBytes("gzip already in the row");

    [Fact]
    public async Task TheSample_StopsAtItsSize_AndTheRunTakesOnlyRowsWithTextAndNoGzip()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString(), ct);
        await using var connection = await OpenAsync(scratch, ct);
        const int Pending = PlanDimRecompression.DryRunSampleSize + 5;
        await ExecAsync(connection, $"INSERT INTO query_plan_dim (digest, query_plan_xml, last_seen) SELECT sha256(convert_to('p' || n, 'UTF8')), '<ShowPlanXML n=\"' || n || '\"/>', TIMESTAMP '2026-04-01' FROM generate_series(1, {Pending}) AS n", ct);
        await ExecAsync(connection, "INSERT INTO query_plan_dim (digest, query_plan_xml, query_plan_gz, last_seen) VALUES (sha256('both'), '<ShowPlanXML/>', $1, TIMESTAMP '2026-04-01')", ct, KeptGzip);
        await ExecAsync(connection, "INSERT INTO query_plan_dim (digest, last_seen) VALUES (sha256('neither'), TIMESTAMP '2026-04-01')", ct);

        Assert.Equal(PlanDimRecompression.DryRunSampleSize, (await PlanDimRecompression.SampleAsync(connection, ct)).Rows);
        Assert.Equal(Pending, (await PlanDimRecompression.ConvertAsync(connection, null, ct)).Rows);
        Assert.Equal(KeptGzip, await GzipAsync(connection, "both", ct));
    }

    /// <summary>A row another run converted between this run's fetch and its update: the update finds no text and leaves the row.</summary>
    [Fact]
    public async Task TheUpdate_SkipsARowConvertedSinceTheFetch_AndConvertsTheRestOfTheBatch()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString(), ct);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecAsync(connection, "INSERT INTO query_plan_dim (digest, query_plan_gz, last_seen) VALUES (sha256('converted'), $1, TIMESTAMP '2026-04-01')", ct, KeptGzip);
        await ExecAsync(connection, "INSERT INTO query_plan_dim (digest, query_plan_xml, last_seen) VALUES (sha256('pending'), '<ShowPlanXML/>', TIMESTAMP '2026-04-01')", ct);

        var late = Encoding.UTF8.GetBytes("gzip of the late run");
        await using (var update = new NpgsqlCommand(PlanDimRecompression.UpdateBatchSql, connection))
        {
            update.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea,
                Value = new[] { await DigestAsync(connection, "converted", ct), await DigestAsync(connection, "pending", ct) },
            });
            update.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bytea, Value = new[] { late, late } });
            Assert.Equal(1, await update.ExecuteNonQueryAsync(ct));
        }

        Assert.Equal(KeptGzip, await GzipAsync(connection, "converted", ct));
        Assert.Equal(late, await GzipAsync(connection, "pending", ct));
    }

    private static string BaseConnectionString()
    {
        var value = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(value), "Set DARLING_TEST_PG to a Postgres connection string to run the live plan recompression statement tests.");
        return value!;
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return connection;
    }

    private static async Task<byte[]> DigestAsync(NpgsqlConnection connection, string key, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"SELECT sha256('{key}')", connection);
        return (byte[])(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<byte[]> GzipAsync(NpgsqlConnection connection, string key, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"SELECT query_plan_gz FROM query_plan_dim WHERE digest = sha256('{key}')", connection);
        return (byte[])(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, byte[]? gzip = null)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        if (gzip is not null)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = gzip });
        }

        await command.ExecuteNonQueryAsync(ct);
    }
}
