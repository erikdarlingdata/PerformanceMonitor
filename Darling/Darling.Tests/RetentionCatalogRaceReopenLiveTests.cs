/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12170: Npgsql closes the connection on an XX-class error, so a retention catalog write that lost the
/// <c>tuple concurrently updated</c> race (XX000) can only be run again on a connection that was reopened first. These
/// tests raise the same error from a real server (<c>RAISE ... USING ERRCODE = 'XX000'</c>, as
/// <see cref="RepairEpochStampRetryLiveTests"/> does, because the race itself cannot be made to happen on demand), so the
/// connection really is closed when the helper's retry runs.
///
/// <para>#1776 own-store: a scratch database from <see cref="ScratchPostgres"/>, no TimescaleDB needed.</para>
/// </summary>
public sealed class RetentionCatalogRaceReopenLiveTests
{
    private const string RaceSql = "DO $$ BEGIN RAISE EXCEPTION 'tuple concurrently updated' USING ERRCODE = 'XX000'; END $$";

    private static Task NoWait(TimeSpan _, CancellationToken __) => Task.CompletedTask;

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken token)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 30 };
        await command.ExecuteNonQueryAsync(token);
    }

    private static async Task<(ScratchPostgres Scratch, NpgsqlDataSource Source, NpgsqlConnection Connection)> StartAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live #12170 reopen tests.");

        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, plainPostgres: true, emptyStore: true);
        var builder = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { ApplicationName = StoreSessionNames.ServicePrefix };
        var source = NpgsqlDataSource.Create(builder.ConnectionString);
        var connection = await source.OpenConnectionAsync(StoreSessionNames.RetentionReevaluate, ct);
        return (scratch, source, connection);
    }

    [Fact]
    public async Task ALostRace_IsRerunOnAReopenedSession_ThatKeepsItsName()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source, connection) = await StartAsync(ct);
        await using var _s = scratch;
        await using var _d = source;
        await using var _c = connection;

        var calls = 0;
        var wrote = await TimescaleSupport.RetryCatalogRaceAsync(
            connection,
            async () =>
            {
                calls++;

                /* The first call loses the race on the real session, which Npgsql closes. The second must run on a session
                   the helper opened again, and returns a value only a live session can give. */
                if (calls == 1)
                {
                    await ExecuteAsync(connection, RaceSql, ct);
                }

                await using var command = new NpgsqlCommand("SELECT current_setting('application_name')", connection);
                return (string?)await command.ExecuteScalarAsync(ct);
            },
            logger: null, "query_stats", ct, NoWait);

        Assert.Equal(2, calls);
        Assert.Equal(ConnectionState.Open, connection.State);
        Assert.Equal(StoreSessionNames.RetentionReevaluate, wrote);
    }

    [Fact]
    public async Task ARaceThatKeepsLosing_ThrowsTheOriginalError_AndLeavesTheSessionOpenForTheNextWrite()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source, connection) = await StartAsync(ct);
        await using var _s = scratch;
        await using var _d = source;
        await using var _c = connection;

        var calls = 0;
        var thrown = await Assert.ThrowsAsync<PostgresException>(() => TimescaleSupport.RetryCatalogRaceAsync(
            connection, () => { calls++; return ExecuteAsync(connection, RaceSql, ct); },
            logger: null, "query_stats", ct, NoWait));

        Assert.Equal("XX000", thrown.SqlState);
        Assert.Equal(1 + TimescaleSupport.CatalogRaceRetries, calls);

        /* The next relation's write runs on the same connection object. */
        Assert.Equal(ConnectionState.Open, connection.State);
        await ExecuteAsync(connection, "SELECT 1", ct);
    }
}
