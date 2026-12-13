/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11527: the repair epoch stamp is an <c>alter_job</c> on a row the TimescaleDB scheduler also updates, so it can lose
/// the race with XX000 "tuple concurrently updated". PostgreSQL gives no way to make that race happen on demand (the
/// window is the microseconds between alter_job reading the row and writing it), so these tests raise the same error
/// from a real server (<c>RAISE ... USING ERRCODE = 'XX000'</c>, the way <see cref="ProvisioningSerializationTests"/> does) and
/// run the worker's retry helper against it on a real connection, which Npgsql closes on an XX-class error.
///
/// <para>Own-store (#1776): a scratch database from <see cref="ScratchPostgres"/>, no TimescaleDB needed.</para>
/// </summary>
public sealed class RepairEpochStampRetryLiveTests
{
    private const string RaceSql = "DO $$ BEGIN RAISE EXCEPTION 'tuple concurrently updated' USING ERRCODE = 'XX000'; END $$";

    [Fact]
    public async Task ALostRaceIsRetried_TheSessionIsReopened_AndNothingAboveDebugIsLogged()
    {
        await using var run = await StartAsync();
        var attempts = 0;

        await DarlingWorker.RunWithCatalogRaceRetryAsync(
            run.Connection,
            token => ExecuteAsync(run.Connection, ++attempts == 1 ? RaceSql : "SELECT 1", token),
            run.Log, "query_store_stats", TestContext.Current.CancellationToken, run.Delay);

        Assert.Equal(2, attempts);
        Assert.Equal([TimeSpan.FromMilliseconds(200)], run.Pauses);
        Assert.Equal(ConnectionState.Open, run.Connection.State);
        Assert.Equal(0, run.Log.CountAtLevel(LogLevel.Warning) + run.Log.CountAtLevel(LogLevel.Error) + run.Log.CountAtLevel(LogLevel.Information));
    }

    [Fact]
    public async Task ARaceThatKeepsLosing_IsTriedThreeTimes_ThenThrowsTheOriginalError_WithTheSessionOpen()
    {
        await using var run = await StartAsync();
        var attempts = 0;

        var thrown = await Assert.ThrowsAsync<PostgresException>(() => DarlingWorker.RunWithCatalogRaceRetryAsync(
            run.Connection,
            token =>
            {
                attempts++;
                return ExecuteAsync(run.Connection, RaceSql, token);
            },
            run.Log, "query_store_stats", TestContext.Current.CancellationToken, run.Delay));

        Assert.Equal("XX000", thrown.SqlState);
        Assert.Equal(3, attempts);
        Assert.Equal([TimeSpan.FromMilliseconds(200), TimeSpan.FromMilliseconds(500)], run.Pauses);

        /* The caller's next statements (the other relations' stamps, the partial-daily heal) run on this session. */
        Assert.Equal(ConnectionState.Open, run.Connection.State);
        await ExecuteAsync(run.Connection, "SELECT 1", TestContext.Current.CancellationToken);
    }

    [Theory]
    [InlineData("XX000", "some other internal error")]
    [InlineData("23505", "tuple concurrently updated")]
    public async Task AnyOtherFailure_IsNotRetried(string sqlState, string message)
    {
        await using var run = await StartAsync();
        var attempts = 0;

        var thrown = await Assert.ThrowsAsync<PostgresException>(() => DarlingWorker.RunWithCatalogRaceRetryAsync(
            run.Connection,
            token =>
            {
                attempts++;
                return ExecuteAsync(run.Connection, $"DO $$ BEGIN RAISE EXCEPTION '{message}' USING ERRCODE = '{sqlState}'; END $$", token);
            },
            run.Log, "query_store_stats", TestContext.Current.CancellationToken, run.Delay));

        Assert.Equal(sqlState, thrown.SqlState);
        Assert.Equal(1, attempts);
        Assert.Empty(run.Pauses);
        Assert.Equal(ConnectionState.Open, run.Connection.State);
    }

    [Fact]
    public async Task SpikeZZ_StateAfterXX000()
    {
        await using var run = await StartAsync();
        try { await ExecuteAsync(run.Connection, RaceSql, TestContext.Current.CancellationToken); } catch (PostgresException) { }
        Assert.Fail("SPIKE state after XX000: " + run.Connection.State);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken token)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 30 };
        await command.ExecuteNonQueryAsync(token);
    }

    private static async Task<Run> StartAsync()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live #11527 retry tests.");

        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, TestContext.Current.CancellationToken, plainPostgres: true, emptyStore: true);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        return new Run(scratch, connection);
    }

    private sealed class Run : IAsyncDisposable
    {
        private readonly ScratchPostgres _scratch;

        public Run(ScratchPostgres scratch, NpgsqlConnection connection)
        {
            _scratch = scratch;
            Connection = connection;
        }

        public NpgsqlConnection Connection { get; }

        public CapturingTestLogger Log { get; } = new();

        /// <summary>The pauses the helper asked for, recorded and not waited.</summary>
        public List<TimeSpan> Pauses { get; } = new();

        public Task Delay(TimeSpan pause, CancellationToken token)
        {
            Pauses.Add(pause);
            return Task.CompletedTask;
        }

        public async ValueTask DisposeAsync()
        {
            await Connection.DisposeAsync();
            await _scratch.DisposeAsync();
        }
    }
}
