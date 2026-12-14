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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11527: the repair epoch stamp is an <c>alter_job</c> on a row the TimescaleDB scheduler also updates, so it can lose
/// the race with XX000 "tuple concurrently updated". PostgreSQL gives no way to make that race happen on demand (the
/// window is the microseconds between alter_job reading the row and writing it), so these tests raise the same error
/// from a real server (<c>RAISE ... USING ERRCODE = 'XX000'</c>, the way <see cref="ProvisioningSerializationTests"/> does) and
/// run the worker's retry helper against it on a real connection, which Npgsql closes on an XX-class error.
///
/// <para>#1776 own-store: a scratch database from <see cref="ScratchPostgres"/>, no TimescaleDB needed.</para>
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

    /// <summary>
    /// #11529: the reopen after the XX-class close starts from the pool's name, so the session is named again. The first and the
    /// reopened session carry the same <c>application_name</c>, read from the server.
    /// </summary>
    [Fact]
    public async Task TheReopenedSession_KeepsTheHoleRepairApplicationName()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live #11529 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, plainPostgres: true, emptyStore: true);
        var builder = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { ApplicationName = StoreSessionNames.ServicePrefix };
        await using var source = NpgsqlDataSource.Create(builder.ConnectionString);
        await using var connection = await source.OpenConnectionAsync(StoreSessionNames.HoleRepair, ct);

        var firstName = await NameAsync(connection, ct);
        Assert.Equal(StoreSessionNames.HoleRepair, firstName);

        var attempts = 0;
        await DarlingWorker.RunWithCatalogRaceRetryAsync(
            connection,
            token => ExecuteAsync(connection, ++attempts == 1 ? RaceSql : "SELECT 1", token),
            new CapturingTestLogger(), "query_store_stats", ct, (_, _) => Task.CompletedTask, StoreSessionNames.HoleRepair);

        Assert.Equal(2, attempts);
        Assert.Equal(ConnectionState.Open, connection.State);
        Assert.Equal(firstName, await NameAsync(connection, ct));
    }

    /// <summary>
    /// #11529: the shared reopen (<see cref="TimescaleSupport.ReopenBrokenConnectionAsync"/>, reached here through the retention
    /// pass's step check) names the connection again, from the name it was leased under. The session that comes back is read from
    /// <c>pg_stat_activity</c>, not from the connection's own view of itself.
    /// </summary>
    [Fact]
    public async Task ASessionReopenedByTheSharedReopen_KeepsTheNameItWasLeasedUnder()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live #11529 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, plainPostgres: true, emptyStore: true);
        var builder = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { ApplicationName = StoreSessionNames.ServicePrefix };
        await using var source = NpgsqlDataSource.Create(builder.ConnectionString);
        await using var connection = await source.OpenConnectionAsync(StoreSessionNames.StoreMetrics, ct);

        await Assert.ThrowsAsync<PostgresException>(() => ExecuteAsync(connection, RaceSql, ct));
        Assert.NotEqual(ConnectionState.Open, connection.State);

        await DarlingWorker.ReopenPassConnectionAsync(connection, "a step", new CapturingTestLogger(), ct);

        Assert.Equal(ConnectionState.Open, connection.State);
        await using var watcher = await source.OpenConnectionAsync(ct);
        await using var read = new NpgsqlCommand("SELECT application_name FROM pg_stat_activity WHERE pid = $1", watcher);
        read.Parameters.Add(new NpgsqlParameter<int> { TypedValue = connection.ProcessID });
        Assert.Equal(StoreSessionNames.StoreMetrics, (string?)await read.ExecuteScalarAsync(ct));
    }

    private static async Task<string?> NameAsync(NpgsqlConnection connection, CancellationToken token)
    {
        await using var command = new NpgsqlCommand("SELECT current_setting('application_name')", connection);
        return (string?)await command.ExecuteScalarAsync(token);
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
