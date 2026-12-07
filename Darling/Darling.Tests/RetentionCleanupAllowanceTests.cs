/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10645: the two cleanup steps that run after a capped retention pass step, the corrected daily copy lock's release and the pass
/// connection's reopen, are bounded and counted in <see cref="DarlingWorker.RetentionCleanupAllowance"/>, so a slow one cannot take
/// the tail reserve the policy sweep and the raw purge keep (#10609).
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The live tests here go through ScratchPostgres.CreateAsync,
   which reaches DARLING_TEST_PG only to CREATE and DROP its own database and then works entirely inside it. */
[Collection("timing")]
public sealed class RetentionCleanupAllowanceTests
{
    /// <summary>
    /// A reopen that waits on a stalled store stops at its bound, logs one warning naming the step, throws nothing and leaves the
    /// connection closed, which is what a reopen that fails does. The stall here is a pool with one slot, held by a connection
    /// whose handshake never gets an answer (a listener that accepts and stays silent): the reopen waits for the slot. Without the
    /// bound the wait ends only at the connection string's own 60 s timeout, so the elapsed-time assert fails.
    /// </summary>
    [Fact]
    public async Task AReopenThatStallsPastItsBound_StopsAtTheBound_LogsOneWarning_AndLeavesTheConnectionClosed()
    {
        var ct = TestContext.Current.CancellationToken;
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var held = new System.Collections.Concurrent.ConcurrentBag<TcpClient>();
        using var stopAccepting = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var accepting = Task.Run(async () =>
        {
            try
            {
                while (true)
                {
                    held.Add(await listener.AcceptTcpClientAsync(stopAccepting.Token));
                }
            }
            catch (OperationCanceledException)
            {
            }
        }, ct);

        Task? holderOpen = null;
        try
        {
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            var connectionString =
                $"Host=127.0.0.1;Port={port};Username=probe;Database=probe;Timeout=60;Maximum Pool Size=1;Pooling=true;Application Name=retention-10645";

            /* The slot's holder: connected, never answered, so the one slot stays taken. */
            var holder = new NpgsqlConnection(connectionString);
            holderOpen = Task.Run(async () =>
            {
                try
                {
                    await holder.OpenAsync(CancellationToken.None);
                }
                catch (Exception)
                {
                }
            }, ct);
            await TestWait.UntilAsync(() => !held.IsEmpty, "the silent listener to accept the slot holder's connection", TimeSpan.FromSeconds(30), ct);

            await using var connection = new NpgsqlConnection(connectionString);
            var logger = new CapturingTestLogger();
            var bound = TimeSpan.FromMilliseconds(500);

            var clock = Stopwatch.StartNew();
            await DarlingWorker.ReopenPassConnectionAsync(connection, "the seam repair", logger, ct, bound);
            clock.Stop();

            Assert.True(clock.Elapsed < TimeSpan.FromSeconds(20), $"the reopen took {clock.Elapsed} against a {bound} bound");
            Assert.NotEqual(System.Data.ConnectionState.Open, connection.State);
            Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
            Assert.Contains("the seam repair", logger.Joined, StringComparison.Ordinal);
        }
        finally
        {
            /* Closing the accepted sockets fails the holder's handshake at once. */
            await stopAccepting.CancelAsync();
            await accepting;
            foreach (var client in held)
            {
                client.Dispose();
            }

            listener.Stop();
            if (holderOpen is not null)
            {
                await holderOpen.WaitAsync(TimeSpan.FromSeconds(30), ct);
            }
        }
    }

    /// <summary>
    /// The pass's own cancel (shutdown, or its budget) is not the reopen's bound: it still ends the reopen with the cancellation, so
    /// the pass stops as it did before.
    /// </summary>
    [Fact]
    public async Task AReopenCutByThePassToken_StillPropagatesTheCancellation()
    {
        var ct = TestContext.Current.CancellationToken;
        using var passToken = CancellationTokenSource.CreateLinkedTokenSource(ct);
        await passToken.CancelAsync();

        await using var connection = new NpgsqlConnection("Host=127.0.0.1;Port=1;Username=probe;Database=probe;Pooling=false");
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => DarlingWorker.ReopenPassConnectionAsync(connection, "the seam repair", new CapturingTestLogger(), passToken.Token));
    }

    /// <summary>
    /// A release that cannot run (the connection is not open) is told to the disclosure and not thrown, so the cut's own exception
    /// is the one that leaves the refresh.
    /// </summary>
    [Fact]
    public async Task AFailedCopyLockRelease_IsToldToTheDisclosure_AndNotThrown()
    {
        await using var connection = new NpgsqlConnection("Host=127.0.0.1;Port=1;Username=probe;Database=probe;Pooling=false");
        var told = new System.Collections.Generic.List<string>();

        await RollupBackfill.ReleaseCopyLockAsync(connection, new RefreshDisclosure(told.Add));

        var message = Assert.Single(told);
        Assert.Contains("#10645", message, StringComparison.Ordinal);
    }

    /// <summary>
    /// A release that fails on an Open connection (an aborted transaction refuses the statement) leaves the copy's session lock held,
    /// and a held lock would make every copy pass answer Busy. The release closes the session, so the lock is free for another
    /// connection at once. A plain Close would hand the session back to the pool still holding it.
    /// </summary>
    [Fact]
    public async Task AFailedCopyLockRelease_OnAnOpenConnection_ClosesTheSession_AndFreesTheLock()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10645 release test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var holder = new NpgsqlConnection(scratch.ConnectionString);
            await holder.OpenAsync(ct);
            await ExecAsync(holder, "BEGIN", ct);
            Assert.True(await TryLockAsync(holder, ct), "the holder did not get the lock");
            await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(holder, "SELECT 1 / 0", ct));
            Assert.Equal(System.Data.ConnectionState.Open, holder.State);

            await using var other = new NpgsqlConnection(scratch.ConnectionString);
            await other.OpenAsync(ct);
            Assert.False(await TryLockAsync(other, ct), "the lock was free before the release");

            var told = new System.Collections.Generic.List<string>();
            await RollupBackfill.ReleaseCopyLockAsync(holder, new RefreshDisclosure(told.Add));

            Assert.Single(told);
            Assert.Equal(System.Data.ConnectionState.Closed, holder.State);
            Assert.True(await TryLockAsync(other, ct), "the lock stayed held after the failed release");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<bool> TryLockAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT pg_try_advisory_lock($1)", connection);
        command.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyLockKey);
        return await command.ExecuteScalarAsync(ct) is true;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
