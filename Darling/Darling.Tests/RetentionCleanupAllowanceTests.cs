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
    /// #10824: a release on a session that is no longer open (a failover, a 57P01, a network cut) is told to the disclosure as a
    /// notice and returned, not thrown, so the cut's own exception is the one that leaves the refresh. The session closed on its own, so
    /// the release did not fail: <see cref="RefreshDisclosure.CopyLockReleaseFailed"/> stays false, and the worker's line does not name
    /// the copy-lock cause (#10645). The unlock is not run, so the notice carries no exception from it.
    /// </summary>
    [Fact]
    public async Task ACopyLockRelease_OnAClosedSession_IsANotice_AndNotACopyLockReleaseFailure()
    {
        await using var connection = new NpgsqlConnection("Host=127.0.0.1;Port=1;Username=probe;Database=probe;Pooling=false");
        var told = new System.Collections.Generic.List<string>();
        var disclosure = new RefreshDisclosure(told.Add);

        var failure = await RollupBackfill.ReleaseCopyLockAsync(connection, disclosure);

        Assert.IsType<InvalidOperationException>(failure);
        Assert.False(disclosure.CopyLockReleaseFailed);
        var message = Assert.Single(told);
        Assert.Contains("no longer open", message, StringComparison.Ordinal);
        Assert.DoesNotContain("#10645", message, StringComparison.Ordinal);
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
            await LockFreedForAsync(other, ct);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The server ends the session after the client's Terminate, not before <c>CloseAsync</c> returns, so a probe right after the
    /// release can still see the lock held. Polls every 50 ms for up to 5 s and fails with a message when the lock never frees.
    /// </summary>
    private static Task LockFreedForAsync(NpgsqlConnection other, CancellationToken ct)
        => TestWait.UntilAsync(
            async () => await TryLockAsync(other, ct),
            "the copy lock to be free for another session after the failed release",
            TimeSpan.FromSeconds(5), ct);

    /// <summary>
    /// The same failed release on a connection leased from an <see cref="NpgsqlDataSource"/>, which is how the service opens its
    /// pass connection. <c>NpgsqlConnection.ClearPool</c> clears only the pools of connection strings, so clearing through it left
    /// the session in the data source's pool still holding the copy lock, and every copy pass answered Busy until that session was
    /// leased again or pruned. The release clears the owning data source, so the lock is free for another lease of it.
    /// </summary>
    [Fact]
    public async Task AFailedCopyLockRelease_OnADataSourceConnection_ClearsTheDataSource_AndFreesTheLock()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10645 release test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using var holder = await dataSource.OpenConnectionAsync(ct);
            await ExecAsync(holder, "BEGIN", ct);
            Assert.True(await TryLockAsync(holder, ct), "the holder did not get the lock");
            await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(holder, "SELECT 1 / 0", ct));

            await using var other = await dataSource.OpenConnectionAsync(ct);
            Assert.False(await TryLockAsync(other, ct), "the lock was free before the release");

            var told = new System.Collections.Generic.List<string>();
            var disclosure = new RefreshDisclosure(told.Add);
            var failure = await RollupBackfill.ReleaseCopyLockAsync(holder, disclosure, dataSource);

            Assert.IsType<PostgresException>(failure);
            Assert.True(disclosure.CopyLockReleaseFailed, "a release that failed on an open session is the copy-lock cause (#10645)");
            var notice = Assert.Single(told);
            Assert.Contains(nameof(PostgresException), notice, StringComparison.Ordinal);
            Assert.Equal(System.Data.ConnectionState.Closed, holder.State);
            await LockFreedForAsync(other, ct);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A refresh that completes and then cannot release the copy lock throws the release's own exception. The release closes the
    /// session, so before this the caller's next statement (the coverage floor read of the repair and the slice, and so of the hole
    /// repair, the partial-daily heal and the CLI backfill) failed with "Connection is not open" and hid the cause. The release fails
    /// here because a function named <c>public.pg_advisory_unlock</c> shadows the catalog's for the session, so the lock the refresh
    /// took stays held until the release closes the session. The range is empty, so the refresh itself runs nothing.
    /// </summary>
    [Fact]
    public async Task ARefreshOutsideRetention_WhoseCopyLockReleaseFails_SurfacesTheReleasesException_NotAClosedConnection()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10645 release test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        /* The repair reads the interval hourly's coverage floor inside the copy lock (#10754) when no copy marker exists, so the
           store needs the hypertables and continuous aggregates a real one has. */
        var timescaleEnabled = await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #10645 release test needs TimescaleDB for the continuous aggregates the repair reads.");
        var bodySucceeded = false;
        try
        {
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using (var setup = await dataSource.OpenConnectionAsync(ct))
            {
                await TimescaleSupport.ConvertToHypertablesAsync(setup, null, ct);
                await TimescaleSupport.EnsureContinuousAggregatesAsync(setup, null, ct);
                await ExecAsync(setup, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            }

            await using var connection = await dataSource.OpenConnectionAsync(ct);
            var told = new System.Collections.Generic.List<string>();
            var day = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);

            var thrown = await Record.ExceptionAsync(() => RollupBackfill.RepairWithCopyLockHookAsync(
                connection, TimescaleSupport.QueryStoreStatsCorrectedDailyView, day, day, new RefreshDisclosure(told.Add),
                async hookCt =>
                {
                    await ExecAsync(connection, "CREATE FUNCTION public.pg_advisory_unlock(bigint) RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'the release failed'; END $$", hookCt);
                    await ExecAsync(connection, "SET search_path = public, pg_catalog", hookCt);
                },
                ct, dataSource));

            var release = Assert.IsType<PostgresException>(thrown);
            Assert.Contains("the release failed", release.MessageText, StringComparison.Ordinal);
            Assert.Single(told);
            Assert.Equal(System.Data.ConnectionState.Closed, connection.State);

            await using var other = await dataSource.OpenConnectionAsync(ct);
            await LockFreedForAsync(other, ct);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A disclosure sink that throws must not leave the lock held. The release closes the session before it tells the disclosure, so
    /// the sink's exception leaves a Closed connection and a free lock. Told first, the throw skipped the close and the session kept
    /// the lock, so every copy pass answered Busy until the session ended.
    /// </summary>
    [Fact]
    public async Task AFailedCopyLockRelease_WhoseDisclosureThrows_StillClosesTheSession_AndFreesTheLock()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10645 release test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using var holder = await dataSource.OpenConnectionAsync(ct);
            await ExecAsync(holder, "BEGIN", ct);
            Assert.True(await TryLockAsync(holder, ct), "the holder did not get the lock");
            await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(holder, "SELECT 1 / 0", ct));

            await using var other = await dataSource.OpenConnectionAsync(ct);
            Assert.False(await TryLockAsync(other, ct), "the lock was free before the release");

            var thrown = await Record.ExceptionAsync(() => RollupBackfill.ReleaseCopyLockAsync(
                holder, new RefreshDisclosure(_ => throw new InvalidOperationException("the sink threw")), dataSource));

            Assert.Equal("the sink threw", Assert.IsType<InvalidOperationException>(thrown).Message);
            Assert.Equal(System.Data.ConnectionState.Closed, holder.State);
            await LockFreedForAsync(other, ct);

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
