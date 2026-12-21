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
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12480 against a live SQL Server: a blocking session that uses MARS has several sys.dm_exec_connections rows (the physical
/// connection plus one logical row per MARS session) and several sys.dm_exec_requests rows (one per open reader), all under one
/// session_id. The blocking snapshot must still return ONE row per waiting task, with the real wait and not a multiple of it.
/// The waiter can use MARS too: its row names the blocked statement and database, not those of another open request.
/// Gated on <c>DARLING_TEST_SQL</c> (optional <c>DARLING_TEST_SQL_USER</c> and <c>DARLING_TEST_SQL_PASSWORD</c> for SQL auth), so it
/// skips where the runner has no SQL Server, and on <c>DARLING_TEST_SQL_READONLY=1</c>. It creates and drops one scratch table in tempdb.
/// The table, the blocker and the waiter use the admin pair (<c>DARLING_TEST_SQL_ADMIN_USER</c> and <c>DARLING_TEST_SQL_ADMIN_PASSWORD</c>)
/// when it is set, because the monitoring login cannot create a table. The snapshot always runs as <c>DARLING_TEST_SQL_USER</c>.
/// </summary>
[Trait("LiveSql", "leg")]
public sealed class DmvBlockingSnapshotMarsLiveSqlTests
{
    private const int OpenReaders = 5;

    private static string? ConnectionString(bool mars, bool admin)
    {
        var host = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");
        if (string.IsNullOrEmpty(host) || Environment.GetEnvironmentVariable("DARLING_TEST_SQL_READONLY") == "1")
        {
            return null;
        }

        var user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER");
        var password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_PASSWORD");
        if (admin && !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER")))
        {
            user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER");
            password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_PASSWORD");
        }

        var builder = new SqlConnectionStringBuilder
        {
            DataSource = host,
            InitialCatalog = "master",
            TrustServerCertificate = true,
            Encrypt = SqlConnectionEncryptOption.Optional,
            ApplicationName = "pm-12480-mars-live-test",
            Pooling = false,
            MultipleActiveResultSets = mars,
            IntegratedSecurity = string.IsNullOrEmpty(user),
        };

        if (!string.IsNullOrEmpty(user))
        {
            builder.UserID = user;
            builder.Password = password ?? string.Empty;
        }

        return builder.ConnectionString;
    }

    private static async Task RunAsync(SqlConnection connection, string sql, CancellationToken ct, SqlTransaction? transaction = null)
    {
        await using var command = new SqlCommand(sql, connection, transaction) { CommandTimeout = 60 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<int> ScalarIntAsync(SqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new SqlCommand(sql, connection);
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    /* The real snapshot batch and reader, run on the given connection. */
    private static async Task<List<DmvBlockingSnapshotCollector.Row>> SnapshotAsync(SqlConnection connection, CancellationToken ct)
    {
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-sql",
            CollectionTime = DateTime.UtcNow,
            Deltas = null!,
            State = CollectorContext.NoState,
        };
        var query = DmvBlockingSnapshotCollector.Instance.BuildQuery(context);
        await using var command = SqlServerTargetProvider.Instance.CreateCommand(query, connection, 60);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await DmvBlockingSnapshotCollector.Instance.ReadAsync(reader, context, ct);
    }

    [Fact]
    public Task BlockerWithMarsAndOpenReaders_SnapshotReturnsOneRowForTheWaitingTask() => RunScenarioAsync(waiterMars: false);

    /* #12480 review: the waiter is a MARS session too. Its open reader (another statement, another database) started before the
       blocked SELECT, so the oldest-request fallback would pick the reader. The row must still name the blocked SELECT. */
    [Fact]
    public Task WaiterWithMarsAndOpenReader_SnapshotNamesTheBlockedStatement() => RunScenarioAsync(waiterMars: true);

    private static async Task RunScenarioAsync(bool waiterMars)
    {
        var blockerConnectionString = ConnectionString(mars: true, admin: true);
        var waiterConnectionString = ConnectionString(mars: waiterMars, admin: true);
        var setupConnectionString = ConnectionString(mars: false, admin: true);
        var observerConnectionString = ConnectionString(mars: false, admin: false);
        Assert.SkipWhen(blockerConnectionString is null || waiterConnectionString is null || setupConnectionString is null || observerConnectionString is null, "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the MARS blocking live test; DARLING_TEST_SQL_READONLY=1 skips it.");
        var ct = TestContext.Current.CancellationToken;
        var table = "tempdb.dbo.pm12480_" + Guid.NewGuid().ToString("N")[..8];
        var tableCreated = false;

        SqlConnection? blocker = null, waiter = null, setup = null, observer = null;
        SqlTransaction? transaction = null;
        var readerCommands = new List<SqlCommand>();
        var readers = new List<SqlDataReader>();
        /* Closed only after the rollback: a MARS session cannot close its open reader while its other request waits on the blocker's
           lock, so closing this one first would hold the rollback until the waiter times out. */
        var waiterReaderCommands = new List<SqlCommand>();
        var waiterReaders = new List<SqlDataReader>();
        Task? waiting = null;
        var waitingObserved = false;
        try
        {
            blocker = new SqlConnection(blockerConnectionString);
            waiter = new SqlConnection(waiterConnectionString);
            setup = new SqlConnection(setupConnectionString);
            observer = new SqlConnection(observerConnectionString);
            await blocker.OpenAsync(ct);
            await waiter.OpenAsync(ct);
            await setup.OpenAsync(ct);
            await observer.OpenAsync(ct);

            await RunAsync(setup, "CREATE TABLE " + table + " (id integer NOT NULL PRIMARY KEY, v integer NOT NULL); INSERT " + table + " (id, v) VALUES (1, 0);", ct);
            tableCreated = true;

            /* An API transaction, because a transaction a MARS batch starts with T-SQL is rolled back when that batch ends. */
            transaction = (SqlTransaction)await blocker.BeginTransactionAsync(ct);
            await RunAsync(blocker, "UPDATE " + table + " SET v = 1 WHERE id = 1;", ct, transaction);
            var blockerSpid = Convert.ToInt32(await ScalarFromAsync(blocker, "SELECT @@SPID;", transaction, ct), System.Globalization.CultureInfo.InvariantCulture);

            /* Open readers the test never consumes: each is a live request on the one MARS connection, and the blocker session
               gets a logical sys.dm_exec_connections row for each. */
            for (var i = 0; i < OpenReaders; i++)
            {
                var command = new SqlCommand(
                    "SELECT TOP (200000) a.object_id, b.object_id, REPLICATE(CONVERT(nvarchar(max), N'x'), 400) AS filler FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b;",
                    blocker,
                    transaction) { CommandTimeout = 120 };
                readerCommands.Add(command);
                readers.Add(await command.ExecuteReaderAsync(ct));
            }

            var waiterSpid = await ScalarIntAsync(waiter, "SELECT @@SPID;", ct);

            if (waiterMars)
            {
                /* A reader the test never consumes, in another database, so the waiter has a second request that is not the blocked one. */
                var waiterReader = new SqlCommand(
                    "USE msdb; SELECT TOP (200000) a.object_id, b.object_id, REPLICATE(CONVERT(nvarchar(max), N'x'), 400) AS filler FROM sys.all_objects AS a CROSS JOIN sys.all_objects AS b;",
                    waiter) { CommandTimeout = 120 };
                waiterReaderCommands.Add(waiterReader);
                waiterReaders.Add(await waiterReader.ExecuteReaderAsync(ct));
            }

            /* The setup must reproduce the multiplication, or the assertions below would pass on old code. */
            var connectionRows = await ScalarIntAsync(setup, "SELECT COUNT(*) FROM sys.dm_exec_connections WHERE session_id = " + blockerSpid + ";", ct);
            var requestRows = await ScalarIntAsync(setup, "SELECT COUNT(*) FROM sys.dm_exec_requests WHERE session_id = " + blockerSpid + ";", ct);
            Assert.True(connectionRows > 1, "the MARS blocker has one sys.dm_exec_connections row, so the test would not reproduce #12480");
            Assert.True(requestRows > 1, "the MARS blocker has one sys.dm_exec_requests row, so the test would not reproduce #12480");

            var waitStarted = DateTime.UtcNow;
            waiting = RunAsync(waiter, "SELECT v FROM " + table + " WITH (READCOMMITTEDLOCK) WHERE id = 1;", ct);

            /* The snapshot drops a lock wait under two seconds, so poll from the observer until the wait shows. A waiter that failed
               is surfaced at once instead of timing the poll out. */
            List<DmvBlockingSnapshotCollector.Row> pair = [];
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (pair.Count == 0 && DateTime.UtcNow < deadline)
            {
                if (waiting.IsFaulted)
                {
                    waitingObserved = true;
                    await waiting;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
                var seen = await SnapshotAsync(observer, ct);
                pair = seen.Where(r => r.BlockingSpid == blockerSpid && r.BlockedSpid == waiterSpid).ToList();
            }

            var elapsedMs = (long)(DateTime.UtcNow - waitStarted).TotalMilliseconds;
            Assert.NotEmpty(pair);

            /* One waiting task, so one row, however many connection and request rows the blocker has. */
            Assert.Single(pair);

            /* One wait, not a multiple: the waiter has been blocked no longer than the time since it started. */
            Assert.True(pair.Sum(r => r.WaitTimeMs) <= elapsedMs + 1000, "the summed wait " + pair.Sum(r => r.WaitTimeMs) + " ms is more than the " + elapsedMs + " ms the waiter has been blocked");

            if (waiterMars)
            {
                var waiterRequests = await ScalarIntAsync(setup, "SELECT COUNT(*) FROM sys.dm_exec_requests WHERE session_id = " + waiterSpid + ";", ct);
                Assert.True(waiterRequests > 1, "the MARS waiter has one sys.dm_exec_requests row, so the test would not cover a waiter with several requests");

                /* The blocked SELECT, in the connection's database, not the open reader's statement or its database. Matched by the
                   table's own name, because SQL Server can parameterize the statement and return its text with bracketed names. */
                Assert.Contains(table[(table.LastIndexOf('.') + 1)..], pair[0].BlockedSqlText, StringComparison.Ordinal);
                Assert.Contains("SELECT", pair[0].BlockedSqlText, StringComparison.Ordinal);
                Assert.DoesNotContain("CROSS JOIN", pair[0].BlockedSqlText, StringComparison.Ordinal);
                Assert.Equal("master", pair[0].DatabaseName);
            }

            /* The blocking side still reads its session fields. */
            Assert.Equal("pm-12480-mars-live-test", pair[0].BlockingClientApp);

            await CloseReadersAsync(readerCommands, readers);
            await transaction.RollbackAsync(ct);
            waitingObserved = true;
            await waiting.WaitAsync(TimeSpan.FromSeconds(30), ct);
        }
        finally
        {
            await CloseReadersAsync(readerCommands, readers);

            if (transaction is not null)
            {
                try
                {
                    await transaction.RollbackAsync(CancellationToken.None);
                }
                catch (InvalidOperationException)
                {
                    /* Already rolled back or completed. */
                }
                catch (SqlException)
                {
                    /* The session is already gone. */
                }
            }

            if (waiting is not null && !waitingObserved)
            {
                try
                {
                    await waiting.WaitAsync(TimeSpan.FromSeconds(30));
                }
                catch (Exception ex) when (ex is SqlException or TimeoutException or OperationCanceledException)
                {
                    /* The body already failed and its exception is the one reported. The waiter is closed with its connection below. */
                }
            }

            await CloseReadersAsync(waiterReaderCommands, waiterReaders);

            if (waiter is not null)
            {
                await waiter.DisposeAsync();
            }

            if (blocker is not null)
            {
                await blocker.DisposeAsync();
            }

            if (observer is not null)
            {
                await observer.DisposeAsync();
            }

            if (setup is not null)
            {
                if (tableCreated)
                {
                    await RunAsync(setup, "DROP TABLE " + table + ";", CancellationToken.None);
                }

                await setup.DisposeAsync();
            }
        }
    }

    /* Cancels each open request, then closes its reader, so nothing drains the unread rows and the transaction can roll back. */
    private static async Task CloseReadersAsync(List<SqlCommand> commands, List<SqlDataReader> readers)
    {
        foreach (var command in commands)
        {
            try
            {
                command.Cancel();
            }
            catch (SqlException)
            {
                /* The request is already gone. */
            }
        }

        foreach (var reader in readers)
        {
            try
            {
                await reader.DisposeAsync();
            }
            catch (Exception ex) when (ex is SqlException or InvalidOperationException)
            {
                /* A cancelled reader reports the cancel while it closes. */
            }
        }

        foreach (var command in commands)
        {
            await command.DisposeAsync();
        }

        commands.Clear();
        readers.Clear();
    }

    private static async Task<object?> ScalarFromAsync(SqlConnection connection, string sql, SqlTransaction? transaction, CancellationToken ct)
    {
        await using var command = new SqlCommand(sql, connection, transaction);
        return await command.ExecuteScalarAsync(ct);
    }
}
