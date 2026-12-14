/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #7083 against a live SQL Server: the DMV blocking snapshot must show the STATEMENT a blocker is running, not the
/// definition of the procedure that statement sits in. Gated on <c>DARLING_TEST_SQL</c> (optional
/// <c>DARLING_TEST_SQL_USER</c> and <c>DARLING_TEST_SQL_PASSWORD</c> for SQL auth), so it skips where the runner has no SQL
/// Server, and on <c>DARLING_TEST_SQL_READONLY=1</c>. It creates and drops one scratch table and one procedure in tempdb.
/// </summary>
[Trait("LiveSql", "leg")]
public sealed class DmvBlockingSnapshotStatementTextLiveSqlTests
{
    private const string Skip = "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the statement-text live test; DARLING_TEST_SQL_READONLY=1 skips it.";

    /* The product's connection (the observer, which runs the real snapshot) reads the main pair, which the leg sets to the monitoring login.
       The scaffolding (the blocker and the waiter, the scratch table and procedure) takes the admin pair when it is set, and the main pair
       when it is not, so a run against a dev server with one login is unchanged. */
    private static string? ConnectionString(bool admin = false)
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
            ApplicationName = "pm-7083-statement-text-live-test",
            Pooling = false,
            IntegratedSecurity = string.IsNullOrEmpty(user),
        };

        if (!string.IsNullOrEmpty(user))
        {
            builder.UserID = user;
            builder.Password = password ?? string.Empty;
        }

        return builder.ConnectionString;
    }

    private static async Task RunAsync(SqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 60 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<int> SpidAsync(SqlConnection connection, CancellationToken ct)
    {
        await using var command = new SqlCommand("SELECT @@SPID;", connection);
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    /* The real snapshot batch and reader, run from the observer's connection. */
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

    /* The markers of the first and the third statement of the waiter's three-statement batch. The blocked statement is the middle one. */
    private const string FirstStatementMarker = "pm7083_first_statement";
    private const string ThirdStatementMarker = "pm7083_third_statement";

    /* Polls the observer until the blocker's session holds an exclusive key lock, so the waiter starts only once there is a lock for it to
       wait on. Bounded: it fails with what the observer saw when the blocker never gets there. */
    private static async Task WaitForBlockerHoldingItsLockAsync(SqlConnection observer, int blockerSpid, Task running, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        long granted = 0;
        while (DateTime.UtcNow < deadline)
        {
            if (running.IsFaulted)
            {
                await running;
            }

            await using (var command = new SqlCommand(
                "SELECT COUNT_BIG(*) FROM sys.dm_tran_locks AS l WHERE l.request_session_id = @spid AND l.resource_type = N'KEY' "
                + "AND l.request_mode = N'X' AND l.request_status = N'GRANT';", observer))
            {
                command.Parameters.AddWithValue("@spid", blockerSpid);
                granted = (long)(await command.ExecuteScalarAsync(ct))!;
            }

            if (granted > 0)
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), ct);
        }

        throw new Xunit.Sdk.XunitException($"the blocker's session {blockerSpid} never held an exclusive key lock (granted key locks seen at the end: {granted}, its statement ended: {running.IsCompleted})");
    }

    /* Polls the real snapshot from the observer until it shows the blocker/waiter pair. The snapshot drops a lock wait under
       two seconds, so the pair appears a little after the waiter starts. */
    private static async Task<DmvBlockingSnapshotCollector.Row> WaitForPairAsync(
        SqlConnection observer, int blockerSpid, int waiterSpid, Task waiting, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow.AddSeconds(25);
        while (DateTime.UtcNow < deadline)
        {
            if (waiting.IsFaulted)
            {
                await waiting;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            var seen = await SnapshotAsync(observer, ct);
            var row = seen.Find(r => r.BlockingSpid == blockerSpid && r.BlockedSpid == waiterSpid);
            if (row.BlockingSpid == blockerSpid)
            {
                return row;
            }
        }

        throw new Xunit.Sdk.XunitException("the snapshot never saw the blocker blocking the waiter");
    }

    [Fact]
    public async Task BlockerRunningInsideAProcedure_ShowsTheRunningStatement_NotTheProcedureDefinition()
    {
        var connectionString = ConnectionString(admin: true);
        var productConnectionString = ConnectionString();
        Assert.SkipWhen(connectionString is null, Skip);
        var ct = TestContext.Current.CancellationToken;
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var table = "tempdb.dbo.pm7083_t_" + suffix;
        var proc = "dbo.pm7083_p_" + suffix;
        var tableCreated = false;
        var procCreated = false;

        SqlConnection? blocker = null, waiter = null, observer = null;
        Task? running = null, waiting = null;
        try
        {
            blocker = new SqlConnection(connectionString);
            waiter = new SqlConnection(connectionString);
            observer = new SqlConnection(productConnectionString);
            await blocker.OpenAsync(ct);
            await waiter.OpenAsync(ct);
            await observer.OpenAsync(ct);

            await RunAsync(blocker, "CREATE TABLE " + table + " (id integer NOT NULL PRIMARY KEY, v integer NOT NULL); INSERT " + table + " (id, v) VALUES (1, 0);", ct);
            tableCreated = true;

            /* The procedure takes the lock, then spends its time on a WAITFOR: that WAITFOR is the statement the blocker is running.
               CREATE PROCEDURE takes no database prefix, so the blocker's session moves to tempdb first and the procedure is named by schema only. */
            await RunAsync(blocker, "USE tempdb;", ct);
            await RunAsync(
                blocker,
                "CREATE PROCEDURE " + proc + " AS BEGIN SET NOCOUNT ON; BEGIN TRANSACTION; UPDATE " + table
                + " SET v = 1 WHERE id = 1; WAITFOR DELAY '00:00:12'; ROLLBACK TRANSACTION; END;",
                ct);
            procCreated = true;

            var blockerSpid = await SpidAsync(blocker, ct);
            var waiterSpid = await SpidAsync(waiter, ct);
            running = RunAsync(blocker, "EXEC tempdb." + proc + ";", ct);
            await WaitForBlockerHoldingItsLockAsync(observer, blockerSpid, running, ct);
            /* The waiter's batch holds three statements and the blocked one is the middle one, so each of the blocked side's offsets cuts something
               away: the first statement before the blocked one (the start offset is above 0) and the third after it (the end offset is not -1).
               TOP and a query hint keep the server from simple-parameterizing the statement. A plain statement is reported in its parameterized
               form, (@1 tinyint)SELECT [v] FROM ..., a text of its own whose start offset is only the length of the parameter list, so a cut that
               ignored the start offset would still show the verb and the table, and no first statement is in it to give the cut away. */
            var blockedStatement = "SELECT TOP (1) v FROM " + table + " WITH (READCOMMITTEDLOCK) WHERE id = 1 OPTION (MAXDOP 1)";
            waiting = RunAsync(waiter, "SELECT 1 AS " + FirstStatementMarker + "; " + blockedStatement + "; SELECT 2 AS " + ThirdStatementMarker + ";", ct);

            var row = await WaitForPairAsync(observer, blockerSpid, waiterSpid, waiting, ct);

            Assert.Contains("WAITFOR DELAY", row.BlockingSqlText, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("CREATE PROCEDURE", row.BlockingSqlText, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("UPDATE", row.BlockingSqlText, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain(FirstStatementMarker, row.BlockedSqlText, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain(ThirdStatementMarker, row.BlockedSqlText, StringComparison.OrdinalIgnoreCase);
            /* The text is the blocked statement and nothing else; the server may or may not keep the statement's closing semicolon in the cut. */
            Assert.Equal(blockedStatement, (row.BlockedSqlText ?? string.Empty).Trim().TrimEnd(';'));

            await running.WaitAsync(TimeSpan.FromSeconds(40), ct);
            await waiting.WaitAsync(TimeSpan.FromSeconds(40), ct);
        }
        finally
        {
            await LiveCleanupAsync(connectionString!, blocker, running, waiting, table, tableCreated, proc, procCreated);
            if (waiter is not null)
            {
                await waiter.DisposeAsync();
            }

            if (observer is not null)
            {
                await observer.DisposeAsync();
            }
        }
    }

    [Fact]
    public async Task IdleBlockerWithNoRunningStatement_SaysTheTextIsTheLastBatch()
    {
        var connectionString = ConnectionString(admin: true);
        var productConnectionString = ConnectionString();
        Assert.SkipWhen(connectionString is null, Skip);
        var ct = TestContext.Current.CancellationToken;
        var table = "tempdb.dbo.pm7083_i_" + Guid.NewGuid().ToString("N")[..8];
        var tableCreated = false;

        SqlConnection? blocker = null, waiter = null, observer = null;
        Task? waiting = null;
        try
        {
            blocker = new SqlConnection(connectionString);
            waiter = new SqlConnection(connectionString);
            observer = new SqlConnection(productConnectionString);
            await blocker.OpenAsync(ct);
            await waiter.OpenAsync(ct);
            await observer.OpenAsync(ct);

            /* Both session ids are read before the batch under test: a later SELECT @@SPID on the blocker would become its last batch. */
            var blockerSpid = await SpidAsync(blocker, ct);
            var waiterSpid = await SpidAsync(waiter, ct);

            await RunAsync(blocker, "CREATE TABLE " + table + " (id integer NOT NULL PRIMARY KEY, v integer NOT NULL); INSERT " + table + " (id, v) VALUES (1, 0);", ct);
            tableCreated = true;

            /* The blocker ends its batch with the transaction still open: a sleeping session, no request, no offsets. */
            await RunAsync(blocker, "BEGIN TRANSACTION; UPDATE " + table + " SET v = 1 WHERE id = 1;", ct);
            waiting = RunAsync(waiter, "SELECT v FROM " + table + " WITH (READCOMMITTEDLOCK) WHERE id = 1;", ct);

            var row = await WaitForPairAsync(observer, blockerSpid, waiterSpid, waiting, ct);

            Assert.StartsWith("[no running statement", row.BlockingSqlText, StringComparison.Ordinal);
            Assert.Contains("UPDATE", row.BlockingSqlText, StringComparison.OrdinalIgnoreCase);

            await RunAsync(blocker, "IF @@TRANCOUNT > 0 ROLLBACK;", ct);
            await waiting.WaitAsync(TimeSpan.FromSeconds(30), ct);
        }
        finally
        {
            await LiveCleanupAsync(connectionString!, blocker, null, waiting, table, tableCreated, null, false);
            if (waiter is not null)
            {
                await waiter.DisposeAsync();
            }

            if (observer is not null)
            {
                await observer.DisposeAsync();
            }
        }
    }

    private static async Task LiveCleanupAsync(
        string connectionString, SqlConnection? blocker, Task? running, Task? waiting,
        string table, bool tableCreated, string? proc, bool procCreated)
    {
        /* Closing the blocker's connection kills a procedure still in its WAITFOR and rolls its transaction back, which frees the waiter. */
        if (blocker is not null)
        {
            await blocker.DisposeAsync();
        }

        foreach (var task in new[] { running, waiting })
        {
            if (task is null)
            {
                continue;
            }

            try
            {
                await task.WaitAsync(TimeSpan.FromSeconds(30));
            }
            catch (Exception ex) when (ex is SqlException or TimeoutException or OperationCanceledException or InvalidOperationException)
            {
                /* The body already failed and its exception is the one reported. */
            }
        }

        if (!tableCreated && !procCreated)
        {
            return;
        }

        await using var cleanup = new SqlConnection(connectionString);
        await cleanup.OpenAsync(CancellationToken.None);
        if (procCreated && proc is not null)
        {
            /* DROP PROCEDURE, like CREATE PROCEDURE, takes the schema-qualified name in the database it runs in. */
            await RunAsync(cleanup, "USE tempdb;", CancellationToken.None);
            await RunAsync(cleanup, "DROP PROCEDURE IF EXISTS " + proc + ";", CancellationToken.None);
        }

        if (tableCreated)
        {
            await RunAsync(cleanup, "DROP TABLE IF EXISTS " + table + ";", CancellationToken.None);
        }
    }
}
