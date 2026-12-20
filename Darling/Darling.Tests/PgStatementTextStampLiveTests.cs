/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #12181: the stamp of the stored statement text rows. The rows go in with no fingerprint, as a store has them right after V371, and the real
/// <see cref="PgStatementTextStamp"/> tick stamps them.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class PgStatementTextStampLiveTests
{
    private const string OtherFingerprint = "00000000-0000-0000-0000-00000000000a";

    /// <summary>A statement text the live filter names (a linked-source function).</summary>
    private const string NamedByTheLiveFilter = "SELECT * FROM OPENDATASOURCE('SQLNCLI', 'Data Source=x').db.dbo.t";

    private static Task SeedServersAsync(NpgsqlConnection c, int count, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
SELECT g, 'pg-' || g, 'Server' || g, TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC' FROM generate_series(1, {count}) AS g"), ct);

    /// <summary>Text rows with no fingerprint: queryids <c>first + 1</c> through <c>first + count</c>.</summary>
    private static Task InsertTextAsync(NpgsqlConnection c, int serverId, int first, int count, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen)
SELECT {serverId}, {first} + g, 'SELECT c' || g || ' FROM t WHERE id = $1', now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC' FROM generate_series(1, {count}) AS g"), ct);

    private static Task InsertRowAsync(NpgsqlConnection c, int serverId, int queryId, string textLiteral, string fingerprintLiteral, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen, statement_fingerprint)
VALUES ({serverId}, {queryId}, {textLiteral}, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC', {fingerprintLiteral})"), ct);

    private static Task<long> StampedAsync(NpgsqlConnection c, int serverId, CancellationToken ct) =>
        CountAsync(c, FormattableString.Invariant($"SELECT count(*) FROM collect.pg_statement_text WHERE server_id = {serverId} AND statement_fingerprint IS NOT NULL"), ct);

    private static Task<long> KeysAsync(NpgsqlConnection c, int serverId, CancellationToken ct) =>
        CountAsync(c, FormattableString.Invariant($"SELECT count(*) FROM collect.collector_state WHERE server_id = {serverId} AND collector_name = '{PgStatementText.CollectorName}' AND state_key = '{PgStatementText.StoredTextStampedStateKey}'"), ct);

    /// <summary>A clock that lets <paramref name="batches"/> batches start: the tick asks it once before each.</summary>
    private static Func<TimeSpan> BudgetOf(int batches)
    {
        var asked = 0;
        return () => ++asked <= batches ? TimeSpan.Zero : PgStatementTextStamp.TickBudget;
    }

    /// <summary>
    /// Every unstamped text row that is not withheld gets the fingerprint the shared expression gives its text, across several batches. A withheld row
    /// stays NULL, a row that already has a fingerprint keeps it, and the server gets its done key.
    /// </summary>
    [Fact]
    public async Task TheStamp_FillsEveryUnstampedRowAcrossBatches_LeavesWithheldAndStampedRowsAlone_AndWritesTheKey()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, 1, ct);
        await InsertTextAsync(store, 1, 10, 7, ct);
        await InsertRowAsync(store, 1, 20, PgSensitiveStatementFilter.SqlLiteral(PgSensitiveStatementFilter.PlaceholderText), "NULL", ct);
        await InsertRowAsync(store, 1, 21, "'SELECT 1'", "'" + OtherFingerprint + "'", ct);

        var tick = await PgStatementTextStamp.RunTickAsync(postgres, new ListLogger(), BudgetOf(int.MaxValue), 3, ct);

        Assert.Equal(7, tick.Stamped);
        Assert.Equal(1, tick.Finished);
        Assert.Equal(0, tick.Left);
        Assert.Equal(7, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_text WHERE queryid BETWEEN 11 AND 17 AND statement_fingerprint = " + PgStatementFingerprint.Expression("query_text"), ct));
        Assert.Equal(1, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_text WHERE queryid = 20 AND statement_fingerprint IS NULL", ct));
        Assert.Equal(1, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_text WHERE queryid = 21 AND statement_fingerprint = '" + OtherFingerprint + "'", ct));
        Assert.Equal(1, await KeysAsync(store, 1, ct));
    }

    /// <summary>A tick whose budget is spent after one batch stamps that batch and writes no key, and the next tick stamps the rest and writes it.</summary>
    [Fact]
    public async Task TheStamp_StopsWhenTheBudgetIsSpent_AndTheNextTickFinishesAndWritesTheKey()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, 1, ct);
        await InsertTextAsync(store, 1, 10, 7, ct);

        var first = await PgStatementTextStamp.RunTickAsync(postgres, new ListLogger(), BudgetOf(1), 3, ct);

        Assert.Equal(3, first.Stamped);
        Assert.Equal(0, first.Finished);
        Assert.Equal(1, first.Left);
        Assert.Equal(3, await StampedAsync(store, 1, ct));
        Assert.Equal(0, await KeysAsync(store, 1, ct));

        var second = await PgStatementTextStamp.RunTickAsync(postgres, new ListLogger(), BudgetOf(int.MaxValue), 3, ct);

        Assert.Equal(4, second.Stamped);
        Assert.Equal(1, second.Finished);
        Assert.Equal(0, second.Left);
        Assert.Equal(7, await StampedAsync(store, 1, ct));
        Assert.Equal(1, await KeysAsync(store, 1, ct));
    }

    /// <summary>
    /// A row another session holds locked ends that server's walk for the tick without waiting and without a warning, and the other server is stamped and
    /// gets its key. Once the lock is gone the next tick stamps the row and writes the key.
    /// </summary>
    [Fact]
    public async Task TheStamp_NeverWaitsOnALockedRow_StampsTheOtherServer_AndFinishesOnceTheLockIsGone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, 2, ct);
        await InsertTextAsync(store, 1, 10, 5, ct);
        await InsertTextAsync(store, 2, 10, 5, ct);

        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);
        await using var transaction = await holder.BeginTransactionAsync(ct);
        await using (var hold = new NpgsqlCommand("SELECT queryid FROM collect.pg_statement_text WHERE server_id = 1 AND queryid = 13 FOR UPDATE", holder, transaction))
        {
            await hold.ExecuteScalarAsync(ct);
        }

        var logger = new ListLogger();
        var locked = await PgStatementTextStamp.RunTickAsync(postgres, logger, BudgetOf(int.MaxValue), 100, ct);

        Assert.Equal(5, locked.Stamped);
        Assert.Equal(1, locked.Finished);
        Assert.Equal(1, locked.Left);
        Assert.Equal(0, locked.Failed);
        Assert.False(logger.HasAtLeast(LogLevel.Warning), logger.Dump());
        Assert.Equal(1, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_text WHERE server_id = 1 AND queryid = 13 AND statement_fingerprint IS NULL", ct));
        Assert.Equal(0, await KeysAsync(store, 1, ct));
        Assert.Equal(5, await StampedAsync(store, 2, ct));
        Assert.Equal(1, await KeysAsync(store, 2, ct));

        await transaction.RollbackAsync(ct);
        var released = await PgStatementTextStamp.RunTickAsync(postgres, new ListLogger(), BudgetOf(int.MaxValue), 100, ct);

        Assert.Equal(5, released.Stamped);
        Assert.Equal(1, released.Finished);
        Assert.Equal(0, released.Left);
        Assert.Equal(5, await StampedAsync(store, 1, ct));
        Assert.Equal(1, await KeysAsync(store, 1, ct));
    }

    /// <summary>
    /// A withheld statement carries no fingerprint (#12181): a stored unstamped row the live filter names stays NULL, as the stored placeholder does, its plain
    /// neighbours are stamped, and the server's walk finishes and writes its key.
    /// </summary>
    [Fact]
    public async Task TheStamp_LeavesAStoredRowTheLiveFilterNamesWithoutAFingerprint_StampsItsNeighbours_AndWritesTheKey()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, 1, ct);
        await InsertTextAsync(store, 1, 10, 3, ct);
        await InsertRowAsync(store, 1, 20, PgSensitiveStatementFilter.SqlLiteral(NamedByTheLiveFilter), "NULL", ct);
        await InsertRowAsync(store, 1, 21, PgSensitiveStatementFilter.SqlLiteral(PgSensitiveStatementFilter.PlaceholderText), "NULL", ct);
        Assert.Equal(1, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_text WHERE queryid = 20 AND query_text ~* " + PgSensitiveStatementFilter.SqlLiteral(PgSensitiveStatementFilter.SensitiveStatementPattern), ct));

        var tick = await PgStatementTextStamp.RunTickAsync(postgres, new ListLogger(), BudgetOf(int.MaxValue), 2, ct);

        Assert.Equal(3, tick.Stamped);
        Assert.Equal(1, tick.Finished);
        Assert.Equal(0, tick.Left);
        Assert.Equal(3, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_text WHERE queryid BETWEEN 11 AND 13 AND statement_fingerprint = " + PgStatementFingerprint.Expression("query_text"), ct));
        Assert.Equal(2, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_text WHERE queryid IN (20, 21) AND statement_fingerprint IS NULL", ct));
        Assert.Equal(1, await KeysAsync(store, 1, ct));
    }

    /// <summary>
    /// Only an enabled server with a stored text row is walked (#12181). An enabled server with no text row (every SQL Server target) gets no key and is not
    /// counted as finished, and a disabled server with unstamped text is left alone.
    /// </summary>
    [Fact]
    public async Task TheStamp_WalksOnlyEnabledServersWithStoredText_AServerWithNoTextGetsNoKey_AndADisabledServerIsLeftAlone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, 3, ct);
        await ExecAsync(store, "UPDATE collect.servers SET is_enabled = FALSE WHERE server_id = 3", ct);
        await InsertTextAsync(store, 1, 10, 3, ct);
        await InsertTextAsync(store, 3, 10, 3, ct);

        var tick = await PgStatementTextStamp.RunTickAsync(postgres, new ListLogger(), BudgetOf(int.MaxValue), 100, ct);

        Assert.Equal(3, tick.Stamped);
        Assert.Equal(1, tick.Finished);
        Assert.Equal(0, tick.Left);
        Assert.Equal(1, await KeysAsync(store, 1, ct));
        Assert.Equal(0, await KeysAsync(store, 2, ct));
        Assert.Equal(0, await KeysAsync(store, 3, ct));
        Assert.Equal(0, await StampedAsync(store, 3, ct));
    }

    /// <summary>
    /// A table lock that blocks the stamp's update (SHARE mode, which a read does not wait on) ends the server's walk for the tick after the batch's lock
    /// timeout, quietly and without a key, and the next tick stamps the rows once the lock is gone.
    /// </summary>
    [Fact]
    public async Task TheStamp_EndsTheWalkOnATableLock_WithoutAWarning_AndFinishesOnceTheLockIsGone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, 1, ct);
        await InsertTextAsync(store, 1, 10, 4, ct);

        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);
        await using var transaction = await holder.BeginTransactionAsync(ct);
        await using (var hold = new NpgsqlCommand("LOCK TABLE collect.pg_statement_text IN SHARE MODE", holder, transaction))
        {
            await hold.ExecuteNonQueryAsync(ct);
        }

        var logger = new ListLogger();
        var locked = await PgStatementTextStamp.RunTickAsync(postgres, logger, BudgetOf(int.MaxValue), 100, ct);

        Assert.Equal(0, locked.Stamped);
        Assert.Equal(0, locked.Finished);
        Assert.Equal(1, locked.Left);
        Assert.Equal(0, locked.Failed);
        Assert.False(logger.HasAtLeast(LogLevel.Warning), logger.Dump());
        Assert.Equal(0, await KeysAsync(store, 1, ct));

        await transaction.RollbackAsync(ct);
        var released = await PgStatementTextStamp.RunTickAsync(postgres, new ListLogger(), BudgetOf(int.MaxValue), 100, ct);

        Assert.Equal(4, released.Stamped);
        Assert.Equal(1, released.Finished);
        Assert.Equal(1, await KeysAsync(store, 1, ct));
    }

    /// <summary>A server that has its key is not walked again: its unstamped rows are left as they are.</summary>
    [Fact]
    public async Task AServerWithItsKey_IsNotWalked()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, 1, ct);
        await InsertTextAsync(store, 1, 10, 3, ct);
        await ExecAsync(store, "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (1, '" + PgStatementText.CollectorName + "', '"
            + PgStatementText.StoredTextStampedStateKey + "', '2026-11-18T03:00:00.0000000', TIMESTAMP '2026-11-18 03:00:00')", ct);

        var tick = await PgStatementTextStamp.RunTickAsync(postgres, new ListLogger(), BudgetOf(int.MaxValue), 3, ct);

        Assert.Equal(0, tick.Stamped);
        Assert.Equal(0, tick.Finished);
        Assert.Equal(0, tick.Left);
        Assert.Equal(0, await StampedAsync(store, 1, ct));
    }
}
