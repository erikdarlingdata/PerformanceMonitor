// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>Which interval table a floor warm-up reads (#5581).</summary>
public enum IntervalFloorTable
{
    /// <summary><c>collect.query_store_interval_wide</c>, read by <see cref="QueryStoreIntervalWide.PlainTableFloorSql"/>.</summary>
    Wide,

    /// <summary><c>collect.query_store_interval_latest</c>, read by <see cref="QueryStoreIntervalLatest.PlainTableFloorSql"/>.</summary>
    Latest,
}

/// <summary>What one table's warm-up did, for the log line and for the tests (#5581).</summary>
internal sealed record IntervalFloorWarmUpResult(
    IntervalFloorTable Table,
    int ServersWarmed,
    int ServersSkippedOnLock,
    int ServersFailed,
    TimeSpan Elapsed,
    int? SlowestServerId,
    TimeSpan SlowestElapsed,
    bool Cancelled);

/// <summary>
/// #5581: after a retention drain removed rows from an interval table, runs the read gate's floor read once per server
/// in the background, so the first real Query Store read does not pay for it. The floor read walks dead index entries
/// with a heap fetch each until a read marks them or vacuum removes them.
/// <para>It runs the shipped <c>PlainTableFloorSql</c> constants so it walks the gate's own index (a source test pins
/// this). The all-servers floor (<see cref="QueryStoreIntervalWide.PlainTableFloorAllServersSql"/>, #7746) uses another
/// index and runs once per pass.</para>
/// <para>Only the legacy and DEFAULT partitions are row-deleted (#5573). A transaction open before the drain ended
/// keeps entries live, so that walk repeats.</para>
/// <para>Runs at the end of <see cref="DarlingRetention.PurgeWithPacerAsync"/>, never on the collection loop. Each
/// server has its own connection with a short <c>lock_timeout</c>: a queued ACCESS EXCLUSIVE request skips the server
/// rather than stalling collector writes. No failure counts as a failed purge.</para>
/// </summary>
internal static class QueryStoreIntervalFloorWarmUp
{
    /// <summary>
    /// The client-side command timeout for one server's floor read, in seconds. The slowest first read measured after a drain
    /// was 38.9 s, so this is about 7x that. A read that passes it is logged and skipped, but it has already marked the dead
    /// entries it walked past, so the next pass continues from there.
    /// </summary>
    internal const int FloorReadTimeoutSeconds = 300;

    /// <summary>
    /// The client-side command timeout for the WAL flush, in seconds. The flush waits for one local WAL flush, which is
    /// milliseconds, so a wait past this means something is wrong and the warm-up should go on without it (#10258).
    /// </summary>
    internal const int FlushTimeoutSeconds = 5;

    /// <summary>The server-side <c>lock_timeout</c> for the warm-up's connection, in milliseconds.</summary>
    internal const int LockTimeoutMilliseconds = 3000;

    /// <summary>The registry read: every registered server's id, newest registrations included. Tiny.</summary>
    private const string ServerIdsSql = "SELECT server_id FROM collect.servers ORDER BY server_id";

    /// <summary>#10258: the WAL flush, one round trip. See <see cref="FlushWalAsync"/>.</summary>
    private const string FlushWalSql =
        "BEGIN; SET LOCAL synchronous_commit = local; SELECT pg_catalog.pg_logical_emit_message(true, 'darling-warmup', ''); COMMIT";

    /// <summary>
    /// #10258: spends transaction ids until the counter has passed the commit-log group (32 consecutive ids) the drain's last
    /// transaction sits in. Sent as its own command right before <see cref="FlushWalSql"/>, never in one batch with it: a batch
    /// runs in one implicit transaction block, where a COMMIT inside a DO is refused. See <see cref="FlushWalAsync"/>.
    /// </summary>
    private const string CloseGroupSql =
        "DO $$ DECLARE spent bigint; BEGIN LOOP spent := pg_catalog.pg_current_xact_id()::text::bigint; COMMIT; EXIT WHEN spent % 32 = 31; END LOOP; END $$";

    /// <summary>PostgreSQL's <c>lock_not_available</c> SQLSTATE, what <c>lock_timeout</c> raises.</summary>
    private const string LockNotAvailable = "55P03";

    /// <summary>The shipped floor read for <paramref name="table"/>; never a copy.</summary>
    internal static string FloorSql(IntervalFloorTable table) => table switch
    {
        IntervalFloorTable.Wide => QueryStoreIntervalWide.PlainTableFloorSql,
        IntervalFloorTable.Latest => QueryStoreIntervalLatest.PlainTableFloorSql,
        _ => throw new ArgumentOutOfRangeException(nameof(table), table, null),
    };

    /// <summary>
    /// The retention pass's entry: warms each table whose interval purge may have left dead index entries.
    /// <paramref name="wide"/> and <paramref name="latest"/> are <see cref="DarlingRetention.PurgeIntervalTableAsync"/>'s
    /// results for the two day-partitioned tables (#5573). See <see cref="LeftDeadEntries"/> for which results warm.
    /// Either table may first trigger a durable flush (<see cref="FlushWalAsync"/>, #10258). Never throws.
    /// </summary>
    internal static async Task RunAfterDrainAsync(
        NpgsqlDataSource postgres,
        DarlingRetention.IntervalPartitionPurge wide,
        DarlingRetention.IntervalPartitionPurge latest,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        try
        {
            if (LeftDeadEntries(wide) || LeftDeadEntries(latest))
            {
                await FlushWalAsync(postgres, logger, cancellationToken);
            }

            if (LeftDeadEntries(wide))
            {
                await WarmAsync(postgres, IntervalFloorTable.Wide, logger, cancellationToken);
            }

            if (LeftDeadEntries(latest))
            {
                await WarmAsync(postgres, IntervalFloorTable.Latest, logger, cancellationToken);
            }
        }
        catch (Exception ex)
        {
            /* WarmAsync isolates its own faults; this is the belt for anything it did not foresee. A warm-up is
               an optimisation: it must not fail, or even disturb, the purge that already finished. */
            logger?.LogWarning("Interval floor warm-up stopped: {Failure}", ex.Message);
        }
    }

    /// <summary>
    /// #10258: once before the warm-up's first read, closes the drain's commit-log group and flushes WAL. PostgreSQL
    /// withholds the XMAX_COMMITTED hint bit (needed to mark entries dead) while the deleter's group of 32 transaction ids
    /// holds an unflushed asynchronous commit, such as the retention run-record. Changes no rows.
    /// <para>Order matters: <see cref="CloseGroupSql"/> first spends ids past the group (a later async commit in it would
    /// raise its LSN again), then a <c>synchronous_commit = local</c> transaction writes a transactional
    /// <c>pg_logical_emit_message</c> record and commits. An id-only transaction flushes nothing. <c>local</c> because
    /// <c>on</c> would block on a down synchronous standby. Needs PostgreSQL 13 and USAGE on plpgsql.</para>
    /// <para>Each command has a <see cref="FlushTimeoutSeconds"/>-second timeout. Never throws. A failed group close still
    /// flushes, a cancel during it skips the flush. The first failure of each kind (step and type) warns, later ones are
    /// debug. The batch leaves an aborted block on failure, so failure and cancel arms send an explicit <c>ROLLBACK</c>.</para>
    /// <para>Internal for the standby live test.</para>
    /// </summary>
    internal static async Task FlushWalAsync(NpgsqlDataSource postgres, ILogger? logger, CancellationToken cancellationToken)
    {
        NpgsqlConnection? connection = null;
        var phase = FlushPhaseOpen;
        try
        {
            connection = await postgres.OpenConnectionAsync(StoreSessionNames.QueryStoreIntervalWarmUp, cancellationToken);
            var elapsed = Stopwatch.StartNew();
            try
            {
                phase = FlushPhaseGroup;
                await using var closeGroup = new NpgsqlCommand(CloseGroupSql, connection) { CommandTimeout = FlushTimeoutSeconds };
                await closeGroup.ExecuteNonQueryAsync(cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                /* Only the fix is lost: the flush below still helps on a quiet store. The failed autocommit DO has ended its
                   implicit transaction, so the connection needs no ROLLBACK. */
                LogFlushFailure(logger, ex, ex.InnerException?.Message ?? ex.Message, FlushPhaseGroup);
            }

            phase = FlushPhaseFlush;
            await using var flush = new NpgsqlCommand(FlushWalSql, connection) { CommandTimeout = FlushTimeoutSeconds };
            await flush.ExecuteNonQueryAsync(cancellationToken);
            logger?.LogInformation(
                "Interval floor warm-up flushed the WAL in {ElapsedMs} ms before its first read",
                (long)elapsed.Elapsed.TotalMilliseconds);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            logger?.LogInformation("Interval floor warm-up cancelled before it flushed the WAL");
            if (connection is not null)
            {
                await RollbackBestEffortAsync(connection, logger);
            }
        }
        catch (Exception ex)
        {
            LogFlushFailure(logger, ex, ex.InnerException?.Message ?? ex.Message, phase);
            if (connection is not null)
            {
                await RollbackBestEffortAsync(connection, logger);
            }
        }
        finally
        {
            if (connection is not null)
            {
                /* NpgsqlConnection.DisposeAsync is not a no-op on a connection that is still open: it returns the connector
                   through NpgsqlConnector.Reset, which awaits a ROLLBACK round trip when a transaction block is still open
                   (the rollback above failed) and lets that I/O exception out. A connection already broken takes a branch
                   that does no I/O, so only a server that goes away between the statement and the return reaches the catch.
                   This method never throws. */
                try
                {
                    await connection.DisposeAsync();
                }
                catch (Exception ex)
                {
                    logger?.LogDebug("Interval floor warm-up could not return its connection after the WAL flush: {Failure}", ex.Message);
                }
            }
        }
    }

    /// <summary>
    /// The step of <see cref="FlushWalAsync"/> that opens the connection, the prefix of a failure's kind (#10258).
    /// </summary>
    internal const string FlushPhaseOpen = "open";

    /// <summary>The group close step of <see cref="FlushWalAsync"/>.</summary>
    internal const string FlushPhaseGroup = "group";

    /// <summary>The flush step of <see cref="FlushWalAsync"/>.</summary>
    internal const string FlushPhaseFlush = "flush";

    /// <summary>
    /// The kinds of flush failure already logged as a warning in this process (#10258), by <see cref="FlushFailureKind"/>
    /// prefixed with the step. Never cleared in production: a permanent failure would otherwise warn on every pass, and a
    /// different kind that comes later still gets its own warning.
    /// </summary>
    private static readonly ConcurrentDictionary<string, byte> _flushFailureKindsWarned = new();

    /// <summary>
    /// The <c>SqlState</c> of a <see cref="PostgresException"/>, otherwise the exception's type name plus its inner exception's:
    /// a refused connect, a reset and a command timeout are all <see cref="NpgsqlException"/> and differ only in the inner one.
    /// </summary>
    internal static string FlushFailureKind(Exception ex) =>
        ex is PostgresException postgresException
            ? postgresException.SqlState
            : ex.InnerException is null
                ? ex.GetType().Name
                : ex.GetType().Name + ":" + ex.InnerException.GetType().Name;

    /// <summary>
    /// The first failure of each kind in a process is a warning, later ones a debug line. The kind is prefixed with
    /// <paramref name="phase"/> (<c>open:</c>, <c>group:</c> or <c>flush:</c>). A failed group close has its own message,
    /// since the WAL flush still runs after it.
    /// </summary>
    internal static void LogFlushFailure(ILogger? logger, Exception ex, string failure, string phase = FlushPhaseFlush)
    {
        var kind = phase + ":" + FlushFailureKind(ex);
        var first = _flushFailureKindsWarned.TryAdd(kind, 0);
        if (phase == FlushPhaseGroup)
        {
            if (first)
            {
                logger?.LogWarning(
                    "Interval floor warm-up could not close the drain's commit-log group before its WAL flush, so a commit that other sessions "
                    + "make into that group may leave a drain commit unmarked (the WAL flush still runs, and later failures of this kind in this process are logged at debug): {Failure}",
                    failure);
            }
            else
            {
                logger?.LogDebug(
                    "Interval floor warm-up could not close the drain's commit-log group before its WAL flush (the WAL flush still runs): {Failure}",
                    failure);
            }

            return;
        }

        if (first)
        {
            logger?.LogWarning(
                "Interval floor warm-up could not flush the WAL before its first read, so a drain commit may stay unmarked "
                + "(later failures of this kind in this process are logged at debug): {Failure}",
                failure);
        }
        else
        {
            logger?.LogDebug(
                "Interval floor warm-up could not flush the WAL before its first read, so a drain commit may stay unmarked: {Failure}",
                failure);
        }
    }

    /// <summary>For the tests: makes the next flush failure of every kind the process's first again. Production never calls it.</summary>
    internal static void ResetFlushFailureWarningForTests() => _flushFailureKindsWarned.Clear();

    /// <summary>
    /// Best-effort <c>ROLLBACK</c> that leaves a connection usable after <see cref="FlushWalAsync"/>'s statement failed or was
    /// cancelled inside its transaction block. Never throws: a connection a timeout broke refuses it, and the pool discards it.
    /// </summary>
    private static async Task RollbackBestEffortAsync(NpgsqlConnection connection, ILogger? logger)
    {
        try
        {
            await using var rollback = new NpgsqlCommand("ROLLBACK", connection) { CommandTimeout = FlushTimeoutSeconds };
            await rollback.ExecuteNonQueryAsync(CancellationToken.None);
        }
        catch (Exception ex)
        {
            logger?.LogDebug("Interval floor warm-up's ROLLBACK after a failed WAL flush also failed: {Failure}", ex.Message);
        }
    }

    /// <summary>
    /// Whether one table's interval purge may have left dead index entries (#5573, #5581): it deleted rows, or a part of it
    /// failed (and may have committed batches first). Dead entries live only in the legacy table and the DEFAULT partition,
    /// where rows are deleted one by one. A dropped day partition takes its indexes with it, so there is nothing to warm.
    /// </summary>
    internal static bool LeftDeadEntries(DarlingRetention.IntervalPartitionPurge purge) =>
        purge.RowsDeleted > 0 || purge.Failed > 0;

    /// <summary>
    /// Runs <paramref name="table"/>'s floor read once per registered server, one at a time. Logs one line for
    /// the table. Never throws: a cancel stops the table and is reported in the result.
    /// </summary>
    internal static async Task<IntervalFloorWarmUpResult> WarmAsync(
        NpgsqlDataSource postgres, IntervalFloorTable table, ILogger? logger, CancellationToken cancellationToken,
        int lockTimeoutMilliseconds = LockTimeoutMilliseconds, int commandTimeoutSeconds = FloorReadTimeoutSeconds)
    {
        var sql = FloorSql(table);
        var tableName = table.ToString().ToLowerInvariant();
        var total = Stopwatch.StartNew();
        var warmed = 0;
        var skippedOnLock = 0;
        var failed = 0;
        int? slowestServer = null;
        var slowest = TimeSpan.Zero;
        var cancelled = false;

        List<int> serverIds;
        try
        {
            serverIds = await ReadServerIdsAsync(postgres, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            logger?.LogInformation("Interval floor warm-up for {Table} cancelled before it read the server list", tableName);
            return new IntervalFloorWarmUpResult(table, 0, 0, 0, total.Elapsed, null, TimeSpan.Zero, true);
        }
        catch (Exception ex)
        {
            logger?.LogWarning("Interval floor warm-up for {Table} could not read the server list: {Failure}", tableName, ex.Message);
            return new IntervalFloorWarmUpResult(table, 0, 0, 1, total.Elapsed, null, TimeSpan.Zero, false);
        }

        foreach (var serverId in serverIds)
        {
            var one = Stopwatch.StartNew();
            try
            {
                /* Its own connection per server, so a read that timed out (which breaks the connection) cannot
                   poison the next server's. lock_timeout is a session setting: it never touches a pooled
                   connection's next user, because the connection is reset on return to the pool (Npgsql sends
                   DISCARD ALL), and this one is also set explicitly before every read. */
                await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.QueryStoreIntervalWarmUp, cancellationToken);
                await using (var setLock = new NpgsqlCommand(
                    "SET lock_timeout = " + lockTimeoutMilliseconds.ToString(CultureInfo.InvariantCulture), connection))
                {
                    await setLock.ExecuteNonQueryAsync(cancellationToken);
                }

                await using var read = new NpgsqlCommand(sql, connection) { CommandTimeout = commandTimeoutSeconds };
                read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                await read.ExecuteScalarAsync(cancellationToken);
                warmed++;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                cancelled = true;
                logger?.LogInformation(
                    "Interval floor warm-up for {Table} cancelled at server {ServerId}; {Warmed} server(s) done",
                    tableName, serverId, warmed);
                break;
            }
            catch (PostgresException ex) when (ex.SqlState == LockNotAvailable)
            {
                skippedOnLock++;
                logger?.LogWarning(
                    "Interval floor warm-up for {Table} skipped server {ServerId}: the table is locked ({LockMs} ms lock timeout), probably a schema or partition step",
                    tableName, serverId, lockTimeoutMilliseconds);
            }
            catch (Exception ex)
            {
                failed++;
                logger?.LogWarning(
                    "Interval floor warm-up for {Table} failed for server {ServerId}: {Failure}",
                    tableName, serverId, ex.InnerException?.Message ?? ex.Message);
            }

            if (one.Elapsed > slowest)
            {
                slowest = one.Elapsed;
                slowestServer = serverId;
            }
        }

        if (table == IntervalFloorTable.Wide && !cancelled)
        {
            await WarmWholeTableFloorAsync(postgres, tableName, logger, lockTimeoutMilliseconds, commandTimeoutSeconds, cancellationToken);
        }

        var result = new IntervalFloorWarmUpResult(
            table, warmed, skippedOnLock, failed, total.Elapsed, slowestServer, slowest, cancelled);
        logger?.LogInformation(
            "Interval floor warm-up for {Table}: {Warmed} server(s) warmed, {Skipped} skipped on a lock, {Failed} failed, {ElapsedMs} ms total, slowest server {SlowestServer} at {SlowestMs} ms",
            tableName, warmed, skippedOnLock, failed, (long)total.Elapsed.TotalMilliseconds,
            slowestServer?.ToString(CultureInfo.InvariantCulture) ?? "none", (long)slowest.TotalMilliseconds);
        return result;
    }

    /// <summary>
    /// #7746: the wide gate's whole-table floor read (<see cref="QueryStoreIntervalWide.PlainTableFloorAllServersSql"/>), once,
    /// after the per-server reads, so a newly enrolled server's decision after a drain does not walk the dead entries of
    /// <c>idx_query_store_interval_wide_first_exec</c>. Own connection and the same <c>lock_timeout</c>, logged on its own line
    /// and kept out of the per-server tallies. Never throws.
    /// </summary>
    private static async Task WarmWholeTableFloorAsync(
        NpgsqlDataSource postgres, string tableName, ILogger? logger, int lockTimeoutMilliseconds, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        var one = Stopwatch.StartNew();
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.QueryStoreIntervalWarmUp, cancellationToken);
            await using (var setLock = new NpgsqlCommand(
                "SET lock_timeout = " + lockTimeoutMilliseconds.ToString(CultureInfo.InvariantCulture), connection))
            {
                await setLock.ExecuteNonQueryAsync(cancellationToken);
            }

            await using var read = new NpgsqlCommand(QueryStoreIntervalWide.PlainTableFloorAllServersSql, connection) { CommandTimeout = commandTimeoutSeconds };
            await read.ExecuteScalarAsync(cancellationToken);
            logger?.LogInformation(
                "Interval floor warm-up for {Table}: the floor over every server read in {ElapsedMs} ms",
                tableName, (long)one.Elapsed.TotalMilliseconds);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            logger?.LogInformation("Interval floor warm-up for {Table} cancelled at the floor over every server", tableName);
        }
        catch (PostgresException ex) when (ex.SqlState == LockNotAvailable)
        {
            logger?.LogWarning(
                "Interval floor warm-up for {Table} skipped the floor over every server: the table is locked ({LockMs} ms lock timeout), probably a schema or partition step",
                tableName, lockTimeoutMilliseconds);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(
                "Interval floor warm-up for {Table} failed at the floor over every server: {Failure}",
                tableName, ex.InnerException?.Message ?? ex.Message);
        }
    }

    private static async Task<List<int>> ReadServerIdsAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var ids = new List<int>();
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.QueryStoreIntervalWarmUp, cancellationToken);
        await using var command = new NpgsqlCommand(ServerIdsSql, connection);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            ids.Add(reader.GetInt32(0));
        }

        return ids;
    }
}
