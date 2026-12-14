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
/// #5581: after a retention drain removed rows from an interval table, runs the read gate's own floor read once
/// per server, so the first real Query Store read after the drain does not pay for the walk.
///
/// <para><b>Why.</b> The gate's floor read (<c>MIN(first_execution_time) WHERE server_id = $1</c>) walks the
/// (server_id, first_execution_time) index from the oldest entry. The drain just deleted the oldest rows of every
/// server, and until vacuum removes their index entries, or a read marks them dead, each one costs a heap fetch
/// to find out the row is gone: on a large store 19.6 s and 854,535 heap fetches for one server, against 1.8 s
/// before the drain. The first walk marks the dead entries (the index scan's kill-prior-tuple hint), so the
/// next read took 15 ms. This pays that first walk in the background, at the end of the retention pass,
/// instead of on someone's first read. Autovacuum stays in charge of reclaiming space.</para>
///
/// <para><b>Same statement, same plan.</b> It executes the shipped <c>PlainTableFloorSql</c> constants by
/// reference, never a copy, so it walks the index the gate walks. <c>FloorSql</c> is the only place that
/// chooses between them, and a source pin fails if this file runs anything else against an interval table.</para>
///
/// <para><b>The whole-table floor (#7746).</b> The wide gate also reads <c>MIN(first_execution_time)</c> over every server
/// (<see cref="QueryStoreIntervalWide.PlainTableFloorAllServersSql"/>) for a newly enrolled server. That statement has no
/// server predicate, so it walks the btree on <c>first_execution_time</c> alone (<c>idx_query_store_interval_wide_first_exec</c>),
/// not the <c>(server_id, first_execution_time)</c> index the one-server reads walk, and the one-server walks mark nothing on it:
/// measured on a 300,000-row table after a 100,013-row drain, the one-server reads for every server left the whole-table read
/// at 100,142 buffers and 99,988 heap fetches, 155 buffers and 1 fetch on its second run. So the wide warm-up runs that statement
/// once as well, after the per-server reads, on its own connection with the same lock timeout. It is one statement per pass, not
/// one per server, and it is reported on its own line, outside the per-server tallies.</para>
///
/// <para><b>Cost when nothing is dead.</b> Each read is then one index probe (milliseconds), which is why there
/// is no size threshold: the caller gates on "the purge deleted any row or failed" (<see cref="LeftDeadEntries"/>),
/// and a no-op warm-up is cheap.</para>
///
/// <para><b>Partitioned tables (#5573).</b> Both interval tables are partitioned by day, so the floor read on the
/// parent is a MIN over each partition's (server_id, first_execution_time) index. Only the legacy table and the
/// DEFAULT partition are ever row-deleted; a whole expired day is dropped with its indexes. So the dead entries the
/// read walks past are in those two, and a pass that only dropped partitions leaves none.</para>
///
/// <para><b>The limit.</b> PostgreSQL marks an index entry dead only when its row is dead to every open
/// snapshot. A transaction that was open before the drain finished keeps the entries live, so the warm-up pays
/// the walk and the next read pays it again. The warm-up cannot see or end such a transaction.</para>
///
/// <para><b>Where it runs.</b> At the end of <see cref="DarlingRetention.PurgeWithPacerAsync"/>, which both of its
/// callers run in the background <c>_purgeTask</c> slot, never on the collection loop: the daily purge
/// (<c>TryStartScheduledPurge</c> in <c>DarlingWorker</c>, fire-and-track) and <c>purge_now</c>
/// (<c>RunPurgeNowBackgroundAsync</c>). A pass over many servers on a large store can take about ten minutes (43 servers,
/// 645 s measured), so the slot stays occupied that long; one connection, one server at a time, no parallel reads.</para>
///
/// <para><b>Isolation.</b> One server at a time, each on its own connection with a short <c>lock_timeout</c>:
/// the read takes only ACCESS SHARE, so a lock timeout means an ACCESS EXCLUSIVE request is queued (a schema
/// upgrade step, a partition step), and the server is skipped and logged rather than queued behind it, which
/// would stall every collector write behind that request. A timeout, a cancel or a failure is logged and never
/// counts as a failed purge.</para>
/// </summary>
internal static class QueryStoreIntervalFloorWarmUp
{
    /// <summary>
    /// The client-side command timeout for one server's floor read, in seconds. The slowest first read measured
    /// after a drain on a large store was 38.9 s (19.6 s on the first store looked at), so this is about 7x that. A
    /// read that still passes it is logged and skipped, but it has already marked the dead entries it walked past,
    /// so the next pass's warm-up (or the read itself) continues from there rather than from the start.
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
    /// When either table may have dead entries it first makes every commit durable once (<see cref="FlushWalAsync"/>, #10258),
    /// so the warm-up's reads can mark the drained entries dead. Never throws.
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
    /// #10258: closes the drain's commit-log group and then makes every commit written so far durable, once, before the warm-up's
    /// first read. An index scan marks an entry dead only when the deleter's row has its XMAX_COMMITTED hint bit, and PostgreSQL
    /// withholds that hint while the commit-log group of the deleter's transaction id (32 consecutive ids) holds an asynchronous
    /// commit whose WAL is not flushed. The retention pass writes its SUCCESS run-record with synchronous_commit off
    /// (<c>DarlingObservability.InsertCollectionLogSql</c>) right after the drain's last batch, so on a quiet store the two share a
    /// group and the warm-up's first read, a millisecond later, marks nothing until the WAL writer flushes (200 ms by default). This
    /// is a performance fix: it changes no row and no result.
    ///
    /// <para><b>The group close.</b> A flush alone is not enough while other sessions are committing: the collectors commit
    /// asynchronously all day, and an asynchronous commit that takes an id in the drain's group AFTER the flush raises the group's LSN
    /// again, so the hint is withheld again. So <see cref="CloseGroupSql"/> spends ids until the
    /// counter is past the current group, and the flush follows: no new id can land in the drain's group after that. It is one
    /// round trip for 1 to 32 ids (a DO block that takes an id and commits, in a loop). A transaction that only takes an id writes no
    /// WAL before its commit record, so PostgreSQL commits it asynchronously whatever <c>synchronous_commit</c> says: there is no
    /// fsync per id, and the flush that follows covers all of them. It needs <c>pg_current_xact_id</c> (PostgreSQL 13), a COMMIT
    /// inside a DO (PostgreSQL 11) and USAGE on plpgsql.</para>
    ///
    /// <para><b>The window that remains.</b> A transaction that took an id in the drain's group before the close, and commits
    /// asynchronously after the flush, still raises the group's LSN. Its id is already spent, so nothing here can stop it.</para>
    ///
    /// <para><b>The flush.</b> One round trip, no version check: a short transaction with <c>synchronous_commit = local</c> that writes one WAL record
    /// (a transactional <c>pg_logical_emit_message</c>) and commits, which waits for the flush of everything before its commit
    /// record. The record is what makes the commit synchronous: PostgreSQL treats a transaction that wrote no WAL before its commit
    /// record as an asynchronous commit whatever <c>synchronous_commit</c> says, so one that only takes a transaction id
    /// (<c>pg_current_xact_id()</c>) flushes nothing and even adds a commit LSN to the drain's group. The non-transactional form's
    /// <c>flush</c> argument exists only on PostgreSQL 17 and later, so it is not used.</para>
    ///
    /// <para><b>Why <c>local</c>, and why a short timeout.</b> The hint bit needs only the local flush (its check is against the
    /// local flushed LSN). <c>on</c> would also wait for the synchronous standbys when the store sets
    /// <c>synchronous_standby_names</c>, and with that standby down the COMMIT would block until the command timeout, holding the
    /// sweep's purge slot on every pass. <c>local</c> never waits on a standby. Each command has its own
    /// <see cref="FlushTimeoutSeconds"/>-second timeout instead of the default 30 s.</para>
    ///
    /// <para><b>Time bound.</b> Opening the connection waits for the pool for at most the connection string's <c>Timeout</c> (15 s
    /// by default). The two commands, the group close and the flush, then wait at most <see cref="FlushTimeoutSeconds"/> seconds
    /// each, and after a command timeout Npgsql waits up to the connection string's <c>Cancellation Timeout</c> (2 s by default) for
    /// the server's answer to its cancel request before it breaks the connection. A flush failure or cancel then adds one
    /// <c>ROLLBACK</c> with the same two bounds. The elapsed time the success line logs starts after the connection is open, so it
    /// is the group close and the flush and nothing else.</para>
    ///
    /// <para>Never throws, and a failure only costs the fix: it is logged and the warm-up still runs. A failed group close (for
    /// example SQLSTATE 42501 when the role has no USAGE on plpgsql) is logged and the flush still runs. The first failure of
    /// each kind in a process is a warning and later ones of that kind are debug lines, because a failure that never goes away
    /// (the role may not run <c>pg_logical_emit_message</c>) would otherwise warn on every retention pass for the life of the
    /// process, while a transient first failure (a pool blip, the timeout) must not use up the warning a later permanent one
    /// needs. A kind is the <c>SqlState</c> of a <see cref="PostgresException"/>, otherwise the exception's type name plus its inner
    /// exception's type name when it has one (a refused connect, a reset and a command timeout are all <see cref="NpgsqlException"/>,
    /// so the type name alone would let an early pool blip use up the warning a lasting timeout needs), and each kind is prefixed
    /// with the step that failed, <c>open:</c> for the connection, <c>group:</c> for the group close and <c>flush:</c> for the flush
    /// (an exhausted pool on open and a command timeout are both an <see cref="NpgsqlException"/> with a <see cref="TimeoutException"/>
    /// inside, so they would otherwise share a kind), so one step's failure never uses up another's. A failed autocommit DO ends its implicit
    /// transaction, so the group close needs no <c>ROLLBACK</c>. Npgsql sends the statements of <see cref="FlushWalSql"/> as one
    /// batch with one Sync, not as a simple query: after a failed statement it skips the rest, including the <c>COMMIT</c>, and the
    /// connection is left in an aborted transaction block. The flush's failure and cancellation arms therefore send an explicit
    /// <c>ROLLBACK</c> before the connection goes back to the pool, as <c>PgTableTuning</c> does after a failed guarded statement.
    /// It is belt and braces: the pool's reset on return also rolls an open block back, and the explicit one keeps the cleanup from
    /// depending on that reset. A success logs its elapsed time at the level of the warm-up's "warmed" line, so a field re-time can
    /// see that it ran and what it cost. A cancel during the group close skips the flush.</para>
    ///
    /// <para>Internal only so the standby live test can run the real method against its own cluster.</para>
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
    /// The kinds of flush failure already logged as a warning in this process (#10258), by <see cref="FlushFailureKind"/> prefixed
    /// with the step. Never
    /// cleared in production: a failure that is permanent for the role or the server would warn on every retention pass, and a
    /// different kind that comes later (a transient one first, then a revoked grant) still gets its own warning.
    /// </summary>
    private static readonly ConcurrentDictionary<string, byte> _flushFailureKindsWarned = new();

    /// <summary>
    /// The <c>SqlState</c> of a <see cref="PostgresException"/>, otherwise the exception's type name plus its inner exception's
    /// type name when it has one: a refused connect, a reset and a command timeout are all <see cref="NpgsqlException"/>, and
    /// differ only in the inner exception.
    /// </summary>
    internal static string FlushFailureKind(Exception ex) =>
        ex is PostgresException postgresException
            ? postgresException.SqlState
            : ex.InnerException is null
                ? ex.GetType().Name
                : ex.GetType().Name + ":" + ex.InnerException.GetType().Name;

    /// <summary>
    /// The first failure of each kind in a process is a warning, later ones of that kind a debug line. The kind is prefixed with
    /// the <paramref name="phase"/> (<c>open:</c>, <c>group:</c> or <c>flush:</c>). A failed group close has its own message: the
    /// WAL flush still runs after it.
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
    /// cancelled inside its transaction block. Never throws: a connection a timeout already broke refuses it, and that costs nothing
    /// because the pool discards a broken connection.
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
    /// Whether one table's interval purge may have left dead index entries (#5573, #5581): it deleted rows, or a part
    /// of it failed (a part that failed may have committed batches before it did). The dead entries live in the legacy
    /// table and the DEFAULT partition, the only places rows are deleted one by one. A pass that only dropped whole
    /// day partitions deleted no row and failed nothing: a dropped partition takes its indexes with it, so there is
    /// nothing to walk past and nothing to warm.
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
    /// #7746: the wide gate's whole-table floor read (<see cref="QueryStoreIntervalWide.PlainTableFloorAllServersSql"/>), once, after the
    /// per-server reads, so the first newly enrolled server's decision after a drain does not walk the dead entries of
    /// <c>idx_query_store_interval_wide_first_exec</c>. Its own connection and the same <c>lock_timeout</c> as the per-server reads, so a
    /// queued ACCESS EXCLUSIVE request skips it rather than stalling behind it. Logged on its own line and kept out of the per-server
    /// tallies. Never throws: a lock timeout, a failure or a cancel is logged.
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
