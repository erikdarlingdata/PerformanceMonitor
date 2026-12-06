/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// Keeps <c>qs_interval_newest</c>, the newest Regular row of every Query Store interval of the hot table, with the bounds a reduced
/// read needs (#9994 part 2, <see cref="QueryStoreIntervalNewestSql"/>). The collector never touches the newest table: its publish
/// appends the batch's Regular rows to <c>qs_interval_pending</c> in the transaction that inserts them into query_store_stats, and a
/// refresh on the housekeeping tick folds the pending rows in. A reader that wants every hot key's newest row reads the newest table
/// plus the pending tail.
///
/// <para><b>Why the collector appends and a tick merges.</b> A MERGE per publish would put a join, an update and a conflict surface in
/// the collector's transaction, and a failure there would lose the tick's batch. The append cannot conflict with anything.</para>
///
/// <para><b>The refresh drains only what it merged.</b> It aggregates the pending rows, MERGEs them into the newest table and deletes
/// the pending rows in ONE transaction. A collector commit during the refresh is not in the transaction's snapshot, so the DELETE does
/// not see it and its rows stay pending for the next refresh. A collection_id watermark was rejected: ids are assigned before commit, so
/// a slow batch would commit under the mark.</para>
///
/// <para><b>Every mutation of the newest table or of the hot rows holds the store's write lock</b>: the refresh, <see cref="Rebuild"/>,
/// the archive's DELETE (<see cref="DeleteBefore"/>) and the slice repair. The backfill holds the read lock across its write and its
/// copy removal, which keeps the refresh out until the copies' pending rows are gone (<see cref="RemovePendingCopies"/>).</para>
/// </summary>
internal static class QueryStoreIntervalNewest
{
    /// <summary>How often the housekeeping tick refreshes. A reader that finds the tail long is still exact, only slower.</summary>
    internal static readonly TimeSpan RefreshInterval = TimeSpan.FromMinutes(5);

    /// <summary>What a <see cref="RefreshAsync"/> call did.</summary>
    internal enum RefreshOutcome
    {
        /// <summary>The write lock stayed busy for the whole budget: nothing ran.</summary>
        Skipped,

        /// <summary>The pending rows were merged and drained.</summary>
        Refreshed,

        /// <summary>The store was not ready, so the tables were rebuilt from the hot rows instead.</summary>
        Rebuilt,

        /// <summary>
        /// The store is not ready and <c>query_store_stats</c> still takes the positional write (its digest columns are missing), whose rows
        /// never reach the pending table. A rebuild now would mark the store ready over a table the next batch makes stale, so it waits for
        /// the columns. The reader keeps reading the raw rows.
        /// </summary>
        Deferred,
    }

    private static readonly string s_rowColumns = string.Join(", ", QueryStoreIntervalNewestSql.KeyColumns
        .Concat(["execution_type_desc"]).Concat(QueryStoreIntervalNewestSql.PayloadColumns));

    /* NULL-safe: replica_role, runtime_stats_interval_id and first_execution_time are nullable, and = on NULL is NULL, which would never match. */
    private static readonly string s_keyMatch = string.Join(
        " AND ", QueryStoreIntervalNewestSql.KeyColumns.Select(k => $"t.{k} IS NOT DISTINCT FROM s.{k}"));

    private static string RowPrefix(string alias) =>
        "{'c': " + alias + ".collection_time, 'r': COALESCE(" + alias + ".execution_count, -1), 'i': " + alias + ".collection_id}";

    /* The newest row of a key is the larger (collection_time, execution_count with NULL as -1, collection_id): the struct max the aggregate uses.
       The bounds combine either way. min_let is NULL when either side's is, and GREATEST skips a NULL max_let. */
    private static readonly string s_mergeSql = string.Concat(
        "MERGE INTO ", QueryStoreIntervalNewestSql.NewestTable, " AS t\n",
        "USING (", QueryStoreIntervalNewestSql.AggregateSql(QueryStoreIntervalNewestSql.PendingTable), ") AS s\n",
        "ON ", s_keyMatch, "\n",
        "WHEN MATCHED AND ", RowPrefix("s"), " > ", RowPrefix("t"), " THEN UPDATE SET\n    ",
        string.Join(", ", QueryStoreIntervalNewestSql.PayloadColumns.Select(c => $"{c} = s.{c}")), ",\n    ",
        "first_ct = LEAST(t.first_ct, s.first_ct),\n",
        "    min_let = CASE WHEN t.min_let IS NULL OR s.min_let IS NULL THEN NULL ELSE LEAST(t.min_let, s.min_let) END,\n",
        "    max_let = GREATEST(t.max_let, s.max_let)\n",
        "WHEN MATCHED THEN UPDATE SET\n",
        "    first_ct = LEAST(t.first_ct, s.first_ct),\n",
        "    min_let = CASE WHEN t.min_let IS NULL OR s.min_let IS NULL THEN NULL ELSE LEAST(t.min_let, s.min_let) END,\n",
        "    max_let = GREATEST(t.max_let, s.max_let)\n",
        "WHEN NOT MATCHED THEN INSERT (",
        s_rowColumns, ", first_ct, min_let, max_let) VALUES (",
        string.Join(", ", s_rowColumns.Split(", ").Select(c => "s." + c)), ", s.first_ct, s.min_let, s.max_let)");

    /// <summary>A fresh or reset store holds no rows, so the tables are exact at once.</summary>
    internal static void MarkFreshStoreReady(DuckDBConnection connection) => SetReady(connection);

    /// <summary>
    /// Says the tables cannot be trusted until <see cref="Rebuild"/> runs. Pass the transaction of the write that makes them stale so the
    /// two commit together.
    /// </summary>
    internal static void MarkNotReady(DuckDBConnection connection, DuckDBTransaction? transaction = null)
    {
        using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = $"UPDATE {QueryStoreIntervalNewestSql.StateTable} SET ready = false";
        command.ExecuteNonQuery();
    }

    /// <summary>
    /// Marks the store not ready when it is ready, before a write that skips the pending append (the positional write of a
    /// <c>query_store_stats</c> that has no digest columns, #9994 part 2). Marked before the write, not after: a crash between the two
    /// leaves a store that rebuilds for nothing, where the other order leaves rows no refresh ever merges. Two such writers (two servers'
    /// collectors) can both find it ready and update the one state row at once, and the second fails with a write conflict: that failure
    /// is fine when the row now says not ready.
    /// </summary>
    internal static void MarkNotReadyIfReady(DuckDBConnection connection)
    {
        if (!IsReady(connection))
        {
            return;
        }

        try
        {
            MarkNotReady(connection);
        }
        catch (DuckDBException) when (!IsReady(connection))
        {
            /* the other writer's update landed first */
        }
    }

    /// <summary>True when the state row says the newest table plus the pending tail hold the newest row of every hot key.</summary>
    internal static bool IsReady(DuckDBConnection connection)
    {
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT count(*) FROM {QueryStoreIntervalNewestSql.StateTable} WHERE ready";
        return Convert.ToInt64(command.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture) > 0;
    }

    /// <summary>
    /// Rebuilds the newest table from the hot rows, empties the pending table and marks the store ready, in one transaction: a failure
    /// leaves every table as it was. The caller holds the write lock (or is the init connection). Returns the keys written. Rows a
    /// collector commits after the transaction's snapshot stay pending, because the DELETE sees only what the aggregate saw.
    /// </summary>
    internal static long Rebuild(DuckDBConnection connection)
    {
        Execute(connection, "BEGIN TRANSACTION");
        try
        {
            Execute(connection, $"DELETE FROM {QueryStoreIntervalNewestSql.NewestTable}");
            Execute(connection, $"DELETE FROM {QueryStoreIntervalNewestSql.PendingTable}");
            var keys = Execute(connection,
                $"INSERT INTO {QueryStoreIntervalNewestSql.NewestTable} BY NAME {QueryStoreIntervalNewestSql.AggregateSql("query_store_stats")}");
            Execute(connection, $"DELETE FROM {QueryStoreIntervalNewestSql.StateTable}");
            Execute(connection, $"INSERT INTO {QueryStoreIntervalNewestSql.StateTable} VALUES (true, $1)", DateTime.UtcNow);
            Execute(connection, "COMMIT");
            return keys;
        }
        catch
        {
            try { Execute(connection, "ROLLBACK"); }
            catch (DuckDBException) { /* no transaction left to roll back */ }
            throw;
        }
    }

    /// <summary>
    /// Appends the Regular rows of the staged batch to the pending table. Called by the publish, in the transaction that inserts the same
    /// rows into query_store_stats, so a reader's snapshot holds both or neither.
    /// </summary>
    internal static void AppendPending(DuckDBConnection connection, string stage) =>
        Execute(connection,
            $"INSERT INTO {QueryStoreIntervalNewestSql.PendingTable} BY NAME SELECT {s_rowColumns} FROM {stage} WHERE execution_type_desc = 'Regular'");

    /// <summary>
    /// Removes the keys the archive just moved out of the hot table. A key whose newest row is older than the cutoff has all its hot rows
    /// archived and leaves; a key with a row at or after it keeps its row, because that row is still hot. A pending row older than the
    /// cutoff goes with its hot row. The caller holds the write lock. Returns the newest rows removed.
    /// </summary>
    internal static int DeleteBefore(DuckDBConnection connection, DateTime cutoff)
    {
        Execute(connection, $"DELETE FROM {QueryStoreIntervalNewestSql.PendingTable} WHERE collection_time < $1", cutoff);
        return Execute(connection, $"DELETE FROM {QueryStoreIntervalNewestSql.NewestTable} WHERE collection_time < $1", cutoff);
    }

    /// <summary>
    /// Removes the pending rows of a backfill slice's copies that the backfill just deleted from the hot table
    /// (<c>RemoveStoredBackfillCopies</c>), so no refresh merges a row the store no longer holds. The caller holds the shared read lock,
    /// which keeps the refresh (a write-lock holder) out between the slice's write and this.
    /// </summary>
    internal static int RemovePendingCopies(DuckDBConnection connection, int serverId, string databaseName, DateTime stamp) =>
        Execute(connection,
            $"DELETE FROM {QueryStoreIntervalNewestSql.PendingTable} AS p WHERE p.server_id = $1 AND p.database_name = $2 AND p.collection_time = $3 " +
            "AND NOT EXISTS (SELECT 1 FROM query_store_stats AS h WHERE h.collection_id = p.collection_id)",
            serverId, databaseName, stamp);

    /// <summary>
    /// Folds the pending rows into the newest table under the write lock, waiting at most <paramref name="lockBudget"/> for it. A
    /// store that is not ready is rebuilt instead. Skips, without error, when the lock stays busy: the next tick retries and a reader
    /// only reads a longer tail. A failure inside the transaction rolls it back and throws.
    /// </summary>
    /// <param name="betweenMergeAndDrain">Test seam: runs inside the transaction after the MERGE and before the pending rows are deleted.</param>
    internal static async Task<RefreshOutcome> RefreshAsync(
        DuckDbInitializer duckDb, TimeSpan lockBudget, ILogger? logger, CancellationToken cancellationToken, Action? betweenMergeAndDrain = null)
    {
        IDisposable writeLock;
        try
        {
            writeLock = duckDb.AcquireWriteLock(timeout: lockBudget);
        }
        catch (StoreLockTimeoutException ex)
        {
            logger?.LogInformation("Query Store newest-row refresh skipped: {Error} The next tick retries.", ex.Message);
            return RefreshOutcome.Skipped;
        }

        using (writeLock)
        {
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync(cancellationToken);

            if (!IsReady(connection))
            {
                if (PerformanceMonitorLite.Services.TextDimensionWriter.PlanFor(connection, "query_store_stats") ==
                    PerformanceMonitorLite.Services.TextDimensionWriter.WritePlan.Plain)
                {
                    logger?.LogInformation("Query Store newest-row rebuild deferred: query_store_stats has no digest columns yet, so its writes skip the pending table.");
                    return RefreshOutcome.Deferred;
                }

                var clock = System.Diagnostics.Stopwatch.StartNew();
                var keys = Rebuild(connection);
                logger?.LogInformation("Query Store newest-row tables rebuilt: {Keys} keys in {Ms} ms", keys, clock.ElapsedMilliseconds);
                return RefreshOutcome.Rebuilt;
            }

            Execute(connection, "BEGIN TRANSACTION");
            try
            {
                Execute(connection, s_mergeSql);
                betweenMergeAndDrain?.Invoke();
                Execute(connection, $"DELETE FROM {QueryStoreIntervalNewestSql.PendingTable}");
                Execute(connection, "COMMIT");
            }
            catch
            {
                try { Execute(connection, "ROLLBACK"); }
                catch (DuckDBException) { /* no transaction left to roll back */ }
                throw;
            }

            return RefreshOutcome.Refreshed;
        }
    }

    private static void SetReady(DuckDBConnection connection)
    {
        Execute(connection, $"DELETE FROM {QueryStoreIntervalNewestSql.StateTable}");
        Execute(connection, $"INSERT INTO {QueryStoreIntervalNewestSql.StateTable} VALUES (true, $1)", DateTime.UtcNow);
    }

    private static int Execute(DuckDBConnection connection, string sql, params object[] parameters)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in parameters)
        {
            command.Parameters.Add(new DuckDBParameter { Value = value });
        }

        return command.ExecuteNonQuery();
    }
}
