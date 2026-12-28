/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Common;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingCollectorRunner
{
    /// <summary>
    /// How stale <c>collector_state.updated_at</c> may get before an unchanged value is rewritten, in seconds: rewriting adds
    /// WAL and a row version. Readers such as <see cref="PruneOrphanedDatabaseStateKeysSql"/> tolerate the lag.
    /// </summary>
    internal const int CollectorStateStampRefreshSeconds = 3600;

    /// <summary>
    /// The statement behind <see cref="SaveCollectorStateRowsAsync"/>: $1 server_id, $2 to $4 arrays of collector, key and
    /// value, $5 naive-UTC stamp. The filter is in the feeding SELECT because a <c>WHERE</c> on <c>DO UPDATE</c> still locks and
    /// WAL-logs skipped rows. <c>OFFSET 0</c> keeps the probe per key. The conflict arm covers a concurrent writer.
    /// </summary>
    internal static readonly string SaveCollectorStateRowsSql = @"
INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at)
SELECT $1, u.collector_name, u.state_key, u.state_value, $5
FROM unnest($2::text[], $3::text[], $4::text[]) AS u(collector_name, state_key, state_value)
WHERE NOT EXISTS
      (
          SELECT 1
          FROM collector_state AS s
          WHERE s.server_id = $1
          AND   s.collector_name = u.collector_name
          AND   s.state_key = u.state_key
          AND   s.state_value IS NOT DISTINCT FROM u.state_value
          AND   s.updated_at >= $5 - interval '" + CollectorStateStampRefreshSeconds + @" seconds'
          OFFSET 0
      )
ON CONFLICT (server_id, collector_name, state_key)
DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at";

    /// <summary>The statement behind <see cref="PersistQueryStoreLandedAsync"/>'s upserts: the same filter as <see cref="SaveCollectorStateRowsSql"/>
    /// for one owner. <c>$1</c> server_id, <c>$2</c> collector name, <c>$3</c> and <c>$4</c> the key and value arrays, <c>$5</c> the stamp.</summary>
    internal static readonly string SaveOwnedCollectorStateRowsSql = @"
INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at)
SELECT $1, $2, u.state_key, u.state_value, $5
FROM unnest($3::text[], $4::text[]) AS u(state_key, state_value)
WHERE NOT EXISTS
      (
          SELECT 1
          FROM collector_state AS s
          WHERE s.server_id = $1
          AND   s.collector_name = $2
          AND   s.state_key = u.state_key
          AND   s.state_value IS NOT DISTINCT FROM u.state_value
          AND   s.updated_at >= $5 - interval '" + CollectorStateStampRefreshSeconds + @" seconds'
          OFFSET 0
      )
ON CONFLICT (server_id, collector_name, state_key)
DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at";

    /// <summary>
    /// Upserts what the definition observed this cycle (<see cref="CollectorContext.PendingState"/>) after the cycle completed,
    /// so a cycle that collected zero rows still records what it saw. Best-effort: a failed write leaves the older value.
    /// </summary>
    public Task SaveCollectorStateAsync(
        int serverId, string collectorName, IReadOnlyDictionary<string, string> state, CancellationToken cancellationToken)
    {
        if (state.Count == 0)
        {
            return Task.CompletedTask;
        }

        return SaveCollectorStateRowsAsync(
            serverId,
            state.Select(entry => (collectorName, entry.Key, entry.Value)).ToList(),
            cancellationToken);
    }

    /// <summary>
    /// Upserts one cycle's <c>(collector, key, value)</c> rows as ONE statement, so one commit and WAL flush (#8795). Rows may
    /// name several owners. Best-effort. The rows must not repeat a <c>(collector, key)</c> pair.
    /// </summary>
    public async Task SaveCollectorStateRowsAsync(
        int serverId, IReadOnlyList<(string CollectorName, string Key, string Value)> rows, CancellationToken cancellationToken)
    {
        if (rows.Count == 0)
        {
            return;
        }

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken);

            /* One statement over three parallel arrays. Npgsql's positional parameters cannot span a multi-statement
               batch (they bind to the FIRST statement and the rest fail silently), and a set-based insert needs none. */
            using var command = new NpgsqlCommand(SaveCollectorStateRowsSql, connection);
            command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = rows.Select(row => row.CollectorName).ToArray() });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = rows.Select(row => row.Key).ToArray() });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = rows.Select(row => row.Value).ToArray() });
            /* Naive UTC, Kind-Unspecified — the product-wide PG timestamp discipline
               (PgAlertStateStore.NaiveUtcNow, DarlingObservability, the storedCollectionTime below).
               updated_at is `timestamp` WITHOUT time zone, and binding a Kind=Utc DateTime does not
               fail: Npgsql infers `timestamptz` from the Kind, PostgreSQL casts it into the column,
               and the cast renders it in the SERVER's zone — so the row lands silently offset by the
               server's UTC offset (measured at exactly 4h on an America/New_York store) while every
               other timestamp in the store is UTC. Nothing throws and nothing logs; the column simply
               disagrees with the rest of the store. */
            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Timestamp,
                Value = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified),
            });
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Storing collector state for server {ServerId} failed; next cycle uses the older value", serverId);
        }
    }

    /// <summary>
    /// Records a clamp-opened Query Store hole for the #2022 backfill worker, under the WORKER's collector_state name. Added to
    /// the database's pending holes and merged only with one it overlaps, so a repeat outage cannot overwrite an unserviced one
    /// or send the dig back over a range it already filled (#9352). Best-effort: a lost record is a lost backfill opportunity,
    /// never wrong data.
    /// </summary>
    internal async Task RecordQueryStoreBackfillHoleAsync(
        int serverId, string databaseName, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken, NpgsqlConnection? lentConnection = null)
    {
        try
        {
            /* #13142: a repeat after a commit of unknown outcome merges the same range again, which changes nothing. Only a backfill slice
               that retired part of it in between makes that part be walked and stored again, which is better than losing the range. */
            await OnStoreConnectionAsync(
                lentConnection, connection => SaveQueryStoreBackfillHoleAsync(connection, serverId, databaseName, fromUtc, toUtc, cancellationToken), cancellationToken);
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Recording query_store backfill hole for [{Database}] failed; the live WARNING remains the disclosure", databaseName);
        }
    }

    /// <summary>The one transaction of <see cref="RecordQueryStoreBackfillHoleAsync"/>. Returns the range record as stored.</summary>
    private static async Task<string> SaveQueryStoreBackfillHoleAsync(
        NpgsqlConnection connection, int serverId, string databaseName, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken)
    {
        /* #9359: read, merge and save in ONE transaction, reading the key FOR UPDATE. The backfill slice locks the same row
           while it retires a dug range, so the two serialize: a plain read here saw the value from before the slice, and the
           save that followed put the serviced range back for the backfill to walk (and copy) again. With no row yet there is
           nothing to lock and nothing for a slice to have changed, so the upsert alone is right. */
        var key = QueryStoreBackfillState.HoleKeyPrefix + databaseName;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        string? encoded;
        using (var read = new NpgsqlCommand(
            "SELECT state_value FROM collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3 FOR UPDATE", connection, transaction))
        {
            read.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            read.Parameters.AddWithValue(serverId);
            read.Parameters.AddWithValue(QueryStoreBackfillState.StateCollectorName);
            read.Parameters.AddWithValue(key);
            encoded = await read.ExecuteScalarAsync(cancellationToken) as string;
        }

        var added = QueryStoreBackfillState.AddHole(encoded, fromUtc, toUtc);

        /* A hole the stored record already holds merges to the same text: the row is locked by the read above and nothing changed, so
           nothing is written. Nothing reads this row's stamp, so no refresh is needed. */
        if (!string.Equals(added, encoded, StringComparison.Ordinal))
        {
            using var save = new NpgsqlCommand(
                "INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, $2, $3, $4, $5) "
                + "ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at",
                connection, transaction);
            save.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            save.Parameters.AddWithValue(serverId);
            save.Parameters.AddWithValue(QueryStoreBackfillState.StateCollectorName);
            save.Parameters.AddWithValue(key);
            save.Parameters.AddWithValue(added);
            /* Naive UTC, Kind-Unspecified: updated_at is timestamp WITHOUT time zone (see SaveCollectorStateRowsAsync). */
            save.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified) });
            await save.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return added;
    }

    /// <summary>
    /// Runs one store call on the lent connection, or on one from the pool. A lent connection can be dropped while a database's source
    /// read runs, so a call that finds it gone reopens it and runs once more (#13142). No other fault is repeated.
    /// </summary>
    private async Task<T> OnStoreConnectionAsync<T>(
        NpgsqlConnection? lentConnection, Func<NpgsqlConnection, Task<T>> call, CancellationToken cancellationToken)
    {
        await using var lease = await StoreConnectionLease.TakeAsync(_postgres, StoreSessionNames.CollectorState, lentConnection, _logger, cancellationToken);
        try
        {
            return await call(lease.Connection);
        }
        catch (Exception ex) when (lentConnection is not null
            && lentConnection.State != System.Data.ConnectionState.Open
            && !cancellationToken.IsCancellationRequested
            && PostgresTransportFault.IsConnectionGone(ex))
        {
            _logger?.LogDebug(ex, "The shared store connection was gone; reopening it and running the call once more");
        }

        await lease.ReopenAsync(cancellationToken);
        return await call(lease.Connection);
    }

    /// <summary>Loads the clamp entries a previous process stored for the server (#9359), once per server, before the cycle's
    /// first clamp decision. A failed read returns no rows, which is the memory-only behaviour: one possible re-walk after a restart.</summary>
    private async Task SeedQueryStoreClampReportsAsync(int serverId, CancellationToken cancellationToken)
    {
        if (_queryStoreClampReports.IsSeeded(serverId))
        {
            return;
        }

        _queryStoreClampReports.Seed(
            serverId, await GetCollectorStateAsync(serverId, QueryStoreBackfillState.StateCollectorName, cancellationToken));
    }

    /// <summary>Keeps the stored clamp entries current (#9359): the upsert for each clamped landed cycle and the delete for each
    /// first one that no longer clamps, all of a server's cycle in ONE transaction. Best-effort like
    /// <see cref="RecordQueryStoreBackfillHoleAsync"/>: a failed write costs one possible re-walk after a restart, never wrong data,
    /// and its deletes are not confirmed, so the next cycle that does not clamp returns them again.</summary>
    internal async Task PersistQueryStoreLandedAsync(int serverId, IReadOnlyList<QueryStoreLandedChange> changes, CancellationToken cancellationToken, NpgsqlConnection? lentConnection = null)
    {
        if (changes.Count == 0)
        {
            return;
        }

        try
        {
            var upserts = changes.Where(change => change.Value is not null).ToList();
            var deletes = changes.Where(change => change.Value is null).Select(change => change.Key).ToArray();
            await using var lease = await StoreConnectionLease.TakeAsync(_postgres, StoreSessionNames.CollectorState, lentConnection, _logger, cancellationToken);
            var connection = lease.Connection;
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

            if (upserts.Count > 0)
            {
                using var upsert = new NpgsqlCommand(SaveOwnedCollectorStateRowsSql, connection, transaction);
                upsert.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
                upsert.Parameters.AddWithValue(serverId);
                upsert.Parameters.AddWithValue(QueryStoreBackfillState.StateCollectorName);
                upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = upserts.Select(change => change.Key).ToArray() });
                upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = upserts.Select(change => change.Value!).ToArray() });
                /* Naive UTC, Kind-Unspecified: updated_at is timestamp WITHOUT time zone (see SaveCollectorStateRowsAsync). */
                upsert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified) });
                await upsert.ExecuteNonQueryAsync(cancellationToken);
            }

            if (deletes.Length > 0)
            {
                using var delete = new NpgsqlCommand(
                    "DELETE FROM collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = ANY($3::text[])", connection, transaction);
                delete.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
                delete.Parameters.AddWithValue(serverId);
                delete.Parameters.AddWithValue(QueryStoreBackfillState.StateCollectorName);
                delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = deletes });
                await delete.ExecuteNonQueryAsync(cancellationToken);
            }

            await transaction.CommitAsync(cancellationToken);
            _queryStoreClampReports.Confirm(serverId, changes);
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Storing the query_store clamp entries for server {ServerId} failed; a restart may re-walk a database once", serverId);
        }
    }

    /// <summary>
    /// Deletes ONE collector_state key, the backfill worker's retirement path for a serviced or expired hole record (#2022).
    /// Best-effort: a failed delete leaves the row and the worker's scan re-derives the same verdict next tick.
    /// </summary>
    public async Task DeleteCollectorStateKeyAsync(
        int serverId, string collectorName, string stateKey, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken);
            using var command = new NpgsqlCommand(
                "DELETE FROM collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3", connection);
            command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(collectorName);
            command.Parameters.AddWithValue(stateKey);
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Deleting collector state {Key} for {Collector} failed; next tick re-derives", stateKey, collectorName);
        }
    }

    /// <summary>
    /// Retires a collector's per-database <c>collector_state</c> rows for databases absent from the server (#2188).
    /// $1 server_id, $2 collector, $3 key prefix, $4 newest <c>database_states</c> collection_time.
    /// <para>The existence list is <c>database_states</c> (unfiltered <c>sys.databases</c>), not the collector's filtered
    /// enumeration, where absence usually means offline or excluded.</para>
    /// <para>Guards: no snapshot prunes nothing (an empty anti-join would delete every row), and the snapshot must be NEWER than
    /// the state row, else a stalled collector would prune live databases (#2164). <c>$4</c> is resolved first so the planner can
    /// exclude chunks (#8013). Racing a cycle is safe: a wrong delete costs one plan-XML refetch. No-op on Azure SQL DB (#2191).</para>
    /// </summary>
    internal const string PruneOrphanedDatabaseStateKeysSql = @"
DELETE FROM collector_state s
USING (SELECT $4::timestamp AS newest) snapshot
WHERE s.server_id = $1
AND   s.collector_name = $2
AND   starts_with(s.state_key, $3)
AND   snapshot.newest IS NOT NULL
AND   s.updated_at < snapshot.newest
AND   NOT EXISTS
      (
          SELECT 1
          FROM database_states ds
          WHERE ds.server_id = $1
          AND   ds.collection_time = snapshot.newest
          AND   s.state_key = $3 || ds.database_name
      )
RETURNING s.state_key";

    /// <summary>#8013: the newest <c>database_states</c> snapshot inside a window, $1 server_id, $2 window start. Bounded
    /// below so the planner excludes every chunk before the window at plan time; not bounded above, because the collector
    /// host's clock is not this reader's and a snapshot stamped a few minutes ahead is still the newest.</summary>
    internal const string NewestDatabaseStateWindowedProbeSql =
        "SELECT MAX(collection_time) FROM database_states WHERE server_id = $1 AND collection_time >= $2";

    /// <summary>The unbounded fallback of the probe above, run only when the window is empty, so a server whose collection
    /// stopped earlier still resolves its newest snapshot. $1 server_id. NULL when the server has no database_states rows.</summary>
    internal const string NewestDatabaseStateFallbackProbeSql =
        "SELECT MAX(collection_time) FROM database_states WHERE server_id = $1";

    /// <summary>
    /// The Azure SQL DB variant (#2191): prunes every per-database state key but the one database the registration names, $4.
    /// No snapshot or freshness guard is needed: a named registration sweeps only that database (#2220).
    /// </summary>
    internal const string PruneForeignDatabaseStateKeysSql = @"
DELETE FROM collector_state s
WHERE s.server_id = $1
AND   s.collector_name = $2
AND   starts_with(s.state_key, $3)
AND   s.state_key <> $3 || $4
RETURNING s.state_key";

    /// <summary>
    /// Runs <see cref="PruneOrphanedDatabaseStateKeysSql"/> for every owner/prefix in the shared
    /// <see cref="QueryStorePerDatabaseState.PrunableKeys"/>, the set Lite's twin
    /// (<c>RemoteCollectorService.PruneOrphanedQueryStoreDatabaseStateAsync</c>) iterates. Once per query_store cycle per server.
    /// Separate statements because Npgsql's positional parameters cannot span a multi-statement batch.
    /// </summary>
    internal async Task<bool> PruneOrphanedQueryStoreDatabaseStateAsync(int serverId, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken);
            var pruned = new List<string>();

            /* #8013: the snapshot is resolved once, for every prefix, before any delete: a windowed probe (two days,
               generous over the one-minute cadence) that lets the planner exclude every older chunk, then the unbounded
               probe only when the window is empty. The windowed MAX, when it finds a row, IS the unbounded MAX. */
            object? snapshot;
            using (var probe = new NpgsqlCommand(NewestDatabaseStateWindowedProbeSql, connection))
            {
                probe.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
                probe.Parameters.AddWithValue(serverId);
                probe.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-2), DateTimeKind.Unspecified));
                snapshot = await probe.ExecuteScalarAsync(cancellationToken);
            }

            if (snapshot is not DateTime)
            {
                using var fallback = new NpgsqlCommand(NewestDatabaseStateFallbackProbeSql, connection);
                fallback.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
                fallback.Parameters.AddWithValue(serverId);
                snapshot = await fallback.ExecuteScalarAsync(cancellationToken);
            }

            if (snapshot is not DateTime newest)
            {
                /* No database_states snapshot: nothing can be judged dropped, so nothing is deleted. */
                return true;
            }

            foreach (var (owner, prefix) in QueryStorePerDatabaseState.PrunableKeys)
            {
                using var command = new NpgsqlCommand(PruneOrphanedDatabaseStateKeysSql, connection);
                command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
                command.Parameters.AddWithValue(serverId);
                command.Parameters.AddWithValue(owner);
                command.Parameters.AddWithValue(prefix);
                command.Parameters.AddWithValue(DateTime.SpecifyKind(newest, DateTimeKind.Unspecified));

                /* RETURNING rather than a rows-affected count: the only symptom of a WRONG delete here is a
                   silent refetch, so a bare number would leave nothing to diagnose it with. The keys name
                   the databases, which is what makes a mistaken prune visible in the log. */
                using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    pruned.Add(reader.GetString(0));
                }
            }

            if (pruned.Count > 0)
            {
                /* Information, like DarlingObservability's orphaned-server sweep: rare, and it names a
                   database lifecycle event the operator may not know the monitor noticed. */
                _logger?.LogInformation(
                    "[server_id {ServerId}] pruned {Count} query_store state row(s) for database(s) no longer on the server: {Keys}",
                    serverId, pruned.Count, string.Join(", ", pruned));
            }

            return true;
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Pruning orphaned query_store database state failed; next cycle retries");
            return false;
        }
    }

    /// <summary>#4660: the per-cycle entry: runs the prune when <see cref="OrphanStatePrune.IsDue"/> says so, and records
    /// only a success, so a failure is retried on the next cycle.</summary>
    internal async Task PruneOrphanedQueryStoreDatabaseStateIfDueAsync(int serverId, CancellationToken cancellationToken)
    {
        var now = DateTime.UtcNow;
        if (!OrphanStatePrune.IsDue(_lastOrphanStatePruneUtc.TryGetValue(serverId, out var last) ? last : null, now))
        {
            return;
        }

        if (await PruneOrphanedQueryStoreDatabaseStateAsync(serverId, cancellationToken))
        {
            _lastOrphanStatePruneUtc[serverId] = now;
        }
    }

    /// <summary>
    /// The PostgreSQL arm (#3153): retires keys whose database is not in the list THIS sweep enumerated, $4 <c>text[]</c>.
    /// <para>Not <see cref="PruneOrphanedDatabaseStateKeysSql"/>: <c>database_states</c> has no PostgreSQL rows, so it would
    /// delete nothing. <c>starts_with</c> and <c>= ANY</c> compare names literally, where <c>LIKE</c> treats <c>_</c> as a
    /// wildcard. <c>array_length($4, 1) > 0</c> repeats the caller's guard so an empty enumeration cannot wipe state.</para>
    /// </summary>
    internal const string PrunePgPerDatabaseStateKeysSql = @"
DELETE FROM collector_state s
WHERE s.server_id = $1
AND   s.collector_name = $2
AND   starts_with(s.state_key, $3)
AND   array_length($4, 1) > 0
AND   NOT (substr(s.state_key, length($3) + 1) = ANY($4))
RETURNING s.state_key";

    /// <summary>
    /// Prunes <see cref="PgPerDatabaseCollectorState.PrunableKeys"/> entries owned by this definition against the database list
    /// the cycle actually enumerated (#3153). Gated on the registry, so a second per-database PostgreSQL collector needs a
    /// registry line and no host edit, and every other collector returns without opening a connection. Best-effort: a failed
    /// prune leaves the rows for the next cycle.
    /// </summary>
    internal async Task<List<string>> PrunePgPerDatabaseStateAsync(
        int serverId, string collectorName, IReadOnlyList<string> enumeratedDatabases,
        CancellationToken cancellationToken, NpgsqlConnection? lentConnection = null)
    {
        var pruned = new List<string>();

        var owned = PgPerDatabaseCollectorState.PrunableKeys
            .Where(pair => string.Equals(pair.Owner, collectorName, StringComparison.Ordinal))
            .ToArray();

        /* An empty enumeration is a permissions failure, not an empty server: every cursor would look
           orphaned. Refused here as well as in the statement. */
        if (owned.Length == 0 || enumeratedDatabases.Count == 0)
        {
            return pruned;
        }

        try
        {
            await using var lease = await StoreConnectionLease.TakeAsync(_postgres, StoreSessionNames.CollectorState, lentConnection, _logger, cancellationToken);
            var connection = lease.Connection;
            var live = enumeratedDatabases.ToArray();

            foreach (var (owner, prefix) in owned)
            {
                using var command = new NpgsqlCommand(PrunePgPerDatabaseStateKeysSql, connection);
                command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
                command.Parameters.AddWithValue(serverId);
                command.Parameters.AddWithValue(owner);
                command.Parameters.AddWithValue(prefix);
                command.Parameters.AddWithValue(live);

                /* RETURNING, not a rows-affected count, for the reason the query_store prune gives: the
                   only symptom of a WRONG delete is a silent restart of that database's pass, so the keys
                   have to name the databases or there is nothing to diagnose it with. */
                using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    pruned.Add(reader.GetString(0));
                }
            }

            if (pruned.Count > 0)
            {
                _logger?.LogInformation(
                    "[server_id {ServerId}] pruned {Count} {Collector} rotation cursor(s) for database(s) no longer enumerated: {Keys}",
                    serverId, pruned.Count, collectorName, string.Join(", ", pruned));
            }
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(
                ex, "Pruning orphaned {Collector} per-database state failed; next cycle retries", collectorName);
        }

        return pruned;
    }

    /// <summary>
    /// The Azure SQL DB arm of the #2188 prune (#2191): retires state keys not belonging to the registration's database.
    /// Uses <see cref="QueryStorePerDatabaseState.PrunableKeys"/>.
    /// </summary>
    /// <param name="ownDatabase">
    /// The connection string's initial catalog, non-empty only: a registration naming none (or <c>master</c>) is the logical
    /// SERVER, and pruning against one name there would delete every live watermark.
    /// </param>
    internal async Task PruneForeignQueryStoreDatabaseStateAsync(
        int serverId, string ownDatabase, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(ownDatabase))
        {
            return;
        }

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken);
            var pruned = new List<string>();

            foreach (var (owner, prefix) in QueryStorePerDatabaseState.PrunableKeys)
            {
                using var command = new NpgsqlCommand(PruneForeignDatabaseStateKeysSql, connection);
                command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
                command.Parameters.AddWithValue(serverId);
                command.Parameters.AddWithValue(owner);
                command.Parameters.AddWithValue(prefix);
                command.Parameters.AddWithValue(ownDatabase);

                using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    pruned.Add(reader.GetString(0));
                }
            }

            if (pruned.Count > 0)
            {
                /* Names the keys rather than counting them, like the on-prem twin: the only symptom of a
                   wrong delete here is a silent refetch, so a bare number would leave nothing to diagnose
                   with. On an Azure server upgraded past #2220 this fires ONCE and clears that fix's state
                   residue, which is worth saying plainly rather than looking like a recurring anomaly. */
                _logger?.LogInformation(
                    "[server_id {ServerId}] pruned {Count} query_store state row(s) belonging to databases other than this registration's [{Database}]: {Keys}",
                    serverId, pruned.Count, ownDatabase, string.Join(", ", pruned));
            }
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Pruning foreign query_store database state failed; next cycle retries");
        }
    }

    /// <summary>
    /// The #2022 backfill write entry: the same private COPY writer every live path routes through, on its own store
    /// connection. <paramref name="collectionTime"/> is the slice's BACKDATED ceiling, safe only inside the raw tier's window
    /// (see QueryStoreBackfill's horizon contract).
    /// </summary>
    public async Task<int> WriteBackfillBatchAsync<TRow>(
        ICollectorDefinition<TRow> definition, List<TRow> rows, ServerRuntime server,
        DateTime collectionTime, CollectorContext context, CancellationToken cancellationToken)
    {
        try
        {
            await using var pgConnection = await _postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken);
            var written = await WriteBatchAsync(pgConnection, definition, rows, server, collectionTime, context, cancellationToken);

            /* #6254: backfill reads the primary and ships rows with their own old times; the ship guard learns them so a look-back
               read that meets the same row does not write it again. */
            if (rows is List<QueryStoreCollector.Row> backfilled && _queryStoreReplicaStates.TryGetValue(server.ServerId, out var replicaState))
            {
                foreach (var group in backfilled.GroupBy(static r => r.DatabaseName ?? string.Empty, StringComparer.Ordinal))
                {
                    replicaState.Guard.RecordShipped(group.Key, group.ToList());
                }
            }

            return written;
        }
        finally
        {
            /* Backfill only inserts, so it can only raise the true maximum and a stale cache is merely low, never
               too high. The invalidate exists for exactness: without it the cache would lag the store and the
               live path would re-collect rows the backfill already wrote, as duplicates. It runs in a finally
               because the commit may be unknown after a fault. */
            foreach (var db in DistinctQueryStoreDatabases(rows) ?? [])
            {
                _databaseWatermarkCache.Invalidate(server.ServerId, db);
            }
        }
    }

    /// <summary>
    /// The newest collected value for ONE database, for definitions with a PerDatabaseWatermarkColumn (#1535). Null on first run
    /// or failure. <paramref name="collectedSince"/> bounds <c>collection_time</c> to prune chunks (#2344). Pass
    /// <see cref="WatermarkPolicy.ReadFloor"/> only when the value is clamped.
    /// </summary>
    public async Task<DateTime?> GetLastCollectedTimeForDatabaseAsync(
        int serverId, string tableName, string columnName, string databaseColumnName, string databaseName,
        CancellationToken cancellationToken, DateTime? collectedSince = null, NpgsqlConnection? lentConnection = null)
        => (await ReadLastCollectedTimeForDatabaseAsync(
            serverId, tableName, columnName, databaseColumnName, databaseName, cancellationToken, collectedSince,
            lentConnection: lentConnection)).Value;

    /// <summary>
    /// The read behind <see cref="GetLastCollectedTimeForDatabaseAsync"/> plus whether it succeeded: a failed read's null must
    /// never be cached as "no rows". <paramref name="failureSkipsThePass"/> words the warning for a caller that skips the pass
    /// (the report server's catalogs, #1119).
    /// </summary>
    internal async Task<(DateTime? Value, bool Succeeded)> ReadLastCollectedTimeForDatabaseAsync(
        int serverId, string tableName, string columnName, string databaseColumnName, string databaseName,
        CancellationToken cancellationToken, DateTime? collectedSince = null, bool failureSkipsThePass = false,
        NpgsqlConnection? lentConnection = null)
    {
        var failed = false;
        try
        {
            var value = await OnStoreConnectionAsync(lentConnection, async connection =>
            {
                var primary = await ReadDatabaseWatermarkAsync(
                    connection, serverId, tableName, columnName, databaseColumnName, databaseName, collectedSince, cancellationToken);
                if (!string.Equals(tableName, AttentionLegacyTableWatermark.TargetTable, StringComparison.Ordinal))
                {
                    return primary;
                }

                /* #8967: the per-database twin of the server-scoped read. While the swapped-out attention table exists, the new table holds only
                   what was written since the swap, so the greater of the two tables' MAX for this server and database is the watermark. */
                var legacy = await AttentionLegacyTableWatermark.ReadAsync(
                    connection, serverId, columnName, CommandTimeoutSeconds, cancellationToken, databaseColumnName, databaseName);
                return primary is { } p && legacy is { } l ? (p >= l ? p : l) : primary ?? legacy;
            }, cancellationToken);
            return (value, true);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            failed = true;
            /* Parity with the server-scoped twin (#2795). #2344's bound makes a TIMEOUT unlikely here,
               but every other failure — dropped connection, bad SQL — still returned a null that reads
               as a first run, and silence is the property that let the twin's version of this survive
               for months under a green suite. */
            if (failureSkipsThePass)
            {
                _logger?.LogWarning(
                    "Per-database watermark read failed for server {ServerId} database {Database} on "
                    + "{Table}.{Column} — skipping this catalog for this pass, which reads its watermark again "
                    + "on the next pass: {Message}",
                    serverId, databaseName, tableName, columnName, ex.Message);
            }
            else
            {
                _logger?.LogWarning(
                    "Per-database watermark read failed for server {ServerId} database {Database} on "
                    + "{Table}.{Column} — falling back to the collector's default window, which re-collects "
                    + "data already stored: {Message}",
                    serverId, databaseName, tableName, columnName, ex.Message);
            }
        }
        return (null, !failed);
    }

    /// <summary>
    /// The read behind <see cref="ReadLastCollectedTimeForDatabaseAsync"/> on one open connection: the bounded probe, the widened week,
    /// then the unbounded MAX. Throws on a store fault; the caller owns the warning and the fallback window.
    /// </summary>
    private static async Task<DateTime?> ReadDatabaseWatermarkAsync(
        NpgsqlConnection connection, int serverId, string tableName, string columnName, string databaseColumnName, string databaseName,
        DateTime? collectedSince, CancellationToken cancellationToken)
    {
        /* #4197: same probe-then-confirm as the server-scoped twins. collectedSince non-null (Azure
           SQL DB's query_store clamp) is unchanged; null now bounds to RecentWatermarkWindow first, then
           (#5515) to WidenedWatermarkWindow, and falls back to the true unbounded read only on a second
           miss, instead of skipping straight to it. */
        var autoWindow = collectedSince is null;
        var bound = collectedSince ?? DateTime.UtcNow - WatermarkPolicy.RecentWatermarkWindow;

        var sql = BuildServerWatermarkForDatabaseSql(tableName, columnName, databaseColumnName, bounded: true);
        using (var command = new NpgsqlCommand(sql, connection))
        {
            /* Parity with the server-scoped twin (#2795): explicit, not Npgsql's inherited 30 s. */
            command.CommandTimeout = CommandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(databaseName);
            /* Naive like every other timestamp bound in this store (#1969): a Utc Kind infers
               timestamptz and Postgres would convert it into the session zone on the way in. */
            command.Parameters.AddWithValue(DateTime.SpecifyKind(bound, DateTimeKind.Unspecified));

            var result = await command.ExecuteScalarAsync(cancellationToken);
            if (result is DateTime dt)
            {
                return dt;
            }
        }

        if (autoWindow)
        {
            /* #5515: the same second rung as the server-scoped twin. A database whose newest row is days old
               (a quiet Azure database's last deadlock or blocked-process report) missed the 6 h probe on
               every cycle and paid the unbounded read each time, per database; the week answers it. */
            using (var widened = new NpgsqlCommand(sql, connection))
            {
                widened.CommandTimeout = CommandTimeoutSeconds;
                widened.Parameters.AddWithValue(serverId);
                widened.Parameters.AddWithValue(databaseName);
                widened.Parameters.AddWithValue(DateTime.SpecifyKind(
                    DateTime.UtcNow - WatermarkPolicy.WidenedWatermarkWindow, DateTimeKind.Unspecified));
                var widenedResult = await widened.ExecuteScalarAsync(cancellationToken);
                if (widenedResult is DateTime widenedDt)
                {
                    return widenedDt;
                }
            }

            using var fallback = new NpgsqlCommand(
                BuildServerWatermarkForDatabaseSql(tableName, columnName, databaseColumnName, bounded: false), connection);
            fallback.CommandTimeout = CommandTimeoutSeconds;
            fallback.Parameters.AddWithValue(serverId);
            fallback.Parameters.AddWithValue(databaseName);
            var fallbackResult = await fallback.ExecuteScalarAsync(cancellationToken);
            if (fallbackResult is DateTime fallbackDt)
            {
                return fallbackDt;
            }
        }
        return null;
    }

    /// <summary>True when the seed read is the Query Store one the per-batch side table (#5684) answers.</summary>
    private static bool IsQueryStoreWatermarkShape(string tableName, string columnName, string databaseColumnName) =>
        string.Equals(tableName, "query_store_stats", StringComparison.Ordinal)
        && string.Equals(columnName, "last_execution_time", StringComparison.Ordinal)
        && string.Equals(databaseColumnName, "database_name", StringComparison.Ordinal);

    /// <summary>
    /// The seed read for the per-database Query Store watermark cache (#4749): the bounded read behind
    /// <see cref="ReadLastCollectedTimeForDatabaseAsync"/>, plus the witness, the newest <c>collection_time</c> among the rows at
    /// the returned value inside the bound. The witness is the row's own stamp, never this read's time, which would keep serving
    /// the value after its row left the floor. A failed read reports <c>Succeeded</c> false so a null is never cached.
    /// </summary>
    internal async Task<(DateTime? Value, DateTime? Witness, bool Succeeded)> ReadLastCollectedTimeAndWitnessForDatabaseAsync(
        int serverId, string tableName, string columnName, string databaseColumnName, string databaseName,
        DateTime collectedSince, CancellationToken cancellationToken, NpgsqlConnection? lentConnection = null)
    {
        try
        {
            var (value, witness) = await OnStoreConnectionAsync<(DateTime? Value, DateTime? Witness)>(lentConnection, async connection =>
            {
                var rawSql = BuildServerWatermarkWithWitnessForDatabaseSql(tableName, columnName, databaseColumnName);
                if (IsQueryStoreWatermarkShape(tableName, columnName, databaseColumnName))
                {
                    /* #5684: the stitched read (side table + coverage + verification), never above the raw read. */
                    return await _queryStoreWatermarkReader.ReadAsync(
                        connection, serverId, databaseName, collectedSince, rawSql, CommandTimeoutSeconds, cancellationToken);
                }

                using var command = new NpgsqlCommand(rawSql, connection);
                command.CommandTimeout = CommandTimeoutSeconds;
                command.Parameters.AddWithValue(serverId);
                command.Parameters.AddWithValue(databaseName);
                /* Naive like every other timestamp bound in this store (#1969). */
                command.Parameters.AddWithValue(DateTime.SpecifyKind(collectedSince, DateTimeKind.Unspecified));

                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                if (await reader.ReadAsync(cancellationToken) && reader.GetValue(0) is DateTime newest)
                {
                    return (newest, reader.GetValue(1) as DateTime?);
                }

                return (null, null);
            }, cancellationToken);
            return (value, witness, true);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogWarning(
                "Per-database watermark read failed for server {ServerId} database {Database} on "
                + "{Table}.{Column} — falling back to the collector's default window, which re-collects "
                + "data already stored: {Message}",
                serverId, databaseName, tableName, columnName, ex.Message);
            return (null, null, false);
        }
    }

    /// <summary>
    /// The newest monotonic bigint identity value, for incremental collection (job_history dedups on <c>instance_id</c>). Null
    /// on first run or failure. Probes <see cref="WatermarkPolicy.RecentWatermarkWindow"/> on <c>collection_time</c> first
    /// (<c>instance_id</c> cannot prune chunks), then the unbounded <c>MAX</c> (#4197).
    /// </summary>
    public async Task<long?> GetLastCollectedInstanceIdAsync(
        int serverId, string tableName, string columnName, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken);
            var bound = DateTime.UtcNow - WatermarkPolicy.RecentWatermarkWindow;
            using (var command = new NpgsqlCommand(
                BuildServerWatermarkInstanceIdSql(tableName, columnName, bounded: true), connection))
            {
                /* Parity with both timestamp twins (#2795): explicit, not Npgsql's inherited 30 s. */
                command.CommandTimeout = CommandTimeoutSeconds;
                command.Parameters.AddWithValue(serverId);
                /* Naive like every other timestamp bound in this store (#1969). */
                command.Parameters.AddWithValue(DateTime.SpecifyKind(bound, DateTimeKind.Unspecified));
                var result = await command.ExecuteScalarAsync(cancellationToken);
                if (result is not null && result != DBNull.Value)
                {
                    return Convert.ToInt64(result);
                }
            }

            /* #5515: the week between the recent window and the whole slice, as in GetLastCollectedTimeAsync. The
               same bounded statement with an older bound. */
            using (var widened = new NpgsqlCommand(
                BuildServerWatermarkInstanceIdSql(tableName, columnName, bounded: true), connection))
            {
                widened.CommandTimeout = CommandTimeoutSeconds;
                widened.Parameters.AddWithValue(serverId);
                widened.Parameters.AddWithValue(DateTime.SpecifyKind(
                    DateTime.UtcNow - WatermarkPolicy.WidenedWatermarkWindow, DateTimeKind.Unspecified));
                var widenedResult = await widened.ExecuteScalarAsync(cancellationToken);
                if (widenedResult is not null && widenedResult != DBNull.Value)
                {
                    return Convert.ToInt64(widenedResult);
                }
            }

            using (var fallback = new NpgsqlCommand(
                BuildServerWatermarkInstanceIdSql(tableName, columnName, bounded: false), connection))
            {
                fallback.CommandTimeout = CommandTimeoutSeconds;
                fallback.Parameters.AddWithValue(serverId);
                var fallbackResult = await fallback.ExecuteScalarAsync(cancellationToken);
                if (fallbackResult is not null && fallbackResult != DBNull.Value)
                {
                    return Convert.ToInt64(fallbackResult);
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Parity with both timestamp twins (#2795). job_history is small enough that this is
               unlikely to time out, but a swallowed failure here sets HasCollectedBefore down the
               first-run path with no trace anywhere — the same silence, one table over. */
            _logger?.LogWarning(
                "Numeric watermark read failed for server {ServerId} on {Table}.{Column} — falling back "
                + "to the collector's first-run path: {Message}",
                serverId, tableName, columnName, ex.Message);
        }
        return null;
    }

    /// <summary>
    /// Whether a prior SUCCESS row exists in collection_log for this collector and server, the "has collected before" signal
    /// (<see cref="CollectorContext.HasCollectedBefore"/>), consulted only when the watermark is null. Returns false on any
    /// failure, which errs toward the all-history first run.
    /// </summary>
    public async Task<bool> HasPriorCollectorSuccessAsync(int serverId, string collectorName, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken);
            using var command = new NpgsqlCommand(
                "SELECT EXISTS(SELECT 1 FROM collection_log WHERE server_id = $1 AND collector_name = $2 AND status = 'SUCCESS')", connection);
            command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(collectorName);
            var result = await command.ExecuteScalarAsync(cancellationToken);
            return result is bool b && b;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Fail toward first-run (all-history) — matches a fresh store with no log yet. A cancelled
               request must propagate rather than read as an ordinary read failure, matching Lite's twin. */
            return false;
        }
    }

    /// <summary>
    /// Drops the cached watermarks and the legacy session record for a server that has just reconnected.
    /// The master-access verdict that used to be dropped here was retired in #11372 because nothing read it.
    /// </summary>
    public void OnServerReconnected(int serverId)
    {
        /* #4197 part b: drop every cached watermark for this server on reconnect, unconditionally,
           because a reconnect after a connection-level failure (DarlingWorker's own catch-all sets
           server.Runtime = null and schedules a reconnect) is exactly the situation where the store's
           real watermark may have moved by means this cache never saw (a re-add under the same server_id
           reaches this same path — see the remarks on ServerWatermarkCache.InvalidateServer). */
        _watermarkCache.InvalidateServer(serverId);
        _databaseWatermarkCache.InvalidateServer(serverId);
        foreach (var key in _olderQueryStoreWatermarks.Keys.Where(key => key.ServerId == serverId))
        {
            _olderQueryStoreWatermarks.TryRemove(key, out _);
        }

        /* #4961: the legacy session's record is read again at the next full pass, and the line about an older install's
           session is logged again, once per connect. */
        _legacyLongQuery?.OnServerReconnected(serverId);
    }
}
