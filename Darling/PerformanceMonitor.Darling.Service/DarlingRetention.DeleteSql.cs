/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingRetention
{
    /// <summary>
    /// The batched purge statement for one collector table: one time slice at a time on the definition's prefix time column,
    /// looped until drained (<see cref="PurgeOneAsync"/>). Names come from catalog constants, never user input.
    /// </summary>
    internal static string DeleteSqlFor(ICollectorSchemaInfo schema)
        => schema switch
        {
            AttentionCollector => ServerIndexedTimeSlicedDeleteSql(schema.TargetTable, schema.PrefixTimeColumnName),
            ResourceGovernorStatsCollector => ServerIndexedTimeSlicedDeleteSql(schema.TargetTable, schema.PrefixTimeColumnName),
            SsrsExecutionLogCollector => ServerIndexedTimeSlicedDeleteSql(schema.TargetTable, schema.PrefixTimeColumnName),
            ObjectDependenciesCollector => ObjectListSliceDeleteSql(ObjectDependenciesTable),
            ObjectInventoryCollector => ObjectListSliceDeleteSql(ObjectInventoryTable),
            _ => TimeSlicedDeleteSql(schema.TargetTable, schema.PrefixTimeColumnName),
        };

    /// <summary>The dependency list table (#8784 part 2), as <see cref="DeleteSqlFor"/> and <see cref="DroppedDatabaseObjectListDeleteSql"/> name it.</summary>
    internal const string ObjectDependenciesTable = "collect.object_dependencies";

    /// <summary>The object list table (#8784), as <see cref="DeleteSqlFor"/> and <see cref="DroppedDatabaseObjectListDeleteSql"/> name it.</summary>
    internal const string ObjectInventoryTable = "collect.object_inventory";

    /// <summary>
    /// #8784, #9706: time-sliced purge of a daily per-database list table. Reads take a database's newest capture, so an expired row goes
    /// only
    /// while a newer capture of the same (server, database) exists. Dropped databases go through
    /// <see cref="DroppedDatabaseObjectListDeleteSql"/>.
    /// <para>An <c>EXISTS</c> inside <see cref="TimeSlicedDeleteSql"/> plans a quadratic hash semi join, so each pair's newest time is
    /// found
    /// once by skip scan and backward seek. <c>slice_start</c> counts only deletable rows, so a kept row never anchors an empty slice.
    /// <c>$1</c> is the cutoff.</para>
    /// </summary>
    /// <param name="table">One of <see cref="ObjectListTables"/>' tables, schema-qualified. A catalog constant, never user input.</param>
    internal static string ObjectListSliceDeleteSql(string table) => $@"
WITH RECURSIVE
    pairs AS
(
    (
        SELECT o.server_id, o.database_name
        FROM {table} AS o
        WHERE o.database_name IS NOT NULL
        ORDER BY o.server_id, o.database_name
        LIMIT 1
    )
    UNION ALL
    SELECT nx.server_id, nx.database_name
    FROM pairs AS p
    CROSS JOIN LATERAL
    (
        SELECT o.server_id, o.database_name
        FROM {table} AS o
        WHERE (o.server_id, o.database_name) > (p.server_id, p.database_name)
        ORDER BY o.server_id, o.database_name
        LIMIT 1
    ) AS nx
),
    newest AS MATERIALIZED
(
    SELECT
        p.server_id,
        p.database_name,
        (
            SELECT max(o.collection_time)
            FROM {table} AS o
            WHERE o.server_id = p.server_id
            AND   o.database_name = p.database_name
        ) AS newest_time
    FROM pairs AS p
),
    slice AS MATERIALIZED
(
    SELECT min(d.collection_time) AS slice_start
    FROM {table} AS d
    JOIN newest AS n ON n.server_id = d.server_id AND n.database_name = d.database_name
    WHERE d.collection_time < $1
    AND   d.collection_time < n.newest_time
)
DELETE FROM {table} AS d
USING newest AS n, slice AS s
WHERE n.server_id = d.server_id
AND   n.database_name = d.database_name
AND   d.collection_time < $1
AND   d.collection_time < n.newest_time
AND   d.collection_time >= s.slice_start
AND   d.collection_time < s.slice_start + INTERVAL '{TimescaleSupport.ChunkIntervalDays} days'";

    /// <summary>
    /// #8784, #9706: purges the lists of a database dropped from the server, once past the cutoff ($1) and a newer
    /// <c>collect.database_states</c> capture does not name it. The cutoff keeps a briefly absent database (detach and attach, rename and
    /// back).
    /// <para>The newest capture is read once behind a MATERIALIZED and <c>OFFSET 0</c> fence: <c>NOT EXISTS</c> per row hash anti joins
    /// every
    /// <c>database_states</c> row and spills on TimescaleDB.</para>
    /// <para>A server keeps every list when its newest capture names no user database (<c>database_id</c> above 4), since a login without
    /// VIEW ANY DATABASE sees only a few, or when it has no <c>database_states</c> rows.</para>
    /// </summary>
    /// <param name="table">One of <see cref="ObjectListTables"/>' tables, schema-qualified. A catalog constant, never user input.</param>
    internal static string DroppedDatabaseObjectListDeleteSql(string table) => $@"
WITH RECURSIVE
    pairs AS
(
    (
        SELECT o.server_id, o.database_name
        FROM {table} AS o
        WHERE o.database_name IS NOT NULL
        ORDER BY o.server_id, o.database_name
        LIMIT 1
    )
    UNION ALL
    SELECT nx.server_id, nx.database_name
    FROM pairs AS p
    CROSS JOIN LATERAL
    (
        SELECT o.server_id, o.database_name
        FROM {table} AS o
        WHERE (o.server_id, o.database_name) > (p.server_id, p.database_name)
        ORDER BY o.server_id, o.database_name
        LIMIT 1
    ) AS nx
),
    newest AS MATERIALIZED
(
    SELECT sv.server_id, s.collection_time
    FROM (SELECT DISTINCT p.server_id FROM pairs AS p) AS sv
    CROSS JOIN LATERAL
    (
        SELECT st.collection_time
        FROM collect.database_states AS st
        WHERE st.server_id = sv.server_id
        ORDER BY st.collection_time DESC
        LIMIT 1
    ) AS s
),
    named AS MATERIALIZED
(
    SELECT n.server_id, st.database_name, st.database_id
    FROM newest AS n
    CROSS JOIN LATERAL
    (
        SELECT st.database_name, st.database_id
        FROM collect.database_states AS st
        WHERE st.server_id = n.server_id
        AND   st.collection_time = n.collection_time
        OFFSET 0
    ) AS st
),
    gone AS MATERIALIZED
(
    SELECT p.server_id, p.database_name, n.collection_time AS state_time
    FROM pairs AS p
    JOIN newest AS n ON n.server_id = p.server_id
    WHERE EXISTS (SELECT 1 FROM named AS u WHERE u.server_id = n.server_id AND u.database_id > 4)
    AND   NOT EXISTS (SELECT 1 FROM named AS m WHERE m.server_id = p.server_id AND m.database_name = p.database_name)
)
DELETE FROM {table} AS d
USING gone AS g
WHERE d.server_id = g.server_id
AND   d.database_name = g.database_name
AND   d.collection_time < $1
AND   d.collection_time < g.state_time";

    /// <summary>
    /// #8719: <see cref="TimeSlicedDeleteSql"/> for a plain table whose only index is <c>(server_id, {col})</c> and whose rows are
    /// scattered
    /// through the heap: same rows, one oldest day per execution. A loose index scan finds server ids and one probe finds each oldest
    /// expired
    /// time, so the heap is read once. The loose scan is unsafe without that index. Names come from catalog constants.
    /// </summary>
    internal static string ServerIndexedTimeSlicedDeleteSql(string table, string timeColumn)
        => $"WITH RECURSIVE server_ids(server_id) AS ("
         + $" SELECT min(server_id) FROM {table}"
         + $" UNION ALL"
         + $" SELECT (SELECT min(a.server_id) FROM {table} AS a WHERE a.server_id > server_ids.server_id)"
         + $" FROM server_ids WHERE server_ids.server_id IS NOT NULL),"
         + $" oldest AS ("
         + $" SELECT min((SELECT min(a.{timeColumn}) FROM {table} AS a WHERE a.server_id = server_ids.server_id AND a.{timeColumn} < $1)) AS slice_start"
         + $" FROM server_ids WHERE server_ids.server_id IS NOT NULL)"
         + $" DELETE FROM {table} WHERE {timeColumn} < $1"
         + $" AND {timeColumn} >= (SELECT slice_start FROM oldest)"
         + $" AND {timeColumn} < (SELECT slice_start FROM oldest) + INTERVAL '{TimescaleSupport.ChunkIntervalDays} days'";

    /// <summary>
    /// The batched purge: deletes the oldest one-day slice (one chunk) of expired rows per execution until a slice deletes nothing.
    /// Not <c>ctid IN (... LIMIT n)</c>: TimescaleDB does not support <c>ctid</c> through transparent decompression (#1564).
    /// <para><paramref name="extraPredicate"/> (<see cref="TerminalCommandStatuses"/>) must apply to the DELETE and both <c>min()</c>
    /// subqueries, or a slice anchored on an ineligible row deletes nothing and the drain stops with older rows left.
    /// It is a compile-time constant. Names come from catalog constants and <c>$1</c> is bound once.</para>
    /// </summary>
    internal static string TimeSlicedDeleteSql(string table, string timeColumn, string? extraPredicate = null)
    {
        var and = extraPredicate is null ? string.Empty : $" AND {extraPredicate}";
        var expired = $"{timeColumn} < $1{and}";

        return $"DELETE FROM {table} WHERE {expired}"
             + $" AND {timeColumn} >= (SELECT min({timeColumn}) FROM {table} WHERE {expired})"
             + $" AND {timeColumn} < (SELECT min({timeColumn}) FROM {table} WHERE {expired}) + INTERVAL '{TimescaleSupport.ChunkIntervalDays} days'";
    }

    /* #9796: the slice DELETE of a table whose expired rows are scattered through the heap runs with the plain index
       scan off. SET LOCAL lasts to the end of the transaction, and that transaction holds the one DELETE, so the
       bounds probe and every other statement of the purge keep their plans. With the setting on, the planner costs an
       Index Scan cheapest for the slice and reads the heap in index order, one random page for each row. With it off
       the DELETE is a Bitmap Heap Scan, which reads the same pages in heap order with read-ahead. On a lab copy of
       collect.query_tag_sightings (13.5M rows, one day is 450k rows on 416k heap pages, cold cache) the DELETE of one
       day takes about 50 s as a Bitmap Heap Scan against about 300 s as an Index Scan. The planner picks the Index Scan
       even with the slice's real bounds as parameters, because last_seen follows heap position closely over the whole table
       (a correlation of 0.98 on a lab store) while the rows of one expired day lie all over the heap, so it prices one
       random read a row as if the rows were neighbours. The sightings move (#9705, ExecuteSightingsMoveSliceAsync) runs its
       DELETE under this same setting through WithSliceDeleteScanSettingAsync, so the two never carry a setting of their own. */
    internal const string SliceDeleteScanSettingSql = "SET LOCAL enable_indexscan = off";

    /// <summary>
    /// #9796: runs a slice probe (already bound to its parameters) that selects the slice's start and end, and returns them, or null
    /// when the start is NULL because no expired row is left.
    /// </summary>
    internal static async Task<(DateTime Start, DateTime End)?> ReadSliceBoundsAsync(NpgsqlCommand probe, CancellationToken cancellationToken)
    {
        await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || await reader.IsDBNullAsync(0, cancellationToken))
        {
            return null;
        }

        return (reader.GetDateTime(0), reader.GetDateTime(1));
    }

    /// <summary>
    /// #9796: runs <paramref name="body"/> in a transaction of its own on <paramref name="connection"/> under
    /// <see cref="SliceDeleteScanSettingSql"/>, commits, and returns the body's result. A throw rolls back, which ends the setting.
    /// </summary>
    internal static async Task<T> WithSliceDeleteScanSettingAsync<T>(
        NpgsqlConnection connection,
        Func<NpgsqlTransaction, CancellationToken, Task<T>> body,
        CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        using (var setting = new NpgsqlCommand(SliceDeleteScanSettingSql, connection, transaction) { CommandTimeout = DeleteTimeoutSeconds })
        {
            await setting.ExecuteNonQueryAsync(cancellationToken);
        }

        var result = await body(transaction, cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return result;
    }

    /// <summary>
    /// #7643: every schema version of a (history key, database) that no capture-state row points at with a
    /// <c>last_seen_in_scope_at</c> at or after <c>$1</c>, and none of whose versions closed at or after <c>$1</c>.
    /// Children go by ON DELETE CASCADE.
    /// </summary>
    /* The histories to keep are listed once, then every version is anti-joined against that list on plain equality, so the planner can
       hash it: a per-row probe of schema_objects for a stale history scanned every version of that history for each of its versions.
       The key is one text value per kind ('g' and the group id, or 's' and the server id): the CHECK on schema_objects makes exactly one
       of the two set, and a state row names the group when it has one. The closed versions inside the window are found through
       idx_schema_objects_closed (valid_to). */
    internal const string StaleSchemaHistoryDeleteSql = @"
WITH keep AS
(
    SELECT
        CASE WHEN s.history_ag_group_id IS NOT NULL THEN 'g' || s.history_ag_group_id::text ELSE 's' || s.history_server_id::text END AS history_key,
        s.database_name
    FROM collect.schema_capture_state AS s
    WHERE s.last_seen_in_scope_at >= $1
    AND   (s.history_ag_group_id IS NOT NULL OR s.history_server_id IS NOT NULL)
    UNION
    SELECT
        CASE WHEN v.ag_group_id IS NOT NULL THEN 'g' || v.ag_group_id::text ELSE 's' || v.server_id::text END,
        v.database_name
    FROM collect.schema_objects AS v
    WHERE v.valid_to >= $1
)
DELETE FROM collect.schema_objects AS o
WHERE NOT EXISTS
(
    SELECT
        1
    FROM keep AS k
    WHERE k.database_name = o.database_name
    AND   k.history_key = CASE WHEN o.ag_group_id IS NOT NULL THEN 'g' || o.ag_group_id::text ELSE 's' || o.server_id::text END
)";

    /// <summary>
    /// #8798: <c>$1</c> for the column statistics sweep: now less the <c>column_stats</c> retention (through
    /// <see cref="EffectivePurgeRetentionDays"/>, so never under one day). A database no run stamped since then is out of scope.
    /// </summary>
    internal static DateTime ColumnStatsStaleCutoff(DateTime utcNow, Func<string, int>? retentionDaysFor) =>
        utcNow.AddDays(-EffectivePurgeRetentionDays(
            "column_stats", retentionDaysFor?.Invoke("column_stats") ?? CollectorScheduleDefaults.All["column_stats"].RetentionDays));

    /// <summary>
    /// #8798: every current column statistics row of a (history key, database) that no <c>collect.column_stats_state</c> row of any
    /// server points at with a <c>last_seen_in_scope_at</c> at or after <c>$1</c>.
    /// </summary>
    internal const string StaleColumnStatsDeleteSql = @"
DELETE FROM collect.column_stats AS o
WHERE NOT EXISTS
(
    SELECT
        1
    FROM collect.column_stats_state AS s
    WHERE s.history_key = o.history_key
    AND   s.database_name = o.database_name
    AND   s.last_seen_in_scope_at >= $1
)";

    /// <summary>
    /// The plan dimension's purge statement, capped by row count rather than a time slice (#2386): a day of this table is about
    /// 7 GB of TOAST, which cannot be deleted inside the 300 s command timeout, so the statement would roll back every sweep.
    /// <para>The <c>ctid</c> cap is safe here: <c>query_plan_dim</c> is a plain table, never a hypertable (#1564).</para>
    /// <para><c>ORDER BY {timeColumn}</c> keeps progress monotonic: an unordered cap would nibble arbitrary rows.</para>
    /// </summary>
    internal static string RowCappedDeleteSql(string table, string timeColumn, int cap) =>
        $"DELETE FROM {table} WHERE ctid IN ("
      + $"SELECT ctid FROM {table} WHERE {timeColumn} < $1 "
      + $"ORDER BY {timeColumn} LIMIT {cap})";

    /// <summary>
    /// <see cref="RowCappedDeleteSql"/> with a forward-moving keyset cursor and <c>RETURNING</c> the time column (#5569), the
    /// adaptive drain's statement. With <paramref name="hasCursor"/> the index scan starts at the cursor, not among entries of
    /// deleted rows that wait for vacuum (O(n^2) otherwise). The caller takes the maximum returned time as the next cursor.
    /// </summary>
    internal static string CursoredRowCappedDeleteSql(string table, string timeColumn, int cap, bool hasCursor) =>
        $"DELETE FROM {table} WHERE ctid IN ("
      + $"SELECT ctid FROM {table} WHERE {timeColumn} < $1 "
      + (hasCursor ? $"AND {timeColumn} >= $2 " : string.Empty)
      + $"ORDER BY {timeColumn} LIMIT {cap}) RETURNING {timeColumn}";

    /// <summary>
    /// Runs one <see cref="CursoredRowCappedDeleteSql"/> batch and returns the rows deleted and the largest time value among them
    /// (null when none), the next cursor. The statement autocommits, so a completed batch is durable and a timeout rolls back whole.
    /// </summary>
    internal static async Task<(int Deleted, DateTime? MaxDeleted)> ExecuteCursoredBatchAsync(
        NpgsqlConnection connection, string table, string timeColumn, int cap, DateTime cutoff, DateTime? cursor,
        CancellationToken cancellationToken, Func<int, bool, string>? cursoredSql = null)
    {
        using var command = new NpgsqlCommand(
            cursoredSql is null
                ? CursoredRowCappedDeleteSql(table, timeColumn, cap, cursor is not null)
                : cursoredSql(cap, cursor is not null),
            connection)
        { CommandTimeout = DeleteTimeoutSeconds };
        command.Parameters.AddWithValue(cutoff);
        if (cursor is not null)
        {
            command.Parameters.AddWithValue(cursor.Value);
        }

        var count = 0;
        DateTime? max = null;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            count++;
            var value = reader.GetDateTime(0);
            if (max is null || value > max)
            {
                max = value;
            }
        }

        return (count, max);
    }

    /// <summary>
    /// A row-capped purge with no <c>ORDER BY</c> (#4250), for tables with no <c>last_seen</c> btree (<see cref="QueryStorePlanMap"/>,
    /// <see cref="QueryStoreTextSeen.PruneSql"/>), where ordering would sort every row under the cutoff. Safe because the cutoff <c>$1</c>
    /// is fixed before the drain. The <c>ctid</c> idiom needs a plain table (#1564).
    /// </summary>
    internal static string UnorderedRowCappedDeleteSql(string table, string timeColumn, int cap) =>
        $"DELETE FROM {table} WHERE ctid IN ("
      + $"SELECT ctid FROM {table} WHERE {timeColumn} < $1 "
      + $"LIMIT {cap})";
}
