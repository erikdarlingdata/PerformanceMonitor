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
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The per-collection summary of <c>collect.query_stats</c> (#9147, V286), one row per (server, collection, database),
/// so the duration trend need not read every row. Every measure aggregates all rows (restarts included) and is NULL only
/// when all values are NULL (#3540).
/// <para>The unique key is <c>NULLS NOT DISTINCT</c>. Nothing backfills: the read uses a summary only when it covers the
/// window from the server's floor (<see cref="FloorTable"/>) and no newer raw collection lies after it. A rollback leaves
/// a hole, so <see cref="FloorMoveSql"/> raises the floor rather than deleting rows (#9193).</para>
/// <para>A plain table that keeps the <c>query_stats</c> retention days, so it outlives TimescaleDB raw (#11226).</para>
/// </summary>
public static class QueryStatsCollectionSummary
{
    /// <summary>The store schema version of the rung that creates the table (V286). A store below it has no table.</summary>
    public const int RungVersion = 286;

    /// <summary>The summary table.</summary>
    public const string Table = "collect.query_stats_collection";

    /// <summary>The store schema version of the rung that creates <see cref="FloorTable"/> (V290, #9193). A store below it has no floor table.</summary>
    public const int FloorRungVersion = 290;

    /// <summary>
    /// The floor table (V290, #9193): one row per server, <c>valid_from</c> the <c>collection_time</c> of the batch that last found a hole.
    /// Every summary row at or after it is whole. A server with no row has no floor.
    /// </summary>
    public const string FloorTable = "collect.query_stats_collection_floor";

    /// <summary>The unique key's index name.</summary>
    public const string KeyIndexName = "ux_query_stats_collection";

    /// <summary>
    /// The table, its unique key and the time index, as the V286 rung runs them. Idempotent, and empty when created. Editing this text
    /// edits a shipped rung: add a new rung instead.
    /// </summary>
    public const string CreateSql = """
CREATE TABLE IF NOT EXISTS collect.query_stats_collection
(
    server_id integer NOT NULL,
    collection_time timestamp NOT NULL,
    database_name text,
    n bigint NOT NULL,
    sum_elapsed bigint,
    sum_exec bigint,
    max_interval integer
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_query_stats_collection ON collect.query_stats_collection (server_id, collection_time, database_name) NULLS NOT DISTINCT;
CREATE INDEX IF NOT EXISTS ix_query_stats_collection_time ON collect.query_stats_collection (collection_time);
""";

    /// <summary>
    /// The floor table as the V290 rung runs it. Idempotent, empty when created, and no data moves. Editing this text edits a shipped rung:
    /// add a new rung instead.
    /// </summary>
    public const string FloorCreateSql = """
CREATE TABLE IF NOT EXISTS collect.query_stats_collection_floor
(
    server_id integer PRIMARY KEY,
    valid_from timestamp NOT NULL
);
""";

    /// <summary>
    /// Writes one collection's summary ($1 server_id, $2 <c>collection_time</c>) by READING BACK the stored rows, so late,
    /// split or repeated batches stay exact. Run it on the COPY's transaction, after the COPY and before the commit.
    /// <para>The change filter is in the SELECT, because a <c>WHERE</c> on <c>DO UPDATE</c> still locks and WAL-logs skipped
    /// rows. $3 limits the read-back to the batch's database names (NULL reads all), and $4 says a NULL database was
    /// written, as <c>= ANY</c> never matches NULL.</para>
    /// </summary>
    public const string UpsertSql = """
WITH agg AS
(
    SELECT
        server_id,
        collection_time,
        database_name,
        COUNT(*) AS n,
        SUM(delta_elapsed_time)::bigint AS sum_elapsed,
        SUM(delta_execution_count)::bigint AS sum_exec,
        MAX(sample_interval_seconds) AS max_interval
    FROM collect.query_stats
    WHERE server_id = $1::integer
    AND   collection_time = $2::timestamp
    AND   ($3::text[] IS NULL OR database_name = ANY($3::text[]) OR ($4::boolean AND database_name IS NULL))
    GROUP BY server_id, collection_time, database_name
)
INSERT INTO collect.query_stats_collection AS t
    (server_id, collection_time, database_name, n, sum_elapsed, sum_exec, max_interval)
SELECT
    a.server_id,
    a.collection_time,
    a.database_name,
    a.n,
    a.sum_elapsed,
    a.sum_exec,
    a.max_interval
FROM agg AS a
WHERE NOT EXISTS
      (
          SELECT 1
          FROM collect.query_stats_collection AS s
          WHERE s.server_id = a.server_id
          AND   s.collection_time = a.collection_time
          AND   s.database_name IS NOT DISTINCT FROM a.database_name
          AND   s.n = a.n
          AND   s.sum_elapsed IS NOT DISTINCT FROM a.sum_elapsed
          AND   s.sum_exec IS NOT DISTINCT FROM a.sum_exec
          AND   s.max_interval IS NOT DISTINCT FROM a.max_interval
          OFFSET 0
      )
ON CONFLICT (server_id, collection_time, database_name) DO UPDATE SET
    n = EXCLUDED.n,
    sum_elapsed = EXCLUDED.sum_elapsed,
    sum_exec = EXCLUDED.sum_exec,
    max_interval = EXCLUDED.max_interval;
""";

    /// <summary>
    /// Raises the server's floor (<see cref="FloorTable"/>) to this batch when a raw collection has no summary row (an older
    /// build wrote it). Run on the COPY's transaction before <see cref="UpsertSql"/>. $1 server_id, $2 batch time.
    /// <para>Deletes nothing (#9193). The anchor must not be a join column of a raw-table <c>EXISTS</c>, or the planner reads
    /// every chunk (#9147). Returns the floor rows written.</para>
    /// </summary>
    public const string FloorMoveSql = """
WITH anchor AS
(
    SELECT max(s.collection_time) AS at
    FROM collect.query_stats_collection AS s
    WHERE s.server_id = $1::integer
    AND   s.collection_time <= $2::timestamp
),
prior AS
(
    SELECT q.collection_time AS at
    FROM collect.query_stats AS q
    WHERE q.server_id = $1::integer
    AND   q.collection_time < $2::timestamp
    ORDER BY q.collection_time DESC
    LIMIT 1
)
INSERT INTO collect.query_stats_collection_floor AS f
    (server_id, valid_from)
SELECT
    $1::integer,
    $2::timestamp
WHERE (SELECT p.at FROM prior AS p) > (SELECT a.at FROM anchor AS a)
ON CONFLICT (server_id) DO UPDATE SET
    valid_from = GREATEST(f.valid_from, EXCLUDED.valid_from);
""";

    /// <summary>
    /// The databases a query_stats batch holds, for the read-back limit: one entry per distinct database, null for the NULL database.
    /// Matches any <see cref="IEnumerable{T}"/> of <see cref="QueryStatsCollector.Row"/>. Anything else returns null, which reads the
    /// whole collection (correct, but unbounded).
    /// </summary>
    public static IReadOnlyCollection<string?>? DatabaseNamesOf(object? rows) =>
        rows is IEnumerable<QueryStatsCollector.Row> typed
            ? typed.Select(static row => (string?)row.DatabaseName).Distinct().ToList()
            : null;

    /// <summary>
    /// Brings the summary up to date on the COPY's transaction: floor move, then upsert. No savepoint or catch, so raw and
    /// summary commit together or not at all (#4605). Returns the summary rows written.
    /// </summary>
    public static async Task<int> UpsertBatchAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        int serverId,
        DateTime collectionTime,
        int rowsWritten,
        int commandTimeoutSeconds,
        IReadOnlyCollection<string?>? databaseNames,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);

        if (rowsWritten <= 0)
        {
            return 0;
        }

        /* Naive-UTC storage: Npgsql 6+ rejects Kind=Utc against `timestamp` - see PgCollectorRowWriter. */
        var stamp = DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified);

        await using (var move = new NpgsqlCommand(FloorMoveSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            move.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            move.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = stamp });
            await move.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var command = new NpgsqlCommand(UpsertSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = stamp });

        /* $3: the non-NULL names (NULL array = no limit); $4: whether the batch holds the NULL database. */
        var names = databaseNames?.Where(static name => name is not null).Distinct(StringComparer.Ordinal).ToArray();
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = names is null ? DBNull.Value : names });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = databaseNames?.Any(static name => name is null) ?? false });
        return await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
