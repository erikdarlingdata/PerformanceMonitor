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
/// The per-collection summary of <c>collect.query_stats</c> (#9147, V286): one row per (server, collection, database) holding what the
/// raw duration trend sums from every row of that collection. The trend's per-collection CTE (<c>DurationTrendRouting</c>) read every
/// row of a 24 hour window (375,000 rows and 32,170 heap pages for a 479-point answer on a busy server). The collector writes the
/// summary in the raw batch's transaction (<see cref="UpsertBatchAsync"/>) and the trend reads it for a server whose summary covers
/// the whole window (<c>DurationTrendRouting.RawCollectionsCte</c>). This class is the table, the writer's statements and the
/// retention predicate.
/// <para>Per database because the viewer's database filter sums only the chosen databases. Every measure is the trend CTE's aggregate
/// over the same rows with no row filter (a restart row counts): <c>sum_elapsed</c>, <c>sum_exec</c>, <c>n</c> (the filtered trend's
/// <c>matched_rows</c>) and <c>max_interval</c>. The sums and max are NULL when every value is NULL, so the three-state interval
/// contract (#3540: 0 = restart, NULL = unknown, positive = measured) reads the same from here.</para>
/// <para>The key is a unique index <c>NULLS NOT DISTINCT</c> (as V170 and V176), so the NULL database is one group as GROUP BY makes it.</para>
/// <para>Nothing backfills the table. The read takes a server's summary only when its oldest row AND the server's floor
/// (<see cref="FloorTable"/>) are at or before the window start (<c>covered</c> in the CTE), so the first collection after the window
/// start finds its previous collection in the summary as raw would. A rollback that ran an older build writes raw rows with no summary
/// row, a hole, so <see cref="FloorMoveSql"/> moves the server's floor up to the batch that finds it, and the read goes to raw until a
/// window starts at or after the floor. Summary rows below the floor wait for retention. Until that batch runs the hole is raw
/// collections newer than the summary's newest row, so the read also takes the summary only when no raw collection of the server lies
/// after it and at or before the window end.</para>
/// <para>The floor is one row per server, not a delete (#9193). A delete of every summary row at or before the anchor grew with
/// databases times collections times retention, rolled the batch back past its command timeout and left the hole. The floor table
/// (V290) holds one <c>valid_from</c> per server, so the move is one upsert.</para>
/// <para>A plain table on both store kinds, like the hour ledger (V164) and the procedure totals (V176): not a collector, not a
/// hypertable, in the <c>collect</c> schema, written as the owner. A summary row ages at the <c>query_stats</c> retention days
/// (<c>EffectivePurgeRetentionDays</c>). On a TimescaleDB store raw keeps only the gated raw span (4 days), so the summary outlives raw
/// by design, and the week form of the duration trend reads it only where it covers the window (#11226).</para>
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
    /// Writes the summary of one collection: <c>$1</c> is the server id and <c>$2</c> the collection's <c>collection_time</c> (naive UTC).
    /// It READS BACK the rows the store holds for the collection and sets one row per database, so it is exact and idempotent when a
    /// collection spans several batches (Azure SQL Database writes one per database at one <c>collection_time</c>), a late batch lands,
    /// or a batch is attempted again. The sums are cast to <c>bigint</c> (SUM of a bigint is numeric), which a collection would overflow
    /// only after 292,000 years of elapsed time. Run it on the COPY's transaction, after the COPY and before the commit.
    /// <para>Only a changed row is written. The filter sits in the SELECT that feeds the INSERT, because a <c>WHERE</c> on
    /// <c>DO UPDATE</c> still locks and WAL-logs the row it skips. Rows compare with <c>IS NOT DISTINCT FROM</c> on every column. The
    /// conflict arm stays for a concurrent writer. The row count is the rows written, not the databases computed.</para>
    /// <para><c>$3</c> is the <c>text[]</c> of the non-NULL database names the batch wrote and <c>$4</c> says whether it wrote a NULL
    /// database. A NULL <c>$3</c> reads the whole collection. Limiting the read-back avoids a cost that grows with the square of N
    /// per-database batches. The NULL database matches only through <c>$4</c>, as <c>= ANY</c> never matches a NULL.</para>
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
    /// Moves the server's floor (<see cref="FloorTable"/>) up to this batch when a collection exists that has no summary row, on the
    /// COPY's transaction before <see cref="UpsertSql"/>: <c>$1</c> is the server id and <c>$2</c> the batch's <c>collection_time</c>.
    /// The anchor is the server's newest summary row at or before the batch. A <c>query_stats</c> row strictly between the anchor and
    /// the batch was written by an older build (a rollback past V286 and forward again), so the summary is not whole there. The
    /// statement then upserts ONE floor row, <c>valid_from</c> = <c>GREATEST</c> of the stored value and the batch's time, and the read
    /// stays on raw until a window starts at or after it. It deletes nothing (#9193). Such a raw row exists exactly when the newest raw
    /// row before the batch is after the anchor, so <c>prior</c> reads only that one row. The hole test is a one-time filter over two
    /// scalar subselects. The anchor must not be a join column of a raw-table <c>EXISTS</c> (#9147): the planner then cannot use it as
    /// an index bound or to exclude chunks, and the normal case read every chunk of the server's raw history before answering no. The
    /// anchor takes rows AT the batch's time too, so later batches of an Azure cycle never trigger it. A NULL anchor or no raw row
    /// before the batch writes nothing. Returns the floor rows written (0 or 1).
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
    /// Brings the summary up to date for the collection stamped <paramref name="collectionTime"/> of <paramref name="serverId"/> on the
    /// COPY's transaction: the floor move (<see cref="FloorMoveSql"/>), then the upsert (<see cref="UpsertSql"/>). No savepoint and no
    /// catch (#4605): a fault rolls the batch back, so raw and the summary commit together or not at all. A
    /// <paramref name="rowsWritten"/> of 0 or less writes nothing. <paramref name="databaseNames"/> limits the read-back (null entries
    /// are the NULL database, a null collection reads the whole collection). Returns the summary rows the upsert wrote, so a re-attempt
    /// returns 0.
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
