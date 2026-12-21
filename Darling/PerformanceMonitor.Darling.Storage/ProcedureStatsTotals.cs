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
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The per-collection totals of <c>collect.procedure_stats</c> (#5638, V176): one row per (server, collection, database)
/// holding what the raw procedure duration trend sums from every row of that collection. A collection stores about 560 to 1,060
/// rows per server (#5463), and the trend's per-collection CTE read all of them. The collector writes the totals in the same
/// transaction as the rows (<see cref="ProcedureStatsTotalsWriter"/>) and the trend (<c>DurationTrendRouting.BuildBucketedRawTrendSql</c>)
/// reads them instead. This class is the storage half: the table, the upsert and the retention predicate.
///
/// <para>Grain <c>(server_id, collection_time, database_name)</c>, per database because the Viewer's database filter sums only
/// the chosen databases. Each measure is the aggregate the trend's CTE takes over the same rows, with the same types and no unit
/// conversion: <c>total_elapsed_time</c> = SUM(delta_elapsed_time), <c>total_execution_count</c> = SUM(delta_execution_count),
/// <c>row_count</c> = COUNT(*) (the filtered trend's <c>matched_rows</c>), <c>max_sample_interval_seconds</c> =
/// MAX(sample_interval_seconds). The sums and the max are NULL when every row's value is NULL, so the three-state interval
/// contract (#3540: 0 = restart, NULL = unknown, positive = measured) reads the same from here.</para>
///
/// <para><c>procedure_stats.database_name</c> is a nullable <c>text</c>, so the key is a unique index <c>NULLS NOT DISTINCT</c>
/// (as V170, PostgreSQL 15 is the floor): the NULL database is one group, as GROUP BY makes it, and the writer's conflict target
/// matches the index. A database filter (<c>database_name = ANY(...)</c>) treats the NULL group the same here as on the rows.</para>
///
/// <para>No backfill: a collection written before the rung has no totals row, and the read keeps reading the rows for it
/// (stitched at the server's floor, <c>MIN(collection_time)</c> of this table).</para>
///
/// <para>A plain table on both store kinds, about one row per database per collection against a thousand raw rows. Like the hour
/// ledger (V164) and the PostgreSQL I/O rollup (V170) it is not a collector, is absent from <c>CollectorCatalog.All</c> and is not
/// a hypertable. It sits in the <c>collect</c> schema, so the blanket SELECT and the owner's default privileges cover it.
/// Retention is <see cref="PrunePredicate"/>.</para>
/// </summary>
public static class ProcedureStatsTotals
{
    /// <summary>The store schema version of the rung that creates the table (V176). A store below it has no table.</summary>
    public const int RungVersion = 176;

    /// <summary>The totals table.</summary>
    public const string Table = "collect.procedure_stats_totals";

    /// <summary>The unique key's index name.</summary>
    public const string KeyIndexName = "ux_procedure_stats_totals";

    /// <summary>
    /// The table, its unique key and the time index, as the V176 rung runs them. Idempotent, and empty when created. Editing this text
    /// edits a shipped rung: add a new rung instead (<c>ProcedureStatsTotalsTests</c> pins the shape).
    /// </summary>
    public const string CreateSql = """
CREATE TABLE IF NOT EXISTS collect.procedure_stats_totals
(
    server_id integer NOT NULL,
    collection_time timestamp NOT NULL,
    database_name text,
    total_elapsed_time bigint,
    total_execution_count bigint,
    row_count bigint NOT NULL,
    max_sample_interval_seconds integer
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_procedure_stats_totals ON collect.procedure_stats_totals (server_id, collection_time, database_name) NULLS NOT DISTINCT;
CREATE INDEX IF NOT EXISTS ix_procedure_stats_totals_time ON collect.procedure_stats_totals (collection_time);
""";

    /// <summary>
    /// Writes the totals of one collection: <c>$1</c> the server id, <c>$2</c> the collection's <c>collection_time</c> (naive UTC
    /// <c>timestamp</c>). It READS BACK the rows the store holds for that collection and upserts one row per database, so it is
    /// exact and idempotent when a collection spans several batches or a batch is attempted again. The sums are cast to
    /// <c>bigint</c> (SUM of a bigint is numeric). Run it on the COPY's own transaction, after the COPY and before the commit.
    ///
    /// <para>Only a changed row is written. The filter sits in the SELECT that feeds the INSERT, because a <c>WHERE</c> on
    /// <c>DO UPDATE</c> still locks and WAL-logs the row it skips: a database whose stored row already holds the recomputed measures
    /// (<c>IS NOT DISTINCT FROM</c> on every column) is not written. <see cref="GapFillSql"/> carries the same filter. The conflict
    /// arm stays for a concurrent writer. The statement's row count is the rows written, not the databases computed.</para>
    ///
    /// <para>Limited to the batch's databases (#5706): <c>$3</c> is the <c>text[]</c> of the non-NULL database names the batch wrote
    /// and <c>$4</c> says whether it wrote a NULL database. A NULL <c>$3</c> reads the whole collection. On Azure SQL Database the
    /// collector writes one batch per database at one <c>collection_time</c>, and a whole-collection read-back in each made the work
    /// grow with the square of the database count. The NULL database matches only through <c>$4</c>, as <c>= ANY</c> never matches
    /// a NULL.</para>
    /// </summary>
    public const string UpsertSql = """
WITH agg AS
(
    SELECT
        server_id,
        collection_time,
        database_name,
        SUM(delta_elapsed_time)::bigint AS total_elapsed_time,
        SUM(delta_execution_count)::bigint AS total_execution_count,
        COUNT(*) AS row_count,
        MAX(sample_interval_seconds) AS max_sample_interval_seconds
    FROM collect.procedure_stats
    WHERE server_id = $1::integer
    AND   collection_time = $2::timestamp
    AND   ($3::text[] IS NULL OR database_name = ANY($3::text[]) OR ($4::boolean AND database_name IS NULL))
    GROUP BY server_id, collection_time, database_name
)
INSERT INTO collect.procedure_stats_totals AS t
    (server_id, collection_time, database_name, total_elapsed_time, total_execution_count, row_count, max_sample_interval_seconds)
SELECT
    a.server_id,
    a.collection_time,
    a.database_name,
    a.total_elapsed_time,
    a.total_execution_count,
    a.row_count,
    a.max_sample_interval_seconds
FROM agg AS a
WHERE NOT EXISTS
      (
          SELECT 1
          FROM collect.procedure_stats_totals AS s
          WHERE s.server_id = a.server_id
          AND   s.collection_time = a.collection_time
          AND   s.database_name IS NOT DISTINCT FROM a.database_name
          AND   s.total_elapsed_time IS NOT DISTINCT FROM a.total_elapsed_time
          AND   s.total_execution_count IS NOT DISTINCT FROM a.total_execution_count
          AND   s.row_count = a.row_count
          AND   s.max_sample_interval_seconds IS NOT DISTINCT FROM a.max_sample_interval_seconds
          OFFSET 0
      )
ON CONFLICT (server_id, collection_time, database_name) DO UPDATE SET
    total_elapsed_time = EXCLUDED.total_elapsed_time,
    total_execution_count = EXCLUDED.total_execution_count,
    row_count = EXCLUDED.row_count,
    max_sample_interval_seconds = EXCLUDED.max_sample_interval_seconds;
""";

    /// <summary>
    /// The gap probe, run on the COPY's transaction before the rest of the gap fill (#5706): <c>$1</c> the server id, <c>$2</c> the
    /// batch's <c>collection_time</c>. One row: the connection's current <c>statement_timeout</c> (to restore), the anchor (the
    /// server's newest totals row at or before the batch, NULL when none), and whether a gap exists (a <c>procedure_stats</c> row of
    /// the server strictly after the anchor and strictly before the batch). An <c>EXISTS</c> on the <c>(server_id, collection_time)</c>
    /// index stops at its first row, so the normal batch pays this one statement: no savepoint, no timeout change, no gap statement.
    /// The anchor is <c>&lt;= $2</c>: on Azure SQL Database every per-database batch of a cycle shares one <c>collection_time</c>, so
    /// a batch whose gap fill failed has still committed a totals row at that time, and the next batch must see it as its anchor
    /// (an empty range) instead of trying the same gap again. A re-attempt of a rolled back batch has no totals at that time, so it
    /// still tries the gap.
    /// </summary>
    public const string GapProbeSql = """
SELECT
    current_setting('statement_timeout'),
    a.anchor,
    a.anchor IS NOT NULL
    AND EXISTS
    (
        SELECT 1
        FROM collect.procedure_stats AS s
        WHERE s.server_id = $1::integer
        AND   s.collection_time > a.anchor
        AND   s.collection_time < $2::timestamp
    )
FROM
(
    SELECT max(p.collection_time) AS anchor
    FROM collect.procedure_stats_totals AS p
    WHERE p.server_id = $1::integer
    AND   p.collection_time <= $2::timestamp
) AS a;
""";

    /// <summary>
    /// Totals the collections a pre-V176 binary wrote after the floor (#5706): <c>$1</c> the server id, <c>$2</c> the batch's
    /// <c>collection_time</c>, <c>$3</c> the anchor <see cref="GapProbeSql"/> read. <c>PgMigrations</c> lets an older binary write to
    /// a V176 store (a rollback), and the raw trend reads <c>procedure_stats</c> only below the server's floor, so a collection with
    /// rows and no totals above the floor would vanish from the trend. This totals every collection with rows strictly after the
    /// anchor and strictly before the batch, and the writer runs it only when the probe found one. The anchor is a parameter, not a
    /// subquery, so both bounds are constants at plan time and TimescaleDB excludes every chunk outside <c>(anchor, batch)</c>,
    /// compressed ones included. Same upsert target and recompute as <see cref="UpsertSql"/>.
    /// </summary>
    public const string GapFillSql = """
WITH agg AS
(
    SELECT
        s.server_id,
        s.collection_time,
        s.database_name,
        SUM(s.delta_elapsed_time)::bigint AS total_elapsed_time,
        SUM(s.delta_execution_count)::bigint AS total_execution_count,
        COUNT(*) AS row_count,
        MAX(s.sample_interval_seconds) AS max_sample_interval_seconds
    FROM collect.procedure_stats AS s
    WHERE s.server_id = $1::integer
    AND   s.collection_time < $2::timestamp
    AND   s.collection_time > $3::timestamp
    GROUP BY s.server_id, s.collection_time, s.database_name
)
INSERT INTO collect.procedure_stats_totals AS t
    (server_id, collection_time, database_name, total_elapsed_time, total_execution_count, row_count, max_sample_interval_seconds)
SELECT
    a.server_id,
    a.collection_time,
    a.database_name,
    a.total_elapsed_time,
    a.total_execution_count,
    a.row_count,
    a.max_sample_interval_seconds
FROM agg AS a
WHERE NOT EXISTS
      (
          SELECT 1
          FROM collect.procedure_stats_totals AS x
          WHERE x.server_id = a.server_id
          AND   x.collection_time = a.collection_time
          AND   x.database_name IS NOT DISTINCT FROM a.database_name
          AND   x.total_elapsed_time IS NOT DISTINCT FROM a.total_elapsed_time
          AND   x.total_execution_count IS NOT DISTINCT FROM a.total_execution_count
          AND   x.row_count = a.row_count
          AND   x.max_sample_interval_seconds IS NOT DISTINCT FROM a.max_sample_interval_seconds
          OFFSET 0
      )
ON CONFLICT (server_id, collection_time, database_name) DO UPDATE SET
    total_elapsed_time = EXCLUDED.total_elapsed_time,
    total_execution_count = EXCLUDED.total_execution_count,
    row_count = EXCLUDED.row_count,
    max_sample_interval_seconds = EXCLUDED.max_sample_interval_seconds;
""";

    /// <summary>
    /// The extra predicate of the retention sweep's one-day-slice DELETE (<c>DarlingRetention.TimeSlicedDeleteSql</c>; <c>$1</c> the
    /// cutoff, <c>$2</c> the raw floor): a totals row is never purged before the <c>procedure_stats</c> rows of the same age. On a
    /// plain store the two purge together at the raw collector's retention. On TimescaleDB raw chunks leave through a gated purge
    /// that can hold them past the horizon, so the predicate also keeps every totals row at or after the oldest raw row. With no raw
    /// rows left the floor is NULL and the cutoff alone decides.
    ///
    /// <para>The floor is a parameter measured once (#1815, #5706). A <c>(SELECT min(collection_time) FROM collect.procedure_stats)</c>
    /// inside the predicate is expanded three times by the slice statement, which is three unbounded scans of the raw table per
    /// DELETE, and on compressed chunks (no btree) the probe that timed out in the field for the digest floor.
    /// <see cref="MeasureRawFloorAsync"/> reads it once before the DELETE.</para>
    /// </summary>
    public const string PrunePredicate = "collection_time < COALESCE($2::timestamp, $1)";

    /// <summary>
    /// The plain-store floor (#5706): the oldest <c>procedure_stats</c> row of any server that has totals rows, as the minimum over
    /// those servers of each server's own <c>ORDER BY collection_time LIMIT 1</c>. The time index is <c>(server_id,
    /// collection_time)</c> and nothing leads with <c>collection_time</c> but two partial indexes, so a global
    /// <c>min(collection_time)</c> scans the whole table or index. The servers come from a loose index scan of the totals key (one
    /// index descent per server), so the statement never scans. A server without totals rows is left out: it has no totals to
    /// protect. The minimum is never later than any one server's floor, so the guard can only keep more totals.
    /// </summary>
    public const string PlainRawFloorSql = """
WITH RECURSIVE servers AS
(
    (
        SELECT t.server_id
        FROM collect.procedure_stats_totals AS t
        ORDER BY t.server_id
        LIMIT 1
    )
    UNION ALL
    SELECT
    (
        SELECT t.server_id
        FROM collect.procedure_stats_totals AS t
        WHERE t.server_id > servers.server_id
        ORDER BY t.server_id
        LIMIT 1
    )
    FROM servers
    WHERE servers.server_id IS NOT NULL
)
SELECT min(oldest.collection_time)
FROM servers
CROSS JOIN LATERAL
(
    SELECT p.collection_time
    FROM collect.procedure_stats AS p
    WHERE p.server_id = servers.server_id
    ORDER BY p.collection_time
    LIMIT 1
) AS oldest
WHERE servers.server_id IS NOT NULL;
""";

    /// <summary>
    /// The oldest instant <c>collect.procedure_stats</c> can still hold a row at, the <c>$2</c> of <see cref="PrunePredicate"/>.
    /// NULL when the table holds no row of a server that has totals. On a hypertable it is the earliest chunk's <c>range_start</c>
    /// (one metadata row, immune to compression, as the digest floor of #1815 reads it), never later than the true minimum, so it
    /// can only keep more totals. On a plain table or a hypertable with no chunks it is <see cref="PlainRawFloorSql"/>.
    /// </summary>
    public static async Task<DateTime?> MeasureRawFloorAsync(
        NpgsqlConnection connection,
        bool timescaleAvailable,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        if (timescaleAvailable)
        {
            /* AT TIME ZONE 'UTC' collapses the catalog's timestamptz to the naive-UTC discipline every stored timestamp follows. */
            await using var chunkProbe = new NpgsqlCommand(
                "SELECT range_start AT TIME ZONE 'UTC' FROM timescaledb_information.chunks " +
                "WHERE hypertable_schema = 'collect' AND hypertable_name = 'procedure_stats' " +
                "ORDER BY range_start LIMIT 1", connection)
            { CommandTimeout = commandTimeoutSeconds };
            if (await chunkProbe.ExecuteScalarAsync(cancellationToken) is DateTime chunkFloor)
            {
                return chunkFloor;
            }
        }

        await using var probe = new NpgsqlCommand(PlainRawFloorSql, connection)
        { CommandTimeout = commandTimeoutSeconds };
        return await probe.ExecuteScalarAsync(cancellationToken) as DateTime?;
    }
}
