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
/// Per-collection totals of <c>collect.procedure_stats</c> (#5638, V176, #5463), one row per (server, collection,
/// database), written in the rows' transaction and read by <c>DurationTrendRouting.BuildBucketedRawTrendSql</c>. Per
/// database because the Viewer's database filter sums only the chosen ones. The sums and max are NULL when every value is
/// NULL, keeping the three-state interval contract (#3540: 0 = restart, NULL = unknown, positive = measured).
/// <para><c>database_name</c> is nullable, so the key is a unique index <c>NULLS NOT DISTINCT</c> (PostgreSQL 15 is the
/// floor) and the writer's conflict target matches it.</para>
/// <para>No backfill: a collection without a totals row is read from the rows, stitched at the server's floor. A plain
/// table, not a collector and not a hypertable. Retention is <see cref="PrunePredicate"/>.</para>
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
    /// Writes the totals of one collection: <c>$1</c> server id, <c>$2</c> <c>collection_time</c> (naive UTC). Run it on the
    /// COPY's transaction after the COPY and before the commit. It reads the stored rows back, so it is idempotent across
    /// batches and retries. SUM of a bigint is numeric, hence the casts.
    /// <para>Only a changed row is written: the filter is in the SELECT, because a <c>WHERE</c> on <c>DO UPDATE</c> still locks
    /// and WAL-logs the skipped row (<see cref="GapFillSql"/> does the same). The conflict arm stays for a concurrent writer.</para>
    /// <para>Limited to the batch's databases (#5706): <c>$3</c> is the non-NULL names (NULL reads the whole collection), and
    /// <c>$4</c> says whether it wrote a NULL database, as <c>= ANY</c> never matches NULL.</para>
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
    /// The gap probe, run on the COPY's transaction before the gap fill (#5706): <c>$1</c> server id, <c>$2</c>
    /// <c>collection_time</c>. Returns <c>statement_timeout</c>, the anchor (newest totals row at or before the batch) and
    /// whether raw rows exist between them. The anchor is <c>&lt;= $2</c> because Azure SQL Database batches share one
    /// <c>collection_time</c>, and a batch whose gap fill failed has still committed a totals row there.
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
    /// Totals the collections an older binary wrote after the floor (#5706, a rollback <c>PgMigrations</c> allows), which the
    /// raw trend would otherwise miss: <c>$1</c> server id, <c>$2</c> <c>collection_time</c>, <c>$3</c> the
    /// <see cref="GapProbeSql"/> anchor, covering rows strictly between them. The anchor is a parameter so both bounds are
    /// plan-time constants and TimescaleDB excludes the other chunks. Same upsert as <see cref="UpsertSql"/>.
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
    /// The extra predicate of the retention sweep's slice DELETE (<c>DarlingRetention.TimeSlicedDeleteSql</c>; <c>$1</c> cutoff,
    /// <c>$2</c> raw floor): a totals row is never purged before the raw rows of the same age, which chunk retention can hold
    /// past the horizon. A NULL floor leaves the cutoff alone to decide.
    /// <para>The floor is measured once by <see cref="MeasureRawFloorAsync"/> (#1815, #5706): an inline <c>min()</c> subquery
    /// is expanded three times by the slice statement and times out on compressed chunks.</para>
    /// </summary>
    public const string PrunePredicate = "collection_time < COALESCE($2::timestamp, $1)";

    /// <summary>
    /// The plain-store floor (#5706): the oldest <c>procedure_stats</c> row over the servers that have totals rows. A global
    /// <c>min(collection_time)</c> would scan the table, so servers come from a loose index scan of the totals key and each is
    /// read by <c>(server_id, collection_time)</c>. The result is never later than any server's floor, so it only keeps more.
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
