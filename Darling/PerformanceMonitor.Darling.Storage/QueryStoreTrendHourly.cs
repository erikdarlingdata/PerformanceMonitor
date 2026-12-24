/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #13117: <c>collect.query_store_trend_hourly</c>, the exact source of the Query Store duration trend below the raw tail: one row per
/// (collection hour, server, database, interval start, interval end) of the Query Store wide table, which keeps each interval once.
/// <para><see cref="QueryStoreComposeStamp"/> builds it in the hour's own transaction from the same wide rows as
/// <c>query_store_hash_hourly</c>. Adding the rows of one interval start over the collection hours gives the trend's point.</para>
/// <para><b>No interval start.</b> Rows collected before the column existed group under a NULL <c>interval_start_time_utc</c>. They
/// have no exact point, so a reader that finds such a row must not answer the hour from this table.</para>
/// <para><b>Ledger.</b> <c>trend_built_seq</c> is the <c>late_seq</c> the rows were built against. NULL (built before the rung) or
/// behind (rewritten by a build that predates the table) means the pair is not built here. <b>No Lite twin:</b> Lite has no compose stamp.</para>
/// </summary>
public static class QueryStoreTrendHourly
{
    /// <summary>The store schema version that has <see cref="Table"/> and the ledger's <c>trend_built_seq</c>.</summary>
    public const int Version = 404;

    public const string Table = "collect.query_store_trend_hourly";

    /// <summary>The rung's script. The ledger ALTER takes an ACCESS EXCLUSIVE lock on the table the late-row triggers write, so
    /// <see cref="PgMigrations"/> runs it under V296's lock timeout.</summary>
    public const string MigrationSql = """
/* #13117: one row per (hour, server, database, interval start, interval end) of the wide Query Store table, built by the hourly pass beside the
   stamp rows. Plain table on every store kind. Naive UTC. hour is the collection hour. ec_sum and dur_wsum are exact sums of execution_count and
   avg_duration_us * execution_count. last_collection_time is the newest snapshot of the group. */
CREATE TABLE IF NOT EXISTS collect.query_store_trend_hourly
(
    hour timestamp NOT NULL,
    interval_start_time_utc timestamp,
    interval_end_time_utc timestamp,
    last_collection_time timestamp NOT NULL,
    wide_rows bigint NOT NULL,
    server_id integer NOT NULL,
    database_name text,
    ec_sum numeric,
    dur_wsum numeric
);

/* No unique index, as the sibling hourly tables. One index serves the build (hour =), the cleanup (hour <) and the read (hour = ANY and server_id =). */
CREATE INDEX IF NOT EXISTS ix_query_store_trend_hourly_hour_server
ON collect.query_store_trend_hourly (hour, server_id);

/* The late_seq this table's pair was built against. NULL on a pair built before the rung. */
ALTER TABLE collect.query_store_compose_stamp_built
    ADD COLUMN IF NOT EXISTS trend_built_seq bigint;
""";

    /// <summary>Clears the hour's rows before they are rebuilt: $1 the hour, $2 the servers to clear (NULL: every server of the hour).</summary>
    public const string DeleteHourSql = @"
DELETE FROM collect.query_store_trend_hourly
WHERE hour = $1
  AND ($2::integer[] IS NULL OR server_id = ANY($2::integer[]));";

    /// <summary>
    /// Fills one hour: $1 the hour, $2 the servers (NULL: all). The row set is <see cref="QueryStoreComposeStamp.BuildHashHourInsertSql"/>'s,
    /// so both tables hold the same totals.
    /// </summary>
    public static readonly string BuildHourInsertSql = $@"
INSERT INTO collect.query_store_trend_hourly (hour, interval_start_time_utc, interval_end_time_utc, last_collection_time, wide_rows, server_id, database_name, ec_sum, dur_wsum)
SELECT $1, {QueryStoreComposeStamp.FactAlias}.interval_start_time_utc, {QueryStoreComposeStamp.FactAlias}.interval_end_time_utc,
       MAX({QueryStoreComposeStamp.FactAlias}.collection_time), count(*), {QueryStoreComposeStamp.FactAlias}.server_id, {QueryStoreComposeStamp.FactAlias}.database_name,
       SUM({QueryStoreComposeStamp.FactAlias}.execution_count),
       SUM({QueryStoreComposeStamp.FactAlias}.avg_duration_us * {QueryStoreComposeStamp.FactAlias}.execution_count)
FROM collect.query_store_interval_wide AS {QueryStoreComposeStamp.FactAlias}
WHERE {QueryStoreComposeStamp.FactAlias}.collection_time >= $1
  AND {QueryStoreComposeStamp.FactAlias}.collection_time < $1 + interval '1 hour'
  AND {QueryStoreComposeStamp.FactAlias}.first_execution_time >= $1 - {QueryStoreIntervalWide.PurgeEdgeMarginSql}
  AND {QueryStoreComposeStamp.ServerFilterSql}
GROUP BY {QueryStoreComposeStamp.FactAlias}.server_id, {QueryStoreComposeStamp.FactAlias}.database_name,
         {QueryStoreComposeStamp.FactAlias}.interval_start_time_utc, {QueryStoreComposeStamp.FactAlias}.interval_end_time_utc
ORDER BY {QueryStoreComposeStamp.FactAlias}.server_id;";

    /// <summary>Marks the hour's pairs built with the <c>late_seq</c> READ BEFORE the aggregate, so a later bump leaves the pair stale:
    /// $1 the hour, $2 the servers, $3 their <c>late_seq</c>.</summary>
    public const string MarkBuiltSql = @"
UPDATE collect.query_store_compose_stamp_built AS b
SET trend_built_seq = u.late_seq
FROM unnest($2::integer[], $3::bigint[]) AS u (server_id, late_seq)
WHERE b.hour = $1
  AND b.server_id = u.server_id;";

    /// <summary>Removes every row below the floor ($1). By the floor, as <see cref="QueryStoreComposeStamp.GcHashHourlySql"/>, so rows of an
    /// hour a build that predates the table retired still go.</summary>
    public const string GcSql = @"
DELETE FROM collect.query_store_trend_hourly
WHERE hour < $1;";
}
