/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #11061: the slicer's per-hour rollup. <c>collect.query_store_slicer_hour_rollup</c> holds one row per (server, UTC hour) of a built day:
/// the hour's distinct query count across every database (the count the unfiltered 60 minute slicer shows, a NULL query_id not counted) and
/// the five weighted sums. <see cref="QueryStoreClosedDayRollup.BuildDayAsync"/> fills it from the day's <c>query_store_slicer_hourly</c> rows in
/// the same transaction, so the unfiltered 60 minute slicer reads one row per hour instead of one per (hour, database, query).
/// <c>slicer_hour_built_at</c> on the built table says the day's per-hour rows come from the build stamped <c>built_at</c>: a day built
/// before this rung, or rebuilt by a build that does not know the table, has a different value, so the reader takes that run from
/// <c>query_store_slicer_hourly</c> and a later tick fills the day's hours again. Created empty, and idempotent.
/// </summary>
public static class QueryStoreSlicerHourRollup
{
    /// <summary>The rung that creates the table and the stamp column.</summary>
    public const int Version = 351;

    public const string MigrationSql = @"
CREATE TABLE IF NOT EXISTS collect.query_store_slicer_hour_rollup
(
    server_id integer NOT NULL,
    hour_utc timestamp NOT NULL,
    query_count bigint NOT NULL,
    cpu_wsum double precision,
    duration_wsum double precision,
    logical_reads_wsum double precision,
    logical_writes_wsum double precision,
    physical_reads_wsum double precision,
    CONSTRAINT pk_query_store_slicer_hour_rollup PRIMARY KEY (server_id, hour_utc)
);

ALTER TABLE collect.query_store_closed_day_built ADD COLUMN IF NOT EXISTS slicer_hour_built_at timestamp;";
}
