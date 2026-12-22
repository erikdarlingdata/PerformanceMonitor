/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #11061: the slicer's per-hour rollup: per (server, UTC hour) of a built day, the distinct query count (NULL query_id not
/// counted) and five weighted sums. <see cref="QueryStoreClosedDayRollup.BuildDayAsync"/> fills it in the same transaction. A
/// different <c>slicer_hour_built_at</c> stamp sends the reader to <c>query_store_slicer_hourly</c> until a later tick refills.
/// Created empty and idempotent.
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
