/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V353 (#11206): the covering index <c>(server_id, query_hash, bucket DESC) INCLUDE (database_name, worker_time_sum)</c> on
/// the io hourly's and io daily's materializations, for the plan_risk two-pass rank, which otherwise reads every
/// uncompressed chunk's heap rows.
/// <para>The rung runs <see cref="TimescaleSupport.CreateQueryStatsIoHashBucketCoveringIndexesSql"/>: V284's block and lock
/// timeout, a catalog read when an index is there, <c>CREATE INDEX IF NOT EXISTS</c> otherwise, never CONCURRENTLY. A store
/// without TimescaleDB, or whose view is not built yet, is left alone, and the ensure sweep builds the same indexes right
/// after it creates each view. <c>ix_query_stats_io_hourly_hash_cov</c> stays because the fleet summary reads it. An index
/// changes no read an older build makes, so rolling back needs no step.</para>
/// </summary>
public static class IoHashBucketCoveringIndexes
{
    /// <summary>The rung that adds the indexes.</summary>
    public const int Version = 353;

    /// <summary>The rung's text.</summary>
    public static readonly string MigrationSql = TimescaleSupport.CreateQueryStatsIoHashBucketCoveringIndexesSql;
}
