/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V353 (#11206): the covering index <c>(server_id, query_hash, bucket DESC) INCLUDE (database_name, worker_time_sum)</c> on the io hourly's and the io
/// daily's materializations, for the plan_risk two-pass rank. The rank reads every uncompressed chunk's heap rows. With the key and the two columns in
/// the index it reads the index alone, and compressed chunks are read as they were.
///
/// <para><b>What it runs.</b> <see cref="TimescaleSupport.CreateQueryStatsIoHashBucketCoveringIndexesSql"/>: V284's block and lock timeout, a catalog read
/// when an index is there, <c>CREATE INDEX IF NOT EXISTS</c> otherwise, never CONCURRENTLY and never in a split transaction. A store without TimescaleDB,
/// or whose view is not built yet, is left alone by the rung. The ensure sweep builds the same two indexes right after it creates each view, so a fresh
/// store and a migrated store end the same. <c>ix_query_stats_io_hourly_hash_cov</c> stays: the fleet summary reads it.</para>
///
/// <para><b>Rolling back.</b> An index changes no read an older build makes, so a rollback needs no step and no README line.</para>
/// </summary>
public static class IoHashBucketCoveringIndexes
{
    /// <summary>The rung that adds the indexes.</summary>
    public const int Version = 353;

    /// <summary>The rung's text.</summary>
    public static readonly string MigrationSql = TimescaleSupport.CreateQueryStatsIoHashBucketCoveringIndexesSql;
}
