/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V353 (#11206): the covering index <c>(server_id, query_hash, bucket DESC) INCLUDE (database_name, worker_time_sum)</c> on the io hourly
/// and daily materializations, for the plan_risk two-pass rank, which otherwise reads every uncompressed chunk's heap rows.
/// <para>Runs <see cref="TimescaleSupport.CreateQueryStatsIoHashBucketCoveringIndexesSql"/>, with V284's lock timeout, never CONCURRENTLY. A store without
/// TimescaleDB or with the view not built is left alone, and the ensure sweep builds the indexes after creating each view.
/// <c>ix_query_stats_io_hourly_hash_cov</c> stays for the fleet summary. No older build's reads change, so rollback needs no step.</para>
/// </summary>
public static class IoHashBucketCoveringIndexes
{
    /// <summary>The rung that adds the indexes.</summary>
    public const int Version = 353;

    /// <summary>The rung's text.</summary>
    public static readonly string MigrationSql = TimescaleSupport.CreateQueryStatsIoHashBucketCoveringIndexesSql;
}
