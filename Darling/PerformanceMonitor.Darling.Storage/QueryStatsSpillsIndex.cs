/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V348 (#11050): partial index <c>idx_query_stats_spills</c> for <see cref="DarlingHeadroomReader.PlanRiskSpillsSql"/>,
/// which would otherwise fetch every heap row of the ranked hashes.
/// <para>Plain <c>CREATE INDEX IF NOT EXISTS</c>: <c>MigrateAsync</c> runs the rung in one transaction, which bars
/// <c>CONCURRENTLY</c>. The build holds SHARE (blocks inserts, not reads) under V280's lock timeout. A plain table is read in
/// one statement, hence <see cref="PgMigrations.V348CommandTimeoutSeconds"/>.</para>
/// <para>Rollback needs no step. But after a manual <c>DROP INDEX</c> the store stays at V348 and a V348 Viewer's schema probe
/// reads it as V347 and refuses to connect. At V348, <c>DELETE FROM darling_schema_version WHERE version = 348</c> so the next
/// start rebuilds it. At V349 or later, rebuild by hand with <see cref="CreateSql"/> first.</para>
/// </summary>
public static class QueryStatsSpillsIndex
{
    /// <summary>The rung that builds the index.</summary>
    public const int Version = 348;

    /// <summary>The index name.</summary>
    public const string IndexName = "idx_query_stats_spills";

    /// <summary>The index definition, the one place it is written.</summary>
    public const string CreateSql = @"
CREATE INDEX IF NOT EXISTS idx_query_stats_spills
    ON collect.query_stats (server_id, query_hash, collection_time)
    INCLUDE (delta_spills, delta_execution_count)
    WHERE delta_spills > 0
    AND   delta_execution_count > 0;";

    /// <summary>The rung: the lock timeout, then the build.</summary>
    public static readonly string MigrationSql =
        "SET LOCAL lock_timeout = '" + (PgMigrations.MigrationCommandTimeoutSeconds - 20) + "s';\n" + CreateSql;
}
