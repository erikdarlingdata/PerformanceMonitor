/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V348 (#11050): <c>idx_query_stats_spills</c>, <c>(server_id, query_hash, collection_time) INCLUDE (delta_spills, delta_execution_count)
/// WHERE delta_spills &gt; 0 AND delta_execution_count &gt; 0</c> on <c>collect.query_stats</c>. The plan_risk spills read
/// (<see cref="DarlingHeadroomReader.PlanRiskSpillsSql"/>) keeps only the ranked hashes' rows that spilled. Without it the read uses
/// <c>idx_query_stats_server_hash_time</c> and fetches every heap row of those hashes to test <c>delta_spills</c>.
/// <para>Plain <c>CREATE INDEX IF NOT EXISTS</c> (V280's and V293's shape) because <c>MigrateAsync</c> runs the rung in one transaction,
/// where neither <c>CONCURRENTLY</c> nor <c>timescaledb.transaction_per_chunk</c> can run. It is valid on a hypertable and a plain table.
/// On a hypertable the build is one per chunk and a compressed chunk's index is an empty shell. On a plain table the build reads the
/// whole heap in one statement, so the rung runs under <see cref="PgMigrations.V348CommandTimeoutSeconds"/>. The build holds SHARE,
/// which blocks the collector's inserts and not reads, under the lock timeout of V280
/// (<see cref="PgMigrations.MigrationCommandTimeoutSeconds"/> less 20 s).</para>
/// <para>Additive: an older build never reads the index, so a rollback needs no step. <c>DROP INDEX IF EXISTS
/// collect.idx_query_stats_spills</c> alone leaves the store half at V348: the 348 row in <c>darling_schema_version</c> stays so the
/// ladder never rebuilds it, and a V348 Viewer's store schema probe, which looks for this index, reads the store as V347 and refuses to
/// connect. On a store at V348, delete that row (<c>DELETE FROM darling_schema_version WHERE version = 348</c>) so the next start runs
/// the rung. On a store at V349 or later, rebuild the index by hand with <see cref="CreateSql"/> before a V348 or later Viewer connects.</para>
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
