/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V382 (#12134): the instance-wide capacity gauges the collector read and did not keep. Four nullable columns on
/// <c>collect.pg_database_stats</c>: the shared lock table entries in use, the background worker slots in use, the prepared
/// transactions and the age in seconds of the oldest. They sit on the <c>datname IS NULL</c> row of a capture, so a capture
/// adds four values and not four per database. No new table, no new hypertable, no new retention entry. Nullable, no default
/// and no backfill: NULL is what a row written before the rung, a row of a database, or a count the login could not make
/// holds. A nullable ADD COLUMN with no default is catalog-only on a compressed hypertable. An older build never names the
/// columns and its COPY lists the older ones, so a rollback reads nothing differently.
/// </summary>
public static class PgCapacityGaugeColumns
{
    /// <summary>The store schema version that has these columns.</summary>
    public const int Version = 382;

    /// <summary>The column the probe looks for: the last one the rung adds.</summary>
    public const string SentinelColumn = "oldest_prepared_xact_seconds";

    /// <summary>The rung's script: catalog-only column additions.</summary>
    public const string MigrationSql = """
/* V382 (#12134): instance-wide capacity gauges on the shared-objects row of pg_database_stats. */
ALTER TABLE collect.pg_database_stats
    ADD COLUMN IF NOT EXISTS lock_table_entries integer,
    ADD COLUMN IF NOT EXISTS background_worker_count integer,
    ADD COLUMN IF NOT EXISTS prepared_xact_count integer,
    ADD COLUMN IF NOT EXISTS oldest_prepared_xact_seconds bigint;
""";
}
