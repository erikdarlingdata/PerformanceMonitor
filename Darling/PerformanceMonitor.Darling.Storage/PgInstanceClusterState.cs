/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V414 (#13239): <c>collect.pg_instance_cluster</c> gains the state and availability of an instance, as Google writes them. Nullable, no
/// default and no backfill, a catalog-only change. A rollback reads nothing differently.
/// </summary>
public static class PgInstanceClusterState
{
    /// <summary>The store schema version that has these columns.</summary>
    public const int Version = 414;

    /// <summary>The rung's script. A store that created the table from this build's text already has the columns.</summary>
    public const string MigrationSql = """
/* V414 (#13239): the state and availability of a Cloud SQL or AlloyDB instance. NULL means unknown. */
ALTER TABLE collect.pg_instance_cluster
    ADD COLUMN IF NOT EXISTS state text,
    ADD COLUMN IF NOT EXISTS availability text;
COMMENT ON COLUMN collect.pg_instance_cluster.state IS 'Google state of the instance. NULL means unknown.';
COMMENT ON COLUMN collect.pg_instance_cluster.availability IS 'Google availability type of the instance. NULL means unknown.';
COMMENT ON COLUMN collect.pg_instance_cluster.instance_class IS 'AWS instance class or Google machine size. NULL means unknown.';
COMMENT ON COLUMN collect.pg_instance_cluster.storage_type IS 'AWS storage type or Cloud SQL disk type. NULL means unknown, never standard.';
""";
}
