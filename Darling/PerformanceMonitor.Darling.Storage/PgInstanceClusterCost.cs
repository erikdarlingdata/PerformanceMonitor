/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V404: <c>collect.pg_instance_cluster</c> gains the instance class, storage type and Serverless v2 capacity range the Aurora and
/// RDS cost checks read, nullable, no default and no backfill, a catalog-only change. NULL means unknown, never "standard".
/// A rollback reads nothing differently.
/// </summary>
public static class PgInstanceClusterCost
{
    /// <summary>The store schema version that has these columns.</summary>
    public const int Version = 404;

    /// <summary>The rung's script. A store that created the table from this build's text already has the columns.</summary>
    public const string MigrationSql = """
/* V404: what the Aurora and RDS cost checks need. NULL means unknown, never "standard". */
ALTER TABLE collect.pg_instance_cluster
    ADD COLUMN IF NOT EXISTS instance_class text,
    ADD COLUMN IF NOT EXISTS storage_type text,
    ADD COLUMN IF NOT EXISTS min_acu double precision,
    ADD COLUMN IF NOT EXISTS max_acu double precision;
COMMENT ON COLUMN collect.pg_instance_cluster.instance_class IS 'AWS instance class. NULL means unknown.';
COMMENT ON COLUMN collect.pg_instance_cluster.storage_type IS 'AWS storage type. NULL means unknown, never standard.';
COMMENT ON COLUMN collect.pg_instance_cluster.min_acu IS 'Serverless v2 minimum ACUs. NULL means unknown or not Serverless v2.';
COMMENT ON COLUMN collect.pg_instance_cluster.max_acu IS 'Serverless v2 maximum ACUs. NULL means unknown or not Serverless v2.';
""";
}
