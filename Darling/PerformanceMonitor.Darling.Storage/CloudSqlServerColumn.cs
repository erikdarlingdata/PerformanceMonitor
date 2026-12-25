/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V411 (#13192): <c>collect.servers.is_cloud_sql</c>, whether the target is Google Cloud SQL for SQL Server, as probed at the last
/// connect. NULL makes no claim (a PostgreSQL target, or no connect since the column was added).
/// </summary>
public static class CloudSqlServerColumn
{
    /// <summary>The store schema version that has this column.</summary>
    public const int Version = 411;

    /// <summary>The rung's script: one catalog-only column.</summary>
    public const string MigrationSql = """
ALTER TABLE collect.servers
    ADD COLUMN IF NOT EXISTS is_cloud_sql boolean;
""";
}
