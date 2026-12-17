/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V366 (#12021): <c>collect.servers.is_in_recovery</c>, the PostgreSQL read replica fact the connector probes with <c>pg_is_in_recovery()</c>. Four
/// collectors do not run on a server in recovery (<c>AppliesTo =&gt; !IsInRecovery</c>), and the store held no sign of the role, so the readiness read
/// counted them as waiting on a reader for ever. Nullable, no default and no backfill: NULL means no connect has reported the role yet, and the
/// collectors stay due. Only <c>true</c> takes them out. The registry upsert writes it on every probe of a PostgreSQL target, so a failover moves it
/// by itself. An older build ignores the column, so a rollback reads nothing differently.
/// </summary>
public static class ServersIsInRecovery
{
    /// <summary>The store schema version that has <see cref="ColumnName"/>.</summary>
    public const int Version = 366;

    public const string ColumnName = "is_in_recovery";

    /// <summary>The rung's script: one nullable column on the registry, a catalog change only.</summary>
    public const string MigrationSql = """
/* V366 (#12021): the probed PostgreSQL role, true on a read replica. NULL until a connect reports it. */
ALTER TABLE collect.servers
    ADD COLUMN IF NOT EXISTS is_in_recovery boolean;
""";
}
