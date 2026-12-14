/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #11583: whether the store behind a data source can serve the procedure name catalog read: the name index is present and both
/// catalog tables exist. The compose runner asks this once per panel run that could use the catalog and passes the answer to the
/// compiler (<c>ComposeRunContext.ProcedureNameCatalogReady</c>), so the compiler never opens a connection. A false answer
/// compiles the statement dev compiles.
/// </summary>
public static class ProcedureNameCatalogReadiness
{
    /// <summary>One boolean: both catalog tables resolve. <c>to_regclass</c> answers NULL, never an error, for a table the store lacks.</summary>
    public const string TablesPresentSql =
        "SELECT to_regclass('" + PgSchemaGenerator.CollectSchema + ".procedure_name_catalog') IS NOT NULL "
        + "AND to_regclass('" + PgSchemaGenerator.CollectSchema + ".procedure_name_catalog_coverage') IS NOT NULL";

    /// <summary>
    /// True when <see cref="ProcedureStatsNameIndex"/> is present and both catalog tables exist. A probe that fails answers false, which
    /// is the read that needs neither. Asked afresh each call: two tables are one catalog lookup, and a rollback that drops them must
    /// not leave a remembered true behind.
    /// </summary>
    public static async ValueTask<bool> IsReadyAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        if (!await ProcedureStatsNameIndex.IsPresentAsync(postgres, cancellationToken))
        {
            return false;
        }

        try
        {
            await using var command = postgres.CreateCommand(TablesPresentSql);
            command.CommandTimeout = ProcedureStatsNameIndex.ProbeTimeoutSeconds;
            return await command.ExecuteScalarAsync(cancellationToken) is true;
        }
        catch (NpgsqlException) when (!cancellationToken.IsCancellationRequested)
        {
            return false;
        }
    }
}
