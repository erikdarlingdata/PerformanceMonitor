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
/// #11583: whether the store can serve the procedure name catalog read: the name index is present and both catalog tables
/// exist. The compose runner asks once per panel run and passes the answer to the compiler
/// (<c>ComposeRunContext.ProcedureNameCatalogReady</c>), so the compiler never opens a connection.
/// </summary>
public static class ProcedureNameCatalogReadiness
{
    /// <summary>One boolean: both catalog tables resolve. <c>to_regclass</c> answers NULL, never an error, for a table the store lacks.</summary>
    public const string TablesPresentSql =
        "SELECT to_regclass('" + PgSchemaGenerator.CollectSchema + ".procedure_name_catalog') IS NOT NULL "
        + "AND to_regclass('" + PgSchemaGenerator.CollectSchema + ".procedure_name_catalog_coverage') IS NOT NULL";

    /// <summary>
    /// True when <see cref="ProcedureStatsNameIndex"/> is present and both catalog tables exist. A failed probe answers false.
    /// Asked afresh each call, because a rollback that drops the tables must not leave a remembered true.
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
