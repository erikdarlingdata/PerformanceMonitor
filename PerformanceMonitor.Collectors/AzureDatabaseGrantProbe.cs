/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Data.Common;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #10202: the grant a per-database Azure SQL Database read needs to SEE anything, as a runtime precondition.
///
/// <para><b>The silent shape.</b> Azure SQL Database has no server-level grants, so the monitoring login's user in each database
/// needs its own. Metadata visibility then filters <c>sys.objects</c>, <c>sys.indexes</c>, <c>sys.tables</c> and the other catalog
/// views down to what that user holds some permission on: without <c>VIEW DEFINITION</c> a join of a DMV to <c>sys.objects</c> returns
/// no rows and no error, and the run recorded SUCCESS with 0 rows, which every read then answered as <c>empty</c> ("nothing to
/// find"). The DMVs' own grant (VIEW DATABASE STATE) is not the silent one: a login without it is refused with a permission error
/// that already records PERMISSIONS.</para>
///
/// <para><b>The pattern.</b> A collector appends <see cref="ProbeSql"/> to its Azure per-database batch, so the answer comes back
/// as a trailing result set on the same connection (no second round trip), and calls <see cref="ThrowIfCatalogHiddenAsync"/> after it
/// has read its rows. The exception is the database's failure: the per-database loop in each host counts that database as failed and
/// keeps the rows the other databases returned, naming the failed databases in the run's note, and when every database lacks the
/// grant it rethrows the first so the run records <c>PERMISSIONS</c> (<see cref="CollectorRuntimePrecondition.DegradedStatus"/>),
/// with this message as the stored sentence the reads quote. A database that returned rows is left alone: some rows is not the
/// silent-empty shape, and discarding data that was flowing is not the fix.</para>
/// </summary>
public static class AzureDatabaseGrantProbe
{
    /// <summary>
    /// The trailing statement: whether the connected user holds VIEW DEFINITION in this database, the user's name and the
    /// database's name. NULL from <c>HAS_PERMS_BY_NAME</c> (an invalid check) is read as present: the probe never invents a fault.
    /// </summary>
    public const string ProbeSql = @"
SELECT
    has_view_definition = CAST(HAS_PERMS_BY_NAME(NULL, N'DATABASE', N'VIEW DEFINITION') AS int),
    database_user = USER_NAME(),
    database_name = DB_NAME();";

    /// <summary>
    /// Reads the trailing probe when the collector's own read returned no rows, and throws
    /// <see cref="AzureDatabaseGrantMissingException"/> when the grant is absent. Returns without reading anything when rows came back.
    /// </summary>
    public static async Task ThrowIfCatalogHiddenAsync(DbDataReader reader, int rowsRead, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(reader);

        if (rowsRead > 0
            || !await reader.NextResultAsync(cancellationToken)
            || !await reader.ReadAsync(cancellationToken)
            || reader.IsDBNull(0)
            || Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture) != 0)
        {
            return;
        }

        throw new AzureDatabaseGrantMissingException(
            reader.IsDBNull(2) ? string.Empty : reader.GetString(2),
            reader.IsDBNull(1) ? string.Empty : reader.GetString(1));
    }
}

/// <summary>
/// A per-database Azure SQL Database read came back empty because the monitoring user lacks <c>VIEW DEFINITION</c> there (#10202).
/// The message is the sentence stored on the run and quoted by the reads: it names the database and the exact statement to run in it.
/// </summary>
public sealed class AzureDatabaseGrantMissingException : Exception
{
    public AzureDatabaseGrantMissingException(string databaseName, string databaseUser)
        : base(BuildMessage(databaseName, databaseUser))
    {
        DatabaseName = databaseName;
    }

    /// <summary>The database whose catalog views came back hidden.</summary>
    public string DatabaseName { get; }

    private static string BuildMessage(string databaseName, string databaseUser)
    {
        var user = string.IsNullOrEmpty(databaseUser) ? "your monitoring user" : "[" + databaseUser.Replace("]", "]]", StringComparison.Ordinal) + "]";
        var database = string.IsNullOrEmpty(databaseName) ? "this database" : "database [" + databaseName.Replace("]", "]]", StringComparison.Ordinal) + "]";
        return $"The monitoring user has no VIEW DEFINITION in {database}, so its catalog views (sys.objects, sys.indexes and the rest) "
             + "show it no user objects and the read came back empty. Azure SQL Database has no server-level grants, so each database needs its own. "
             + $"Run in {database}: GRANT VIEW DEFINITION TO {user};";
    }
}
