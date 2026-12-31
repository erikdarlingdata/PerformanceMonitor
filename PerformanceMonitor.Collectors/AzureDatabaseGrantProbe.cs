/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #10202: the grant a per-database Azure SQL Database read needs, as a runtime precondition.
///
/// <para>Azure SQL Database has no server-level GRANT, so each database user needs VIEW DEFINITION, granted there or
/// through <c>##MS_DefinitionReader##</c> (learn.microsoft.com/azure/azure-sql/database/security-server-roles).
/// Without it metadata visibility empties the catalog views, so a DMV join returns no rows and no error, and the run
/// records SUCCESS. A missing VIEW DATABASE STATE errors instead and records PERMISSIONS.</para>
///
/// <para>A collector appends <see cref="ProbeSql"/> to its Azure per-database batch and calls
/// <see cref="ThrowIfCatalogHiddenAsync"/> after reading rows. Each host counts that database as failed, keeps the
/// others' rows and names the failed ones in the run note. When every user database lacks the grant it rethrows so the run
/// records <c>PERMISSIONS</c> (<see cref="CollectorRuntimePrecondition.DegradedStatus"/>). A database that returned
/// rows is left alone.</para>
///
/// <para>master holds no user objects, so its missing grant says nothing: <see cref="AzureGrantFanout"/> keeps it out
/// of both the failed and attempted counts, for both hosts.</para>
/// </summary>
public static class AzureDatabaseGrantProbe
{
    /// <summary>
    /// The trailing statement: whether the connected user holds VIEW DEFINITION in this database, the user's name, the
    /// database's name and the login's name (the principal a server role takes as a member). NULL from <c>HAS_PERMS_BY_NAME</c> (an invalid check) is read as present: the probe never invents a fault.
    /// </summary>
    public const string ProbeSql = @"
SELECT
    has_view_definition = CAST(HAS_PERMS_BY_NAME(NULL, N'DATABASE', N'VIEW DEFINITION') AS int),
    database_user = USER_NAME(),
    database_name = DB_NAME(),
    login_name = SUSER_SNAME();";

    /// <summary>
    /// <see cref="ProbeSql"/> plus the optional second grant the object_dependencies read can use (#10202): SELECT on <c>sys.sql_expression_dependencies</c>,
    /// which only db_owner holds by default. Microsoft documents both grants for that view.
    /// </summary>
    public const string DependenciesProbeSql = @"
SELECT
    has_view_definition = CAST(HAS_PERMS_BY_NAME(NULL, N'DATABASE', N'VIEW DEFINITION') AS int),
    database_user = USER_NAME(),
    database_name = DB_NAME(),
    login_name = SUSER_SNAME(),
    has_select = CAST(ISNULL(HAS_PERMS_BY_NAME(N'sys.sql_expression_dependencies', N'OBJECT', N'SELECT'), 0) AS int);";

    /// <summary>
    /// Reads <see cref="DependenciesProbeSql"/>, which the dependencies batch puts FIRST (its body ends early when SELECT is
    /// missing), and leaves the reader on the batch's row set. Returns the failure to throw when the read has no rows and the
    /// user lacks VIEW DEFINITION. SELECT on the view is optional (docs/permissions.md): missing alone returns null, and beside
    /// VIEW DEFINITION the message only mentions it.
    /// </summary>
    public static async Task<AzureDatabaseGrantMissingException?> ReadDependenciesProbeAsync(DbDataReader reader, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(reader);

        AzureDatabaseGrantMissingException? failure = null;
        if (await reader.ReadAsync(cancellationToken))
        {
            var noView = !reader.IsDBNull(0) && Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture) == 0;
            var noSelect = !reader.IsDBNull(4) && Convert.ToInt32(reader.GetValue(4), CultureInfo.InvariantCulture) == 0;
            if (noView)
            {
                failure = new AzureDatabaseGrantMissingException(
                    reader.IsDBNull(2) ? string.Empty : reader.GetString(2),
                    reader.IsDBNull(1) ? string.Empty : reader.GetString(1),
                    reader.IsDBNull(3) ? string.Empty : reader.GetString(3),
                    dependenciesSelectMissing: noSelect);
            }
        }

        await reader.NextResultAsync(cancellationToken);
        return failure;
    }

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
            reader.IsDBNull(1) ? string.Empty : reader.GetString(1),
            reader.IsDBNull(3) ? string.Empty : reader.GetString(3));
    }
}

/// <summary>
/// A per-database Azure SQL Database read came back empty because the monitoring user lacks <c>VIEW DEFINITION</c> there (#10202).
/// The message is the sentence the run stores and the reads quote: the database and the two fixes. The server role fix is prose because the statement filter names server DDL (#13371).
/// </summary>
public sealed class AzureDatabaseGrantMissingException : Exception
{
    public AzureDatabaseGrantMissingException(string databaseName, string databaseUser, string loginName = "", bool dependenciesSelectMissing = false)
        : base(BuildMessage(databaseName, databaseUser, loginName, dependenciesSelectMissing))
    {
        DatabaseName = databaseName;
    }

    /// <summary>The database whose catalog views came back hidden.</summary>
    public string DatabaseName { get; }

    private static string BuildMessage(string databaseName, string databaseUser, string loginName, bool dependenciesSelectMissing)
    {
        var user = string.IsNullOrEmpty(databaseUser) ? "your monitoring user" : "[" + databaseUser.Replace("]", "]]", StringComparison.Ordinal) + "]";
        var database = string.IsNullOrEmpty(databaseName) ? "this database" : "database [" + databaseName.Replace("]", "]]", StringComparison.Ordinal) + "]";
        var message = $"The monitoring user has no VIEW DEFINITION in {database}, so its catalog views (sys.objects, sys.indexes and the rest) "
                    + "show it no user objects and the read came back empty. Azure SQL Database has no server-level GRANT, so there are two fixes. "
                    + $"Either run in {database}: GRANT VIEW DEFINITION TO {user};";
        if (!string.IsNullOrEmpty(loginName))
        {
            /* A contained user has no login, so there is no role member to name: the grant is its only fix. */
            message += " Or, once in master on the logical server, add the login ["
                     + loginName.Replace("]", "]]", StringComparison.Ordinal)
                     + "] as a member of the server role ##MS_DefinitionReader##, which gives VIEW DEFINITION in every database where that login has a user (it can take up to 5 minutes to apply).";
        }

        return dependenciesSelectMissing ? message + " " + DependenciesSelectMessage(database, user) : message;
    }

    private static string DependenciesSelectMessage(string database, string user) =>
        $"The optional grant SELECT on sys.sql_expression_dependencies is missing in {database} too (only db_owner has it by default and VIEW DEFINITION does not include it), "
        + $"so object_dependencies would store no rows there even with VIEW DEFINITION. To enable it, run in {database}: GRANT SELECT ON sys.sql_expression_dependencies TO {user};";
}

/// <summary>
/// The per-database loop's grant accounting, shared by both hosts (#10202). The loop skips master's missing grant
/// (<see cref="IsMastersMissingGrant"/>), and <see cref="RunFailure"/> gives the failure for a run that read no user database
/// even when master answered, because master's empty answer is no evidence about the user databases.
/// </summary>
/// <param name="errorNumbersOf">Reads the SQL error numbers off an exception. Each app supplies it: no SqlClient here.</param>
public sealed class AzureGrantFanout(Func<Exception, IEnumerable<int>> errorNumbersOf)
{
    private int _userAttempted;
    private int _userFailed;
    private int _userLackingGrant;
    private Exception? _lostConnection;
    private AzureDatabaseGrantMissingException? _firstUserFailure;

    /// <summary>True for the grant failure of master: not a failed database and not an attempt (it holds no user objects to hide).</summary>
    public static bool IsMastersMissingGrant(string databaseName, Exception failure) =>
        failure is AzureDatabaseGrantMissingException && AzureSweepScope.IsMaster(databaseName);

    /// <summary>Records that a database is about to be read.</summary>
    public void Attempted(string databaseName)
    {
        if (!AzureSweepScope.IsMaster(databaseName))
        {
            _userAttempted++;
        }
    }

    /// <summary>Records a database whose read failed, for any reason (#14214).</summary>
    public void Failed(string databaseName, Exception failure)
    {
        if (_lostConnection is null && errorNumbersOf(failure).Any(SqlErrorClassification.IsConnectionLost))
        {
            _lostConnection = failure;
        }

        if (AzureSweepScope.IsMaster(databaseName))
        {
            return;
        }

        _userFailed++;
        if (failure is AzureDatabaseGrantMissingException grant)
        {
            _userLackingGrant++;
            _firstUserFailure ??= grant;
        }
    }

    /// <summary>
    /// What ends a run that read no user database when at least one lacked the grant, else null: a lost connection of any database,
    /// which the host must see to reconnect, or the first missing grant. A pass its budget stopped did not ask every database
    /// (#13661), so there every user database it asked must have lacked the grant.
    /// </summary>
    public Exception? RunFailure(bool passStopped) =>
        _firstUserFailure is not null && (passStopped ? _userLackingGrant : _userFailed) == _userAttempted
            ? _lostConnection ?? _firstUserFailure
            : null;
}
