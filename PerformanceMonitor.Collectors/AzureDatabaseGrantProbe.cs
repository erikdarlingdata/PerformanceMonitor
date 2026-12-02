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
/// <para><b>The silent shape.</b> Azure SQL Database has no server-level GRANT, so the monitoring login's user in each database
/// needs VIEW DEFINITION, either granted in that database or inherited from the fixed server role <c>##MS_DefinitionReader##</c>
/// (Microsoft: its members "can read all catalog views that are covered by VIEW ANY DEFINITION, respectively VIEW DEFINITION on any
/// database on which the member of this role has a user account", from learn.microsoft.com/azure/azure-sql/database/security-server-roles).
/// Metadata visibility then filters <c>sys.objects</c>, <c>sys.indexes</c>, <c>sys.tables</c> and the other catalog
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
///
/// <para><b>master.</b> A logical server lists master beside its user databases, and master holds no user objects there, so
/// a grant missing in master says nothing about the monitored data. <see cref="AzureGrantFanout"/> is the one place both
/// hosts keep that rule: master's missing grant is not a failed database and is not counted as an attempt, and the run
/// is all-failed when every USER database lacks the grant, whatever master answered.</para>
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
    /// <see cref="ProbeSql"/> plus the second grant the object_dependencies read needs (#10202): SELECT on <c>sys.sql_expression_dependencies</c>,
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
    /// Reads <see cref="DependenciesProbeSql"/>, which the dependencies batch puts FIRST (its body ends early when SELECT is missing, so a trailing
    /// probe would never run), and leaves the reader on the batch's row set. Returns the failure to throw when the read then comes back with no rows:
    /// the user lacks VIEW DEFINITION (the catalog is hidden, with no error) or SELECT on the view (the read's gate shipped nothing). Its message
    /// names each missing grant. Null when both are held.
    /// </summary>
    public static async Task<AzureDatabaseGrantMissingException?> ReadDependenciesProbeAsync(DbDataReader reader, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(reader);

        AzureDatabaseGrantMissingException? failure = null;
        if (await reader.ReadAsync(cancellationToken))
        {
            var noView = !reader.IsDBNull(0) && Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture) == 0;
            var noSelect = !reader.IsDBNull(4) && Convert.ToInt32(reader.GetValue(4), CultureInfo.InvariantCulture) == 0;
            if (noView || noSelect)
            {
                failure = new AzureDatabaseGrantMissingException(
                    reader.IsDBNull(2) ? string.Empty : reader.GetString(2),
                    reader.IsDBNull(1) ? string.Empty : reader.GetString(1),
                    reader.IsDBNull(3) ? string.Empty : reader.GetString(3),
                    viewDefinitionMissing: noView,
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
/// The message is the sentence stored on the run and quoted by the reads: it names the database and the two statements that fix it,
/// the grant in that database and the one-statement fix per logical server (run in master).
/// </summary>
public sealed class AzureDatabaseGrantMissingException : Exception
{
    public AzureDatabaseGrantMissingException(string databaseName, string databaseUser, string loginName = "", bool viewDefinitionMissing = true, bool dependenciesSelectMissing = false)
        : base(BuildMessage(databaseName, databaseUser, loginName, viewDefinitionMissing, dependenciesSelectMissing))
    {
        DatabaseName = databaseName;
    }

    /// <summary>The database whose catalog views came back hidden.</summary>
    public string DatabaseName { get; }

    private static string BuildMessage(string databaseName, string databaseUser, string loginName, bool viewDefinitionMissing, bool dependenciesSelectMissing)
    {
        var user = string.IsNullOrEmpty(databaseUser) ? "your monitoring user" : "[" + databaseUser.Replace("]", "]]", StringComparison.Ordinal) + "]";
        var database = string.IsNullOrEmpty(databaseName) ? "this database" : "database [" + databaseName.Replace("]", "]]", StringComparison.Ordinal) + "]";
        if (!viewDefinitionMissing)
        {
            return DependenciesSelectMessage(database, user);
        }

        var message = $"The monitoring user has no VIEW DEFINITION in {database}, so its catalog views (sys.objects, sys.indexes and the rest) "
                    + "show it no user objects and the read came back empty. Azure SQL Database has no server-level GRANT, so there are two fixes. "
                    + $"Either run in {database}: GRANT VIEW DEFINITION TO {user};";
        if (!string.IsNullOrEmpty(loginName))
        {
            /* A contained user has no login, so there is no role member to name: the grant is its only fix. */
            message += " Or run once in master on the logical server: ALTER SERVER ROLE ##MS_DefinitionReader## ADD MEMBER ["
                     + loginName.Replace("]", "]]", StringComparison.Ordinal)
                     + "]; which gives VIEW DEFINITION in every database where that login has a user (it can take up to 5 minutes to apply).";
        }

        return dependenciesSelectMissing ? message + " " + DependenciesSelectMessage(database, user) : message;
    }

    private static string DependenciesSelectMessage(string database, string user) =>
        $"Reading sys.sql_expression_dependencies in {database} needs SELECT on that view, which only db_owner has by default and VIEW DEFINITION does not include. "
        + $"Run in {database}: GRANT SELECT ON sys.sql_expression_dependencies TO {user};";
}

/// <summary>
/// The per-database loop's grant accounting, shared by both hosts (#10202). A collector that appends
/// <see cref="AzureDatabaseGrantProbe.ProbeSql"/> hands each database's outcome here: the loop skips master's missing grant
/// (see <see cref="IsMastersMissingGrant"/>) and counts every other database as it always did, and
/// <see cref="EveryUserDatabaseLacksGrant"/> gives the failure for an all-failed run even when master answered, because master's empty answer is
/// no evidence about the user databases.
/// </summary>
public sealed class AzureGrantFanout
{
    private int _userAttempted;
    private int _userLackingGrant;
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

    /// <summary>Records a failed database, so the all-lacking answer below knows how many failed for the grant.</summary>
    public void Failed(string databaseName, Exception failure)
    {
        if (failure is AzureDatabaseGrantMissingException grant && !AzureSweepScope.IsMaster(databaseName))
        {
            _userLackingGrant++;
            _firstUserFailure ??= grant;
        }
    }

    /// <summary>
    /// The first user database's grant failure when at least one user database was read and every one of them lacked the grant,
    /// else null. The run rethrows it when the ordinary all-failed check did not fire because master's read succeeded.
    /// </summary>
    public AzureDatabaseGrantMissingException? EveryUserDatabaseLacksGrant =>
        _userAttempted > 0 && _userLackingGrant == _userAttempted ? _firstUserFailure : null;
}
