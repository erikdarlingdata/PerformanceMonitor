/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>
/// Explains Azure SQL Database's "permission was denied on object 'server', database 'master'" for a server-scoped DMV (#1631).
///
/// <para>It is not a missing grant: it cannot be granted at the server there. <c>VIEW DATABASE STATE</c> is enough except on Basic, S0, S1
/// and
/// elastic pool databases, where only the server admin, the Entra admin or a <c>##MS_ServerStateReader##</c> login can read these
/// DMVs.</para>
///
/// <para>Error 262 (#2512) names a database, so the message is read too: only tempdb gets a hint (there is no grant to issue there). In a
/// user
/// database there is one and the raw error says what it is.</para>
///
/// <para>The hint is appended to the stored error, so the raw number and text stay searchable (#1591, #1679).</para>
/// </summary>
public static class AzureDmvPermissionHint
{
    /// <summary>
    /// The suffix for <paramref name="sqlErrorNumber"/>, or empty. Empty off Azure SQL Database, where 300 or 262 really is a missing
    /// GRANT.
    /// </summary>
    /// <param name="sqlErrorNumber">The SQL Server error number.</param>
    /// <param name="isAzureSqlDb">Whether the target is Azure SQL Database.</param>
    /// <param name="errorMessage">The driver's message. Only 262 reads it, for the database; without it that arm is silent.</param>
    public static string For(int sqlErrorNumber, bool isAzureSqlDb, string? errorMessage = null)
    {
        if (!isAzureSqlDb)
        {
            return string.Empty;
        }

        return sqlErrorNumber switch
        {
            300 => ServerScopedHint,
            262 => NamesTempDb(errorMessage) ? TempDbScopedHint : string.Empty,
            _ => string.Empty,
        };
    }

    /// <summary>
    /// Whether a 262 message names tempdb as the database that denied it. Matched on the quoted identifier, which error 262's
    /// format string interpolates ("... permission denied in database '%.*ls'"). tempdb is a reserved name, so a database
    /// containing "tempdb" cannot produce <c>'tempdb'</c> there, whereas the bare word would match
    /// <c>reporting_tempdb_stage</c>. Case-insensitive because the quoted name follows the server's collation.
    /// </summary>
    private static bool NamesTempDb(string? errorMessage)
        => errorMessage is not null
        && errorMessage.Contains("'tempdb'", StringComparison.OrdinalIgnoreCase);

    private const string ServerScopedHint =
        " On Azure SQL Database this is a SERVICE OBJECTIVE limit, not a missing grant: "
        + "VIEW SERVER STATE / VIEW SERVER PERFORMANCE STATE cannot be granted at the server there. "
        + "VIEW DATABASE STATE covers this DMV on every service objective EXCEPT Basic, S0, S1, and "
        + "any database in an elastic pool, where reading it requires the server admin, the Entra "
        + "admin, or a login in the ##MS_ServerStateReader## server role. If this database is pooled "
        + "or Basic/S0/S1, add the monitoring login to ##MS_ServerStateReader## from the master "
        + "database; otherwise GRANT VIEW DATABASE STATE in this database. Other collectors are "
        + "unaffected and keep running.";

    private const string TempDbScopedHint =
        " This denial names TEMPDB, and on Azure SQL Database there is no grant to issue there: "
        + "tempdb permissions are not persistable, and in an elastic pool the database is not the "
        + "permission boundary. Reach tempdb's space DMVs through server-level state access instead: "
        + "the server admin, the Microsoft Entra admin, or a login added to the "
        + "##MS_ServerStateReader## server role from the master database. A contained database user, "
        + "which is the setup the docs describe, cannot be put in that role and cannot be granted this at "
        + "all, so reading tempdb needs a separate server login in ##MS_ServerStateReader## (create it in "
        + "master and map it into this database). Only the collectors that read "
        + "tempdb are affected; everything else keeps running.";
}
