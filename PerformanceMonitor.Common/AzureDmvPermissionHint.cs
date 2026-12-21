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
/// Turns the bare "permission was denied on object 'server', database 'master'" that Azure SQL Database returns for a
/// server-scoped DMV into an answer to the question it provokes (#1631): "does this really need master?"
///
/// <para>It does not. The permission is not grantable at the server on Azure SQL Database, so the message's mention of
/// <c>master</c> reads as a missing GRANT when it is a statement about service objective. MS Learn documents
/// <c>VIEW DATABASE STATE</c> as sufficient for these DMVs on every Azure SQL Database service objective except Basic, S0,
/// S1, and any database in an elastic pool. On those, only the server admin, the Microsoft Entra admin, or a login in
/// <c>##MS_ServerStateReader##</c> can read them, however many database grants a contained user has.</para>
///
/// <para>Error 262 (#2512) is the database-scoped twin: "VIEW DATABASE PERFORMANCE STATE permission denied in database
/// 'tempdb'". People look for a GRANT to issue in tempdb, and on Azure SQL Database there is none. This is the sentence a
/// login that cannot reach the DMVs gets, beside the PERMISSIONS classification that keeps it out of the error counts.</para>
///
/// <para>262 needs the message, not just the number. 300 is server-scoped, so on Azure SQL Database it is always the
/// service objective. 262 names a database, and the advice differs: in tempdb there is no grant to issue, while in a user
/// database there is one and the raw error says what it is. Keying on the number alone would append tempdb guidance to a
/// denial in a user database. So this arm reads the database name from the message, and says nothing when it is not tempdb
/// or no message was supplied.</para>
///
/// <para>Appended to the stored error rather than replacing it, so the raw SQL error number and text stay searchable and
/// the explanation shows wherever the error already displays (#1591, #1679).</para>
/// </summary>
public static class AzureDmvPermissionHint
{
    /// <summary>
    /// The explanatory suffix for <paramref name="sqlErrorNumber"/>, or an empty string when none applies. Empty for every
    /// non-Azure target, so an on-prem 300 or 262 (a missing GRANT, which is the fix there) keeps reading as one.
    /// </summary>
    /// <param name="sqlErrorNumber">The SQL Server error number.</param>
    /// <param name="isAzureSqlDb">Whether the target is Azure SQL Database.</param>
    /// <param name="errorMessage">
    /// The driver's message text. Only 262 reads it, to learn which database was denied. Omit it and the 262 arm stays silent.
    /// </param>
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
