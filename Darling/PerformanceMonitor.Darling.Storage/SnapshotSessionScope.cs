/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// What a session id of <c>query_snapshots</c> is unique in (#13661). On Azure SQL Database each database numbers its own sessions,
/// so two rows of one capture can carry one session id, and a blocker is always in its victim's database. Everywhere else a
/// session id is unique in the capture, and a blocker can run in another database than its victim.
/// </summary>
public static class SnapshotSessionScope
{
    /// <summary>
    /// The SQL value two rows of one capture share when their session ids are comparable: the database name on Azure SQL Database, an
    /// empty text elsewhere. $1 is the server_id. <paramref name="qualifier"/> is the row's alias with its dot, or empty.
    /// </summary>
    public static string Of(string qualifier) =>
        $"(CASE WHEN (SELECT s.sql_engine_edition FROM servers AS s WHERE s.server_id = $1) = 5 THEN COALESCE({qualifier}database_name, '') ELSE '' END)";

    /// <summary>
    /// <see cref="Of"/> for a read over many servers, or one whose $1 is not the server_id: the row's own <c>server_id</c> decides.
    /// The list of Azure SQL Databases is read once per statement, not once per row.
    /// </summary>
    public static string OfRow(string qualifier) => $"{Head}{qualifier}{Middle}{qualifier}{Tail}";

    /// <summary><see cref="OfRow"/> with no alias, for a constant SQL text.</summary>
    public const string OfRowUnqualified = Head + Middle + Tail;

    /// <summary><see cref="OfRow"/> for the alias <c>v</c>, for a constant SQL text.</summary>
    public const string OfRowV = Head + "v." + Middle + "v." + Tail;

    /// <summary>True when the server in $1 is an Azure SQL Database. It names no column of the read, so the planner tests it once and can skip a scan.</summary>
    public const string IsPerDatabaseServer = "EXISTS (SELECT 1 FROM servers AS s WHERE s.server_id = $1 AND s.sql_engine_edition = 5)";

    private const string Head = "(CASE WHEN ";
    private const string Middle = "server_id = ANY (ARRAY(SELECT s.server_id FROM servers AS s WHERE s.sql_engine_edition = 5)) THEN COALESCE(";
    private const string Tail = "database_name, '') ELSE '' END)";
}
