/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Refuses to count the sessions of an Azure SQL Database that the login cannot see (#13667).
/// </summary>
internal static class AzureSessionVisibility
{
    /// <summary>
    /// <c>sys.dm_exec_sessions</c> raises nothing without a state permission and shows the login only its own session. This view needs
    /// the same permission and raises the engine's error 262. The assignment returns no result set.
    /// </summary>
    internal const string CheckSql = @"
DECLARE
    @sessions_visible bit;

SELECT TOP (0)
    @sessions_visible = 1
FROM sys.dm_exec_query_memory_grants AS deqmg
OPTION(RECOMPILE);
";
}
