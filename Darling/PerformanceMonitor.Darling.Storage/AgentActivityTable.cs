/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>V421 (#14086): <c>collect.agent_activity</c>, what each marked agent login ran.</summary>
public static class AgentActivityTable
{
    /// <summary>The rung that creates the table.</summary>
    public const int Version = 421;

    /// <summary>The table and its index, the rung's text.</summary>
    public static readonly string MigrationSql = PgInstanceEventsTable.InCollect(AgentActivityCollector.Instance);
}
