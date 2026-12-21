/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Which database engine a definition's query dialect targets, and which engine a monitored server is. A definition runs only
/// when its <see cref="ICollectorSchemaInfo.TargetEngine"/> equals the target's <see cref="CollectorTargetInfo.Engine"/>
/// (<see cref="CollectorCatalog.AppliesTo(ICollectorSchemaInfo, CollectorTargetInfo)"/>). Both sides default to
/// <see cref="SqlServer"/>.
/// <para>This is about SQL <em>dialect and catalog surface</em>, not hosting. Azure SQL DB, Managed Instance and RDS for SQL
/// Server are all <see cref="SqlServer"/>: they run the same T-SQL against the same DMVs, and their differences are flags on
/// <see cref="CollectorTargetInfo"/>.</para>
/// </summary>
public enum CollectorTargetEngine
{
    /// <summary>
    /// Microsoft SQL Server in any of its hosted shapes (box, Azure SQL DB, Azure SQL Managed
    /// Instance, AWS RDS for SQL Server). The default for definitions and targets alike.
    /// </summary>
    SqlServer = 0,

    /// <summary>
    /// PostgreSQL, including Amazon Aurora PostgreSQL. Definitions marked with this read
    /// <c>pg_stat_*</c> / <c>pg_catalog</c> surfaces and are never dispatched at a SQL Server target.
    /// </summary>
    PostgreSql = 1,
}
