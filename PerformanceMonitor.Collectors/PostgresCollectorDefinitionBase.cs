/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Base for collector definitions with PostgreSQL query text (Aurora included). <see cref="TargetEngine"/> is
/// sealed because <see cref="ICollectorSchemaInfo.TargetEngine"/> defaults to SQL Server, and a definition that
/// omitted the override would be dispatched at SQL Server targets and fail every cycle.
/// <para><see cref="CollectorDefinitionBase{TRow}.AppliesTo"/> still gates within Postgres, and
/// <see cref="CollectorCatalog.AppliesTo(ICollectorSchemaInfo, CollectorTargetInfo)"/> adds the engine check.</para>
/// </summary>
public abstract class PostgresCollectorDefinitionBase<TRow> : CollectorDefinitionBase<TRow>
{
    /// <summary>
    /// Always <see cref="CollectorTargetEngine.PostgreSql"/>. Sealed so a derived definition cannot
    /// re-declare itself as another engine.
    /// </summary>
    public sealed override CollectorTargetEngine TargetEngine => CollectorTargetEngine.PostgreSql;
}
