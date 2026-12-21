/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Base for collector definitions whose query text is PostgreSQL, Amazon Aurora PostgreSQL included.
/// <see cref="TargetEngine"/> is sealed to <see cref="CollectorTargetEngine.PostgreSql"/> so a definition cannot forget its
/// dialect: <see cref="ICollectorSchemaInfo.TargetEngine"/> defaults to <see cref="CollectorTargetEngine.SqlServer"/>, and a
/// Postgres definition derived from <see cref="CollectorDefinitionBase{TRow}"/> that omitted the override would be
/// dispatched at SQL Server targets and fail every cycle.
/// <para>Everything else is inherited: <see cref="CollectorDefinitionBase{TRow}.AppliesTo"/> still gates WITHIN Postgres
/// (version floors, Aurora-only surfaces, extensions), and the engine check is composed on top by
/// <see cref="CollectorCatalog.AppliesTo(ICollectorSchemaInfo, CollectorTargetInfo)"/>.</para>
/// </summary>
public abstract class PostgresCollectorDefinitionBase<TRow> : CollectorDefinitionBase<TRow>
{
    /// <summary>
    /// Always <see cref="CollectorTargetEngine.PostgreSql"/>. Sealed so a derived definition cannot
    /// re-declare itself as another engine.
    /// </summary>
    public sealed override CollectorTargetEngine TargetEngine => CollectorTargetEngine.PostgreSql;
}
