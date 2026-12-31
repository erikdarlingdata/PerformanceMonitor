/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// What a cloud provider's own API knows about a SQL Server instance (#13241). The rows, columns and watermark are those of the
/// PostgreSQL <paramref name="twin"/>, in a table of its own.
/// <para>No SQL: the worker dispatches each name to its <c>DarlingCollectorRunner</c> method, so <see cref="BuildQuery"/> and
/// <see cref="ReadAsync"/> never run.</para>
/// </summary>
public abstract class InstanceCloudCollectorBase<TRow>(string name, PostgresCollectorDefinitionBase<TRow> twin) : CollectorDefinitionBase<TRow>
{
    public sealed override string Name => name;

    public sealed override string TargetTable => name;

    public sealed override string? WatermarkColumn => twin.WatermarkColumn;

    public sealed override IReadOnlyList<CollectorColumn> PayloadColumns => twin.PayloadColumns;

    public sealed override bool StaysPlainTable => true;

    public sealed override bool IsDarlingOnly => true;

    /// <summary>A SQL Server on Google Cloud SQL whose resource name is set, an Azure SQL target whose resource id is set (#13243), or one on Amazon RDS
    /// (#13242), where the endpoint names the instance.</summary>
    public sealed override bool AppliesTo(CollectorTargetInfo target) =>
        target.IsAwsRds
        || (target.IsCloudSql && !string.IsNullOrEmpty(target.GoogleResourceName))
        || (target.IsAzureSql && !string.IsNullOrEmpty(target.AzureResourceId));

    public sealed override CollectorQuery BuildQuery(CollectorContext context) =>
        throw new System.NotSupportedException($"{Name} has no SQL route. It is dispatched through the cloud readers.");

    public sealed override ValueTask<List<TRow>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken) =>
        throw new System.NotSupportedException($"{Name} has no SQL route. See {nameof(BuildQuery)}.");

    public sealed override void WritePayload(TRow row, ICollectorRowWriter writer, CollectorContext context) =>
        twin.WritePayload(row, writer, context);
}
