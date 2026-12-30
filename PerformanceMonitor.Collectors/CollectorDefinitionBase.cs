/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common.QueryTags;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Convenience base for collector definitions: optional contract members default to the common case,
/// so a definition overrides only what differs.
/// </summary>
public abstract class CollectorDefinitionBase<TRow> : ICollectorDefinition<TRow>
{
    /* WritesQueryTagSightings is read from the definition's own override: a delegate over the virtual method binds to the most
       derived override, so its Method names the class that declares the body. The base's own body returns null, so any other
       declaring class means the definition describes sightings. Computed once per definition, here, rather
       than declared per definition, so a new writer joins the set by overriding the method and a definition cannot claim the flag
       without describing anything (#9705). */
    protected CollectorDefinitionBase()
    {
        Func<TRow, IReadOnlyList<QueryTagSighting>?> describe = DescribeQueryTagSightings;
        WritesQueryTagSightings = describe.Method.DeclaringType != typeof(CollectorDefinitionBase<TRow>);
    }

    /// <summary><see cref="ICollectorSchemaInfo.WritesQueryTagSightings"/>: true when the definition overrides <see cref="DescribeQueryTagSightings"/>.</summary>
    public bool WritesQueryTagSightings { get; }

    public abstract string Name { get; }

    public abstract string TargetTable { get; }

    public virtual bool IncludesCollectionId => true;

    public virtual string PrefixIdColumnName => "collection_id";

    public virtual string PrefixTimeColumnName => "collection_time";

    public virtual int? CommandTimeoutSecondsOverride => null;

    public abstract IReadOnlyList<CollectorColumn> PayloadColumns { get; }

    public virtual string? WatermarkColumn => null;

    public virtual bool ResumesFromStoredPosition => false;

    public virtual string? UtcWatermarkColumn => null;

    public virtual string? NumericWatermarkColumn => null;

    /// <summary>#4197 part b: null opts the collector out of the in-memory watermark cache (the common case).</summary>
    public virtual Func<TRow, DateTime?>? WatermarkValueAccessor => null;

    /// <summary>#4197 part b: the numeric twin, same default.</summary>
    public virtual Func<TRow, long?>? NumericWatermarkValueAccessor => null;

    public virtual string? PerDatabaseWatermarkColumn => null;

    public virtual IReadOnlyList<string> StateKeys => System.Array.Empty<string>();

    /* Declared here as well as on the interface, unlike a member that only ever reads through
       ICollectorSchemaInfo: the interface's default implementation is not reachable through the class type,
       so without this a derived definition could not `override` it and the interface map would keep
       resolving to the empty default no matter what the definition said. TargetEngine carries the same
       pair for the same reason. */
    public virtual IReadOnlyList<PgExtensionDependency> RequiredPgExtensions =>
        System.Array.Empty<PgExtensionDependency>();

    /* Declared here as well as on the interface, the RequiredPgExtensions pair and for the same reason: a derived
       definition cannot override the interface's default through the class type. See ICollectorSchemaInfo.StaysPlainTable. */
    public virtual bool StaysPlainTable => false;

    /* Declared here as well as on the interface, the StaysPlainTable pair and for the same reason. See ICollectorSchemaInfo.CompressionOffGrid. */
    public virtual bool CompressionOffGrid => false;

    /* Declared here as well as on the interface, the StaysPlainTable pair and for the same reason. See ICollectorSchemaInfo.IsDarlingOnly. */
    public virtual bool IsDarlingOnly => false;

    /* Declared here as well as on the interface, the IsDarlingOnly pair and for the same reason. See ICollectorSchemaInfo.ReadsAuroraFunctions. */
    public virtual bool ReadsAuroraFunctions => false;

    /* Declared here as well as on the interface, the ReadsAuroraFunctions pair and for the same reason. See ICollectorSchemaInfo.ReadWorkMemBytesPerEntry. */
    public virtual int? ReadWorkMemBytesPerEntry => null;

    /* Declared here as well as on the interface, the ReadsAuroraFunctions pair and for the same reason. See ICollectorSchemaInfo.ReadsPgExtension. */
    public virtual bool ReadsPgExtension(PgExtensionDependency extension, CollectorContext context) => true;

    public virtual int? PerItemRowCountWarnThreshold => null;

    public virtual int? PerItemTextByteBudget => null;

    public virtual TimeSpan? PerItemWallClockBudget => null;

    /* Declared here as well as on the interface, the IsDarlingOnly pair and for the same reason. See ICollectorSchemaInfo.PassWallClockBudget. */
    public virtual TimeSpan? PassWallClockBudget => null;

    /* Declared here as well as on the interface, the IsDarlingOnly pair and for the same reason. See ICollectorSchemaInfo.StoresPassAsOneBatch. */
    public virtual bool StoresPassAsOneBatch => false;

    public virtual List<TRow> MergePassRows(List<TRow> rows) => rows;

    public virtual bool CompletesPartialPass => false;

    public virtual CollectorTargetEngine TargetEngine => CollectorTargetEngine.SqlServer;

    /// <summary>
    /// Target-shape gating within this definition's engine (hosting flavour, version floors, msdb reach).
    /// The engine check is composed on top by <see cref="CollectorCatalog.AppliesTo(ICollectorSchemaInfo, CollectorTargetInfo)"/>,
    /// so overrides need not consider <see cref="TargetEngine"/>.
    /// </summary>
    public virtual bool AppliesTo(CollectorTargetInfo target) => true;

    public virtual bool YieldsOnLockTimeout => false;

    public virtual bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public virtual bool SkipsSeparatelyMonitoredDatabases => false;

    public virtual bool SkipsMasterDatabase => false;

    public virtual string? SingleDatabaseSetting => null;

    public abstract CollectorQuery BuildQuery(CollectorContext context);

    public virtual CollectorQuery? BuildSupplementalQuery(CollectorContext context) => null;

    public virtual ValueTask ApplySupplementalAsync(List<TRow> rows, DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
        => ValueTask.CompletedTask;

    public virtual bool EmitsProbeFailures => false;

    public virtual CollectorQuery? BuildEnumerationQuery(CollectorContext context) => null;

    public virtual CollectorQuery? BuildEnumerationProbe(CollectorContext context) => null;

    public virtual CollectorQuery BuildPerItemQuery(string item, CollectorContext context)
        => throw new System.NotSupportedException($"{Name} does not enumerate items.");

    public virtual ValueTask ReadItemAsync(string item, DbDataReader reader, List<TRow> rows, CollectorContext context, CancellationToken cancellationToken)
        => throw new System.NotSupportedException($"{Name} does not enumerate items.");

    public abstract ValueTask<List<TRow>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken);

    public abstract void WritePayload(TRow row, ICollectorRowWriter writer, CollectorContext context);

    /* Declared here as well as on the interface, the RequiredPgExtensions pair and for the same reason: the
       interface's default implementation is not reachable through the class type, so without this a derived
       definition could not `override` it and the interface map would keep resolving to null no matter what
       the definition said. */
    public virtual OversizedPlanObservation? DescribeOversizedPlan(TRow row) => null;

    /* Declared here as well as on the interface for the same reason as DescribeOversizedPlan above (#5980). */
    public virtual IReadOnlyList<QueryTagSighting>? DescribeQueryTagSightings(TRow row) => null;
}
