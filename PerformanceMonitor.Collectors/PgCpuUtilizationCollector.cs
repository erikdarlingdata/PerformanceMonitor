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
/// Instance-level CPU utilization for a managed PostgreSQL/Aurora target (#2719).
/// <para>No SQL: PostgreSQL has no instance CPU source, so the data is AWS Performance Insights, read by
/// <c>DarlingCollectorRunner.IngestPgCpuAsync</c>. <see cref="BuildQuery"/> and <see cref="ReadAsync"/> exist only for
/// the interface and for <see cref="PgSchemaGenerator"/>'s DDL.</para>
/// <para>CPU is percent of the capacity currently allocated (#3281): a busy core on a small Serverless v2 allocation
/// reads 100 and only triggers scale-up. A saturation band reads <c>acu_utilization_percent</c>.</para>
/// <para>Host memory columns (V136, #3691) come from the same PI response. A stock PostgreSQL target has no row, and a
/// consumer that finds none reads <c>unavailable</c>, never "no memory". NULL memory means PI had no sample.</para>
/// </summary>
public sealed class PgCpuUtilizationCollector : PostgresCollectorDefinitionBase<PgCpuUtilizationCollector.Row>
{
    public static PgCpuUtilizationCollector Instance { get; } = new();

    private PgCpuUtilizationCollector()
    {
    }

    /// <summary>
    /// Bytes of memory per Aurora capacity unit: 2 GiB, AWS's definition of the unit. The factor behind
    /// <c>configured_memory_bytes</c>, public so the ingestor and the test share one spelling.
    /// </summary>
    public const long BytesPerAcu = 2L * 1024 * 1024 * 1024;

    /// <param name="SampleTime">The PI data point's own timestamp, not <c>collection_time</c>. Client-side dedup on it
    /// survives a missed cycle.</param>
    /// <param name="CpuPercent">0-100 of the capacity currently allocated (see the class doc). PI can return
    /// null.</param>
    /// <param name="AcuUtilizationPercent">0-100 of the configured ACU ceiling (#3281), what a saturation band reads.
    /// Null bands Unknown, not Healthy.</param>
    /// <param name="ServerlessCapacityAcu">The ACU allocated this minute.</param>
    /// <param name="MaxConfiguredAcu">The configured ACU ceiling, per sample because it can change.</param>
    /// <param name="MemoryTotalBytes">The host's RAM (V136). PI publishes memory in kilobytes, stored x1024. On Cloud SQL, the instance's memory quota.</param>
    /// <param name="MemoryFreeBytes">Unassigned memory (V136).</param>
    /// <param name="MemoryCachedBytes">The file-system cache <c>effective_cache_size</c> describes (V136).</param>
    /// <param name="MemoryBuffersBytes">I/O buffering ahead of storage (V136).</param>
    /// <param name="MemoryActiveBytes">Assigned memory (V136).</param>
    /// <param name="MemoryPercent">Azure flexible servers only (V390, #12299), NULL on Aurora. Not a payload column:
    /// <c>RdsCopyWriter</c> appends it to the COPY list and <see cref="WritePayload"/> does not write it.</param>
    /// <param name="ConfiguredMemoryBytes">Aurora Serverless v2 only, capacity times <see cref="BytesPerAcu"/>. NULL on a
    /// provisioned class or with no capacity sample (V136).</param>
    public readonly record struct Row(
        System.DateTime SampleTime,
        double? CpuPercent,
        double? AcuUtilizationPercent,
        double? ServerlessCapacityAcu,
        double? MaxConfiguredAcu,
        long? MemoryTotalBytes = null,
        long? MemoryFreeBytes = null,
        long? MemoryCachedBytes = null,
        long? MemoryBuffersBytes = null,
        long? MemoryActiveBytes = null,
        long? ConfiguredMemoryBytes = null,
        double? MemoryPercent = null);

    public override string Name => "pg_cpu_utilization";

    public override string TargetTable => "pg_cpu_utilization";

    public override string? WatermarkColumn => "sample_time";

    /// <summary>Aurora and plain Amazon RDS for PostgreSQL (#12289). Performance Insights serves <c>os.cpuUtilization</c> on both. <c>IsAurora</c> is
    /// probed from the engine and <c>IsAwsRds</c> is derived from the endpoint host for a PostgreSQL target (<c>DarlingServerConnector</c>), so a
    /// self-hosted server is neither and the collector does not apply there.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        target.IsAurora || target.IsAwsRds || (target.IsAzurePostgres && !string.IsNullOrEmpty(target.AzureResourceId))
        || (target.IsGooglePostgres && !string.IsNullOrEmpty(target.GoogleResourceName));

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("sample_time", CollectorColumnType.Timestamp),
        new CollectorColumn("cpu_percent", CollectorColumnType.Double),
        new CollectorColumn("acu_utilization_percent", CollectorColumnType.Double),
        new CollectorColumn("serverless_capacity_acu", CollectorColumnType.Double),
        new CollectorColumn("max_configured_acu", CollectorColumnType.Double),
        /* V136 (#3691): the host's memory, BYTES, appended LAST so every pre-V136 row and every positional
           reader keeps its ordinals. bigint rather than double: PI's kilobyte averages are rounded to whole
           bytes by the ingestor, and a byte count is an integer. */
        new CollectorColumn("memory_total_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("memory_free_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("memory_cached_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("memory_buffers_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("memory_active_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("configured_memory_bytes", CollectorColumnType.BigInt),
    };

    public override CollectorQuery BuildQuery(CollectorContext context) =>
        throw new System.NotSupportedException(
            $"{Name} has no SQL route. It is always dispatched through the RDS/Performance Insights "
            + "ingestor (DarlingCollectorRunner.IngestPgCpuAsync). This method exists only to satisfy "
            + "ICollectorDefinition<TRow> and PgSchemaGenerator's DDL generation.");

    public override ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken) =>
        throw new System.NotSupportedException(
            $"{Name} has no SQL route. See {nameof(BuildQuery)}.");

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            /* Naive UTC, per the store contract: PI returns Kind=Utc DateTime and Npgsql refuses one
               against a `timestamp` column. */
            .Value(System.DateTime.SpecifyKind(row.SampleTime, System.DateTimeKind.Unspecified))
            .Value(row.CpuPercent)
            /* Each of the three independently nullable, written in PayloadColumns order. A metric PI had no
               sample for this minute stays NULL rather than becoming 0 — a 0 here would read as "no
               capacity in use" / "no ceiling configured", which are measurements nobody took. */
            .Value(row.AcuUtilizationPercent)
            .Value(row.ServerlessCapacityAcu)
            .Value(row.MaxConfiguredAcu)
            /* V136: the six memory columns, each independently nullable for the same reason — a 0 here would
               read as "no memory free" / "no memory at all", which are measurements nobody took. */
            .Value(row.MemoryTotalBytes)
            .Value(row.MemoryFreeBytes)
            .Value(row.MemoryCachedBytes)
            .Value(row.MemoryBuffersBytes)
            .Value(row.MemoryActiveBytes)
            .Value(row.ConfiguredMemoryBytes);
    }
}
