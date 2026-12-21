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
///
/// <para>There is no SQL for this collector. PostgreSQL has no source for instance CPU-percent-of-capacity
/// (<c>pg_stat_kcache</c> is per-query kernel time). The source is AWS RDS Performance Insights'
/// <c>os.cpuUtilization.total.avg</c>, reached over the RDS/PI API like #2538's log capture. The worker
/// dispatches this collector straight to <c>DarlingCollectorRunner.IngestPgCpuAsync</c>, so
/// <see cref="BuildQuery"/> and <see cref="ReadAsync"/> are never called. They exist for the interface contract
/// and so <see cref="PgSchemaGenerator"/> can generate the table's DDL from the same column metadata.</para>
///
/// <para>Performance Insights is used over CloudWatch <c>CPUUtilization</c> because it is the counter the
/// instance's own OS reports and is enabled on every monitored Aurora Postgres instance.</para>
///
/// <para>The reading is percent of the capacity currently allocated, not of a fixed ceiling (#3281). On Aurora
/// Serverless v2 one busy core on a one-vCPU allocation reads exactly <c>100.0</c>, which triggers scale-up and
/// is not a saturation incident. So <c>acu_utilization_percent</c> (<c>os.general.acuUtilization.avg</c>, percent
/// of the configured ceiling) is the one a saturation band may read. See <c>ServerHealthClassifier.CpuSeverity</c>
/// and <c>RdsCpuIngestor</c>.</para>
///
/// <para>Since V136 the row also carries host memory (#3691): <c>os.memory.*</c> as bytes (PI publishes
/// kilobytes, stored x1024) and <c>configured_memory_bytes</c>, the Serverless v2 capacity of that minute x
/// <see cref="BytesPerAcu"/> (NULL on a provisioned class). Memory is columns on this row, not a table, because
/// it is one PI response, one minute stamp and one COPY, and a 73rd hypertable would push the compression grid
/// past what the hour can pay (<c>TimescaleSupport</c>).</para>
///
/// <para>A stock PostgreSQL target has no row, because the engine has no host-memory figure. A consumer that
/// finds no row reads <c>unavailable</c>, never "no memory". NULL memory columns on a row mean PI had no memory
/// sample for that minute.</para>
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

    /// <param name="SampleTime">The Performance Insights data point's own timestamp, distinct from the prefix
    /// <c>collection_time</c>. PI returns one point per minute whatever the ingestor's cadence, so client-side
    /// dedup against this column survives a missed cycle.</param>
    /// <param name="CpuPercent"><c>os.cpuUtilization.total.avg</c>, 0-100, percent of the capacity currently
    /// allocated, which moves on Aurora Serverless v2 (see the class doc). Nullable because PI can return a null
    /// value for a period it has no sample for.</param>
    /// <param name="AcuUtilizationPercent"><c>os.general.acuUtilization.avg</c>, 0-100, percent of the configured
    /// ACU ceiling in use (#3281), the figure a saturation band reads. A null bands Unknown, not Healthy.</param>
    /// <param name="ServerlessCapacityAcu"><c>os.general.serverlessDatabaseCapacity.avg</c>, the ACU allocated at
    /// this minute, the numerator behind <paramref name="AcuUtilizationPercent"/>.</param>
    /// <param name="MaxConfiguredAcu"><c>os.general.maxConfiguredAcu.avg</c>, the configured ACU ceiling. Recorded
    /// per sample because the setting can change.</param>
    /// <param name="MemoryTotalBytes"><c>os.memory.total.avg</c> x 1024, the host's RAM (V136).</param>
    /// <param name="MemoryFreeBytes"><c>os.memory.free.avg</c> x 1024, unassigned memory (V136).</param>
    /// <param name="MemoryCachedBytes"><c>os.memory.cached.avg</c> x 1024, the file-system cache that
    /// <c>effective_cache_size</c> describes (V136).</param>
    /// <param name="MemoryBuffersBytes"><c>os.memory.buffers.avg</c> x 1024, I/O buffering ahead of storage
    /// (V136).</param>
    /// <param name="MemoryActiveBytes"><c>os.memory.active.avg</c> x 1024, assigned memory (V136).</param>
    /// <param name="MemoryPercent">Azure flexible servers only (V390, #12299): <c>memory_percent</c> from Azure
    /// Monitor, 0-100. NULL on Aurora rows. Not a payload column: <c>RdsCopyWriter</c> appends it to the COPY list
    /// and <see cref="WritePayload"/> does not write it.</param>
    /// <param name="ConfiguredMemoryBytes">Aurora Serverless v2 only: <paramref name="ServerlessCapacityAcu"/> x
    /// <see cref="BytesPerAcu"/>. NULL on a provisioned class and where the capacity metric had no sample
    /// (V136).</param>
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
        target.IsAurora || target.IsAwsRds || (target.IsAzurePostgres && !string.IsNullOrEmpty(target.AzureResourceId));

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
