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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The host a self-hosted PostgreSQL server runs on: CPU, memory, load and free disk space, through the optional <c>system_stats</c> extension (#12100).
/// One row per server per snapshot.
///
/// <para><b>Why an extension.</b> No version of core PostgreSQL reports host CPU, memory, load or the free space of a volume. <c>system_stats</c> (EnterpriseDB)
/// does, on Linux, Windows and macOS, and needs only <c>CREATE EXTENSION system_stats</c>: no <c>shared_preload_libraries</c> entry and no restart
/// (<see cref="PgExtensionInstallKind.CreateExtension"/>). Its functions are not granted to <c>pg_monitor</c>. The extension creates the role
/// <c>monitor_system_stats</c> and grants the functions to it, so the monitoring login also needs <c>GRANT monitor_system_stats TO &lt;login&gt;</c>.
/// Without the extension the run is recorded as <c>EXTENSION_MISSING</c> (42883) and without the grant as <c>PERMISSIONS</c> (42501), so the read answers
/// <c>precondition</c> and names the remedy, never an empty list.</para>
///
/// <para><b>CPU.</b> <c>pg_sys_cpu_usage_info()</c> samples the processor twice about 150 ms apart on Linux and returns percentages of that interval, so a row is
/// a short sample, not an average over the five minutes between snapshots. <c>cpu_busy_percent</c> counts I/O wait as idle, the way <c>top</c> does, and is the
/// Windows <c>processor_time_percent</c> there. The function's <c>float4</c> output is rounded to two places in the statement so the stored figure carries no
/// float noise.</para>
///
/// <para><b>Disk.</b> <c>pg_sys_disk_info()</c> lists every mount. The row carries the one that holds <c>data_directory</c> (the longest mount point that is a path
/// prefix of it, matched on whole path segments) as <c>data_dir_*</c>, which is the figure a free-space alert wants, and every mount as the <c>disks</c> JSON array,
/// largest first, capped at <see cref="MaxDisks"/> plus one: the extra entry is how the reader knows the list was cut. <c>data_directory</c> is read from <c>pg_settings</c>, which returns NULL rather than raising for a login that may not see it, so
/// the data directory columns are NULL then and the other columns are stored.</para>
///
/// <para><b>Self-hosted only.</b> Aurora does not allow the extension, so <see cref="AppliesTo"/> is false there and the read answers not_collected with the engine as
/// the reason. RDS is not told apart from a self-hosted target by the target facts (<c>IsAwsRds</c> is a SQL Server fact), so an RDS endpoint takes the missing-extension path.</para>
/// </summary>
public sealed class PgHostStatsCollector : PostgresCollectorDefinitionBase<PgHostStatsCollector.Row>
{
    public static PgHostStatsCollector Instance { get; } = new();

    private PgHostStatsCollector()
    {
    }

    /// <summary>The most mounts the <c>disks</c> readers grade. The array stores one more, so a list of exactly this many is told from a cut one (#12186).</summary>
    public const int MaxDisks = 32;

    /// <summary>
    /// File system types that are never a volume PostgreSQL writes to: images and snaps read 100 % full by design, the rest are not storage (#12186). One list for both
    /// readers: the query drops them before <see cref="MaxDisks"/> cuts the list (every Docker container overlay reports the root file system's size, so with 32 or more
    /// containers a small pg_wal volume would fall off the list), and the mount grading drops them again. <c>fuse</c> and <c>fuse.*</c> are dropped by prefix on both sides.
    /// </summary>
    public static IReadOnlyList<string> NotRealFileSystems { get; } =
        ["squashfs", "iso9660", "udf", "tmpfs", "devtmpfs", "overlay", "proc", "sysfs", "cgroup", "cgroup2", "devpts", "autofs", "nsfs", "ramfs"];

    /// <param name="CpuBusyPercent">Percent of the sample the processors were busy, I/O wait counted as idle. NULL when the extension returned no CPU row.</param>
    /// <param name="CpuIowaitPercent">Percent of the sample spent waiting on I/O. NULL on Windows, which does not report it.</param>
    /// <param name="CpuCount">The larger of the two processor counts the extension reports (on Linux the number of processors in <c>/proc/cpuinfo</c>), the denominator for load per processor.</param>
    /// <param name="MemoryUsedBytes">The extension's own used figure. Whether it counts page cache is the operating system's definition, so the cache is stored beside it.</param>
    /// <param name="LoadAvg1M">NULL on Windows, which has no load average.</param>
    /// <param name="DataDirMount">The mount that holds the data directory, NULL when <c>data_directory</c> is not visible to the login or no mount matches it.</param>
    /// <param name="Disks">A JSON array of <c>{"mount":..., "fs_type":..., "total_bytes":..., "used_bytes":..., "free_bytes":...}</c>, largest first.</param>
    public readonly record struct Row(
        double? CpuBusyPercent,
        double? CpuUserPercent,
        double? CpuSystemPercent,
        double? CpuIowaitPercent,
        int? CpuCount,
        int? CpuCores,
        long? MemoryTotalBytes,
        long? MemoryUsedBytes,
        long? MemoryFreeBytes,
        long? MemoryCacheBytes,
        long? SwapTotalBytes,
        long? SwapUsedBytes,
        double? LoadAvg1M,
        double? LoadAvg5M,
        double? LoadAvg15M,
        string? DataDirMount,
        long? DataDirTotalBytes,
        long? DataDirUsedBytes,
        long? DataDirFreeBytes,
        string? Disks);

    /* The extension's schema is not necessarily public, and the monitoring connection's search_path is pg_catalog, so the functions are named by the schema the
       extension was created in (PgExtensionSchema), the way the other extension collectors do (#6143).

       The path match is on whole segments, so /var does not claim /variable. Both sides use forward slashes, which makes a Windows data directory (C:/Program Files/...)
       and its mount (C:\) compare, and are lower-cased because a Windows path is not case sensitive. A root mount ('/') trims to the empty string and matches every path. */
    private const string QueryText = @"
WITH cpu AS (SELECT * FROM @@S@@.pg_sys_cpu_usage_info() LIMIT 1),
     info AS (SELECT * FROM @@S@@.pg_sys_cpu_info() LIMIT 1),
     mem AS (SELECT * FROM @@S@@.pg_sys_memory_info() LIMIT 1),
     la AS (SELECT * FROM @@S@@.pg_sys_load_avg_info() LIMIT 1),
     dd AS (SELECT lower(replace(s.setting, '\', '/')) AS path FROM pg_catalog.pg_settings AS s WHERE s.name = 'data_directory'),
     disks AS
     (
         SELECT
             coalesce(d.mount_point, d.drive_letter) AS mount,
             rtrim(lower(replace(coalesce(d.mount_point, d.drive_letter), '\', '/')), '/') AS norm,
             d.file_system_type,
             d.total_space,
             d.used_space,
             d.free_space
         FROM @@S@@.pg_sys_disk_info() AS d
         WHERE coalesce(d.mount_point, d.drive_letter) IS NOT NULL
           AND d.total_space IS NOT NULL
           AND d.total_space > 0
     )
SELECT
    least(100, greatest(0, coalesce(round(cpu.processor_time_percent::numeric, 2),
                                    round((100 - cpu.idle_mode_percent - coalesce(cpu.io_completion_percent, 0))::numeric, 2))))::double precision AS cpu_busy_percent,
    round(coalesce(cpu.user_time_percent, cpu.usermode_normal_process_percent + coalesce(cpu.usermode_niced_process_percent, 0))::numeric, 2)::double precision AS cpu_user_percent,
    round(coalesce(cpu.privileged_time_percent,
                   cpu.kernelmode_process_percent + coalesce(cpu.servicing_irq_percent, 0) + coalesce(cpu.servicing_softirq_percent, 0))::numeric, 2)::double precision AS cpu_system_percent,
    round(cpu.io_completion_percent::numeric, 2)::double precision                                          AS cpu_iowait_percent,
    nullif(greatest(coalesce(info.logical_processor, 0), coalesce(info.physical_processor, 0)), 0)::integer  AS cpu_count,
    info.no_of_cores::integer                                                                               AS cpu_cores,
    mem.total_memory::bigint                                                                                AS memory_total_bytes,
    mem.used_memory::bigint                                                                                 AS memory_used_bytes,
    mem.free_memory::bigint                                                                                 AS memory_free_bytes,
    mem.cache_total::bigint                                                                                 AS memory_cache_bytes,
    mem.swap_total::bigint                                                                                  AS swap_total_bytes,
    mem.swap_used::bigint                                                                                   AS swap_used_bytes,
    round(la.load_avg_one_minute::numeric, 2)::double precision                                             AS load_avg_1m,
    round(la.load_avg_five_minutes::numeric, 2)::double precision                                           AS load_avg_5m,
    round(la.load_avg_fifteen_minutes::numeric, 2)::double precision                                        AS load_avg_15m,
    dm.mount::text                                                                                          AS data_dir_mount,
    dm.total_space::bigint                                                                                  AS data_dir_total_bytes,
    dm.used_space::bigint                                                                                   AS data_dir_used_bytes,
    dm.free_space::bigint                                                                                   AS data_dir_free_bytes,
    (SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
                'mount', x.mount, 'fs_type', x.file_system_type,
                'total_bytes', x.total_space, 'used_bytes', x.used_space, 'free_bytes', x.free_space)
            ORDER BY x.total_space DESC, x.mount)::text
       FROM (SELECT * FROM disks
             WHERE coalesce(lower(file_system_type), '') NOT IN (@@PSEUDOFS@@)
               AND coalesce(lower(file_system_type), '') !~ '^fuse([.]|$)'
             ORDER BY total_space DESC, mount LIMIT @@MAXDISKSPLUSONE@@) AS x)                 AS disks
FROM cpu
CROSS JOIN info
CROSS JOIN mem
CROSS JOIN la
LEFT JOIN LATERAL
(
    SELECT m.mount, m.total_space, m.used_space, m.free_space
    FROM disks AS m
    CROSS JOIN dd
    WHERE dd.path = m.norm
       OR m.norm = ''
       OR left(dd.path, length(m.norm) + 1) = m.norm || '/'
    ORDER BY length(m.norm) DESC
    LIMIT 1
) AS dm ON true";

    public override string Name => "pg_host_stats";

    public override string TargetTable => "pg_host_stats";

    /// <summary>A plain table on every store: one row per server per five minutes, so a hypertable would add nothing.</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling only: Lite has no PostgreSQL targets (#12100).</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>Every PostgreSQL target but Aurora, which does not allow the extension (#12100).</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => !target.IsAurora;

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    /// <summary>
    /// A plain <c>CREATE EXTENSION</c> in the connect database, with no restart. Declared so the missing-function fault (42883) is recorded as
    /// <c>EXTENSION_MISSING</c> and the read answers <c>precondition</c> naming <c>system_stats</c> instead of an error.
    /// </summary>
    public override IReadOnlyList<PgExtensionDependency> RequiredPgExtensions { get; } = new[]
    {
        new PgExtensionDependency("system_stats", PgExtensionInstallKind.CreateExtension),
    };

    public override CollectorQuery BuildQuery(CollectorContext context) => new(BuildQueryText(context.PgExtensionSchema("system_stats")));

    /// <summary>The statement with the extension's schema spliced in, for the live test that runs it against a server.</summary>
    internal static string BuildQueryText(string extensionSchema) => QueryText
        .Replace("@@S@@", extensionSchema, StringComparison.Ordinal)
        .Replace("@@MAXDISKSPLUSONE@@", (MaxDisks + 1).ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparison.Ordinal)
        .Replace("@@PSEUDOFS@@", string.Join(", ", NotRealFileSystems.Select(t => "'" + t + "'")), StringComparison.Ordinal);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("cpu_busy_percent", CollectorColumnType.Double),
        new CollectorColumn("cpu_user_percent", CollectorColumnType.Double),
        new CollectorColumn("cpu_system_percent", CollectorColumnType.Double),
        new CollectorColumn("cpu_iowait_percent", CollectorColumnType.Double),
        new CollectorColumn("cpu_count", CollectorColumnType.Integer),
        new CollectorColumn("cpu_cores", CollectorColumnType.Integer),
        new CollectorColumn("memory_total_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("memory_used_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("memory_free_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("memory_cache_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("swap_total_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("swap_used_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("load_avg_1m", CollectorColumnType.Double),
        new CollectorColumn("load_avg_5m", CollectorColumnType.Double),
        new CollectorColumn("load_avg_15m", CollectorColumnType.Double),
        new CollectorColumn("data_dir_mount", CollectorColumnType.Varchar),
        new CollectorColumn("data_dir_total_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("data_dir_used_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("data_dir_free_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("disks", CollectorColumnType.Varchar),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            int? I(int i) => reader.IsDBNull(i) ? null : reader.GetInt32(i);
            double? D(int i) => reader.IsDBNull(i) ? null : reader.GetDouble(i);

            rows.Add(new Row(
                D(0), D(1), D(2), D(3), I(4), I(5), L(6), L(7), L(8), L(9), L(10), L(11),
                D(12), D(13), D(14), S(15), L(16), L(17), L(18), S(19)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas: every figure is a level, and the CPU percentages are the extension's own sample. */
        writer
            .Value(row.CpuBusyPercent)
            .Value(row.CpuUserPercent)
            .Value(row.CpuSystemPercent)
            .Value(row.CpuIowaitPercent)
            .Value(row.CpuCount)
            .Value(row.CpuCores)
            .Value(row.MemoryTotalBytes)
            .Value(row.MemoryUsedBytes)
            .Value(row.MemoryFreeBytes)
            .Value(row.MemoryCacheBytes)
            .Value(row.SwapTotalBytes)
            .Value(row.SwapUsedBytes)
            .Value(row.LoadAvg1M)
            .Value(row.LoadAvg5M)
            .Value(row.LoadAvg15M)
            .Value(row.DataDirMount)
            .Value(row.DataDirTotalBytes)
            .Value(row.DataDirUsedBytes)
            .Value(row.DataDirFreeBytes)
            .Value(row.Disks);
    }
}
