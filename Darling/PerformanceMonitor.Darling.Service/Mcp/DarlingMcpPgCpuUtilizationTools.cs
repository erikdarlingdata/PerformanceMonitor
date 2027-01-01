/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP surface for instance-level PostgreSQL/Aurora CPU (#2719, #2629), from the <c>pg_cpu_utilization</c> collector, as a bucketed time series.
/// <para>It publishes the capacity the percentage is a fraction OF (#3281). Performance Insights' figure is relative to the capacity currently
/// allocated, which Aurora Serverless v2 re-sizes continuously, so a routine scale-up reads as saturation without the ACU columns.</para>
/// <para>Buckets follow the TrendBuckets contract (#4193, #3897). CPU and ACU are averaged with the peak kept beside them. The memory pair is the
/// bucket's worst sample (min free, max active), so a brief spike is not smoothed away.</para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgCpuUtilizationTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_cpu_utilization"), Description("Gets instance-level CPU for a PostgreSQL target, bucketed (bucket_minutes) to as_of, from AWS Performance Insights (Aurora and Amazon RDS; self-hosted is not_collected), Azure Monitor or Google Cloud Monitoring. cpu_percent is percent of capacity CURRENTLY ALLOCATED, not a fixed ceiling - on Serverless v2 that moves, so 100% is often a scale-up, not saturation. acu_utilization_percent is percent of the CONFIGURED ceiling, the saturation figure; null ACU means no sample, never headroom. Host-memory bytes are null when unmeasured; memory_samples_in_bucket is the count. <<GUIDE>> Gets instance-level CPU utilization over time for a PostgreSQL/Aurora target, from the cloud provider's metrics, bucketed to a point budget the same way get_cpu_utilization is (the TrendBuckets contract) rather than one row per raw 1-minute sample. hours_back reaches 720 (30 days). Aurora and plain Amazon RDS for PostgreSQL, when Performance Insights is on. A self-hosted target has no route here and this is not_collected for it. An Azure flexible server, or an Azure HorizonDB cluster (its read-write node), is read from Azure Monitor by its stored Azure resource id (cpu_percent there is a share of fixed compute and is the saturation figure, acu_utilization_percent is null); with no resource id stored this answers precondition and names the setting. A Cloud SQL or AlloyDB instance is read from Google Cloud Monitoring by its stored google_resource_name, in the same way. memory_percent is the bucket's highest percent of memory in use, on an Azure or Cloud SQL server only (null on AlloyDB), where the other memory byte columns are null except memory_total_bytes on Cloud SQL. On Aurora and RDS cpu_percent is os.cpuUtilization.total.avg, which is percent of the capacity CURRENTLY ALLOCATED: on Aurora Serverless v2 that allocation moves, so 100% is routinely a scale-up rather than saturation. acu_utilization_percent (os.general.acuUtilization.avg) is percent of the CONFIGURED ACU ceiling and is the saturation figure - band and alert on that one. Both are reported per bucket as the AVERAGE of the bucket's samples, with peak_cpu_percent/peak_acu_utilization_percent holding the single busiest sample, so a saturation minute is never averaged away by a wide bucket; a null ACU figure means no capacity sample in that bucket, never headroom. The same row also carries the HOST'S MEMORY from Performance Insights' os.memory.* counters, in bytes: memory_total_bytes, memory_cached_bytes, memory_buffers_bytes and configured_memory_bytes are the bucket's average; memory_free_bytes and memory_active_bytes are its WORST sample (minimum free, maximum active) rather than an average, so a brief pressure spike survives a wide bucket - the figures the PG_HOST_MEMORY_PRESSURE and CONFIG_PG_MEMORY_OVERCOMMIT facts are measured against (get_analysis_facts source=pg_memory). Every memory figure is null on a row written before memory was collected or an endpoint without os.memory.*, and null means not measured, never zero memory; memory_samples_in_bucket says how many samples carried it." + McpHelpers.UtcSampleTimeDescription)]
    public static Task<string> GetPgCpuUtilization(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 4.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 4,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetPgCpuUtilization(postgres, server_name, hours_back, as_of, bucket_minutes, TrendBudget.Mcp(TrendBuckets.PgCpuMcpAutoPoints, TrendBuckets.PgCpuMaxPoints), logger, cancellationToken);

    /// <summary>
    /// get_pg_cpu_utilization under an explicit <paramref name="budget"/> (#4193): the MCP tool passes its own,
    /// the web viewer's <c>/api/read</c> mirror <see cref="TrendBudget.Chart"/>.
    /// </summary>
    internal static async Task<string> GetPgCpuUtilization(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, TrendBudget budget,
        ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: reaches the raw table's 30-day retention (720 h); 65 ms at 30 days on a large store. The ceiling is the WebReadReach row. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_pg_cpu_utilization"), out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var points = await DarlingPgCpuUtilizationReader.GetBucketedHistoryAsync(
                postgres, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, bucketMinutes, cancellationToken);

            if (points.Count == 0)
            {
                /* Not-collected first: a self-hosted target has no route at all (see
                   PgCpuUtilizationCollector's doc comment), so that is the likelier and more actionable
                   answer than a bare "no data in window". */
                var notCollected = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_cpu_utilization", cancellationToken);
                if (notCollected is not null)
                {
                    return notCollected;
                }

                /* #12289: the collector's gate is Aurora or an RDS endpoint, and the store keeps no RDS fact for a PostgreSQL target, so a stock
                   server passes the engine check above. Its collector has no run on record, which is what says the gate shut it out. */
                /* #12299: an Azure flexible server with no resource id has no Azure Monitor read to wait on: the setting is what is missing. */
                var missingSetting = await DarlingPgRdsOnlyStatus.AzureResourceIdMissingAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken)
                    ?? await DarlingPgRdsOnlyStatus.GoogleResourceNameMissingAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken);
                if (missingSetting is not null)
                {
                    return McpHelpers.Status("precondition", missingSetting);
                }

                /* #13452: a refused read is stored with the permission it lacks. */
                if (await DarlingRuntimePrecondition.StatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_cpu_utilization", (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken) is { } refused)
                {
                    return refused;
                }

                var stock = await DarlingPgRdsOnlyStatus.StatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, windowEnd, "pg_cpu_utilization",
                    "That collector reads the cloud provider's own monitoring, which a self-hosted server does not have",
                    "the instance CPU a cloud provider reports", cancellationToken);
                if (stock is not null)
                {
                    return stock;
                }

                /* #4966: the empty answer carries the window floor under hints. Samples are windowed on sample_time, and
                   the probe reads collection_time, which is never earlier. */
                var emptyNotice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_cpu_utilization", resolved.ServerName, windowEnd.AddHours(-hours_back), windowEnd, emptyAnswer: true, logger, cancellationToken);
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, McpHelpers.Status(
                    "empty",
                    $"No CPU utilization data for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}.",
                    emptyNotice.AsHints()), cancellationToken, windowEnd.AddHours(-hours_back));
            }

            var (_, engineKind, _, _) = await DarlingEngineCapability.ReadServerEngineAsync(postgres, resolved.ServerId, cancellationToken);
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_cpu_utilization", resolved.ServerName, windowEnd.AddHours(-hours_back), windowEnd, emptyAnswer: false, logger, cancellationToken);
            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #4966: the window floor, right after hours_back. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,

                bucket = TrendBuckets.Word(bucketMinutes),
                bucket_minutes = bucketMinutes,
                aggregate_note = TrendBuckets.LevelNote(bucketMinutes, bucket_minutes is not null, budget.AutoPoints),
                note = MonitoredEngineKind.IsAzurePostgres(engineKind)
                     ? "cpu_percent and memory_percent come from Azure Monitor. cpu_percent is a share of the "
                     + "server's fixed compute size and is the saturation figure. memory_percent is the share of "
                     + "memory in use, the bucket's highest sample. Azure Monitor reports no memory in bytes and "
                     + "an Azure server has no ACU, so those columns are always null here."
                     : MonitoredEngineKind.IsGooglePostgres(engineKind)
                     ? "cpu_percent and memory_percent come from Google Cloud Monitoring. cpu_percent is a share of the "
                     + "instance's vCPUs and is the saturation figure. memory_percent is the share of memory in use, the bucket's "
                     + "highest sample, and is null on AlloyDB, for which Google gives none. memory_total_bytes is the memory size of a Cloud SQL instance. "
                     + "The other byte columns and the ACU columns are always null here."
                     : "cpu_percent is os.cpuUtilization.total.avg from AWS Performance Insights - percent "
                     + "of the capacity CURRENTLY ALLOCATED, not of a fixed ceiling. On Aurora Serverless "
                     + "v2 the allocation is re-sized continuously, so a 1-vCPU instance reads 100% "
                     + "whenever one core is busy for a minute, which is the routine trigger for scaling "
                     + "up. acu_utilization_percent (os.general.acuUtilization.avg) is percent of the "
                     + "CONFIGURED ACU ceiling and is the saturation figure - 100% of it means the ceiling "
                     + "really is reached. A null acu_utilization_percent means no capacity sample in that "
                     + "bucket, never headroom, except on plain Amazon RDS and provisioned Aurora, which have no "
                     + "ACU figure and no serverless allocation: there cpu_percent is a share of fixed "
                     + "capacity and is the saturation figure. memory_free_bytes/memory_active_bytes are each bucket's "
                     + "WORST sample (minimum free, maximum active), not an average, so a pressure spike "
                     + "is never smoothed away by a wide bucket; the other memory columns are averaged.",
                samples = points.Select(p => new
                {
                    sample_time = McpHelpers.FormatUtcInstant(p.BucketStartUtc),
                    cpu_percent = Math.Round(p.CpuPercent, 1),
                    peak_cpu_percent = p.PeakCpuPercent is { } peakCpu ? Math.Round(peakCpu, 1) : (double?)null,
                    acu_utilization_percent = p.AcuUtilizationPercent is { } acu ? Math.Round(acu, 1) : (double?)null,
                    peak_acu_utilization_percent = p.PeakAcuUtilizationPercent is { } peakAcu ? Math.Round(peakAcu, 1) : (double?)null,
                    serverless_capacity_acu = p.ServerlessCapacityAcu is { } cap ? Math.Round(cap, 1) : (double?)null,
                    max_configured_acu = p.MaxConfiguredAcu is { } maxAcu ? Math.Round(maxAcu, 1) : (double?)null,
                    samples_in_bucket = p.Samples,
                    capacity_samples_in_bucket = p.CapacitySamples,
                    memory_total_bytes = p.Memory?.TotalBytes,
                    memory_free_bytes = p.Memory?.FreeBytes,
                    memory_cached_bytes = p.Memory?.CachedBytes,
                    memory_buffers_bytes = p.Memory?.BuffersBytes,
                    memory_active_bytes = p.Memory?.ActiveBytes,
                    configured_memory_bytes = p.Memory?.ConfiguredBytes,
                    memory_samples_in_bucket = p.MemorySamples,
                    memory_percent = p.MemoryPercent is { } memoryPercent ? Math.Round(memoryPercent, 1) : (double?)null,
                }),
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_cpu_utilization", ex);
        }
    }
}
