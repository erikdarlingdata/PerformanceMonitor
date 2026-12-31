using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Mcp;

[McpServerToolType]
public sealed class McpCpuTools
{
    [McpServerTool(Name = "get_cpu_utilization"), Description("Gets CPU utilization over time in time buckets: SQL Server CPU %, other process CPU %, total CPU % and idle %, with each bucket's busiest sample. Use this to identify CPU pressure periods, then use get_top_queries_by_cpu to find the culprit queries. sample_time is on the monitored server's clock, not UTC (get_server_properties has its utc_offset_minutes). The reply carries time_basis: server_local.")]
    public static async Task<string> GetCpuUtilization(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 4.")] int hours_back = 4,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var budget = TrendBudget.Mcp(TrendBuckets.CpuMaxPoints);
            var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
            if (bucketError != null) return bucketError;

            /* The points are placed on the time they were measured (#13535) and stamped on THIS server's wall clock (#1262), so the
               read needs this server's clock, not the desktop tab's. See McpServerLocalWindow. */
            var serverClock = await McpServerLocalWindow.ClockForAsync(dataService, resolved.ServerId);

            var points = await dataService.GetCpuBucketsAsync(resolved.ServerId, hours_back, windowEnd, serverClock, bucketMinutes);
            if (points.Count == 0)
            {
                /* #7005: the window notice, so an empty answer says whether the store holds the window. */
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.WithEmptyWindowNoticeAsync(
                    await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "cpu_utilization", awsRdsKind: AwsRdsKind.None)
                        /* #10212: the collector's newest run recorded a named precondition: say what to fix (the notice leaves a precondition bare). */
                        ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "cpu_utilization", range: (windowEnd.AddHours(-hours_back), windowEnd))
                        ?? McpHelpers.Status("unavailable", "No CPU utilization data available."),
                    dataService, QueryWindowRelation.CpuUtilization, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "cpu_utilization_stats"));
            }

            /* #3653 A15/A16: the source-cadence sentence is TrendPayloads.CpuCadenceNote, the one place both SKUs
               spell it — the ring buffer (RING_BUFFER_SCHEDULER_MONITOR, on-prem / Managed Instance / RDS) writes
               ONE record per minute, the 15-second cadence belongs to Azure SQL DB's sys.dm_db_resource_stats, and
               samples_in_bucket on every bucket is the measured count. */
            /* #13645: the floor goes by collection_time, and a first run stores samples measured before it. */
            var requestedStart = windowEnd.AddHours(-hours_back);
            return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.WithDataWindowNoticeAsync(
                TrendPayloads.CpuUtilization(resolved.DisplayName, hours_back, points, bucketMinutes, bucket_minutes is not null, budget.AutoPoints, serverClock: true),
                async () => LocalDataService.EarlierCoverageFloor(
                    await dataService.GetQueryWindowFloorAsync(QueryWindowRelation.CpuUtilization, resolved.ServerId, requestedStart, windowEnd), points[0].StartUtc),
                requestedStart, windowEnd, "cpu_utilization_stats"));
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_cpu_utilization", ex);
        }
    }
}
