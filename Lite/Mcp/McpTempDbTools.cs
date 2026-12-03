using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Mcp;

[McpServerToolType]
public sealed class McpTempDbTools
{
    [McpServerTool(Name = "get_tempdb_trend"), Description("Gets TempDB space usage over time in time buckets: user objects, internal objects, version store, total reserved and unallocated space, and the top consumer session, plus the tempdb log. Each point has peak_log_used_percent and peak_log_used_mb. Stated once for the window: log_total_mb, log_reuse_wait_desc, and log_truncation_holdup_reason (always as of the newest collection), plus log_holder_session_id, log_holder_login_name, log_holder_note, log_holder_source (latest_sample or peak_in_window fallback when pressure cleared), log_holder_captured_at, and companion peak_log_holder when a separate window peak occurred (captured at >= 50% log used). High version store can indicate long-running transactions under RCSI/SNAPSHOT isolation." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetTempDbTrend(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            /* #3960: bucketed as on Darling; the desktop chart's per-collection read (GetTempDbTrendAsync) is untouched. */
            var budget = TrendBudget.Mcp(TrendBuckets.TempDbMcpAutoPoints, TrendBuckets.TempDbMaxPoints);
            var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
            if (bucketError != null) return bucketError;

            var points = await dataService.GetTempDbBucketsAsync(resolved.ServerId, hours_back, windowEnd, bucketMinutes);
            if (points.Count == 0)
            {
                /* #7005: the window notice (an empty answer only; not_collected and precondition say their own cause). */
                return await McpQueryTools.WithEmptyWindowNoticeAsync(
                    await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "tempdb_stats", awsRdsKind: AwsRdsKind.None)
                        ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "tempdb_stats")
                        ?? McpHelpers.Status("unavailable", "No TempDB data available."),
                    dataService, QueryWindowRelation.TempDbStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "tempdb_stats");
            }

            /* #8881, #10350: the holder as of the window's newest collection, plus the worst historical log-pressure holder in the window so a cleared spike does not vanish. */
            var newestHolder = await dataService.GetNewestTempDbLogHolderAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);
            var peakHolder = await dataService.GetPeakTempDbLogHolderAsync(resolved.ServerId, hours_back, asOfUtc: windowEnd);
            return await McpQueryTools.WithDataWindowNoticeAsync(
                TrendPayloads.TempDbTrend(resolved.DisplayName, hours_back, points, bucketMinutes, bucket_minutes is not null, budget.AutoPoints, newestHolder, peakHolder),
                dataService, QueryWindowRelation.TempDbStats, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, "tempdb_stats");
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_tempdb_trend", ex);
        }
    }
}
