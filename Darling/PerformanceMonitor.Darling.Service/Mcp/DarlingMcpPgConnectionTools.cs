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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>#12769: who holds a PostgreSQL server's connections, and how the count moves.</summary>
[McpServerToolType]
public sealed class DarlingMcpPgConnectionTools
{
    private const string Collector = "pg_connection_stats";

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_connections"), Description("Gets who holds a PostgreSQL server's connections, from a once-a-minute sample of pg_stat_activity: counts by state, database, user, application or client (group_by), in the newest capture and at each group's peak, with the usable ceiling. status ok, unavailable (collector did not run in the window) or not_collected (the engine has no source). <<GUIDE>> Gets the connections of every client session, the monitoring service's own included because they use slots. group_by is state (default), database, user, application or client. Each row has connections, new_connections, long_idle_connections and max_state_seconds from the newest capture in the window, and peak_connections with peak_time. groups_total is the number of groups group_by has over the window, before limit. new_connections counts sessions started in the 60 seconds before the capture, so it misses connections that opened and closed between two captures: get_pg_connection_trend's new_sessions_per_minute counts those. long_idle_connections are idle, or idle in a transaction, for 10 minutes or more. A capture keeps the 50 largest state, database, user, application and client groups by name. The rest are one '(others)' row per state, so state totals are exact and another group_by shows them as '(others)'. A client of '(local socket)' has no address. '(hidden)' is a state or client the monitoring login may not see: without pg_read_all_stats (state_is_redacted true) other logins' sessions read that way and are not counted as new or long idle, while database, user and application stay. Other logins' parallel workers and logical replication processes can't be told apart from their hidden sessions, so they count too and the totals can read high. usable_ceiling is max_connections less superuser_reserved_connections less reserved_connections (PostgreSQL 16 and later), from the server config collected by the end of the window (ceiling_collected). It is null when none was, or when it is over 3 days older than the window's end." + McpHelpers.UtcCollectionTimeDescription)]
    public static async Task<string> GetPgConnections(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history for the peak. Default 24.")] int hours_back = 24,
        [Description("state (default), database, user, application or client.")] string group_by = "state",
        [Description("Maximum rows to return. Default 25.")] int limit = 25,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        var word = string.IsNullOrWhiteSpace(group_by) ? "state" : group_by.Trim().ToLowerInvariant();
        if (!DarlingPgConnectionStatsReader.GroupByWords.Contains(word))
        {
            return McpHelpers.Refusal("group_by",
                $"Invalid group_by value '{group_by}'. Must be one of {string.Join(", ", DarlingPgConnectionStatsReader.GroupByWords)}.");
        }

        try
        {
            var start = windowEnd.AddHours(-hours_back);
            var totals = await DarlingPgConnectionStatsReader.GetTotalsAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
            if (totals is null)
            {
                return await NoCaptureAsync(postgres, "get_pg_connections", resolved, hours_back, start, windowEnd, logger, cancellationToken);
            }

            var fetched = await DarlingPgConnectionStatsReader.GetBreakdownAsync(
                postgres, resolved.ServerId, start, windowEnd, word, limit + 1, cancellationToken);
            var truncated = fetched.Count > limit;
            var ceiling = await DarlingPgConnectionStatsReader.GetCeilingAsync(postgres, resolved.ServerId, windowEnd, cancellationToken);
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_connections", resolved.ServerName, start, windowEnd, emptyAnswer: false, logger, cancellationToken);

            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                status = "ok",
                group_by = word,
                collection_time = McpHelpers.FormatUtcInstant(totals.LatestTimeUtc),
                total_connections = totals.LatestTotal,
                peak_total_connections = totals.PeakTotal,
                peak_total_time = McpHelpers.FormatUtcInstant(totals.PeakTimeUtc),
                usable_ceiling = Usable(ceiling, windowEnd),
                ceiling_collected = McpHelpers.FormatUtcInstant(ceiling?.CollectedUtc),
                ceiling_note = CeilingNote(ceiling, windowEnd),
                percent_of_ceiling = Usable(ceiling, windowEnd) is { } usable ? Math.Round(totals.LatestTotal * 100.0 / usable, 1) : (double?)null,
                captures = totals.Captures,
                groups_total = fetched.Count > 0 ? fetched[0].GroupsTotal : 0,
                state_is_redacted = totals.StateIsRedacted,
                truncated,
                groups = fetched.Take(limit).Select(g => new
                {
                    name = g.Name,
                    connections = g.Connections,
                    new_connections = g.NewConnections,
                    long_idle_connections = g.LongIdleConnections,
                    max_state_seconds = g.MaxStateSeconds,
                    peak_connections = g.PeakConnections,
                    peak_time = McpHelpers.FormatUtcInstant(g.PeakTimeUtc),
                }),
            }, McpHelpers.JsonOptions);
            return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_connections", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_connection_trend"), Description("Gets a time series of a PostgreSQL server's connections by state, with the usable ceiling and new sessions per minute, in time buckets. status ok, unavailable (collector did not run in the window) or not_collected (the engine has no source). <<GUIDE>> Each point is the capture in its bucket with the most connections: total_connections split into active, idle, idle_in_transaction, hidden (the monitoring login may not see them) and other. new_sessions_per_minute comes from pg_stat_database.sessions (PostgreSQL 14 and later), so it counts short connections that no capture saw. It is null when the bucket has no usable interval: before PostgreSQL 14, after a statistics reset, a dropped database, a restart or a failover, or across a gap of more than 5 minutes. usable_ceiling is max_connections less superuser_reserved_connections less reserved_connections, from the server config collected by the end of the window (ceiling_collected), null when none was or it is over 3 days older than the window's end. hours_back reaches 720 (30 days). bucket_minutes and as_of cut buckets on the same edges as get_pg_server_trend. For who holds the connections use get_pg_connections." + McpHelpers.UtcCollectionTimeDescription)]
    public static Task<string> GetPgConnectionTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetPgConnectionTrend(postgres, server_name, hours_back, as_of, bucket_minutes,
            TrendBudget.Mcp(TrendBuckets.PgDatabaseMcpAutoPoints, TrendBuckets.PgDatabaseMaxPoints), logger, cancellationToken);

    /// <summary>get_pg_connection_trend under an explicit <paramref name="budget"/>: the web <c>/api/read</c> mirror passes the chart's.</summary>
    internal static async Task<string> GetPgConnectionTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, TrendBudget budget,
        ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_pg_connection_trend"), out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var start = windowEnd.AddHours(-hours_back);
            var points = await DarlingPgConnectionStatsReader.GetTrendAsync(
                postgres, resolved.ServerId, start, windowEnd, bucketMinutes, cancellationToken);
            if (points.Count == 0)
            {
                return await NoCaptureAsync(postgres, "get_pg_connection_trend", resolved, hours_back, start, windowEnd, logger, cancellationToken);
            }

            var ceiling = await DarlingPgConnectionStatsReader.GetCeilingAsync(postgres, resolved.ServerId, windowEnd, cancellationToken);
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_connection_trend", resolved.ServerName, start, windowEnd, emptyAnswer: false, logger, cancellationToken);

            return DarlingMcpWindowNotice.Attach(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                bucket = TrendBuckets.Word(bucketMinutes),
                bucket_minutes = bucketMinutes,
                aggregate_note = TrendBuckets.PeakCaptureNote(bucketMinutes, bucket_minutes is not null, budget.AutoPoints),
                status = "ok",
                usable_ceiling = Usable(ceiling, windowEnd),
                ceiling_collected = McpHelpers.FormatUtcInstant(ceiling?.CollectedUtc),
                ceiling_note = CeilingNote(ceiling, windowEnd),
                point_count = points.Count,
                points = points.Select(p => new
                {
                    collection_time = McpHelpers.FormatUtcInstant(p.CollectionTimeUtc),
                    total_connections = p.Total,
                    active = p.Active,
                    idle = p.Idle,
                    idle_in_transaction = p.IdleInTransaction,
                    hidden = p.Hidden,
                    other = p.Other,
                    new_sessions_per_minute = p.NewSessionsPerMinute is { } rate ? Math.Round(rate, 2) : (double?)null,
                }),
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_connection_trend", ex);
        }
    }

    private static bool IsStale(DarlingPgConnectionStatsReader.PgConnectionCeiling ceiling, DateTime windowEnd) =>
        windowEnd - ceiling.CollectedUtc > TimeSpan.FromDays(DarlingPgConnectionStatsReader.CeilingFreshDays);

    private static long? Usable(DarlingPgConnectionStatsReader.PgConnectionCeiling? ceiling, DateTime windowEnd) =>
        ceiling is { Usable: > 0 } && !IsStale(ceiling, windowEnd) ? ceiling.Usable : null;

    private static string CeilingNote(DarlingPgConnectionStatsReader.PgConnectionCeiling? ceiling, DateTime windowEnd) => ceiling switch
    {
        null => "No server configuration was collected by the end of the window, so there is no ceiling to compare against.",
        _ when IsStale(ceiling, windowEnd) =>
            $"The newest server configuration is more than {CountText.Plural(DarlingPgConnectionStatsReader.CeilingFreshDays, "day")} older than the end of the window, so no ceiling is given. "
            + "Check the pg_server_config collector with get_collection_health.",
        { Usable: <= 0 } => "The collected settings leave no slot for an ordinary login, so no ceiling is given.",
        { Reserved: null } => "max_connections less superuser_reserved_connections (this server reports no reserved_connections setting).",
        _ => "max_connections less superuser_reserved_connections less reserved_connections.",
    };

    /* Every capture writes its totals row, so a window with none is a window the collector did not run in. */
    private static async Task<string> NoCaptureAsync(
        NpgsqlDataSource postgres, string tool, (int ServerId, string ServerName, string DisplayName) resolved, int hoursBack, DateTime start, DateTime windowEnd,
        ILogger? logger, CancellationToken cancellationToken)
    {
        var gated = await DarlingEngineCapability.NotCollectedStatusAsync(
            postgres, resolved.ServerId, resolved.DisplayName, Collector, cancellationToken);
        if (gated != null)
        {
            return gated;
        }

        var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
            postgres, tool, resolved.ServerName, start, windowEnd, emptyAnswer: true, logger, cancellationToken);
        return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, McpHelpers.Status(
                "unavailable",
                $"No connection sample was stored for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}. "
                    + "Check the pg_connection_stats collector with get_collection_health.",
                notice.AsHints()), cancellationToken, start);
    }
}
