/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */
using System;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingWebEndpoints
{
    internal const int AgentIdentityDays = 30;
    private const int AgentIdentityRows = 200;
    private const int AgentActivityRows = 100;

    /// <summary>
    /// The Agent Identities page's one read (#14040). <c>?server_id=</c> narrows it to one server. A token scoped to server tags is refused
    /// before it gets here, because the path is not one of the scoped reads.
    /// </summary>
    private static void MapAgentIdentities(WebApplication app, NpgsqlDataSource postgres, ILogger logger)
    {
        app.MapGet("/api/agent-identities", async (HttpContext context) =>
        {
            var stopwatch = Stopwatch.StartNew();
            try
            {
                int? serverId = null;
                if (context.Request.Query.TryGetValue("server_id", out var text) && text.Count > 0)
                {
                    if (!int.TryParse(text[0], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var parsed))
                    {
                        return ErrorResult("server_id must be a whole number.", StatusCodes.Status400BadRequest);
                    }

                    serverId = parsed;
                }

                return DarlingWebStatementSweep.JsonText(
                    await AgentIdentitiesBodyAsync(postgres, serverId, DateTime.UtcNow, context.RequestAborted),
                    "/api/agent-identities", logger, stopwatch.ElapsedMilliseconds, context.RequestAborted);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                DarlingWebFailureLog.Report(logger, "/api/agent-identities", stopwatch.ElapsedMilliseconds, ex, context.RequestAborted);
                return Results.Json(DarlingWebFailureLog.Body(ex), statusCode: DarlingWebFailureLog.StatusCode(ex));
            }
        });
    }

    /// <summary>
    /// The Activity section of that page (#14086): <c>?server_id=&amp;identity_id=&amp;before=&amp;as_of=</c>. A token scoped to server tags is
    /// refused before it gets here, as for <c>/api/agent-identities</c>.
    /// </summary>
    private static void MapAgentActivity(WebApplication app, NpgsqlDataSource postgres, ILogger logger)
    {
        app.MapGet("/api/agent-activity", async (HttpContext context) =>
        {
            var stopwatch = Stopwatch.StartNew();
            try
            {
                var query = context.Request.Query;
                var (serverText, identityText, beforeText, asOfText) =
                    ((string?)query["server_id"], (string?)query["identity_id"], (string?)query["before"], (string?)query["as_of"]);
                int? serverId = null;
                long? identityId = null;
                AgentActivityCursor? before = null;
                if (!string.IsNullOrEmpty(serverText))
                {
                    if (!int.TryParse(serverText, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var parsed))
                    {
                        return ErrorResult("server_id must be a whole number.", StatusCodes.Status400BadRequest);
                    }

                    serverId = parsed;
                }

                if (!string.IsNullOrEmpty(identityText))
                {
                    if (!long.TryParse(identityText, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed) || parsed < 1)
                    {
                        return ErrorResult("identity_id must be a positive whole number.", StatusCodes.Status400BadRequest);
                    }

                    identityId = parsed;
                }

                if (!string.IsNullOrEmpty(beforeText) && (before = DarlingMcpAgentActivityTools.ParseCursor(beforeText)) is null)
                {
                    return ErrorResult("before must be the next_before value of an earlier answer.", StatusCodes.Status400BadRequest);
                }

                if (DarlingReadWindow.Validate(DarlingAgentActivityReader.PageHoursBack, asOfText, out var end) is not null)
                {
                    return ErrorResult("as_of must be the window_end value of an earlier answer.", StatusCodes.Status400BadRequest);
                }

                if (await AgentActivityBodyAsync(postgres, serverId, identityId, before, end, asOfText is null, context.RequestAborted) is not { } body)
                {
                    return ErrorResult("No monitored server has this server_id.", StatusCodes.Status404NotFound);
                }

                return DarlingWebStatementSweep.JsonText(body, "/api/agent-activity", logger, stopwatch.ElapsedMilliseconds, context.RequestAborted);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                DarlingWebFailureLog.Report(logger, "/api/agent-activity", stopwatch.ElapsedMilliseconds, ex, context.RequestAborted);
                return Results.Json(DarlingWebFailureLog.Body(ex), statusCode: DarlingWebFailureLog.StatusCode(ex));
            }
        });
    }

    /// <summary>The tool's own answer over the page's window, or null for an unknown server.</summary>
    internal static async Task<JsonObject?> AgentActivityBodyAsync(
        NpgsqlDataSource postgres, int? serverId, long? identityId, AgentActivityCursor? before, DateTime endUtc, bool endsNow, CancellationToken cancellationToken)
    {
        (string, string)? server = null;
        if (serverId is { } id)
        {
            await using var command = postgres.CreateCommand("SELECT server_name, COALESCE(display_name, server_name) FROM collect.servers WHERE server_id = $1");
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.AddWithValue(id);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            server = (reader.GetString(0), reader.GetString(1));
        }

        var filter = new AgentActivityFilter(serverId, endUtc.AddHours(-DarlingAgentActivityReader.PageHoursBack), endUtc, identityId);
        return JsonNode.Parse(await DarlingMcpAgentActivityTools.AnswerAsync(postgres, server, filter, before, AgentActivityRows, endsNow, cancellationToken))!.AsObject();
    }

    internal static async Task<JsonObject> AgentIdentitiesBodyAsync(NpgsqlDataSource postgres, int? serverId, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var start = nowUtc.AddDays(-AgentIdentityDays);
        var servers = await DarlingAgentPermissionReader.ReadServersAsync(postgres, McpCommandDeadlines.ReadSeconds, cancellationToken);
        var read = await DarlingAgentPermissionReader.ReadPermissionsAsync(
            postgres, serverId, DarlingMcpAgentPermissionTools.MaxIdentities, DarlingMcpAgentPermissionTools.MaxGrants, McpCommandDeadlines.ReadSeconds, cancellationToken);
        var changes = await DarlingAgentPermissionReader.ReadChangesAsync(
            postgres, serverId, null, start, nowUtc, null, AgentIdentityRows + 1, McpCommandDeadlines.ReadSeconds, cancellationToken);
        var alerts = await DarlingAgentPermissionReader.ReadAlertsAsync(
            postgres, serverId, start, nowUtc, AgentIdentityRows + 1, McpCommandDeadlines.ReadSeconds, cancellationToken);
        return new JsonObject
        {
            ["days"] = AgentIdentityDays,
            ["servers"] = new JsonArray(servers.Select(static s => (JsonNode)new JsonObject { ["server_id"] = s.ServerId, ["server_name"] = s.ServerName, ["address"] = s.Address }).ToArray()),
            ["mark_count"] = read.MarkCount,
            ["captured"] = read.Captured,
            ["identity_count"] = read.IdentityCount,
            ["identities"] = DarlingMcpAgentPermissionTools.IdentityNodes(read.Identities),
            ["changes_truncated"] = changes.Count > AgentIdentityRows,
            ["changes"] = DarlingMcpAgentPermissionTools.ChangeNodes(changes.Take(AgentIdentityRows)),
            ["alerts_truncated"] = alerts.Count > AgentIdentityRows,
            ["alerts"] = new JsonArray(alerts.Take(AgentIdentityRows).Select(static a => (JsonNode)new JsonObject
            {
                ["alert_time"] = PerformanceMonitor.Common.McpHelpers.FormatUtcInstant(a.AlertTimeUtc),
                ["server_id"] = a.ServerId,
                ["server_name"] = a.ServerName,
                ["metric_name"] = a.MetricName,
                ["detail"] = a.DetailText,
                ["sent"] = a.Sent,
                ["muted"] = a.Muted,
            }).ToArray()),
        };
    }
}
