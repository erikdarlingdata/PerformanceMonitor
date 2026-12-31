/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Investigations;

namespace PerformanceMonitor.Darling.Service.Mcp;

/* #12805: what the web Investigations page draws and the Viewer's window shows, but the MCP answers do not carry: verdict and close reason
   per request, and one request's alerts. Added to the web reads only, so the tools' answers are unchanged. */
public sealed partial class DarlingMcpInvestigationTools
{
    /// <summary>The web read of <c>list_investigation_requests</c>: the tool's answer with verdict and closed_reason on each row.</summary>
    internal static async Task<string> WebListAsync(NpgsqlDataSource postgres, string? state, string? server_name, string? family, int limit,
        string? held, CancellationToken cancellationToken) =>
        await WithRequestExtrasAsync(postgres,
            await ListInvestigationRequests(postgres, state, server_name, family, limit, held, cancellationToken), null, "list_investigation_requests", cancellationToken);

    /// <summary>The web read of <c>get_investigation_reports</c>: the answer at full detail with the same two keys, and for one request its alerts.</summary>
    internal static async Task<string> WebReportsAsync(NpgsqlDataSource postgres, string? server_name, string? request_id, int hours_back,
        CancellationToken cancellationToken) =>
        await WithRequestExtrasAsync(postgres,
            await ReportsAsync(postgres, McpDataDetail.Full, server_name, request_id, hours_back, cancellationToken),
            request_id, "get_investigation_reports", cancellationToken);

    private static async Task<string> WithRequestExtrasAsync(NpgsqlDataSource postgres, string answer, string? requestId,
        string operation, CancellationToken cancellationToken)
    {
        /* A refusal or an error envelope has no requests array and goes back as it is. */
        if (JsonNode.Parse(answer) is not JsonObject body || body["requests"] is not JsonArray requests || requests.Count == 0)
            return answer;

        try
        {
            var store = Store(postgres);
            var rows = new List<(Guid Id, JsonObject Row)>();
            foreach (var row in requests.OfType<JsonObject>())
            {
                if (Guid.TryParse(row["request_id"]?.ToString(), out var id))
                    rows.Add((id, row));
            }

            var extras = await store.ReadRequestExtrasAsync(rows.Select(r => r.Id).ToArray(), cancellationToken);
            foreach (var (id, row) in rows)
            {
                extras.TryGetValue(id, out var extra);
                row["verdict"] = extra.Verdict;
                row["closed_reason"] = extra.ClosedReason;
            }

            if (Guid.TryParse(requestId, out var one))
            {
                var alerts = new JsonArray();
                foreach (var alert in await store.ReadRequestAlertListAsync(one, cancellationToken))
                {
                    alerts.Add((JsonNode)new JsonObject
                    {
                        ["alert_time"] = alert.AlertTime.ToString("o", CultureInfo.InvariantCulture),
                        ["metric_name"] = alert.MetricName,
                    });
                }

                body["alerts"] = alerts;
            }

            return body.ToJsonString(McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError(operation, ex);
        }
    }
}
