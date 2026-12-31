/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The Alert Settings tab's Collection section (#12805), <c>GET</c> and <c>PUT /api/service-flags</c>. The write is
/// <c>update_service_flags</c>' own body, so the ranges are the tool's. MCP and web on/off, ports and tokens are not here:
/// darling.json owns them.
/// </summary>
internal static class DarlingWebServiceFlags
{
    private static readonly string[] s_flags =
    [
        "capture_plans", "query_store_backfill_enabled", "query_store_text_budget_mb", "max_concurrent_sweeps", "query_store_fetch_top_n",
        "query_text_trigram_index_enabled", "query_store_text_trigram_index_enabled",
        "plan_content_retention_days", "compose_statement_timeout_seconds", "plan_xml_compression",
    ];

    internal static async Task<(int Status, JsonNode Body)> ReadAsync(NpgsqlDataSource postgres, ILogger logger, CancellationToken ct)
    {
        try
        {
            await using var command = postgres.CreateCommand("SELECT paused, " + string.Join(", ", s_flags) + " FROM config.config_service WHERE id = 1");
            await using var reader = await command.ExecuteReaderAsync(ct);
            if (!await reader.ReadAsync(ct))
            {
                return (200, new JsonObject { ["status"] = "unavailable" });
            }

            var flags = new JsonObject { ["paused"] = reader.GetBoolean(0) };
            for (var i = 0; i < s_flags.Length; i++)
            {
                flags[s_flags[i]] = reader.IsDBNull(i + 1) ? null : JsonSerializer.SerializeToNode(reader.GetValue(i + 1));
            }

            return (200, new JsonObject { ["status"] = "ok", ["flags"] = flags });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(ex, "Web service flags read failed");
            return (500, new JsonObject { ["error"] = "The collection settings could not be read." });
        }
    }

    internal static async Task<(int Status, JsonNode Body)> SaveAsync(
        NpgsqlDataSource postgres, ILogger logger, JsonObject body, string editor, bool managedStore = false, bool adminWritesOff = false)
    {
        var fields = new List<string>();
        var status = 500;
        try
        {
            foreach (var (key, _) in body)
            {
                if (Array.IndexOf(s_flags, key) < 0)
                {
                    return (status = 400, new JsonObject { ["status"] = "invalid", ["error"] = "Unknown field: " + (key.Length > 60 ? key[..60] : key) + "." });
                }

                fields.Add(key);
            }

            T? Value<T>(string name) where T : struct => body[name] is { } node ? node.GetValue<T>() : null;
            string json;
            try
            {
                json = await DarlingMcpServiceFlagTools.UpdateServiceFlags(
                    postgres,
                    Value<bool>("capture_plans"), Value<bool>("query_store_backfill_enabled"), Value<int>("query_store_text_budget_mb"),
                    Value<int>("max_concurrent_sweeps"), Value<int>("query_store_fetch_top_n"),
                    Value<bool>("query_text_trigram_index_enabled"), Value<bool>("query_store_text_trigram_index_enabled"),
                    Value<int>("plan_content_retention_days"), Value<int>("compose_statement_timeout_seconds"),
                    body["plan_xml_compression"]?.GetValue<string>(), logger: logger, cancellationToken: CancellationToken.None);
            }
            catch (Exception ex) when (ex is FormatException or InvalidOperationException)
            {
                return (status = 400, new JsonObject { ["status"] = "invalid", ["error"] = "A value has the wrong type." });
            }

            var answer = JsonNode.Parse(json) as JsonObject;
            var message = answer?["message"]?.GetValue<string>() ?? string.Empty;
            var outcome = answer?["status"]?.GetValue<string>();
            if (outcome is not ("updated" or "invalid"))
            {
                logger.LogWarning("Web service flags write failed: {Message}", message);
            }

            return outcome switch
            {
                "updated" => (status = 200, answer!),
                "invalid" => (status = 400, new JsonObject { ["status"] = "invalid", ["error"] = message }),
                _ when message.Contains("permission denied", StringComparison.OrdinalIgnoreCase) =>
                    (status = 403, new JsonObject { ["error"] = DarlingWebStoreWrites.Refused("change collection settings", managedStore, "Change them in the Viewer app", adminWritesOff: adminWritesOff) }),
                _ => (status = 500, new JsonObject { ["error"] = "The settings could not be saved." }),
            };
        }
        finally
        {
            logger.LogInformation("Web service flags write by {Editor}: status {Status}, fields: {Fields}", editor, status, string.Join(", ", fields));
        }
    }
}
