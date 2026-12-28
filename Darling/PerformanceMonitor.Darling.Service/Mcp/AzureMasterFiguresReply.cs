/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// <c>master_figures_note</c> on the replies whose figures are <c>master</c>'s on an Azure SQL Database server added without a
/// database name (#13667). Every other server's reply has no such key.
/// </summary>
internal static class AzureMasterFiguresReply
{
    internal const string Key = "master_figures_note";

    /// <summary>The engine edition and the registry entry's database of server $1. No row for a server without an entry.</summary>
    internal const string EntrySql = @"
SELECT s.sql_engine_edition, c.database
FROM servers s
JOIN config_monitored_servers c ON c.server_id = s.server_id
WHERE s.server_id = $1";

    /// <summary>The note for this server, or null when it has none or the read failed.</summary>
    internal static async Task<string?> ReadAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand(EntrySql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken)) return null;

            return AzureMasterFigures.AppliesTo(reader.IsDBNull(0) ? null : reader.GetInt32(0), reader.IsDBNull(1) ? null : reader.GetString(1))
                ? AzureMasterFigures.Detail
                : null;
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }

    /// <summary><paramref name="json"/> with the note: at the top level of a data answer, under <c>hints</c> of a status envelope.
    /// The same string without a note, and for a failed or refused call.</summary>
    internal static string Attach(string json, string? note)
    {
        if (note is null) return json;

        var node = JsonNode.Parse(json)!.AsObject();
        if (!node.ContainsKey("message"))
        {
            node[Key] = note;
            DarlingMcpWindowNotice.KeepTrailingKeysLast(node);
            return node.ToJsonString(McpHelpers.JsonOptions);
        }

        if ((string?)node["status"] is "error" or "invalid") return json;

        if (node["hints"] is not JsonObject hints) node["hints"] = hints = new JsonObject();
        hints[Key] = note;
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>A reply's byte budget less what <see cref="Attach"/> adds to it.</summary>
    internal static int BudgetLess(string? note, int budgetBytes) =>
        note is null ? budgetBytes : budgetBytes - Encoding.UTF8.GetByteCount(JsonSerializer.Serialize(new JsonObject { [Key] = note }, McpHelpers.JsonOptions));
}
