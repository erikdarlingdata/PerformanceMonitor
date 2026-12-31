/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// The <c>master_figures_note</c> of the tools that answer CPU, waits, memory, tempdb or counters: an Azure SQL Database server added
/// without a database name answers its <c>master</c> database's own figures (#13667).
/// </summary>
internal static class McpMasterFigures
{
    internal const string NoteKey = "master_figures_note";

    /// <summary>The note for this server, or null when its figures are its own. A read that fails makes no claim.</summary>
    internal static async Task<string?> NoteAsync(LocalDataService dataService, ServerManager serverManager, int serverId)
    {
        var server = serverManager.GetEnabledServers()
            .FirstOrDefault(s => RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s)) == serverId);

        /* The name rules the note out without a store read for every server that names a database. */
        return server is not null
            && AzureMasterFigures.AppliesTo(PerformanceMonitor.Collectors.CollectorEngineCapability.AzureSqlDatabaseEngineEdition, server.DatabaseName)
            && AzureMasterFigures.AppliesTo(await McpEngineCapability.EngineEditionAsync(dataService, serverId), server.DatabaseName)
                ? AzureMasterFigures.Detail
                : null;
    }

    /// <summary>
    /// <paramref name="answer"/> with the note after <c>server</c>, or under <c>hints</c> on an <c>empty</c> or <c>unavailable</c>
    /// answer. Any other status word, and a null note, leave the answer as it is.
    /// </summary>
    internal static string With(string answer, string? note)
    {
        if (note is null || JsonNode.Parse(answer) is not JsonObject node)
        {
            return answer;
        }

        if (McpHelpers.IsEmptyOrUnavailableStatus(answer))
        {
            if (node["hints"] is not JsonObject hints)
            {
                node["hints"] = hints = new JsonObject();
            }

            hints[NoteKey] = note;
        }
        else if (node.ContainsKey("status"))
        {
            return answer;
        }
        else
        {
            node.Insert(node.ContainsKey("server") ? node.IndexOf("server") + 1 : 0, NoteKey, note);
        }

        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>The bytes a reply may hold before <see cref="With"/> adds the note, so the two together stay in the shared target.</summary>
    internal static int BudgetFor(string? note) =>
        note is null ? McpResponseBudget.DefaultBytes : McpResponseBudget.DefaultBytes - note.Length - NoteKey.Length - 16;

    internal static async Task<string> WithNoteAsync(LocalDataService dataService, ServerManager serverManager, int serverId, string answer) =>
        With(answer, await NoteAsync(dataService, serverManager, serverId));
}
