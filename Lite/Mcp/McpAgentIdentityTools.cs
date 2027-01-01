/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.ComponentModel;
using System.Text.Json.Nodes;
using ModelContextProtocol.Server;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// The agent identity tools (#14085), the twins of Darling's <c>DarlingMcpAgentIdentityTools</c>. The mark and unmark tools are writes
/// (<see cref="McpWritePolicy.WriteTools"/>). An identity_id is text here, see <see cref="McpAgentPermissionTools.Id"/>.
/// </summary>
[McpServerToolType]
public sealed class McpAgentIdentityTools
{
    internal const string MarkedBy = "mcp";
    private const int MaxSuggestHours = 168;

    [McpServerTool(Name = "mark_agent_identity"), Description(
        "Write: marks a SQL Server principal as an agent identity, on one server or on every server. Lite then snapshots what it holds each hour and alerts on a new grant, an administrative grant and an identity that vanished. Marking it again replaces its sid and note and keeps its id. It changes only the monitoring store. If an application also signs in with the login, its activity cannot be told apart from the agent's. Served only when mcp_allow_writes is true.")]
    public static async Task<string> MarkAgentIdentity(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("The login or database user name, exactly as the server's catalog has it.")] string principal_name,
        [Description("login (default), user_without_login or contained_user.")] string kind = AgentIdentity.Login,
        [Description("The server's full name, as list_servers shows it. Omit it to mark the principal on every server.")] string? server_name = null,
        [Description("The principal's sid as 0x and hexadecimal digits. Required for user_without_login and contained_user (sys.database_principals.sid). For a login it is optional: without it the login is found by name.")] string? sid = null,
        [Description("A short note, such as who owns the agent.")] string? note = null)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(principal_name) || principal_name.Length > 128)
            {
                return Refuse("invalid", "principal_name is required and holds at most 128 characters.");
            }

            if (!AgentIdentity.Kinds.Contains(kind, StringComparer.Ordinal))
            {
                return Refuse("invalid", "kind is login, user_without_login or contained_user.");
            }

            byte[]? sidBytes = null;
            if (!string.IsNullOrWhiteSpace(sid) && !AgentIdentityStore.TryParseSid(sid.Trim(), out sidBytes))
            {
                return Refuse("invalid", "sid is 0x followed by an even number of hexadecimal digits, at most 85 bytes.");
            }

            if (sidBytes is null && kind != AgentIdentity.Login)
            {
                return Refuse("invalid", "A user_without_login or contained_user needs its sid, because it is matched by sid in each database.");
            }

            if (note?.Length > 1000)
            {
                return Refuse("invalid", "note holds at most 1000 characters.");
            }

            int? serverId = null;
            if (!string.IsNullOrWhiteSpace(server_name))
            {
                if (Resolve(serverManager, server_name) is not { } server)
                {
                    return NoServer();
                }

                serverId = server.ServerId;
            }

            var (identityId, replaced) = await new AgentIdentityStore(dataService.Database).MarkAsync(serverId, principal_name, kind, sidBytes, MarkedBy, note);
            var answer = new JsonObject
            {
                ["status"] = "marked",
                ["identity_id"] = McpAgentPermissionTools.Id(identityId),
                ["principal_name"] = principal_name,
                ["kind"] = kind,
                ["scope"] = serverId is null ? "every server" : server_name,
                ["undo"] = replaced is null
                    ? new JsonObject
                    {
                        ["tool"] = "unmark_agent_identity",
                        ["arguments"] = new JsonObject { ["identity_id"] = McpAgentPermissionTools.Id(identityId) },
                    }
                    : UndoOfRepeat(principal_name, kind, serverId is null ? null : server_name, replaced),
            };
            if (replaced is not null)
            {
                answer["undo_note"] = "The mark already existed and keeps its id. This call replaced its sid and note, who marked it and when. The undo marks it again with the earlier sid and note.";
            }

            return answer.ToJsonString();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("mark_agent_identity", ex);
        }
    }

    private static JsonObject UndoOfRepeat(string principalName, string kind, string? serverName, ReplacedAgentMark replaced)
    {
        var arguments = new JsonObject { ["principal_name"] = principalName, ["kind"] = kind };
        if (serverName is not null)
        {
            arguments["server_name"] = serverName;
        }

        if (replaced.Sid is { } sid)
        {
            arguments["sid"] = "0x" + Convert.ToHexString(sid);
        }

        if (replaced.Note is not null)
        {
            arguments["note"] = replaced.Note;
        }

        return new JsonObject { ["tool"] = "mark_agent_identity", ["arguments"] = arguments };
    }

    [McpServerTool(Name = "unmark_agent_identity"), Description(
        "Write: removes an agent identity mark by its id. Lite stops the snapshots and alerts for it. Captures and changes already stored stay until their retention ends. It changes only the monitoring store. Served only when mcp_allow_writes is true.")]
    public static async Task<string> UnmarkAgentIdentity(
        LocalDataService dataService,
        [Description("The identity_id that list_agent_identities shows, as text. A number above 9007199254740991 is refused.")] string identity_id)
    {
        try
        {
            if (!McpAgentPermissionTools.TryParseId(identity_id, out var id))
            {
                return Refuse("invalid", "identity_id is a positive number from list_agent_identities.");
            }

            return await new AgentIdentityStore(dataService.Database).UnmarkAsync(id)
                ? new JsonObject { ["status"] = "unmarked", ["identity_id"] = McpAgentPermissionTools.Id(id) }.ToJsonString()
                : Refuse("not_found", $"No agent identity has the id {McpAgentPermissionTools.Id(id)}. Nothing was changed.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("unmark_agent_identity", ex);
        }
    }

    [McpServerTool(Name = "list_agent_identities"), Description(
        "Lists the principals marked as agent identities: id (as text), name, kind, sid, scope (fleet is every server, server is one, removed_server is one that Lite no longer has), server, who marked it, when, and the note.")]
    public static async Task<string> ListAgentIdentities(LocalDataService dataService, ServerManager serverManager)
    {
        try
        {
            var marks = await new AgentIdentityStore(dataService.Database).ListAsync();
            var servers = AgentIdentityServers.Names(serverManager);
            return new JsonObject
            {
                ["identities"] = new JsonArray(marks.Select(m => (JsonNode)new JsonObject
                {
                    ["identity_id"] = McpAgentPermissionTools.Id(m.Identity.IdentityId),
                    ["principal_name"] = m.Identity.PrincipalName,
                    ["kind"] = m.Identity.Kind,
                    ["sid"] = m.Identity.Sid is { } sid ? "0x" + Convert.ToHexString(sid) : null,
                    ["scope"] = m.ServerId is not { } marked ? "fleet" : servers.ContainsKey(marked) ? "server" : "removed_server",
                    ["server_id"] = m.ServerId,
                    ["server_name"] = m.ServerId is { } id ? servers.GetValueOrDefault(id) : null,
                    ["marked_by"] = m.MarkedBy,
                    ["marked_at"] = m.MarkedAtUtc.ToString("o"),
                    ["note"] = m.Note,
                }).ToArray()),
            }.ToJsonString();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("list_agent_identities", ex);
        }
    }

    [McpServerTool(Name = "suggest_agent_identities"), Description(
        "Lists unmarked logins of one SQL Server whose sampled requests carry a program name of an MCP SDK or an agent framework. A hint only: it marks nothing, and it misses a login that ran no request while a sample was taken.")]
    public static async Task<string> SuggestAgentIdentities(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("The server's full name, as list_servers shows it.")] string server_name,
        [Description("How many hours of samples to read. Default 24.")] [HoursBackLimit(MaxSuggestHours)] int hours_back = 24)
    {
        try
        {
            if (McpHelpers.ValidateHoursBack(hours_back, MaxSuggestHours) is { } badWindow)
            {
                return badWindow;
            }

            if (Resolve(serverManager, server_name) is not { } server)
            {
                return NoServer();
            }

            var end = DateTime.UtcNow;
            var start = end.AddHours(-hours_back);
            var logins = await new AgentIdentityStore(dataService.Database).SuggestAsync(server.ServerId, start);
            var answer = new JsonObject
            {
                ["server_name"] = server_name,
                ["hours_back"] = hours_back,
                ["suggestions"] = new JsonArray(logins.Select(static l => (JsonNode)new JsonObject
                {
                    ["login_name"] = l.LoginName,
                    ["program_name"] = l.ProgramName,
                    ["last_seen"] = l.LastSeenUtc.ToString("o"),
                    ["database_name"] = l.DatabaseName,
                }).ToArray()),
            };
            McpQueryTools.AddNoticeKeys(answer, await McpQueryTools.WindowNoticeAsync(
                () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.QuerySnapshots, server.ServerId, start, end), start, end, "query_snapshots",
                emptyAnswer: logins.Count == 0));
            return answer.ToJsonString();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("suggest_agent_identities", ex);
        }
    }

    /// <summary>The one registered server with exactly this name. A write must not guess, so a partial or shared name picks none.</summary>
    private static ServerResolver.ServerCandidate? Resolve(ServerManager serverManager, string serverName)
    {
        var match = ServerResolver.MatchCandidates(serverManager.GetAllServers(), serverName);
        return match is { MatchedBy: "exact", Candidates.Count: 1 } ? match.Candidates[0] : null;
    }

    private static string NoServer() => Refuse("not_found", "server_name is not the full name of one defined server. list_servers shows the names.");

    private static string Refuse(string code, string message) =>
        new JsonObject { ["status"] = "refused", ["code"] = code, ["message"] = message }.ToJsonString();
}
