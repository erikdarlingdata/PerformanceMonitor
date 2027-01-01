/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */
using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>The agent identity tools (#14039), served only under <c>mcp.allowServerAdmin</c>. They use the store owner's connection.</summary>
[McpServerToolType]
public sealed class DarlingMcpAgentIdentityTools
{
    private const int MaxSuggestHours = 168;

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "mark_agent_identity"), Description(
        "Marks a SQL Server principal as an agent identity, on one server or on every server. Darling then snapshots what it holds each hour and alerts on a new grant, an administrative grant and an identity that vanished. Marking it again replaces its sid and note and keeps its id. It changes only the monitoring store. If an application also signs in with the login, its activity cannot be told apart from the agent's.")]
    public static Task<string> MarkAgentIdentity(
        [Description("The login or database user name, exactly as the server's catalog has it.")] string principal_name,
        StoreOwnerSource ownerSource,
        [Description("login (default), user_without_login or contained_user.")] string kind = AgentIdentity.Login,
        [Description("The server's full name, as list_servers shows it. Omit it to mark the principal on every server.")] string? server_name = null,
        [Description("The principal's sid as 0x and hexadecimal digits. Required for user_without_login and contained_user (sys.database_principals.sid). For a login it is optional: without it the login is found by name.")] string? sid = null,
        [Description("A short note, such as who owns the agent.")] string? note = null,
        CancellationToken cancellationToken = default) =>
        MarkAsync(ownerSource?.Read(), principal_name, kind, server_name, sid, note, DarlingMcpServerActionTools.ActorOf(), cancellationToken);

    internal static async Task<string> MarkAsync(
        NpgsqlDataSource? owner, string principalName, string kind, string? serverName, string? sid, string? note, string actor, CancellationToken ct)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(principalName) || principalName.Length > 128)
            {
                return Refuse("invalid", "principal_name is required and holds at most 128 characters.");
            }

            if (!AgentIdentity.Kinds.Contains(kind, StringComparer.Ordinal))
            {
                return Refuse("invalid", "kind is login, user_without_login or contained_user.");
            }

            byte[]? sidBytes = null;
            if (!string.IsNullOrWhiteSpace(sid) && !TryParseSid(sid.Trim(), out sidBytes))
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

            if (owner is null)
            {
                return NoOwner();
            }

            int? serverId = null;
            if (!string.IsNullOrWhiteSpace(serverName))
            {
                var (id, _, refusal) = await ResolveAsync(owner, serverName);
                if (refusal is not null)
                {
                    return refusal;
                }

                serverId = id;
            }

            var (identityId, replaced) = await AgentIdentityStore.MarkAsync(owner, serverId, principalName, kind, sidBytes, actor, note, McpCommandDeadlines.ReadSeconds, ct);
            var answer = new JsonObject
            {
                ["status"] = "marked",
                ["identity_id"] = identityId,
                ["principal_name"] = principalName,
                ["kind"] = kind,
                ["scope"] = serverId is null ? "every server" : serverName,
                ["undo"] = replaced is null
                    ? new JsonObject { ["tool"] = "unmark_agent_identity", ["arguments"] = new JsonObject { ["identity_id"] = identityId } }
                    : UndoOfRepeat(principalName, kind, serverId is null ? null : serverName, replaced),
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

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "unmark_agent_identity"), Description(
        "Removes an agent identity mark by its id. Darling stops the snapshots and alerts for it. Captures and changes already stored stay until their retention ends. It changes only the monitoring store.")]
    public static Task<string> UnmarkAgentIdentity(
        [Description("The identity_id that list_agent_identities shows.")] long identity_id,
        StoreOwnerSource ownerSource,
        CancellationToken cancellationToken = default) =>
        UnmarkAsync(ownerSource?.Read(), identity_id, cancellationToken);

    internal static async Task<string> UnmarkAsync(NpgsqlDataSource? owner, long identityId, CancellationToken ct)
    {
        try
        {
            if (owner is null)
            {
                return NoOwner();
            }

            return await AgentIdentityStore.UnmarkAsync(owner, identityId, McpCommandDeadlines.ReadSeconds, ct)
                ? new JsonObject { ["status"] = "unmarked", ["identity_id"] = identityId }.ToJsonString()
                : Refuse("not_found", $"No agent identity has the id {identityId}. Nothing was changed.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("unmark_agent_identity", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "list_agent_identities"), Description(
        "Lists the principals marked as agent identities: id, name, kind, sid, server (null is every server), scope (fleet is every server, server is a registered one, removed_server is one the service no longer has), who marked it, when, and the note.")]
    public static Task<string> ListAgentIdentities(StoreOwnerSource ownerSource, CancellationToken cancellationToken = default) =>
        ListAsync(ownerSource?.Read(), cancellationToken);

    internal static async Task<string> ListAsync(NpgsqlDataSource? owner, CancellationToken ct)
    {
        try
        {
            if (owner is null)
            {
                return NoOwner();
            }

            var marks = await AgentIdentityStore.ListAsync(owner, McpCommandDeadlines.ReadSeconds, ct);
            var servers = (await DarlingMcpServerAdminTools.LoadDefinitionsForRemovalAsync(owner))
                .Select(static d => d.Server).GroupBy(static s => s.ServerId).ToDictionary(static g => g.Key, static g => g.First().ServerName);
            return new JsonObject
            {
                ["identities"] = new JsonArray(marks.Select(m => (JsonNode)new JsonObject
                {
                    ["identity_id"] = m.Identity.IdentityId,
                    ["principal_name"] = m.Identity.PrincipalName,
                    ["kind"] = m.Identity.Kind,
                    ["sid"] = m.Identity.Sid is { } sid ? "0x" + Convert.ToHexString(sid) : null,
                    ["server_id"] = m.ServerId,
                    ["server_name"] = m.ServerId is { } id ? servers.GetValueOrDefault(id) : null,
                    ["scope"] = m.ServerId is not { } marked ? "fleet" : servers.ContainsKey(marked) ? "server" : "removed_server",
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

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "suggest_agent_identities"), Description(
        "Lists unmarked logins of one SQL Server whose sampled requests carry a program name of an MCP SDK or an agent framework. A hint only: it marks nothing, and it misses a login that ran no request while a sample was taken.")]
    public static Task<string> SuggestAgentIdentities(
        [Description("The server's full name, as list_servers shows it.")] string server_name,
        StoreOwnerSource ownerSource,
        [Description("How many hours of samples to read. Default 24.")] [HoursBackLimit(MaxSuggestHours)] int hours_back = 24,
        CancellationToken cancellationToken = default) =>
        SuggestAsync(ownerSource?.Read(), server_name, hours_back, cancellationToken);

    internal static async Task<string> SuggestAsync(NpgsqlDataSource? owner, string serverName, int hoursBack, CancellationToken ct)
    {
        try
        {
            if (DarlingReadWindow.ValidateHoursBack(hoursBack, MaxSuggestHours) is { } badWindow)
            {
                return badWindow;
            }

            if (owner is null)
            {
                return NoOwner();
            }

            var (serverId, storedName, refusal) = await ResolveAsync(owner, serverName);
            if (refusal is not null)
            {
                return refusal;
            }

            var windowEnd = DateTime.UtcNow;
            var windowStart = windowEnd.AddHours(-hoursBack);
            var logins = await AgentIdentityStore.SuggestAsync(owner, serverId, windowStart, McpCommandDeadlines.ReadSeconds, ct);
            var notice = await DarlingMcpWindowNotice.ReadForCollectorTableAsync(
                owner, "query_snapshots", storedName, windowStart, windowEnd, emptyAnswer: logins.Count == 0, logger: null, ct);
            return DarlingMcpWindowNotice.Attach(new JsonObject
            {
                ["server_name"] = serverName,
                ["hours_back"] = hoursBack,
                ["suggestions"] = new JsonArray(logins.Select(static l => (JsonNode)new JsonObject
                {
                    ["login_name"] = l.LoginName,
                    ["program_name"] = l.ProgramName,
                    ["last_seen"] = l.LastSeenUtc.ToString("o"),
                    ["database_name"] = l.DatabaseName,
                }).ToArray()),
            }.ToJsonString(), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("suggest_agent_identities", ex);
        }
    }

    private static async Task<(int ServerId, string ServerName, string? Refusal)> ResolveAsync(NpgsqlDataSource owner, string serverName)
    {
        var definitions = await DarlingMcpServerAdminTools.LoadDefinitionsForRemovalAsync(owner);
        var target = DarlingMcpServerAdminTools.ResolveForRemoval(definitions.Select(static d => d.Server).ToList(), serverName ?? "", nameClash: NameClash.Refuse);
        if (target.MatchedBy != "exact" || target.Candidates.Count != 1)
        {
            return (0, "", Refuse("not_found", "server_name is not the full name of one defined server. list_servers shows the names."));
        }

        var (serverId, storedName) = (target.Candidates[0].ServerId, target.Candidates[0].ServerName);
        await using var command = owner.CreateCommand("SELECT engine FROM config.config_monitored_servers WHERE server_id = $1");
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(serverId);
        return MonitoredEngineKind.ParseConfiguredEngine(await command.ExecuteScalarAsync() as string) == CollectorTargetEngine.PostgreSql
            ? (0, "", Refuse("not_for_engine", "Agent identities cover SQL Server only."))
            : (serverId, storedName, null);
    }

    private static bool TryParseSid(string text, out byte[]? sid)
    {
        sid = null;
        if (!text.StartsWith("0x", StringComparison.OrdinalIgnoreCase) || text.Length is < 4 or > 172 || text.Length % 2 != 0
            || !text.AsSpan(2).ToString().All(char.IsAsciiHexDigit))
        {
            return false;
        }

        sid = Convert.FromHexString(text.AsSpan(2));
        return true;
    }

    private static string NoOwner() => Refuse("no_owner_source", "The service has not published its store owner connection yet. Nothing was read or changed.");

    private static string Refuse(string code, string message) =>
        new JsonObject { ["status"] = "refused", ["code"] = code, ["message"] = message }.ToJsonString();
}
