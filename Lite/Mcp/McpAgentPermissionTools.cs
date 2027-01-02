/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.ComponentModel;
using System.Globalization;
using System.Text.Json.Nodes;
using ModelContextProtocol.Server;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitorLite.Mcp;

/// <summary>What the marked agent identities hold and how it changed (#14085), the twins of Darling's <c>DarlingMcpAgentPermissionTools</c>.</summary>
[McpServerToolType]
public sealed class McpAgentPermissionTools
{
    internal const int MaxIdentities = 100;
    internal const int MaxGrants = 1000;
    internal const int MaxChanges = 500;
    private const int MaxUnreadListed = 50;
    private const string Collector = "agent_permission_snapshots";

    [McpServerTool(Name = "get_agent_permissions"), Description(
        "What each marked agent identity (a SQL Server login or user that an AI agent uses) holds, on one server or on every server: roles, grants and logins from its newest capture, with the capture time and the databases that could not be read. <<GUIDE>> " +
        "identity_id is text, because it is larger than a JSON number holds exactly. identities[] has one entry per identity and server, because a mark for every server has its own capture on each one. capture_time is when that set was stored: an unchanged set is stored again once a day, so an older time means the collector has not read the server since. It is null when no capture is stored yet, which says nothing about what the identity holds. " +
        "grants[] lists administrative grants first (administrative true: sysadmin, CONTROL SERVER or db_owner), then roles, then single permissions. A grant held through a role is listed as the identity's own. row_type principal is the login with its sid, login_name is the name it has now, login_enabled means it can log in. An empty field is left out, and a grant with no database is at server scope. A DENY is listed with permission_state DENY and takes access away. " +
        "grant_count is the full count of the roles and permissions of the identity, without the login and database user rows. limit caps the rows of the whole answer, login and database user rows included. grants_truncated true means this identity holds more roles or permissions than are listed. rows_truncated true means any row is left out, so a missing login_name or login_enabled row says nothing: ask for one server or raise limit. identity_count counts every entry and identities_truncated says when the list is cut. " +
        "unread_databases[] names each scope of the capture that could not be read, with database null for the server's own permissions. carried true means the listed grants for it come from an earlier capture. carried false means no capture has read all of it, so what it grants is unknown and never none. absent true means the catalog does not have the identity. " +
        "Use get_agent_permission_changes for what was added or removed. Status words: empty (no identity is marked for the scope), unavailable (identities are marked and no capture is stored), not_collected (the server's engine has no such capture).")]
    public static async Task<string> GetAgentPermissions(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name. Omit it for every server.")] string? server_name = null,
        [Description("Most grants listed over the whole answer, 1 to 1000. Default 150.")] int limit = 150)
    {
        if (McpHelpers.ValidateTop(limit, MaxGrants) is { } badLimit)
        {
            return badLimit;
        }

        var (server, error) = Resolve(serverManager, server_name);
        if (error is not null)
        {
            return error;
        }

        try
        {
            var servers = await AgentIdentityServers.CoveredAsync(serverManager, dataService, server?.Id);
            var read = await new AgentIdentityStore(dataService.Database).ReadPermissionsAsync(servers, server?.Id, MaxIdentities, limit);
            if (!read.Captured)
            {
                return await NothingCapturedAsync(dataService, serverManager, read.MarkCount, server, null);
            }

            return new JsonObject
            {
                ["server"] = server?.Name,
                ["identity_count"] = read.IdentityCount,
                ["identities_truncated"] = read.IdentityCount > read.Identities.Count,
                ["identities"] = IdentityNodes(read.Identities),
            }.ToJsonString();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_agent_permissions", ex);
        }
    }

    [McpServerTool(Name = "get_agent_permission_changes"), Description(
        "The grants that appeared or vanished for the marked agent identities, newest first, for one server, one identity or the fleet over hours_back. <<GUIDE>> " +
        "identity_id and change_id are text. Each row is one difference between two captures. change is appeared or vanished. The change happened after previous_capture_time and at or before capture_time, so capture_time is when Lite saw it and not when somebody ran the GRANT. A null previous_capture_time is a first capture that did not find the identity. Lite cannot say who made the change. " +
        "widens_access true is an appeared role, grant or enabled login. A grant that only lost its grant option shows as an appeared GRANT with widens_access false. administrative true is sysadmin, CONTROL SERVER or db_owner. row_type absent that appeared means the identity is gone from the catalog, and absent that vanished means it is back. A principal row that vanished beside one that appeared is a login recreated with a new sid. " +
        "A first capture is a baseline and gives no rows, and so does the first read of a database that is new or could not be read before. A database that stops being readable gives no rows either: get_agent_permissions lists it as unread. " +
        "Rows are kept for 365 days, also after the identity is unmarked. count is the rows returned. truncated true means older rows of the window exist: call again with before set to next_before, as_of set to window_end and the rest unchanged. " +
        "starts_before_retention true means the window starts before retained_from, so its oldest changes may be deleted. " +
        "Status words: empty (captures exist and nothing changed in the window, or nothing is marked for the scope), unavailable (marked and no capture is stored, the window ends before the first capture, or no row is left of a window that starts before retained_from), not_collected (the server's engine has no such capture).")]
    public static async Task<string> GetAgentPermissionChanges(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name. Omit it for every server.")] string? server_name = null,
        [Description("Only this identity: the identity_id that get_agent_permissions shows, as text. A number above 9007199254740991 is refused.")] string? identity_id = null,
        [Description("Hours of changes ending at as_of. Default 168 (7 days).")] [HoursBackLimit(AgentIdentityStore.MaxHoursBack)] int hours_back = 168,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Most changes returned, 1 to 500. Default 100.")] int limit = 100,
        [Description("The next_before of the last page. Omit it for the first page.")] string? before = null)
    {
        if (McpHelpers.ValidateTop(limit, MaxChanges) is { } badLimit)
        {
            return badLimit;
        }

        long? identityId = null;
        if (identity_id is not null)
        {
            if (!TryParseId(identity_id, out var parsed))
            {
                return McpHelpers.Refusal("identity_id", "identity_id is a positive number from get_agent_permissions.");
            }

            identityId = parsed;
        }

        AgentChangeCursor? cursor = null;
        if (before is not null && (cursor = ParseCursor(before)) is null)
        {
            return McpHelpers.Refusal("before", "before is the next_before value of an earlier get_agent_permission_changes answer. Omit it for the first page.");
        }

        /* Read before the window is, so the longest window ending now does not start before it. */
        var retainedFrom = AgentIdentityStore.ChangesRetainedFromUtc();
        if (McpHelpers.ValidateWindow(hours_back, as_of, AgentIdentityStore.MaxHoursBack, out var windowEnd) is { } badWindow)
        {
            return badWindow;
        }

        var (server, error) = Resolve(serverManager, server_name);
        if (error is not null)
        {
            return error;
        }

        try
        {
            var store = new AgentIdentityStore(dataService.Database);
            var start = windowEnd.AddHours(-hours_back);
            var rows = await store.ReadChangesAsync(AgentIdentityServers.Names(serverManager), server?.Id, identityId, start, windowEnd, cursor, limit + 1);
            if (rows.Count == 0)
            {
                var deleted = start < retainedFrom
                    ? $" Changes are kept for 365 days, so a change from before {McpHelpers.FormatUtcInstant(retainedFrom)} may be deleted."
                    : null;
                var servers = await AgentIdentityServers.CoveredAsync(serverManager, dataService, server?.Id);
                var coverage = await store.ReadCoverageAsync(servers, server?.Id, identityId);
                if (coverage.FirstCaptureUtc is not { } first)
                {
                    return await NothingCapturedAsync(dataService, serverManager, coverage.MarkCount, server, identityId, deleted);
                }

                if (coverage.WatchedFromUtc > windowEnd)
                {
                    return McpHelpers.Status("unavailable",
                        $"No capture of agent permissions{On(server)}{ForIdentity(identityId)} is known from before the window ended at {McpHelpers.FormatUtcInstant(windowEnd)}. "
                        + $"The first known capture is from {McpHelpers.FormatUtcInstant(first)}, so a change before it is unknown.{deleted}");
                }

                var purged = first > windowEnd
                    ? $" The first known capture is from {McpHelpers.FormatUtcInstant(first)}. The identity was marked before the window ended, so earlier captures may be deleted."
                    : null;
                var none = $"No agent grant change{(cursor is null ? "" : " older than before")} is stored{On(server)}{ForIdentity(identityId)} in the {hours_back} hours ending {McpHelpers.FormatUtcInstant(windowEnd)}.";
                return McpHelpers.Status(deleted is null ? "empty" : "unavailable", none + purged + deleted);
            }

            var page = rows.Take(limit).ToList();
            var truncated = rows.Count > limit;

            return new JsonObject
            {
                ["server"] = server?.Name,
                ["hours_back"] = hours_back,
                ["window_start"] = McpHelpers.FormatUtcInstant(start),
                ["window_end"] = McpHelpers.FormatUtcInstant(windowEnd),
                ["starts_before_retention"] = start < retainedFrom,
                ["retained_from"] = McpHelpers.FormatUtcInstant(retainedFrom),
                ["count"] = page.Count,
                ["truncated"] = truncated,
                ["next_before"] = truncated ? $"{McpHelpers.FormatUtcInstant(page[^1].CaptureTimeUtc)}/{Id(page[^1].ChangeId)}" : null,
                ["changes"] = ChangeNodes(page),
            }.ToJsonString();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_agent_permission_changes", ex);
        }
    }

    /// <summary>An id as text: the ids are larger than 2^53, so a client that reads JSON numbers as doubles would change them.</summary>
    internal static string Id(long id) => id.ToString(CultureInfo.InvariantCulture);

    internal static bool TryParseId(string? text, out long id) =>
        long.TryParse(text?.Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out id) && id > 0;

    private static JsonArray IdentityNodes(IEnumerable<AgentIdentityPermissions> identities) => new(identities.Select(static i => (JsonNode)new JsonObject
    {
        ["identity_id"] = Id(i.Mark.Identity.IdentityId),
        ["principal_name"] = i.Mark.Identity.PrincipalName,
        ["kind"] = i.Mark.Identity.Kind,
        ["server_id"] = i.ServerId,
        ["server_name"] = i.ServerName,
        ["marked_on"] = i.Mark.ServerId is null ? "every server" : "this server",
        ["note"] = i.Mark.Note,
        ["capture_time"] = McpHelpers.FormatUtcInstant(i.CaptureTimeUtc),
        ["grant_set_hash"] = i.GrantSetHash,
        ["absent"] = i.Absent,
        ["unread_count"] = i.Unread.Count,
        ["unread_databases"] = new JsonArray(i.Unread.Take(MaxUnreadListed).Select(static u => (JsonNode)new JsonObject
        {
            ["database"] = u.DatabaseName.Length == 0 ? null : u.DatabaseName,
            ["carried"] = u.Carried,
        }).ToArray()),
        ["grant_count"] = i.GrantCount,
        ["grants_truncated"] = i.GrantsTruncated,
        ["rows_truncated"] = i.RowsTruncated,
        ["grants"] = new JsonArray(i.Grants.Select(static g => (JsonNode)GrantNode(g)).ToArray()),
    }).ToArray());

    private static JsonArray ChangeNodes(IEnumerable<AgentPermissionChangeRow> rows) => new(rows.Select(static r =>
    {
        var node = GrantNode(r.Change.Grant);
        node["change_id"] = Id(r.ChangeId);
        node["change"] = r.Change.Appeared ? "appeared" : "vanished";
        node["capture_time"] = McpHelpers.FormatUtcInstant(r.CaptureTimeUtc);
        node["previous_capture_time"] = McpHelpers.FormatUtcInstant(r.PreviousCaptureTimeUtc);
        node["server_id"] = r.ServerId;
        node["server_name"] = r.ServerName;
        node["identity_id"] = Id(r.IdentityId);
        node["principal_name"] = r.PrincipalName;
        node["kind"] = r.IdentityKind;
        node["widens_access"] = r.WidensAccess;
        return (JsonNode)node;
    }).ToArray());

    private static JsonObject GrantNode(AgentGrant grant)
    {
        var node = new JsonObject { ["row_type"] = grant.RowType, ["description"] = grant.Describe(), ["administrative"] = grant.IsAdministrative };
        foreach (var (name, value) in new[]
        {
            ("database_name", grant.DatabaseName), ("permission_name", grant.PermissionName), ("permission_state", grant.PermissionState),
            ("class_desc", grant.ClassDesc), ("schema_name", grant.SchemaName), ("object_name", grant.ObjectName), ("column_name", grant.ColumnName),
        })
        {
            if (value.Length > 0)
            {
                node[name] = value;
            }
        }

        return node;
    }

    private static ((int Id, string Name)? Server, string? Error) Resolve(ServerManager serverManager, string? serverName)
    {
        if (string.IsNullOrWhiteSpace(serverName))
        {
            return (null, null);
        }

        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, serverName);
        return error is null ? ((resolved.ServerId, resolved.DisplayName), null) : (null, error);
    }

    private static AgentChangeCursor? ParseCursor(string text)
    {
        var parts = text.Split('/');
        return parts.Length == 2
            && DateTime.TryParseExact(parts[0], "o", CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var time)
            && time.Kind == DateTimeKind.Utc
            && long.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var changeId)
                ? new AgentChangeCursor(time, changeId)
                : null;
    }

    private static string ForIdentity(long? identityId) => identityId is { } id ? $" for identity {Id(id)}" : "";

    private static string On((int Id, string Name)? server) => server is { } s ? $" on {s.Name}" : "";

    /// <summary>The answer when no capture is stored for the scope: the engine's gap first, then no mark, then a capture that is missing.
    /// <paramref name="deleted"/> says that rows of the window may be deleted, so having no mark is then no proof that nothing changed.</summary>
    private static async Task<string> NothingCapturedAsync(
        LocalDataService dataService, ServerManager serverManager, int markCount, (int Id, string Name)? server, long? identityId, string? deleted = null)
    {
        if (server is { } s && await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, s.Id, s.Name, Collector) is { } notCollected)
        {
            return notCollected;
        }

        if (markCount == 0)
        {
            StoreReadScope.NoteAnswersFromOwnRecords();
        }

        var noMark = deleted is null ? "empty" : "unavailable";
        if (markCount == 0 && identityId is { } id)
        {
            return McpHelpers.Status(noMark, $"No agent identity with identity_id {Id(id)} is marked{On(server)}. get_agent_permissions shows the ids.{deleted}");
        }

        return markCount == 0
            ? McpHelpers.Status(noMark, $"No agent identity is marked{On(server)}. An operator marks one in the Investigations window, or with mark_agent_identity, which is served when {McpWritePolicy.WritesSetting} is on.{deleted}")
            : McpHelpers.Status("unavailable",
                $"{CountText.Plural(markCount, "agent identity mark")} {(markCount == 1 ? "applies" : "apply")}{On(server)}{ForIdentity(identityId)} and no capture is stored. "
                + $"The {Collector} collector runs every hour, so a new mark has its first capture within the hour. After that, check the collector with get_collection_health.{deleted}");
    }
}
