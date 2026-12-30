/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography;
using System.Text;

namespace PerformanceMonitor.Collectors;

/// <summary>A principal an operator marked as an agent (#14039). A login with no <see cref="Sid"/> is found by name.</summary>
/// <remarks><see cref="EveryServer"/> is true for a mark that names no server, so a server without the identity is expected.</remarks>
public sealed record AgentIdentity(long IdentityId, string PrincipalName, string Kind, byte[]? Sid, bool EveryServer = false)
{
    public const string Login = "login";
    public const string UserWithoutLogin = "user_without_login";
    public const string ContainedUser = "contained_user";

    public static readonly IReadOnlyList<string> Kinds = [Login, UserWithoutLogin, ContainedUser];
}

/// <summary>
/// One thing an agent identity holds on a server. <see cref="DatabaseName"/> is empty at server scope. The ids are stored for
/// reference only: they differ between databases and change when an object is recreated, so <see cref="Key"/> leaves them out.
/// </summary>
public sealed record AgentGrant(
    string RowType,
    string DatabaseName = "",
    string PermissionName = "",
    string PermissionState = "",
    string ClassDesc = "",
    string SchemaName = "",
    string ObjectName = "",
    string ColumnName = "",
    int MajorId = 0,
    int MinorId = 0)
{
    /// <summary>The login itself, with its sid as the target, so a login recreated under its name shows as a change.</summary>
    public const string Principal = "principal";
    public const string LoginEnabled = "login_enabled";

    /// <summary>The name the catalog has for the login now. A login marked by sid keeps its mark when it is renamed.</summary>
    public const string LoginName = "login_name";

    public const string ServerRole = "server_role";
    public const string ServerPermission = "server_permission";
    public const string DatabaseUser = "database_user";
    public const string DatabaseRole = "database_role";
    public const string DatabasePermission = "database_permission";

    /// <summary>The catalog does not have the identity. In a change, <see cref="NeverFound"/> says that no earlier capture had it.</summary>
    public const string Absent = "absent";

    /// <summary>The scope could not be read. <see cref="PermissionState"/> says whether an earlier capture did read it.</summary>
    public const string Unread = "unread";

    /// <summary>The database was read and has no user for the identity, so a later grant there is new and not a baseline.</summary>
    public const string NoDatabaseUser = "no_database_user";

    public const string NeverRead = "NEVER_READ";
    public const string Carried = "CARRIED";
    public const string NeverFound = "NEVER_FOUND";

    public (string, string, string, string, string, string, string, string) Key =>
        (RowType, DatabaseName, PermissionName, PermissionState, ClassDesc, SchemaName, ObjectName, ColumnName);

    /// <summary>True for a row that says how a scope was read. It is not a grant.</summary>
    public bool IsScopeMarker => RowType is Unread or NoDatabaseUser;

    /// <summary>True for a role or a permission. The login, its name and state, and a database user are what holds them (#14135).</summary>
    public bool IsRoleOrPermission => RowType is ServerRole or ServerPermission or DatabaseRole or DatabasePermission;

    private bool IsGranted => PermissionState is "GRANT" or "GRANT_WITH_GRANT_OPTION";

    /// <summary>sysadmin, CONTROL SERVER or db_owner.</summary>
    public bool IsAdministrative =>
        (RowType == ServerRole && ObjectName == "sysadmin")
        || (RowType == ServerPermission && PermissionName == "CONTROL SERVER" && IsGranted)
        || (RowType == DatabaseRole && ObjectName == "db_owner");

    /// <summary>True when a new row of this kind lets the identity do more. A DENY does not.</summary>
    public bool WidensAccess =>
        RowType is ServerRole or DatabaseRole or LoginEnabled
        || (RowType is ServerPermission or DatabasePermission && IsGranted);

    /// <summary>A plain grant is the permission's name alone. Any other state, such as DENY, comes before it.</summary>
    private string Permission => PermissionState switch
    {
        "GRANT" => PermissionName,
        "GRANT_WITH_GRANT_OPTION" => $"{PermissionName} with grant option",
        _ => $"{PermissionState} {PermissionName}",
    };

    /// <summary>The grant as one line of text, for an alert, a list and the MCP tools.</summary>
    public string Describe()
    {
        var where = DatabaseName.Length == 0 ? "" : $" in database {DatabaseName}";
        var target = string.Join(".", new[] { SchemaName, ObjectName, ColumnName }.Where(static p => p.Length > 0));
        return RowType switch
        {
            Principal => $"login with sid {ObjectName}",
            LoginEnabled => "login enabled",
            LoginName => $"login name {ObjectName}",
            ServerRole => $"server role {ObjectName}",
            DatabaseRole => $"database role {ObjectName}{where}",
            DatabaseUser => $"database user {ObjectName}{where}",
            Absent => "not in the catalog",
            NoDatabaseUser => $"no user{where}",
            Unread => DatabaseName.Length == 0 ? "server permissions could not be read" : $"permissions{where} could not be read",
            _ => $"{Permission}{(target.Length == 0 ? "" : $" on {target}")}{where}",
        };
    }
}

/// <summary>One grant that appeared or vanished between two captures.</summary>
public sealed record AgentGrantChange(bool Appeared, AgentGrant Grant);

/// <summary>The comparison of two captures of one identity's grants (#14039).</summary>
public static class AgentPermissionDiff
{
    /// <summary>A hash of the whole set. Row order, repeated rows and catalog ids do not change it.</summary>
    public static string Hash(IEnumerable<AgentGrant> grants)
    {
        ArgumentNullException.ThrowIfNull(grants);

        /* Each part carries its length, so two sets whose parts join to the same text still differ. */
        var lines = grants.Select(static g =>
        {
            var k = g.Key;
            var parts = new[] { k.Item1, k.Item2, k.Item3, k.Item4, k.Item5, k.Item6, k.Item7, k.Item8 };
            return string.Concat(parts.Select(static p => $"{p.Length}:{p}"));
        }).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal);
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join('\n', lines))));
    }

    /// <summary>
    /// Fills each scope this capture could not read with what the previous capture holds for it, so a blind spot never reads as
    /// revoked grants. A scope that no capture has read stays <see cref="AgentGrant.NeverRead"/>.
    /// </summary>
    public static List<AgentGrant> CarryForward(IReadOnlyList<AgentGrant>? previous, IReadOnlyList<AgentGrant> current)
    {
        ArgumentNullException.ThrowIfNull(current);

        /* A user is found only by reading databases, so while one is unread an absent user stays absent until it is seen. */
        if (previous?.FirstOrDefault(static g => g.RowType == AgentGrant.Absent) is { } absent
            && current.Any(static g => g.RowType == AgentGrant.Unread)
            && !current.Any(static g => g.RowType is AgentGrant.Absent or AgentGrant.Principal or AgentGrant.DatabaseUser))
        {
            current = [.. current, absent];
        }

        var unread = current.Where(static g => g.RowType == AgentGrant.Unread).Select(static g => g.DatabaseName).ToHashSet(StringComparer.Ordinal);
        if (unread.Count == 0)
        {
            return current.ToList();
        }

        var result = current.Where(g => g.RowType != AgentGrant.Unread && !unread.Contains(g.DatabaseName)).ToList();
        var readBefore = ReadScopes(previous);
        foreach (var scope in unread)
        {
            var carried = readBefore.Contains(scope);
            result.Add(new AgentGrant(AgentGrant.Unread, scope, PermissionState: carried ? AgentGrant.Carried : AgentGrant.NeverRead));
            if (carried)
            {
                result.AddRange(previous!.Where(g => g.DatabaseName == scope && g.RowType != AgentGrant.Unread));
            }
            else
            {
                /* What a partly readable scope did show is kept: it is true, and only its completeness is unknown. */
                result.AddRange(current.Where(g => g.DatabaseName == scope && g.RowType != AgentGrant.Unread));
            }
        }

        return result;
    }

    /// <summary>
    /// The grants that differ. No previous capture gives no change, except that an identity the catalog does not have is
    /// reported, as <see cref="AgentGrant.NeverFound"/> when the previous capture did not have it either.
    /// A scope read for the first time is a baseline, so its grants are not changes.
    /// </summary>
    public static List<AgentGrantChange> Compare(IReadOnlyList<AgentGrant>? previous, IReadOnlyList<AgentGrant> current)
    {
        ArgumentNullException.ThrowIfNull(current);

        if (previous is null)
        {
            return current.Where(static g => g.RowType == AgentGrant.Absent).Select(static g => NotFound(g)).ToList();
        }

        var hadIdentity = previous.Any(static g => g.RowType is AgentGrant.Principal or AgentGrant.DatabaseUser);
        var readBefore = ReadScopes(previous);
        var before = previous.Where(static g => !g.IsScopeMarker).DistinctBy(static g => g.Key).ToDictionary(static g => g.Key);
        var after = current.Where(static g => !g.IsScopeMarker).DistinctBy(static g => g.Key).ToDictionary(static g => g.Key);
        return after.Where(p => !before.ContainsKey(p.Key)
                && (p.Value.RowType == AgentGrant.Absent || readBefore.Contains(p.Value.DatabaseName)))
                .Select(p => p.Value.RowType == AgentGrant.Absent && !hadIdentity ? NotFound(p.Value) : new AgentGrantChange(true, p.Value))
            .Concat(before.Where(p => !after.ContainsKey(p.Key) && readBefore.Contains(p.Value.DatabaseName)).Select(static p => new AgentGrantChange(false, p.Value)))
            .ToList();
    }

    private static AgentGrantChange NotFound(AgentGrant absent) => new(true, absent with { PermissionState = AgentGrant.NeverFound });

    /// <summary>The new grants that widen access. Losing only the grant option is not one of them.</summary>
    public static List<AgentGrant> Escalations(IReadOnlyList<AgentGrantChange> changes)
    {
        ArgumentNullException.ThrowIfNull(changes);

        var vanished = changes.Where(static c => !c.Appeared).Select(static c => c.Grant.Key).ToHashSet();
        return changes
            .Where(c => c.Appeared && c.Grant.WidensAccess
                && !(c.Grant.PermissionState == "GRANT"
                    && vanished.Contains((c.Grant with { PermissionState = "GRANT_WITH_GRANT_OPTION" }).Key)))
            .Select(static c => c.Grant)
            .ToList();
    }

    /// <summary>The scopes a capture holds an answer for. A database it has no row for is one the server did not have then.</summary>
    private static HashSet<string> ReadScopes(IReadOnlyList<AgentGrant>? capture)
    {
        if (capture is null)
        {
            return [];
        }

        var scopes = capture.Select(static g => g.DatabaseName).Append("").ToHashSet(StringComparer.Ordinal);
        scopes.ExceptWith(capture.Where(static g => g.RowType == AgentGrant.Unread && g.PermissionState == AgentGrant.NeverRead).Select(static g => g.DatabaseName));
        return scopes;
    }
}

/// <summary>The program names that suggest an agent or an MCP server (#14039). A match is a hint and never marks a login.</summary>
public static class AgentProgramPatterns
{
    /// <summary>Case-insensitive LIKE patterns. A plain driver name such as pyodbc is left out, because most applications send one.</summary>
    public static readonly IReadOnlyList<string> LikePatterns =
    [
        "%mcp%", "%modelcontextprotocol%", "%model context protocol%", "%langchain%", "%langgraph%", "%llamaindex%", "%llama-index%",
        "%crewai%", "%autogen%", "%semantic kernel%", "%semantic-kernel%", "%semantickernel%", "%pydantic-ai%", "%openai%",
        "%anthropic%", "%claude%", "%copilot%", "%codex%",
    ];
}
