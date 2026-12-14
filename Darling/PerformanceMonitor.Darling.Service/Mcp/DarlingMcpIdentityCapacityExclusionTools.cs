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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The Identity Capacity exclusion tools (#10154): <c>get_identity_capacity_exclusions</c> lists, <c>set_identity_capacity_exclusion</c> sets and
/// <c>remove_identity_capacity_exclusion</c> removes the identity columns an operator excludes from Identity Capacity: a column whose values are
/// assigned by hand (with <c>IDENTITY_INSERT</c>, reusing the gaps, or on the negative side too), so its percent used does not say the table is
/// running out. One exclusion covers one server or every server, and names the database with <c>LIKE</c> because the same table lives in many
/// client databases. All three run <see cref="IdentityCapacityExclusionStore"/>. The writes are served only with <c>mcp.allowWrites</c> and are on
/// <see cref="DarlingMcpWritePolicy.NeverAgentTools"/>: an exclusion silences a column for the alert, the card and the fleet tile, so an agent
/// working an alert never sets one, the same ruling as <c>set_database_state_expected</c>.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpIdentityCapacityExclusionTools
{
    private static readonly Regex SetByShape = new("^[A-Za-z0-9._:-]{1,64}$", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_identity_capacity_exclusions"), Description(
        "Lists the Identity Capacity exclusions: the identity columns an operator excluded because their values are managed by hand, so their percent used does not mean the table is running out. " +
        "<<GUIDE>>" +
        "Each row: id, scope (server or all_servers), server (null for all_servers), database_pattern (a database name or a LIKE pattern: % any run of characters, _ one character; compared without case), schema, table, column (compared without case), reason, set_by, updated_at. " +
        "An excluded column still shows in get_identity_capacity with excluded true and its own band, but neither the server's card, the fleet tile nor the Identity Capacity alert counts it. " +
        "server_name lists only the exclusions that cover that server (its own and the all_servers ones); omit it for every exclusion. Reads only the store's configuration. " +
        "Change them with set_identity_capacity_exclusion and remove_identity_capacity_exclusion.")]
    public static async Task<string> GetIdentityCapacityExclusions(
        NpgsqlDataSource postgres,
        [Description("Optional: only the exclusions that cover this server (the name list_servers shows, or a unique part of it).")] string? server_name = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            int? serverId = null;
            string? server = null;
            if (!string.IsNullOrWhiteSpace(server_name))
            {
                var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
                if (error is not null)
                {
                    return error;
                }

                serverId = resolved.ServerId;
                server = resolved.DisplayName;
            }

            var rows = await IdentityCapacityExclusionStore.ReadAsync(postgres, serverId, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (rows.Count == 0)
            {
                return DarlingMcpAlertTools.Outcome("empty", server is null
                    ? "No Identity Capacity exclusion is set: every identity column is judged."
                    : $"No Identity Capacity exclusion covers server '{server}': every identity column on it is judged.");
            }

            return JsonSerializer.Serialize(new
            {
                server,
                count = rows.Count,
                exclusions = rows.Select(Node),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_identity_capacity_exclusions", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "set_identity_capacity_exclusion"), Description(
        "Excludes one identity column from Identity Capacity, on one server or on every server, with the reason: the column keeps showing in get_identity_capacity (excluded true, with its own band), but neither the server's card, the fleet tile nor the Identity Capacity alert counts it. Changes shared alert configuration. Returns previous and the undo call." +
        "<<GUIDE>>" +
        "For a column whose values are assigned by hand (IDENTITY_INSERT reusing the gaps left by deletes, or a range that also uses the negative side), where percent used does not say the table is running out. " +
        "database_pattern is a database name or a LIKE pattern (% any run of characters, _ one character), so one exclusion covers the same table in many client databases; schema_name, table_name and column_name are exact names. All four are compared without case, and a name in [brackets] is read without them. " +
        "Omit server_name to cover every server. One exclusion per scope (server or every server, plus the four names): setting it again replaces the reason. " +
        "Writes only config.identity_capacity_exclusions, one row; the next read uses it (the alert on its next pass). The names are not checked against a scan: get_identity_capacity shows excluded true on the column once it matches. " +
        "Answer: {status:\"set\"|\"updated\"|\"unchanged\", exclusion, previous: {reason} or null, undo: {tool, arguments}}. Needs mcp.allowWrites or a named operator token; an agent investigation can never call it.")]
    public static async Task<string> SetIdentityCapacityExclusion(
        NpgsqlDataSource postgres,
        [Description("The database: a name, or a LIKE pattern (% any run of characters, _ one character), e.g. 'Client%'.")] string database_pattern,
        [Description("The schema of the table, e.g. dbo.")] string schema_name,
        [Description("The table.")] string table_name,
        [Description("The identity column.")] string column_name,
        [Description("Why the column is excluded, e.g. 'IDs assigned with IDENTITY_INSERT, gaps reused'. Shown beside the column.")] string reason,
        [Description("Optional: the one server it covers (the name list_servers shows, or a unique part of it). Omit for every server.")] string? server_name = null,
        [Description("Who made the change. 1-64 of A-Za-z0-9._:-. Default mcp.")] string? set_by = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var refusals = new[]
            {
                Name("database_pattern", database_pattern, out var database),
                Name("schema_name", schema_name, out var schema),
                Name("table_name", table_name, out var table),
                Name("column_name", column_name, out var column),
            };
            var invalid = refusals.FirstOrDefault(r => r is not null);
            if (invalid is not null)
            {
                return DarlingMcpAlertTools.Outcome("invalid", invalid + " Nothing was changed.");
            }

            var why = reason?.Trim() ?? "";
            if (why.Length == 0 || why.Length > IdentityCapacityExclusionStore.MaxReasonLength)
            {
                return DarlingMcpAlertTools.Outcome("invalid",
                    $"reason is required, at most {IdentityCapacityExclusionStore.MaxReasonLength} characters: it is shown beside the excluded column. Nothing was changed.");
            }

            var by = string.IsNullOrWhiteSpace(set_by) ? "mcp" : set_by.Trim();
            if (!SetByShape.IsMatch(by))
            {
                return DarlingMcpAlertTools.Outcome("invalid", "set_by must be 1-64 of A-Za-z0-9._:-. Nothing was changed.");
            }

            int? serverId = null;
            string? server = null;
            if (!string.IsNullOrWhiteSpace(server_name))
            {
                /* A write never guesses between two servers: a name that is one server's stored name and another's display name is refused. */
                var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken, NameClash.Refuse);
                if (error is not null)
                {
                    return error;
                }

                serverId = resolved.ServerId;
                server = resolved.DisplayName;
            }

            var previous = await IdentityCapacityExclusionStore.FindAsync(
                postgres, serverId, database, schema, table, column, McpCommandDeadlines.ReadSeconds, cancellationToken);
            string status;
            long id;
            if (previous is not null
                && string.Equals(previous.Reason, why, StringComparison.Ordinal)
                && string.Equals(previous.DatabasePattern, database, StringComparison.Ordinal)
                && string.Equals(previous.SchemaName, schema, StringComparison.Ordinal)
                && string.Equals(previous.TableName, table, StringComparison.Ordinal)
                && string.Equals(previous.ColumnName, column, StringComparison.Ordinal))
            {
                status = "unchanged";
                id = previous.Id;
            }
            else
            {
                id = await IdentityCapacityExclusionStore.SetAsync(
                    postgres, serverId, database, schema, table, column, why, by, McpCommandDeadlines.ReadSeconds, cancellationToken);
                status = previous is null ? "set" : "updated";
                logger?.LogInformation("MCP write set_identity_capacity_exclusion by {Identity}: {Status} #{Id} {Server} {Database}.{Schema}.{Table}.{Column}",
                    ReadCaller.WriteIdentity(), status, id, server ?? "(every server)", database, schema, table, column);
            }

            var stored = await IdentityCapacityExclusionStore.FindByIdAsync(postgres, id, McpCommandDeadlines.ReadSeconds, cancellationToken);
            object? undo = status switch
            {
                "set" => new { tool = "remove_identity_capacity_exclusion", arguments = new { id } },
                "updated" => SetCall(previous!),
                _ => null,
            };

            return JsonSerializer.Serialize(new
            {
                status,
                exclusion = stored is null ? null : Node(stored),
                previous = previous is null || status == "unchanged" ? null : new { reason = previous.Reason },
                message = status switch
                {
                    "set" => "The column is excluded; the next read marks it excluded and no longer counts it (the alert on its next pass).",
                    "updated" => "The exclusion was already set; its reason is replaced.",
                    _ => "That exclusion is already set with this reason; nothing changed.",
                },
                undo,
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("set_identity_capacity_exclusion", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "remove_identity_capacity_exclusion"), Description(
        "Removes one Identity Capacity exclusion by id (get_identity_capacity_exclusions lists them), so the column is judged again: its band counts on the server's card, the fleet tile and the Identity Capacity alert. Changes shared alert configuration. Returns the removed exclusion and the undo call." +
        "<<GUIDE>>" +
        "Writes only config.identity_capacity_exclusions, one row. Answer: {status:\"removed\"|\"unchanged\", removed, undo: {tool, arguments}}; unchanged when no exclusion has the id. " +
        "Needs mcp.allowWrites or a named operator token; an agent investigation can never call it.")]
    public static async Task<string> RemoveIdentityCapacityExclusion(
        NpgsqlDataSource postgres,
        [Description("The exclusion's id, as get_identity_capacity_exclusions shows it.")] long id,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var current = await IdentityCapacityExclusionStore.FindByIdAsync(postgres, id, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (current is null || !await IdentityCapacityExclusionStore.RemoveAsync(postgres, id, McpCommandDeadlines.ReadSeconds, cancellationToken))
            {
                return DarlingMcpAlertTools.Outcome("unchanged",
                    $"No Identity Capacity exclusion has id {id}; nothing changed. get_identity_capacity_exclusions lists them.");
            }

            logger?.LogInformation("MCP write remove_identity_capacity_exclusion by {Identity}: removed #{Id} {Server} {Database}.{Schema}.{Table}.{Column}",
                ReadCaller.WriteIdentity(), id, current.ServerName ?? "(every server)", current.DatabasePattern, current.SchemaName, current.TableName, current.ColumnName);
            return JsonSerializer.Serialize(new
            {
                status = "removed",
                removed = Node(current),
                message = "The exclusion is removed; the next read judges the column again.",
                undo = SetCall(current),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("remove_identity_capacity_exclusion", ex);
        }
    }

    /// <summary>
    /// Checks one name and returns the refusal, or null with the name trimmed and read without one surrounding pair of brackets
    /// (<c>[dbo]</c> is <c>dbo</c>, the spelling the collector stores).
    /// </summary>
    internal static string? Name(string field, string? value, out string name)
    {
        name = value?.Trim() ?? "";
        if (name.Length >= 2 && name[0] == '[' && name[^1] == ']')
        {
            name = name[1..^1].Trim();
        }

        if (name.Length == 0)
        {
            return $"{field} is required.";
        }

        return name.Length > IdentityCapacityExclusionStore.MaxNameLength
            ? $"{field} is longer than {IdentityCapacityExclusionStore.MaxNameLength} characters."
            : null;
    }

    private static object Node(IdentityCapacityExclusion e) => new
    {
        id = e.Id,
        scope = e.ServerId is null ? "all_servers" : "server",
        server = e.ServerName,
        database_pattern = e.DatabasePattern,
        schema = e.SchemaName,
        table = e.TableName,
        column = e.ColumnName,
        reason = e.Reason,
        set_by = e.SetBy,
        updated_at = e.UpdatedAt.ToString("o", System.Globalization.CultureInfo.InvariantCulture),
    };

    /// <summary>The call that sets <paramref name="e"/> again: the undo of a removal, and of a change of its reason.</summary>
    private static object SetCall(IdentityCapacityExclusion e) => new
    {
        tool = "set_identity_capacity_exclusion",
        arguments = new
        {
            database_pattern = e.DatabasePattern,
            schema_name = e.SchemaName,
            table_name = e.TableName,
            column_name = e.ColumnName,
            reason = e.Reason,
            server_name = e.ServerName,
        },
    };
}
