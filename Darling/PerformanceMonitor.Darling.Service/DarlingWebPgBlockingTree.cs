/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #12276: the web's PostgreSQL blocking tree, <c>get_pg_blocking_tree</c>. Web only, with no MCP tool behind it (see
/// <see cref="DarlingWebEndpoints.WebOnlyReadNames"/>), like <c>get_block_chain</c>: a row action of the Activity tab's blocking
/// grid asks for every tree of the capture the row came from. The trees are rebuilt from the stored pairs by
/// <see cref="PgBlockingTreeBuilder"/>; this class resolves the server, keys the read by the capture time and writes JSON.
/// </summary>
internal static class DarlingWebPgBlockingTree
{
    /// <summary>The longest statement a node carries; a longer one is cut and flagged, as the other blocking reads do.</summary>
    public const int SqlTextLength = DarlingMcpBlockingTools.WebSqlTextPreviewLength;

    /// <summary><c>lock.status</c> of every node until the collector stores the waiter's lock (#12276 part 2).</summary>
    public const string LockNotCaptured = "not_captured";

    public static async Task<string> GetPgBlockingTree(
        NpgsqlDataSource postgres, string? serverName, string capturedAt, CancellationToken cancellationToken)
    {
        /* The row's captured_at exactly as get_pg_blocking printed it (ISO 8601, UTC). */
        if (!DarlingMcpPlanTools.TryParseCollectionTime(capturedAt, out var asOfUtc))
            return McpHelpers.Refusal("captured_at", "Expected the captured_at exactly as get_pg_blocking returned it (ISO 8601, UTC).");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, serverName, cancellationToken);
        if (error != null) return error;

        try
        {
            var result = await DarlingPgBlockingReader.GetPgBlockingTreeAsync(postgres, resolved.ServerId, asOfUtc, cancellationToken);
            var roots = new JsonArray();
            foreach (var root in result.Tree.Roots)
                roots.Add(Node(root));

            return new JsonObject
            {
                ["status"] = result.Status,
                ["server"] = resolved.DisplayName,
                ["asked_at"] = McpHelpers.FormatUtcInstant(asOfUtc),
                ["captured_at"] = result.CapturedAt is { } at ? McpHelpers.FormatUtcInstant(at) : null,
                ["truncated"] = result.Tree.Truncated,
                ["message"] = Message(result),
                ["roots"] = roots,
            }.ToJsonString(McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_blocking_tree", ex);
        }
    }

    private static string? Message(DarlingPgBlockingReader.PgBlockingTreeResult result) => result.EdgesPurged
        ? "The blocking collector ran at that time and stored blocking rows, but the capture's rows are no longer stored, so nothing is known about blocking then. " +
          "That is not the same as nobody being blocked."
        : Message(result.Status);

    private static string? Message(string status) => status switch
    {
        DarlingPgBlockingReader.TreeStatusEmpty =>
            "The blocking collector ran at that time and stored no blocking pair, so no session was waiting on a lock when it looked.",
        DarlingPgBlockingReader.TreeStatusUnavailable =>
            "The blocking collector has no run within five minutes before that time, so nothing is known about blocking then. " +
            "That is not the same as nobody being blocked.",
        _ => null,
    };

    /// <summary>One session (or one cycle) and, under it, the sessions it blocks. The backend id is a string: it is a 17-digit
    /// integer, past what a JSON number holds exactly (#2548). Empty text is null.</summary>
    internal static JsonObject Node(PgBlockingTreeBuilder.PgBlockingTreeNode n)
    {
        var children = new JsonArray();
        foreach (var child in n.Children)
            children.Add(Node(child));

        var node = new JsonObject
        {
            ["kind"] = n.Kind,
            ["backend_id"] = n.BackendId,
            ["pid"] = n.Pid,
            ["state"] = Text(n.State),
            ["query"] = Text(McpHelpers.TruncateStatement(n.Query ?? string.Empty, SqlTextLength)),
            ["query_truncated"] = (n.Query?.Length ?? 0) > SqlTextLength,
            ["xact_age_ms"] = n.XactAgeMs,
            ["wait_event"] = Text(n.WaitEvent),
            ["wait_age_ms"] = n.WaitAgeMs,
            ["lock"] = new JsonObject
            {
                ["status"] = LockNotCaptured,
                ["type"] = null,
                ["mode"] = null,
                ["relation"] = null,
            },
            ["children"] = children,
        };

        if (n.Kind == PgBlockingTreeBuilder.CycleKind)
        {
            var members = new JsonArray();
            foreach (var member in n.Members)
                members.Add(Node(member));
            node["members"] = members;
        }

        return node;
    }

    private static string? Text(string? value) => string.IsNullOrEmpty(value) ? null : value;
}
