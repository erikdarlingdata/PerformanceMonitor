/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #12133: <c>get_pg_wraparound_tables</c>, the relations that hold each database's wraparound floor. A STORED read of the hourly <c>pg_wraparound_tables</c> collector through
/// <see cref="DarlingPgWraparoundTablesReader"/>. It is a tool of its own and not a field on <c>get_pg_wraparound_risk</c>: that read is a per-database series judged over a window with
/// a peak comparison, this one is the newest capture's per-relation list, and joining the two would carry up to 20 relations per database through a read whose answer is one row per database.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgWraparoundTablesTools
{
    /// <summary>The most relations one call lists.</summary>
    internal const int MaxListed = 100;

    /// <summary>The default window: a day of hourly captures, so the newest one is found on a healthy server.</summary>
    internal const int DefaultHoursBack = 24;

    /// <summary>The longest window: the collector's 30-day retention.</summary>
    internal const int MaxHoursBack = 720;

    /// <summary>The collector table the window notice probes.</summary>
    private const string CollectorTable = "pg_wraparound_tables";

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    internal static string KindName(string? relkind) => relkind switch
    {
        "r" => "table",
        "t" => "toast",
        "m" => "materialized_view",
        _ => relkind ?? "other",
    };

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_wraparound_tables"), Description(
        "Which PostgreSQL tables hold each database's wraparound floor: the 20 relations with the oldest frozen transaction id or MultiXact id. <<GUIDE>> " +
        "get_pg_wraparound_risk says how old a database's oldest unfrozen id is and not which table holds it. The pg_wraparound_tables collector (hourly, per database, every PostgreSQL target) stores the top 20 relations by age(relfrozenxid) and the top 20 by mxid_age(relminmxid), so each counter's holder is always stored. It reads tables, TOAST relations (with the table that owns them) and materialized views. " +
        "relations[] lists the newest capture, oldest first: worst_age and counter (xid or multixact), xid_age, multixid_age, pct_toward_wraparound (of 2^31), holds_floor_of (the counters this relation is the database's oldest by), relpages, relkind and is_temp. " +
        "is_temp true means a temporary table, usually one a crashed session left behind: autovacuum cannot vacuum another session's temporary table, so the fix is to DROP it (find the owner in pg_stat_activity first), not to vacuum it. " +
        "A TOAST relation names its owner_table. Vacuum the owner, and a freeze of the owner freezes its TOAST relation too. " +
        "Filter with database_name. Reads the pg_wraparound_tables collector, never a monitored server. Status words: empty (the capture holds no relation of that database), unavailable (no capture in the window), precondition (the collector's latest run was refused or denied), not_collected (the engine has no such data).")]
    public static async Task<string> GetPgWraparoundTables(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of captures ending at as_of (default 24). The newest capture in the window is read.")] int hours_back = DefaultHoursBack,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description("Maximum relations to list, oldest first. Default 20, most 100.")] int limit = 20,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        if (limit < 1 || limit > MaxListed)
            return McpHelpers.Refusal("limit", $"Invalid limit value '{limit}'. Must be 1-{MaxListed}.");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, MaxHoursBack, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            var latest = await DarlingPgWraparoundTablesReader.LatestCaptureAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
            var stored = latest is null
                ? new System.Collections.Generic.List<DarlingPgWraparoundTablesReader.PgWraparoundTableRow>()
                : await DarlingPgWraparoundTablesReader.ReadAsync(postgres, resolved.ServerId, start, windowEnd, database_name, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, CollectorTable, resolved.ServerName, start, windowEnd, cancellationToken),
                start, windowEnd, CollectorTable,
                "The read is the newest capture in the window, so a short history changes nothing but how far back an older capture could be found.",
                emptyAnswer: latest is null, cancellationToken: cancellationToken);

            var where = string.IsNullOrEmpty(database_name) ? "" : $" for database '{database_name}'";
            if (latest is null)
            {
                var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_wraparound_tables", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_wraparound_tables", cancellationToken);
                if (unmet is not null) return unmet;

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    McpHelpers.Status("unavailable",
                        $"No wraparound relation capture in the {hours_back}-hour window ending {Format(windowEnd)}. The pg_wraparound_tables collector runs hourly per database, " +
                        "so a window under an hour can be empty on a healthy server, and a server the collector has not reached yet has no capture.",
                        notice.AsHints()),
                    cancellationToken, start);
            }

            if (stored.Count == 0)
            {
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
                    {
                        server = resolved.DisplayName,
                        status = "empty",
                        message = $"The capture of {Format(latest)} holds no relation{where}. Databases the collector skipped (templates, or a login that cannot connect) have none.",
                        as_of = Format(windowEnd),
                        hours_back,
                        captured_at = Format(latest),
                        effective_start = notice.EffectiveStart,
                        window_truncated = notice.WindowTruncated,
                        truncation_note = notice.TruncationNote,
                    }, McpHelpers.JsonOptions), notice),
                    cancellationToken, start);
            }

            /* Each database's holder of each counter, over every stored row (not the listed ones): the alert about one counter names the relation oldest by THAT counter,
               which is not always the first listed row, since the list is ordered by the older of the two raw ages. A tie goes to the first by schema and relation name. */
            var xidHolders = stored.Where(r => r.XidAge is not null).GroupBy(r => r.DatabaseName)
                .ToDictionary(g => g.Key ?? "", g => g.OrderByDescending(r => r.XidAge).ThenBy(r => r.SchemaName, StringComparer.Ordinal).ThenBy(r => r.RelationName, StringComparer.Ordinal).First());
            var multixidHolders = stored.Where(r => r.MultixidAge is not null).GroupBy(r => r.DatabaseName)
                .ToDictionary(g => g.Key ?? "", g => g.OrderByDescending(r => r.MultixidAge).ThenBy(r => r.SchemaName, StringComparer.Ordinal).ThenBy(r => r.RelationName, StringComparer.Ordinal).First());
            var ranked = stored
                .Select(r =>
                {
                    var xid = r.XidAge ?? 0;
                    var multi = r.MultixidAge ?? 0;
                    var worst = Math.Max(xid, multi);
                    return new
                    {
                        Row = r,
                        Worst = worst,
                        Counter = multi > xid ? "multixact" : "xid",
                        Holds = new[]
                            {
                                xidHolders.TryGetValue(r.DatabaseName ?? "", out var xh) && ReferenceEquals(xh, r) ? "xid" : null,
                                multixidHolders.TryGetValue(r.DatabaseName ?? "", out var mh) && ReferenceEquals(mh, r) ? "multixact" : null,
                            }.OfType<string>().ToArray(),
                        Pct = Math.Round((double)worst / PgWraparoundStatsCollector.WraparoundCeiling * 100.0, 2),
                    };
                })
                .ToList();
            var listed = ranked.Take(limit).ToList();

            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                as_of = Format(windowEnd),
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                captured_at = Format(latest),
                relations_returned = listed.Count,
                truncated = listed.Count < ranked.Count,
                temp_relations = ranked.Count(g => g.Row.IsTemp == true),
                relations = listed.Select(g => new
                {
                    database = g.Row.DatabaseName,
                    schema = g.Row.SchemaName,
                    relation = g.Row.RelationName,
                    kind = KindName(g.Row.RelKind),
                    owner_table = g.Row.OwnerTable is null ? null : $"{g.Row.OwnerSchema}.{g.Row.OwnerTable}",
                    worst_age = g.Worst,
                    counter = g.Counter,
                    pct_toward_wraparound = g.Pct,
                    holds_floor_of = g.Holds,
                    xid_age = g.Row.XidAge,
                    multixid_age = g.Row.MultixidAge,
                    relpages = g.Row.RelPages,
                    is_temp = g.Row.IsTemp,
                }),
                note = "Times are UTC. worst_age is the older of xid_age and multixid_age, and counter names which one it is: a multixact counter points at row locks and foreign keys, not at plain writes. " +
                       "The two counters stop writes separately and each is graded against its own setting, so the first row of a database holds its nearest wall and not necessarily the floor the wraparound alert is about: holds_floor_of names the database's oldest relation by each counter (xid, multixact), and the alert for a counter names that one. " +
                       "The capture keeps each database's 20 oldest relations by xid_age and its 20 oldest by multixid_age. " +
                       "A relation in a pg_temp or pg_toast_temp schema (is_temp) belongs to one session: autovacuum skips it, so a leftover one holds the floor until it is dropped.",
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_wraparound_tables", ex);
        }
    }
}
