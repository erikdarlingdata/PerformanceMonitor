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
/// #12137: <c>get_pg_index_gaps</c>, the duplicate and overlapping indexes and the foreign keys with no supporting index of a PostgreSQL target. A STORED read of the daily
/// <c>pg_index_gaps</c> collector through <see cref="DarlingPgIndexGapsReader"/>, never a monitored server, with the scan counts of <c>pg_index_usage_stats</c> beside each index.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgIndexGapsTools
{
    /// <summary>The most findings one call lists (the summary counts every one).</summary>
    internal const int MaxListed = 100;

    internal const int DefaultListed = 25;

    /// <summary>The window the newest daily capture is taken from: two days, so one late run still answers.</summary>
    internal const int DefaultHoursBack = 48;

    /// <summary>The longest window: the collector's 30-day retention.</summary>
    internal const int MaxHoursBack = 720;

    private const string CollectorTable = "pg_index_gaps";

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_index_gaps"), Description(
        "Duplicate and overlapping indexes, and foreign keys with no supporting index, on a PostgreSQL target, with the scan counts of each index. Tables that an extension owns are left out. <<GUIDE>> " +
        "The pg_index_gaps collector (daily, per database, catalogs only, any role) stores what only DDL changes. findings[] lists duplicate_index first (same access method, key columns, operator classes, collations, sort options, INCLUDE columns, predicate and expressions), then overlapping_index (a btree whose key columns lead a wider btree on the same table, neither partial nor an expression index, the shorter one not unique), then fk_without_index (the referencing columns are not the leading columns, in any order, of a valid non-partial btree or hash index). " +
        "For an index kind, index is the redundant one and covering_index is the one that makes it redundant. droppable is false when the redundant index backs a primary key, unique, exclusion or foreign key constraint, is the replica identity, or is unique in a way the covering index does not enforce, so the pair is reported and not recommended for a drop. scans and covering_scans come from pg_index_usage_stats in the same window, with stats_reset, and are null for an index the usage collector skips (under 64 kB) or has not captured. " +
        "A redundant index with scans above 0 is still read by queries: they move to the covering index when it is dropped, so check the covering one's scans too before dropping. The fix text is a suggestion (on a read replica replica_note says to run it on the primary): build the foreign key index CONCURRENTLY, and drop with DROP INDEX CONCURRENTLY. An fk_without_index row ranks by table_bytes, since the scan it forces is as long as the child table. " +
        "Foreign keys on a partitioned table are reported once, for the parent. Reads the pg_index_gaps collector, never a monitored server. Status words: empty (the collector completed a clean run in the window and stored no finding), unavailable (no capture and no clean run in the window: the collector runs daily and stores a row only for a finding, so a new server has not been looked at yet), precondition (the collector's latest run was refused or denied), not_collected (the engine has no such data).")]
    public static async Task<string> GetPgIndexGaps(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of captures ending at as_of (default 48). The newest capture in the window is the answer.")] [HoursBackLimit(MaxHoursBack)] int hours_back = DefaultHoursBack,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description("Limit to one kind: duplicate_index, overlapping_index or fk_without_index. Omit for all.")] string? kind = null,
        [Description("Maximum findings to list. Default 25, most 100. The summary counts every finding.")] int limit = DefaultListed,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        if (limit < 1 || limit > MaxListed)
            return McpHelpers.Refusal("limit", $"Invalid limit value '{limit}'. Must be 1-{MaxListed}.");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;
        /* After the server is resolved, so a cancelled request is observed there first (WebReadCancellationPinTests sends every dispatched read a kind that is not one of ours). */
        if (kind is not null && kind != PgIndexGapsCollector.KindDuplicate && kind != PgIndexGapsCollector.KindOverlapping && kind != PgIndexGapsCollector.KindForeignKey)
            return McpHelpers.Refusal("kind", $"Invalid kind value '{kind}'. Must be {PgIndexGapsCollector.KindDuplicate}, {PgIndexGapsCollector.KindOverlapping} or {PgIndexGapsCollector.KindForeignKey}.");

        var validation = DarlingReadWindow.Validate(hours_back, as_of, MaxHoursBack, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            var stored = await DarlingPgIndexGapsReader.ReadAsync(postgres, resolved.ServerId, start, windowEnd, database_name, kind, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, CollectorTable, resolved.ServerName, start, windowEnd, cancellationToken),
                start, windowEnd, CollectorTable,
                "Only the newest capture in the window is read, so a short history changes nothing but the age of what is shown.",
                emptyAnswer: stored.Count == 0, cancellationToken: cancellationToken,
                watched: DarlingMcpWindowNotice.WatchedByTable(postgres, CollectorTable, resolved.ServerName, start, windowEnd, null, cancellationToken));

            if (stored.Count == 0)
            {
                var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken)
                    /* A finding of another kind proves that the database was read. */
                    ?? (kind is not null && database_name is not null
                        && (await DarlingPgIndexGapsReader.ReadAsync(postgres, resolved.ServerId, start, windowEnd, database_name, null, cancellationToken)).Count > 0
                            ? null
                            : await DarlingRuntimePrecondition.DatabaseNotCollectedAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, database_name, start, windowEnd, cancellationToken));
                if (unmet is not null) return unmet;

                /* #12137: the collector stores a row only for a finding, so no row means either "ran and found nothing" or "has not run yet". Only a clean run in the
                   window makes it the first: a new server's caller must not read "healthy" from a collector that never looked. */
                var where = (string.IsNullOrEmpty(database_name) ? "" : $" in database '{database_name}'") + (kind is null ? "" : $" of kind {kind}");
                var cleanRun = await DarlingRuntimePrecondition.CleanRunInWindowAsync(postgres, resolved.ServerId, CollectorTable, start, windowEnd, cancellationToken);
                if (cleanRun is not null) notice = notice.WithCleanRun();
                var answer = cleanRun is { } ranAt
                    ? McpHelpers.Status(
                        "empty",
                        notice.QuietUnlessCut(
                            factual: $"No duplicate index, overlapping index or foreign key without an index{where} is stored for the {hours_back}-hour window ending {Format(windowEnd)}. " +
                                $"The pg_index_gaps collector completed a clean run at {Format(ranAt)}",
                            coveredClaim: " and found none, so this is a true negative."),
                        notice.AsHints())
                    : McpHelpers.Status(
                        "unavailable",
                        $"No pg_index_gaps capture{where} in the {hours_back}-hour window ending {Format(windowEnd)}, and no clean run of the pg_index_gaps collector is logged in that window, so this is NOT an all-clear. " +
                        "The collector runs once a day per database and stores a row only for a finding: a server added today, or a window under a day, can be empty because it has not run yet. " +
                        "get_collection_log shows its runs. Widen hours_back to at least 48.",
                        notice.WithoutAllClear().AsHints());
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    DarlingMcpWindowNotice.FinishEmpty(answer, notice),
                    cancellationToken, start);
            }

            static int Rank(string? k) => k == PgIndexGapsCollector.KindDuplicate ? 0 : k == PgIndexGapsCollector.KindOverlapping ? 1 : 2;
            var ranked = stored
                .OrderBy(r => Rank(r.Kind))
                .ThenByDescending(r => r.Droppable == true)
                .ThenByDescending(r => r.Kind == PgIndexGapsCollector.KindForeignKey ? r.TableBytes ?? 0 : r.IndexBytes ?? 0)
                .ThenBy(r => r.DatabaseName, StringComparer.Ordinal)
                .ThenBy(r => r.SchemaName, StringComparer.Ordinal)
                .ThenBy(r => r.TableName, StringComparer.Ordinal)
                .ThenBy(r => r.IndexName ?? r.ConstraintName, StringComparer.Ordinal)
                .ToList();
            var listed = ranked.Take(limit).ToList();

            /* One index can be both a duplicate and a prefix of a third, so the reclaimable total counts each droppable index once. */
            var droppable = stored.Where(r => r.Kind != PgIndexGapsCollector.KindForeignKey && r.Droppable == true)
                .GroupBy(r => (r.DatabaseName, r.SchemaName, r.IndexName))
                .Select(g => g.First())
                .ToList();

            var summary = new
            {
                captured_at = Format(stored.Max(r => r.CapturedAt)),
                databases = stored.Select(r => r.DatabaseName).Distinct(StringComparer.Ordinal).Count(),
                duplicate_indexes = stored.Count(r => r.Kind == PgIndexGapsCollector.KindDuplicate),
                overlapping_indexes = stored.Count(r => r.Kind == PgIndexGapsCollector.KindOverlapping),
                foreign_keys_without_index = stored.Count(r => r.Kind == PgIndexGapsCollector.KindForeignKey),
                droppable_indexes = droppable.Count,
                reclaimable_bytes = droppable.Sum(r => r.IndexBytes ?? 0),
            };

            var replicaNote = await DarlingPgIndexGapsReader.ReadReplicaNoteAsync(postgres, resolved.ServerId, cancellationToken);
            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                as_of = Format(windowEnd),
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                summary,
                replica_note = replicaNote,
                findings_returned = listed.Count,
                truncated = listed.Count < ranked.Count,
                findings = listed.Select(r => r.Kind == PgIndexGapsCollector.KindForeignKey
                    ? (object)new
                    {
                        kind = r.Kind,
                        database = r.DatabaseName,
                        schema = r.SchemaName,
                        table = r.TableName,
                        constraint = r.ConstraintName,
                        columns = r.IndexColumns,
                        references = $"{r.ReferencedSchema}.{r.ReferencedTable}",
                        table_bytes = r.TableBytes,
                        fix = DarlingPgIndexGapsReader.FixStatement(r),
                    }
                    : new
                    {
                        kind = r.Kind,
                        database = r.DatabaseName,
                        schema = r.SchemaName,
                        table = r.TableName,
                        index = r.IndexName,
                        columns = r.IndexColumns,
                        index_bytes = r.IndexBytes,
                        covering_index = r.CoveringIndexName,
                        covering_columns = r.CoveringColumns,
                        covering_bytes = r.CoveringBytes,
                        droppable = r.Droppable,
                        is_unique = r.IndexIsUnique,
                        backs_constraint = r.IndexBacksConstraint,
                        scans = r.Scans,
                        last_scan = Format(r.LastScan),
                        covering_scans = r.CoveringScans,
                        covering_last_scan = Format(r.CoveringLastScan),
                        stats_reset = Format(r.StatsReset),
                        fix = DarlingPgIndexGapsReader.FixStatement(r),
                    }),
                note = "Times are UTC. index is the redundant index and covering_index the one that makes it redundant. droppable false means the index backs a constraint, is the replica identity or enforces uniqueness the covering index does not, so the pair is not resolved by dropping it. " +
                       "scans are cumulative since stats_reset: a count read just after a reset says little. null scans mean pg_index_usage_stats holds no row for the index in the window. fix is a suggestion, never run by Darling.",
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_index_gaps", ex);
        }
    }
}
