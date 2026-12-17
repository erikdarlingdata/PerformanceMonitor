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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The index / object diagnostic-depth MCP tools — get_table_index_sizes, get_index_usage,
/// get_object_locking, get_database_sizes — served over Darling's Postgres store. Each tool body mirrors
/// LITE's <c>McpObjectStatsTools</c> / <c>McpServerInfoTools</c> field-for-field (byte-identical to the
/// Dashboard for the three object-stats tools), keeping the tool names + parameter contracts. Reads flow
/// through <see cref="DarlingObjectStatsReader"/> — STORED reads of the latest daily snapshot, no live
/// monitored-server hit.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpObjectStatsTools
{
    /// <summary>Lite's default result caps (get_table_index_sizes takes no top parameter; get_index_usage and
    /// get_object_locking do, and these are the DEFAULT each falls back to, not a hard cap).</summary>
    private const int TableSizesTop = DarlingTableSizeGrowthReader.TopTables;

    /// <summary>
    /// #4198: <c>get_index_usage</c>'s caller-optional <c>limit</c> DEFAULT (#2636 made it optional; this lane
    /// sizes what it falls back to). 200 rows measured 69,290 bytes at default arguments on a busy production
    /// store -- more than double <see cref="McpResponseBudget.DefaultBytes"/>, at roughly 346 bytes/row. 75
    /// rows leaves headroom under the budget even for wider index/table names than the measuring store's. An
    /// explicit <c>limit</c> still gets what it asks for, up to <see cref="McpHelpers.MaxTop"/>.
    /// </summary>
    private const int IndexUsageTop = 75;

    /// <summary>
    /// #4198: was a 200-row hard cap with no override and no truncation signal. Measured 71,332 bytes at
    /// default arguments on a busy production store -- more than double <see cref="McpResponseBudget.DefaultBytes"/>
    /// -- so this is now the DEFAULT <c>limit</c>, sized from that measurement (~356.7 B/row at 200 rows; 75
    /// rows leaves headroom under the budget even for wider index/table names than the measuring store's). An
    /// explicit <c>limit</c> still gets what it asks for, up to <see cref="McpHelpers.MaxTop"/>.
    /// </summary>
    private const int ObjectLockingTop = 75;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_table_index_sizes"), Description("Gets the 100 largest tables with per-table size, growth (7d/30d/daily rate), and row counts from the latest daily snapshot. Indexes are rolled up per table. Use to find storage hot-spots and fast-growing tables for capacity planning. Growth is measured only over history the store actually holds: each baseline is the snapshot nearest 7 or 30 days ago within a day, named in the history block (baseline_7d_snapshot / baseline_30d_snapshot, null when none lies that near) with the days of snapshots held and whether each is reachable; growth_7d_mb / growth_30d_mb / growth_pct_30d are null (with the reason in growth_note) when no snapshot lies within a day of the mark or its span to the latest snapshot is not 6 to 8 or 29 to 31 days, never re-labelled from another, and growth_over_available_history_* always spans exactly growth_window_days. A table absent from a baseline snapshot (created since) reports null growth for that window, not 0. tables_returned and truncated bound the page: truncated is true when more tables follow it, and next_offset is then the offset that reads on. The page is also held to the 32,768-byte response budget, whole tables only: budget_truncated = true says tables were left off the end for the budget, and budget_note says how many of how many fit.")]
    public static Task<string> GetTableIndexSizes(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        /* database_name stays the last parameter on both products (#5244), so offset sits before it. */
        [Description("Tables to skip, largest first (a page start). Default 0; use next_offset when truncated is true.")] int offset = 0,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        CancellationToken cancellationToken = default) =>
        GetTableIndexSizes(postgres, server_name, DatabaseFilter.One(database_name), offset, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>
    /// #5244: get_table_index_sizes over a SET of databases (<see cref="DatabaseFilter.All"/> = every database). The page is
    /// the largest <see cref="TableSizesTop"/> tables of the CHOSEN databases (the cap, and the over-fetch row that observes
    /// truncation, apply after the filter), and the <c>history</c> block stays the store's own span for the server, so a
    /// filtered and an unfiltered call describe the same snapshots.
    /// <para>One-name consumers made list-aware (#5244 M4), on the empty path: a filter that matches no table is
    /// <c>empty</c> ("for the database 'X'" or "for the chosen databases", with the server's other rows counted) and never
    /// <c>unavailable</c>, which stays "this server has no index stats at all". The read has no truncation sentence. Every answer
    /// shape carries the <c>database_name</c> echo (the name, "the chosen databases", or null for every database).</para>
    /// <para>This form names no offset and no response budget: the web route's page, the first
    /// <see cref="TableSizesTop"/> tables whole.</para>
    /// </summary>
    internal static Task<string> GetTableIndexSizes(
        NpgsqlDataSource postgres, string? server_name, DatabaseFilter databases, CancellationToken cancellationToken = default) =>
        GetTableIndexSizes(postgres, server_name, databases, offset: 0, responseByteBudget: null, cancellationToken);

    /// <summary>
    /// #8655: get_table_index_sizes' page. It starts <paramref name="offset"/> tables into the largest-first list, and under
    /// a <paramref name="responseByteBudget"/> it ends at the last whole table that fits it. <c>truncated</c> is true when
    /// more tables follow the page, for the <see cref="TableSizesTop"/> cap or the budget, and <c>next_offset</c> then reads
    /// on from the first one left out. The MCP tool passes <see cref="McpResponseBudget.DefaultBytes"/>; a caller that names
    /// no budget keeps the page exactly.
    /// </summary>
    internal static async Task<string> GetTableIndexSizes(
        NpgsqlDataSource postgres, string? server_name, DatabaseFilter databases, int offset, int? responseByteBudget,
        CancellationToken cancellationToken = default)
    {
        if (offset < 0 || offset > DarlingMcpPgServerStateTools.MaxPageOffset)
        {
            return McpHelpers.Refusal("offset", $"Invalid offset value '{offset}'. Must be 0-{DarlingMcpPgServerStateTools.MaxPageOffset}.");
        }

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var now = DateTime.UtcNow;
            /* Over-fetch by one so truncation is observed, not inferred from a full page (#3541 A3's rule). The read is
               largest first with a full tie-break, so the tables before the offset are the ones earlier pages listed. */
            var rows = await DarlingObjectStatsReader.GetObjectSizeGrowthAsync(
                postgres, resolved.ServerId, now.AddDays(-7), now.AddDays(-30), offset + TableSizesTop + 1, databases, cancellationToken);
            if (rows.Count == 0)
            {
                /* #5244: a filter that matches no table is a different answer from a server that collects no index stats.
                   The count reads the same relation and the same newest snapshot, unfiltered, so "there is data, just not
                   for these databases" is observed. The capability check still runs first for a server with none. */
                if (!databases.IsAll)
                {
                    var anyOnServer = await DarlingObjectStatsReader.GetIndexUsageMatchCountAsync(postgres, resolved.ServerId, DatabaseFilter.All, cancellationToken);
                    if (anyOnServer > 0)
                    {
                        return McpHelpers.StatusForDatabase(
                            "empty",
                            $"No table size rows for {DescribeScope(databases)} on {resolved.DisplayName} at the latest snapshot, "
                            + $"though the server has {anyOnServer:N0} index rows across its other databases. Check the database "
                            + $"{(databases.Names.Count == 1 ? "name" : "names")} against get_database_sizes: the filter matches exactly, "
                            + "and an excluded or renamed database looks identical to one with no tables.",
                            databases.Describe());
                    }
                }

                return McpHelpers.WithDatabase(
                           await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "index_object_stats", cancellationToken),
                           databases.Describe())
                    ?? await HealthyEmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, "table size rows", databases.Describe(), cancellationToken)
                    ?? McpHelpers.StatusForDatabase("unavailable", "No object size data available. Index/object stats are collected daily.", databases.Describe());
            }

            if (offset >= rows.Count)
            {
                return McpHelpers.StatusForDatabase(
                    "empty", $"offset {offset} is past the {CountText.Plural(rows.Count, "table")} this read lists.", databases.Describe());
            }

            /* The tables from the offset on: the page starts at the first of them. */
            rows = rows.Skip(offset).ToList();

            var truncated = rows.Count > TableSizesTop;
            var page = rows.Take(TableSizesTop).ToList();

            /* The store's span is one fact for every row (the boundaries CTE), so it is published once. */
            var span = page[0];
            var covers7d = span.Covers7d;
            var covers30d = span.Covers30d;

            var result = page.Select(r => new
            {
                database_name = r.DatabaseName,
                schema_name = r.SchemaName,
                table_name = r.TableName,
                /* #8572: every size and growth figure is rounded here, where the reply is built, to the two places growth_7d_mb has always
                   carried. A difference of two stored doubles is 48.06999999999999 otherwise. */
                reserved_mb = McpHelpers.RoundTo(r.CurrentReservedMb, 2),
                used_mb = McpHelpers.RoundTo(r.CurrentUsedMb, 2),
                total_rows = r.TotalRows,
                index_count = r.IndexCount,
                /* Each nominal-window figure comes from exactly the baseline it names, or is null (#3541
                   A12). The SQL this replaced folded a missing 30-day baseline onto the 7-day one and a
                   missing 7-day one onto the oldest, and labelled the result with the window asked for. */
                growth_7d_mb = McpHelpers.RoundTo(r.Growth7dMb, 2),
                growth_30d_mb = McpHelpers.RoundTo(r.Growth30dMb, 2),
                growth_pct_30d = McpHelpers.RoundTo(r.GrowthPct30d, 2),
                /* The figure that is always honest: growth from the store's earliest snapshot of this table
                   to its latest, over exactly growth_window_days. Null only when there is no span at all. */
                growth_over_available_history_mb = McpHelpers.RoundTo(r.GrowthOverAvailableHistoryMb, 2),
                growth_over_available_history_pct = McpHelpers.RoundTo(r.GrowthOverAvailableHistoryPct, 2),
                growth_window_days = r.DaysOfData,
                daily_growth_rate_mb = McpHelpers.RoundTo(r.DailyGrowthRateMb, 2),
                growth_note = GrowthNote(r),
            }).ToList();

            /* #8655: the first `kept` tables of the page. Under a response budget that is as many whole tables as fit it,
               so the count, both flags and next_offset are worked out from the tables the answer really lists. */
            string Reply(int kept) => JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                database_name = databases.Describe(),
                history = new
                {
                    earliest_snapshot = McpHelpers.FormatUtcInstant(span.EarliestSnapshotTime),
                    latest_snapshot = McpHelpers.FormatUtcInstant(span.LatestSnapshotTime),
                    history_days_available = span.DaysOfData,
                    /* The snapshot each nominal-window baseline was read from (the snapshot nearest its cutoff within a day either
                       side), null when none lies within a day of it. Two figures that agree were measured from two snapshots or from one, and
                       a reader can see which, and how far apart the two baselines sit. */
                    baseline_7d_snapshot = McpHelpers.FormatUtcInstant(span.Snapshot7dTime),
                    baseline_30d_snapshot = McpHelpers.FormatUtcInstant(span.Snapshot30dTime),
                    covers_7d = covers7d,
                    covers_30d = covers30d,
                    note = HistoryNote(span),
                },
                offset,
                tables_returned = kept,
                truncated = truncated || kept < page.Count,
                budget_truncated = kept < page.Count,
                budget_note = kept < page.Count
                    ? McpResponseBudget.PageCutNote(page.Count, kept, "largest first", "tables",
                        $"Call again with offset {offset + kept} for the next page, or narrow the tables with database_name.")
                    : null,
                next_offset = truncated || kept < page.Count ? offset + kept : (int?)null,
                tables = result.Take(kept)
            }, McpHelpers.JsonOptions);

            return responseByteBudget is int budget ? McpResponseBudget.FitPrefix(page.Count, Reply, budget).Json : Reply(page.Count);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_table_index_sizes", ex);
        }
    }

    /// <summary>
    /// The history block's note: why a nominal window is not covered, published once for the page. Null when both
    /// windows are. A window has no baseline when no snapshot lies within a day of its cutoff, because the store is
    /// younger than the window (the sentence a young store has always had) or has a gap there, or when the snapshot
    /// nearest the cutoff sits outside the span its figure may cover (<see cref="GrowthBaselineReach"/>): a collector
    /// whose latest snapshot is itself days old finds its baseline a day or two before it. Lite's twin words it identically.
    /// </summary>
    internal static string? HistoryNote(TableSizeGrowthRow span)
    {
        var covers7d = span.Covers7d;
        var covers30d = span.Covers30d;
        if (covers7d && covers30d) return null;

        var young7d = !covers7d && span.Snapshot7dTime is null && GrowthBaselineReach.StoreYoungerThan(span.DaysOfData, GrowthBaselineReach.ShortWindowDays);
        var young30d = !covers30d && span.Snapshot30dTime is null && GrowthBaselineReach.StoreYoungerThan(span.DaysOfData, GrowthBaselineReach.LongWindowDays);
        if ((covers7d || young7d) && (covers30d || young30d))
        {
            /* No snapshot old enough: the store is younger than the window. */
            return $"The store holds {CountText.Plural(span.DaysOfData, "day")} of index snapshots for this server, so the "
                + (covers7d ? "30-day baseline does not exist: growth_30d_mb and growth_pct_30d are null" : "7-day and 30-day baselines do not exist: growth_7d_mb, growth_30d_mb and growth_pct_30d are null")
                + " rather than re-measured over a shorter span under the same name. Read growth_over_available_history_*: it spans exactly growth_window_days.";
        }

        var clauses = new List<string>();
        if (!covers7d) clauses.Add(BaselineClause(span.Snapshot7dTime, span.LatestSnapshotTime, span.DaysOfData, GrowthBaselineReach.ShortWindowDays));
        if (!covers30d) clauses.Add(BaselineClause(span.Snapshot30dTime, span.LatestSnapshotTime, span.DaysOfData, GrowthBaselineReach.LongWindowDays));
        var figures = covers7d ? "growth_30d_mb and growth_pct_30d are" : covers30d ? "growth_7d_mb is" : "growth_7d_mb, growth_30d_mb and growth_pct_30d are";
        return $"The store holds {CountText.Plural(span.DaysOfData, "day")} of index snapshots for this server, but {string.Join(", and ", clauses)}, so {figures} null"
            + " rather than measured from a snapshot outside its window. Read growth_over_available_history_*: it spans exactly growth_window_days.";
    }

    /// <summary>Why one window has no covering baseline: no snapshot is that old, none lies within a day of the cutoff, or the nearest one is out of the window's reach.</summary>
    private static string BaselineClause(DateTime? snapshot, DateTime latest, int daysOfData, int windowDays) =>
        snapshot is null
            ? GrowthBaselineReach.StoreYoungerThan(daysOfData, windowDays) ? $"no snapshot {windowDays}+ days old exists" : GrowthBaselineReach.NoneWithinToleranceClause(windowDays)
            : GrowthBaselineReach.OutOfReachClause(snapshot, latest, windowDays)!;

    /// <summary>
    /// Why a row's growth figures are null, when they are (#3541 A12): the store has no snapshot old enough
    /// for the window, or none within a day of its cutoff, or the nearest sits outside the span the window's figure may cover, or the snapshot
    /// exists but this table was not in it (created since), or there is no span at all. Null when every figure
    /// is defined, so the common row carries no note. Lite's twin words it identically.
    /// </summary>
    internal static string? GrowthNote(TableSizeGrowthRow r)
    {
        var notes = new List<string>();
        if (r.DaysOfData < 1)
            notes.Add("the store holds a single day of snapshots for this server, so no growth is knowable yet: every growth figure is null, not 0");
        if (r.Snapshot7dTime is null)
            notes.Add((GrowthBaselineReach.StoreYoungerThan(r.DaysOfData, GrowthBaselineReach.ShortWindowDays) ? "no snapshot 7+ days old exists" : GrowthBaselineReach.NoneWithinToleranceClause(GrowthBaselineReach.ShortWindowDays)) + ", so growth_7d_mb is null");
        else if (!r.Covers7d)
            notes.Add("the 7-day baseline snapshot is outside the span a 7-day figure may cover (history.baseline_7d_snapshot names it and history.note says where it sits), so growth_7d_mb is null");
        else if (r.ReservedMb7dAgo is null)
            notes.Add($"this table was not in the {r.Snapshot7dTime:o} snapshot (created since), so growth_7d_mb is null: its whole current size is newer than 7 days");
        if (r.Snapshot30dTime is null)
            notes.Add((GrowthBaselineReach.StoreYoungerThan(r.DaysOfData, GrowthBaselineReach.LongWindowDays) ? "no snapshot 30+ days old exists" : GrowthBaselineReach.NoneWithinToleranceClause(GrowthBaselineReach.LongWindowDays)) + ", so growth_30d_mb and growth_pct_30d are null");
        else if (!r.Covers30d)
            notes.Add("the 30-day baseline snapshot is outside the span a 30-day figure may cover (history.baseline_30d_snapshot names it and history.note says where it sits), so growth_30d_mb and growth_pct_30d are null");
        else if (r.ReservedMb30dAgo is null)
            notes.Add($"this table was not in the {r.Snapshot30dTime:o} snapshot (created since), so growth_30d_mb and growth_pct_30d are null");
        else if (r.ReservedMb30dAgo <= 0)
            notes.Add("the table was empty 30 days ago, so growth_pct_30d has no denominator and is null (growth_30d_mb carries the absolute)");
        if (r.DaysOfData >= 1 && r.ReservedMbOldest is null)
            notes.Add($"this table was not in the earliest snapshot ({r.EarliestSnapshotTime:o}), so growth_over_available_history_* and daily_growth_rate_mb are null");
        else if (r.DaysOfData >= 1 && r.ReservedMbOldest <= 0)
            notes.Add("the table was empty at the earliest snapshot, so growth_over_available_history_pct has no denominator and is null");
        return notes.Count == 0 ? null : string.Join("; ", notes) + ".";
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_index_usage"), Description("Per-index usage (seeks, scans, lookups, updates) from the latest daily snapshot, classed Unused, Write-only, or Active. Unused/write-only sort first as drop candidates: on a server with many, results can be one database's unused indexes, hiding Active ones elsewhere. Counters reset at the last restart or index rebuild, so Write-only means no reads since then. last_user_access is UTC (de-skewed): compare directly with get_collection_log and list_servers. <<GUIDE>> Gets per-index usage (seeks, scans, lookups, updates) from the latest daily snapshot, classifying each index as Unused, Write-only, or Active. Unused and write-only indexes are listed FIRST because they are drop candidates - which means that on a server with many unused indexes the row limit can be filled entirely by one database's unused indexes, hiding every Active index elsewhere. Pass database_name to ask about one database, which is almost always what you want; the response carries matching_index_count and truncated so a short answer is never mistaken for an absent one. Counters are cumulative since they were last cleared, which is not always the instance restart (see the caveat below). last_user_access is UTC - the underlying sys.dm_db_index_usage_stats columns are in the monitored server's local clock and this read de-skews them - so it compares directly against get_collection_log and list_servers. Classification: Unused is zero seeks, scans and lookups AND zero updates; Write-only is zero of the first three but at least one update; everything else is Active. That is the rule for a nonclustered index; a heap or a clustered index (the table itself, never a drop candidate) with no reads is Table not read, with reads it is Active. sys.dm_db_index_usage_stats clears on an instance restart, a database restore, a detach and attach, the database going offline, and (for that index) a rebuild, so a heavily-used index that was just rebuilt can read as Unused until it accrues new activity - check the index's maintenance history before treating an Unused row as a drop candidate. Empty results are two different things here. If database_name is given and matches no rows there, but the server has index data in other databases, status is empty, not unavailable, with a note to check the name against get_database_sizes. If nothing matches anywhere on the server, whether or not database_name was given, the result is not_collected (if the engine's collection state says so) or unavailable instead - this tool never reports a truly empty server as empty. The note field says whether the answer is complete or truncated. Truncated means more indexes matched than the cap returned; every Active index that did not fit is among the omitted rows, since Active is never returned ahead of an Unused or write-only one, and if unused/write-only indexes alone outnumber the cap, none of them appear either - a truncated, all-Unused answer says nothing about how many Active indexes exist.")]
    public static Task<string> GetIndexUsage(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Limit to one database. Strongly recommended: without it, unused-first ordering can fill the whole result from one database.")] string? database_name = null,
        [Description("Maximum rows to return. Default 75.")] int limit = IndexUsageTop,
        CancellationToken cancellationToken = default) =>
        GetIndexUsage(postgres, server_name, DatabaseFilter.One(database_name), limit, cancellationToken);

    /// <summary>
    /// #5245: get_index_usage over a SET of databases. <paramref name="databases"/> is <see cref="DatabaseFilter.All"/> for
    /// every database. Otherwise the page is the unused-first top <paramref name="limit"/> of the CHOSEN databases only
    /// (the cap applies after the filter), <c>matching_index_count</c> counts the chosen databases' rows, and every
    /// sentence that used to name one database says so for a list too: "for database 'X'" for one name and "for the
    /// chosen databases" for two or more, with no verdict about a database the read never looked at.
    /// <para>One-name consumers made list-aware (#5245 M4): the empty-result sentence and its "the server has N across
    /// its other databases" probe (the probe stays server-wide, so it can say there is data elsewhere); the truncation
    /// note (it told the caller to "pass database_name", which a filtered call already did); the echoed
    /// <c>database_name</c> (the name for one, <see cref="DatabaseFilter.Describe"/> for a list, null for all). The
    /// status word is unchanged: <c>empty</c> is "looked at the chosen databases, found nothing", <c>unavailable</c>
    /// is "this server has no index stats at all".</para>
    /// </summary>
    internal static async Task<string> GetIndexUsage(
        NpgsqlDataSource postgres, string? server_name, DatabaseFilter databases, int limit = IndexUsageTop,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            var scope = DescribeScope(databases);

            /* The server's newest capture, resolved once: the rows, the server-wide probe below and the match count all
               bind this instant, so a capture landing between the reads changes none of them and the count is the count
               of the rows' own capture. Null is a server with no index history at all. */
            var snapshotTime = await DarlingObjectStatsReader.GetLatestIndexObjectStatsSnapshotTimeAsync(postgres, resolved.ServerId, cancellationToken);
            var rows = snapshotTime is null
                ? []
                : await DarlingObjectStatsReader.GetIndexUsageAsync(postgres, resolved.ServerId, limit, databases, snapshotTime.Value, cancellationToken);
            if (rows.Count == 0)
            {
                /* #2636: a database filter that matches nothing is a DIFFERENT answer from a server that
                   collects no index stats, and the reporter hit the first while being told the second. The
                   capability check still runs first — a wrong-engine target has no index_object_stats at all
                   — and only then does the filter get blamed for its own empty result. */
                if (scope is not null && snapshotTime is not null)
                {
                    var anyOnServer = await DarlingObjectStatsReader.GetIndexUsageMatchCountAsync(postgres, resolved.ServerId, DatabaseFilter.All, snapshotTime.Value, cancellationToken);

                    if (anyOnServer > 0)
                    {
                        return McpHelpers.Status(
                            "empty",
                            $"No index usage rows for {scope} on {resolved.DisplayName} at the "
                            + $"latest snapshot, though the server has {anyOnServer:N0} across its other "
                            + $"databases. Check the database {(databases.Names.Count == 1 ? "name" : "names")} against get_database_sizes: the filter "
                            + "matches exactly, and an excluded or renamed database looks identical to one "
                            + "with no indexes.");
                    }
                }

                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "index_object_stats", cancellationToken)
                    ?? await HealthyEmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, "index usage rows", null, cancellationToken)
                    ?? McpHelpers.Status("unavailable", "No index usage data available. Index/object stats are collected daily.");
            }

            /* Counted BEFORE the cap, by a second query. A count taken over the returned rows is a count of
               the page, which is the whole defect this answers. */
            var matching = await DarlingObjectStatsReader.GetIndexUsageMatchCountAsync(postgres, resolved.ServerId, databases, snapshotTime!.Value, cancellationToken);
            var truncated = matching > rows.Count;

            var result = rows.Select(r => new
            {
                database_name = r.DatabaseName,
                schema_name = r.SchemaName,
                table_name = r.TableName,
                index_name = r.IndexName,
                index_type = r.IndexTypeDesc,
                classification = r.Classification,
                reserved_mb = r.ReservedMb,
                total_rows = r.TotalRows,
                user_seeks = r.UserSeeks,
                user_scans = r.UserScans,
                user_lookups = r.UserLookups,
                total_reads = r.TotalReads,
                user_updates = r.UserUpdates,
                last_user_access = McpHelpers.FormatUtcInstant(r.LastUserAccessUtc)
            });

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                database_name = databases.Describe(),
                returned_index_count = rows.Count,
                matching_index_count = matching,
                truncated,
                note = truncated
                    ? (scope is null
                        ? $"TRUNCATED: {matching:N0} indexes match and {rows.Count:N0} were returned. Rows are "
                          + "ordered UNUSED FIRST across the whole server, so the ones omitted are the ACTIVE "
                          + "indexes and they may be concentrated in databases with no rows here at all. This is "
                          + "not evidence that a database was not collected: pass database_name to ask about "
                          + "one, or raise limit."
                        : $"TRUNCATED: {matching:N0} indexes match {scope} and {rows.Count:N0} were returned. Rows are "
                          + $"ordered UNUSED FIRST across {scope}, so the ones omitted are the ACTIVE "
                          + "indexes there. This says nothing about databases outside the filter: raise limit to see more.")
                    : "Complete: every index matching this filter at the latest snapshot is included.",
                indexes = result
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_index_usage", ex);
        }
    }

    /// <summary>
    /// #6453: the <c>empty</c> answer for an index_object_stats read with no stored snapshot when the collector's newest run
    /// completed clean, or null so the caller keeps its <c>unavailable</c> text. The server-wide sentence is true of any
    /// database filter, because no snapshot exists for any database.
    /// </summary>
    private static async Task<string?> HealthyEmptyAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string what, string? databaseName, CancellationToken cancellationToken)
    {
        /* #10202: a newest run that recorded a named skip (the Azure grant the collector's databases lack) is a stronger answer than a
           clean run, and it is asked first: that run is not clean, so HealthyEmptyMessageAsync would say null and the read would fall to
           `unavailable` with no grant named. */
        var precondition = await DarlingRuntimePrecondition.StatusAsync(postgres, serverId, serverName, "index_object_stats", cancellationToken);
        if (precondition is not null)
        {
            return McpHelpers.WithDatabase(precondition, databaseName);
        }

        var message = await DarlingRuntimePrecondition.HealthyEmptyMessageAsync(
            postgres, serverId, serverName, "index_object_stats", what, cancellationToken);
        return message is null ? null : McpHelpers.StatusForDatabase("empty", message, databaseName);
    }

    /// <summary>
    /// #5245 M4: how a sentence names the databases a locking or usage read was asked about. Null for every database;
    /// <c>database 'X'</c> for one name (the wording the one-name reads already used); "the chosen databases" for a
    /// list. Never a verdict about a database the read did not look at.
    /// </summary>
    internal static string? DescribeScope(DatabaseFilter databases) =>
        databases.IsAll ? null
        : databases.Names.Count == 1 ? $"database '{databases.Names[0]}'"
        : databases.Describe();

    /// <summary>
    /// #5245 M4: whether the Azure master "monitored as their own servers" note still describes the page. It says
    /// events from those databases are among the rows, which stops being true when the chosen databases hold none of
    /// them, so a filtered call keeps the note only when a chosen name is one of the separately monitored databases.
    /// An unfiltered call keeps it whenever the resolver found any, as before.
    /// </summary>
    internal static bool SeparatelyMonitoredInScope(IReadOnlyList<string>? separate, DatabaseFilter databases) =>
        separate is not null
        && (databases.IsAll || separate.Any(sep => databases.Names.Contains(sep, StringComparer.OrdinalIgnoreCase)));

    /// <summary>How many discrete bands a Locking cell's shade falls into: the web's <c>.heat-band-0</c> to <c>.heat-band-7</c> classes.</summary>
    internal const int ObjectLockingHeatBandCount = 8;

    /// <summary>
    /// #5311: the four shaded columns' bands for each row, <c>[row lock, page lock, page latch, page I/O latch]</c>, the
    /// desktop's way (<c>FinOpsTab.Locking</c>'s <c>ApplyLockingHeat</c>): each column on its OWN log scale over the rows
    /// given (<see cref="FinOpsHeatmapBuilder.ColumnLogIntensities"/>), then the intensity cut into
    /// <see cref="ObjectLockingHeatBandCount"/> bands (<c>floor(intensity * count)</c>, the top one reached at the column's
    /// largest). A zero value has no band (null): the desktop leaves it unshaded.
    /// </summary>
    internal static int?[][] ObjectLockingHeatBands(IReadOnlyList<DarlingObjectStatsReader.IndexLockingRow> rows)
    {
        static int?[] Band(double[] intensities) =>
            intensities.Select(i => i > 0 ? (int?)Math.Clamp((int)Math.Floor(i * ObjectLockingHeatBandCount), 0, ObjectLockingHeatBandCount - 1) : null).ToArray();
        var rowLock = Band(FinOpsHeatmapBuilder.ColumnLogIntensities(rows.Select(r => r.RowLockWaitInMs).ToList()));
        var pageLock = Band(FinOpsHeatmapBuilder.ColumnLogIntensities(rows.Select(r => r.PageLockWaitInMs).ToList()));
        var pageLatch = Band(FinOpsHeatmapBuilder.ColumnLogIntensities(rows.Select(r => r.PageLatchWaitInMs).ToList()));
        var pageIo = Band(FinOpsHeatmapBuilder.ColumnLogIntensities(rows.Select(r => r.PageIoLatchWaitInMs).ToList()));
        return rows.Select((_, i) => new[] { rowLock[i], pageLock[i], pageLatch[i], pageIo[i] }).ToArray();
    }

    /// <summary>#5311: each serialized row with its <c>heat</c> list added (web only).</summary>
    private static List<object> WithHeat(IEnumerable<object> rows, int?[][] heat) =>
        rows.Select((row, i) =>
        {
            var node = JsonSerializer.SerializeToNode(row, McpHelpers.JsonOptions)!.AsObject();
            node["heat"] = JsonSerializer.SerializeToNode(heat[i], McpHelpers.JsonOptions);
            return (object)node;
        }).ToList();

    /// <summary>
    /// The web Locking page's read (#5311): <c>get_object_locking</c>'s answer for <paramref name="databases"/> with each
    /// row's <c>heat</c> bands added, computed over the filtered, capped page. The MCP tool never calls this, so its
    /// schema and payload stay as they were.
    /// </summary>
    internal static async Task<string> GetObjectLockingWithHeatAsync(
        NpgsqlDataSource postgres, string? server_name, int limit, MonitoredServerRegistryState? registryState,
        DatabaseFilter databases, CancellationToken cancellationToken)
    {
        var validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        return await GetObjectLockingCoreAsync(postgres, server_name, limit, registryState, null, cancellationToken, databases, heat: true);
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_object_locking"), Description("Gets per-index locking and latch contention (row/page lock waits in ms, lock escalations, page-latch and page-IO-latch waits) from the latest daily snapshot, top contended objects first. Use to find tables/indexes driving blocking and contention. Counters are cumulative since the last instance restart. LATEST IS A TIME: this reads the newest index/object snapshot for the server, not a window, and captured_at is the instant it was collected - these are the databases and indexes that existed AT that stamp, and because object stats are collected DAILY the stamp can be most of a day old on a healthy server and older still on one whose collector has stalled. It has no time window, so it cannot show locking during a past incident: use get_blocking_trend or get_blocking_stats for that.")]
    public static async Task<string> GetObjectLocking(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Maximum rows to return. Default 75.")] int limit = ObjectLockingTop,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        MonitoredServerRegistryState? registryState = null,
        CancellationToken cancellationToken = default)
    {
        var validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        /* #5231: database_name is the LAST schema parameter (the two after it are injected, not in the schema), the
           shape Lite's twin has. Blank or whitespace means no filter, exactly as get_index_usage reads it. */
        return await GetObjectLockingCoreAsync(postgres, server_name, limit, registryState, null, cancellationToken, DatabaseFilter.One(database_name));
    }

    /// <summary>
    /// get_object_locking's body. #5245: <paramref name="databases"/> (last, so positional callers keep compiling) is
    /// <see cref="DatabaseFilter.All"/> for every database; otherwise only the CHOSEN databases' rows are ranked and
    /// capped, the page is the top <paramref name="limit"/> of them, and <c>captured_at</c> is still the SERVER's
    /// newest capture (a filter picks rows, never a different snapshot).
    /// <para>One-name consumers made list-aware (#5245 M4): the optimized-locking note (only the chosen databases'
    /// flags count); the Azure master "separately monitored" note (kept only when a chosen database is one of them);
    /// the truncation and complete notes and the unavailable envelope (each names the filter). A filtered call that
    /// finds nothing probes the whole server once: contention elsewhere makes it <c>empty</c> ("the chosen databases
    /// have none"). #5372: no contention anywhere is <c>empty</c> too when the latest snapshot holds index rows (the
    /// collector looked), and <c>unavailable</c> / not-collected only when it holds none.</para>
    /// </summary>
    internal static async Task<string> GetObjectLockingCoreAsync(
        NpgsqlDataSource postgres, string? server_name, int limit, MonitoredServerRegistryState? registryState,
        Func<int, CancellationToken, Task<IReadOnlyList<string>?>>? resolver, CancellationToken cancellationToken,
        DatabaseFilter databases = default, bool heat = false)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            /* #4198: limit + 1 as the fetch, the extra row as the OBSERVED truncation signal (#3653's
               dialect) -- McpHelpers.BoundPage trims the page back to `limit`, so objects_returned below is
               always a count of the page and never of the over-fetch. */
            var fetched = await DarlingObjectStatsReader.GetIndexLockingAsync(postgres, resolved.ServerId, limit + 1, databases, cancellationToken);
            var (rows, truncated) = McpHelpers.BoundPage(fetched, limit);

            var optimizedLockingNote = await DarlingObjectStatsReader.GetOptimizedLockingNoteAsync(postgres, resolved.ServerId, databases, cancellationToken);
            /* #4925: a master's rows stay; this line says why its separately monitored databases' rows are among them.
               #5245: a filtered call keeps it only when a chosen database is one of them. */
            var separate = await DarlingMcpBlockingTools.SeparatelyMonitoredForAsync(postgres, registryState, resolved.ServerId, cancellationToken, resolver);
            var separatelyMonitoredNote = SeparatelyMonitoredInScope(separate, databases) ? AzureMasterScope.SeparatelyMonitoredListNote : null;
            var scope = DescribeScope(databases);
            var inScope = scope is null ? "" : " in " + scope;

            if (rows.Count == 0)
            {
                /* #5245: the chosen databases having no contention is a different answer from the server having
                   none, so a filtered empty read looks at the whole server once (limit 1, the anchor is the same). */
                if (scope is not null
                    && (await DarlingObjectStatsReader.GetIndexLockingAsync(postgres, resolved.ServerId, 1, cancellationToken)).Count > 0)
                {
                    return McpHelpers.Status("empty",
                        $"No lock/latch contention{inScope} on {resolved.DisplayName} at the latest snapshot, though other databases on "
                        + $"the server have some. Check the database {(databases.Names.Count == 1 ? "name" : "names")} against get_database_sizes "
                        + ": the filter matches exactly, and an excluded or renamed database looks identical to one with no contention."
                        + (optimizedLockingNote is null ? "" : " " + optimizedLockingNote),
                        optimizedLockingNote is null && separatelyMonitoredNote is null
                            ? null
                            : new { optimized_locking_note = optimizedLockingNote, separately_monitored_note = separatelyMonitoredNote });
                }

                var notCollected = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "index_object_stats", cancellationToken);
                if (notCollected is not null) return notCollected;

                /* #5372 (r2 Low): a latest snapshot that holds index rows, none of them contended, is a TRUE negative: the
                   collector looked and found nothing, so the word is `empty` (the server instructions' "looked, found
                   nothing"). `unavailable` is kept for a server with no snapshot at all, data it could have and does not
                   have now. The same sentence shape as Lite's twin. */
                if (await DarlingObjectStatsReader.GetIndexUsageMatchCountAsync(postgres, resolved.ServerId, DatabaseFilter.All, cancellationToken) > 0)
                {
                    return McpHelpers.Status("empty",
                        "No lock/latch contention" + (scope is null ? "" : $"{inScope} or in any other database")
                        + $" on {resolved.DisplayName} at the latest snapshot."
                        + (optimizedLockingNote is null ? "" : " " + optimizedLockingNote),
                        optimizedLockingNote is null && separatelyMonitoredNote is null
                            ? null
                            : new { optimized_locking_note = optimizedLockingNote, separately_monitored_note = separatelyMonitoredNote });
                }

                /* #10202: the newest run recorded a named skip (a grant the collector's databases lack): that is the answer, not a clean run. */
                var contentionPrecondition = await DarlingRuntimePrecondition.StatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "index_object_stats", cancellationToken);
                if (contentionPrecondition is not null) return contentionPrecondition;

                /* #6453: no snapshot stored, but the index_object_stats collector's newest run completed clean: it looked and
                   the server had nothing to report, which collection health calls HEALTHY. */
                var healthyEmpty = await DarlingRuntimePrecondition.HealthyEmptyMessageAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "index_object_stats", "locking or contention rows", cancellationToken);
                if (healthyEmpty != null)
                {
                    return McpHelpers.Status("empty",
                        healthyEmpty + (optimizedLockingNote is null ? "" : " " + optimizedLockingNote),
                        optimizedLockingNote is null && separatelyMonitoredNote is null
                            ? null
                            : new { optimized_locking_note = optimizedLockingNote, separately_monitored_note = separatelyMonitoredNote });
                }

                return McpHelpers.Status("unavailable",
                        "No locking/contention data recorded" + (scope is null ? "" : $" for {scope}, or for any other database on this server") + ". Index/object stats are collected daily."
                        + (optimizedLockingNote is null ? "" : " " + optimizedLockingNote),
                        optimizedLockingNote is null && separatelyMonitoredNote is null
                            ? null
                            : new { optimized_locking_note = optimizedLockingNote, separately_monitored_note = separatelyMonitoredNote });
            }

            var result = rows.Select(r => new
            {
                database_name = r.DatabaseName,
                schema_name = r.SchemaName,
                table_name = r.TableName,
                index_name = r.IndexName,
                index_type = r.IndexTypeDesc,
                reserved_mb = r.ReservedMb,
                total_rows = r.TotalRows,
                row_lock_wait_count = r.RowLockWaitCount,
                row_lock_wait_ms = r.RowLockWaitInMs,
                page_lock_wait_count = r.PageLockWaitCount,
                page_lock_wait_ms = r.PageLockWaitInMs,
                lock_escalations = r.IndexLockPromotionCount,
                page_latch_wait_ms = r.PageLatchWaitInMs,
                page_io_latch_wait_ms = r.PageIoLatchWaitInMs
            });

            /* #5311: the web page's heat shading. Banded over THIS page (the filtered, capped rows), then each row
               gains `heat`; the MCP call never asks for it, so its rows keep exactly the fields above. */
            IEnumerable<object> objectRows = heat ? WithHeat(result, ObjectLockingHeatBands(rows)) : result;

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                /* #3880 (Erik's ruling on the judgment call #3878/#3879 recorded): captured_at, the #3637
                   census's one spelling for a latest read's stamp - see GetDatabaseSizes below, and
                   DarlingMcpDataTools.GetServerProperties for why it is a cut-over and not an alias. Every
                   row of this read comes from ONE capture (the anchor #3879 substituted for the immortal
                   per-name MAX groups of #3876), so rows[0] IS the snapshot's stamp for all of them; the
                   #3879 lane rostered the read as unstamped debt instead, and the ruling was to stamp it so
                   the shrink-only roster shrinks. A daily-collected read most needs this: without it an
                   agent reads a 23-hour-old contention picture as "now". */
                captured_at = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                objects_returned = rows.Count,
                truncated,
                /* #4198: no separate match-count query (unlike get_index_usage) -- BoundPage's over-fetch
                   only OBSERVES "more than limit", not how many more, so the note says that and no more. */
                note = truncated
                    ? $"TRUNCATED: more than {rows.Count:N0} indexes have lock/latch contention{inScope} at the latest "
                      + "snapshot. Rows are ordered by total wait time (row lock + page lock + page latch + "
                      + "page I/O latch) descending, so the highest-contention indexes are returned first; "
                      + "raise limit to see more."
                    : $"Complete: every index with lock/latch contention{inScope} at the latest snapshot is included.",
                optimized_locking_note = optimizedLockingNote,
                separately_monitored_note = separatelyMonitoredNote,
                objects = objectRows
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_object_locking", ex);
        }
    }

    /* The detail read sits after get_object_locking's body so the latest-snapshot-stamp census reads its captured_at as part of
       that (stamped, rostered) tool, not as part of get_index_usage above it. */
    /// <summary>
    /// #5311: the web Locking page's detail pane. One index, named exactly by <paramref name="database"/>, schema, table
    /// and <paramref name="index"/> (null names a heap), answered with the four counters the list leaves out: row lock
    /// count, page lock count, page latch wait count, page I/O latch wait count, from the server's newest capture
    /// (<c>captured_at</c> is that capture). An index the latest capture does not hold answers an <c>empty</c> status
    /// sentence, never an error. WEB ONLY: the MCP <c>get_object_locking</c> has no such selector, and its schema and
    /// payload are unchanged. The names bind as parameters; the caller has checked that none is blank.
    /// </summary>
    internal static async Task<string> GetObjectLockingDetailAsync(
        NpgsqlDataSource postgres, string? server_name,
        string database, string schema, string table, string? index, CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var row = await DarlingObjectStatsReader.GetIndexLockingDetailAsync(
                postgres, resolved.ServerId, DatabaseFilter.One(database), schema, table, index, cancellationToken);
            if (row is null)
            {
                return McpHelpers.Status("empty",
                    $"No such index in the latest snapshot of {resolved.DisplayName}: the page's database, schema, table and index "
                    + "names must match exactly, and an index dropped or renamed since the list was read is no longer there.");
            }

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                captured_at = McpHelpers.FormatUtcInstant(row.CollectionTime),
                detail = new
                {
                    database_name = row.DatabaseName,
                    schema_name = row.SchemaName,
                    table_name = row.TableName,
                    index_name = row.IndexName,
                    row_lock_count = row.RowLockCount,
                    page_lock_count = row.PageLockCount,
                    page_latch_wait_count = row.PageLatchWaitCount,
                    page_io_latch_wait_count = row.PageIoLatchWaitCount
                }
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_object_locking", ex);
        }
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_database_sizes"), Description("Gets database file sizes, space usage, and volume free space. Shows each database file with total size, used space, auto-growth settings, and the underlying volume's capacity. Use for capacity planning and identifying space pressure. LATEST IS A TIME: this reads the newest size snapshot, not a window, and captured_at is the instant it was collected - a volume's free space here is what it was AT that stamp, and a file that grew since is not reflected until the next collection.")]
    public static Task<string> GetDatabaseSizes(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        CancellationToken cancellationToken = default) =>
        GetDatabaseSizes(postgres, server_name, DatabaseFilter.One(database_name), cancellationToken);

    /// <summary>
    /// #5244: get_database_sizes over a SET of databases (<see cref="DatabaseFilter.All"/> = every database): the files of the
    /// chosen databases at the server's newest snapshot (the snapshot never moves with the filter, so <c>captured_at</c> is the
    /// same for a filtered and an unfiltered call).
    /// <para>One-name consumers made list-aware (#5244 M4), on the empty path: a filter that matches no database is <c>empty</c>
    /// ("for the database 'X'" or "for the chosen databases", with the snapshot's time), never <c>unavailable</c>, which stays
    /// "no size snapshot at all". The read has no truncation sentence. Every answer shape carries the <c>database_name</c> echo
    /// (the name, "the chosen databases", or null for every database).</para>
    /// </summary>
    internal static async Task<string> GetDatabaseSizes(
        NpgsqlDataSource postgres, string? server_name, DatabaseFilter databases, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var rows = await DarlingObjectStatsReader.GetLatestDatabaseSizesAsync(postgres, resolved.ServerId, databases, cancellationToken);
            if (rows.Count == 0)
            {
                /* #5244: when the server HAS a size snapshot and the chosen databases are not in it, the answer is about the
                   chosen databases, not about collection. The probe is the same newest-snapshot resolver the read used. */
                if (!databases.IsAll
                    && await DarlingObjectStatsReader.GetLatestSnapshotTimeAsync(postgres, resolved.ServerId, cancellationToken) is { } snapshot)
                {
                    return McpHelpers.StatusForDatabase(
                        "empty",
                        $"No database size rows for {DescribeScope(databases)} on {resolved.DisplayName} in the snapshot captured at "
                        + $"{snapshot:o}. Check the database {(databases.Names.Count == 1 ? "name" : "names")} against the server's "
                        + "unfiltered get_database_sizes: the filter matches exactly, and an excluded or renamed database looks identical "
                        + "to one with no files.",
                        databases.Describe());
                }

                return McpHelpers.WithDatabase(
                           await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "database_size_stats", cancellationToken),
                           databases.Describe())
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                    ?? McpHelpers.WithDatabase(
                        await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "database_size_stats", cancellationToken),
                        databases.Describe())
                    ?? McpHelpers.StatusForDatabase("unavailable", "No database size data available. The size collector may not have run yet.", databases.Describe());
            }

            var serverIsHyperscale = await DarlingEngineCapability.IsHyperscaleAsync(postgres, resolved.ServerId, cancellationToken);
            return DatabaseSizesPayload(resolved.DisplayName, rows, databases.Describe(), serverIsHyperscale);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_database_sizes", ex);
        }
    }

    /// <summary>
    /// The get_database_sizes payload, shaped apart from the read so it can be pinned without a store. A file with
    /// no allocated size (the LOG file of an Azure SQL Database Hyperscale database, which lives in the log
    /// service) keeps a null <c>total_size_mb</c> and adds nothing to its database's total; the payload then
    /// carries <see cref="HyperscaleLogSize.Note"/>. The one row another database on an Azure SQL Database server
    /// gets holds its data size only, and the server reports no log size for it: that row, and its database's
    /// entry, carry <see cref="AzureSiblingDatabaseSize.LogNote"/> under <see cref="AzureSiblingDatabaseSize.RowNoteKey"/>,
    /// and the top-level note says it too. No other row has the key. Lite's twin gives the same words and shape.
    /// <paramref name="databaseEcho"/> (#5244) is the <c>database_name</c> echo: the name, "the chosen databases", or null for
    /// every database; the key is always written.
    /// </summary>
    internal static string DatabaseSizesPayload(string serverName, IReadOnlyList<DarlingObjectStatsReader.DatabaseSizeRow> rows, string? databaseEcho = null, bool serverIsHyperscale = false)
    {
        /* #6178: a data file's max size is a per-file cap on Hyperscale. The stored server properties say so when the read has
           them; a log file with no size says so in the rows (and is the fallback when the properties are missing). */
        var hyperscaleDatabases = HyperscaleLogSize.HyperscaleDatabases(
            rows.Select(r => (r.DatabaseName, (string?)r.FileTypeDesc, r.TotalSizeMb is not null)), serverIsHyperscale);
        var databases = rows
            .GroupBy(r => r.DatabaseName)
            .Select(g =>
            {
                var database = new Dictionary<string, object?>
                {
                    ["database_name"] = g.Key,
                    /* A file with no allocated size (the Hyperscale log file, in the log service) adds nothing,
                       so a Hyperscale database's total is its data file alone, and used sums over the same files.
                       Used is null when none of those files has a used size: that is unknown, not 0 MB. */
                    /* #8572: summed doubles carry float noise (985829.2999999999), so the totals are rounded to the two places a megabyte
                       figure carries elsewhere. */
                    ["total_size_mb"] = Math.Round(g.Sum(r => r.TotalSizeMb ?? 0), 2),
                    ["used_size_mb"] = McpHelpers.RoundTo(UsedSizeTotalMb(g), 2)
                };
                if (g.Any(r => r.IsAzureSiblingRow))
                    database[AzureSiblingDatabaseSize.RowNoteKey] = AzureSiblingDatabaseSize.LogNote;
                var hyperscale = hyperscaleDatabases.Contains(g.Key);
                database["files"] = g.Select(r => FilePayload(r, hyperscale)).ToList();
                return database;
            })
            .ToList();

        /* A null total_size_mb is the Hyperscale log file, whose size is n/a (log service) rather than a
           storage figure; a sibling row holds data size only. The note rides only on a payload that has one of
           the two, so every other server's shape is unchanged. Lite's get_database_sizes says the same, in the
           same words. */
        var note = AzureSiblingDatabaseSize.DatabaseSizesNote(
            hasLogServiceFile: rows.Any(r => r.TotalSizeMb is null),
            hasSiblingRow: rows.Any(r => r.IsAzureSiblingRow),
            hasHyperscaleDataFileCap: rows.Any(r => !r.IsAzureSiblingRow
                && HyperscaleLogSize.IsDataFileWithFileCap(r.FileTypeDesc, hyperscaleDatabases.Contains(r.DatabaseName), r.MaxSizeMb is > 0)));
        if (note is not null)
        {
            return JsonSerializer.Serialize(new
            {
                server = serverName,
                database_name = databaseEcho,
                /* #3653: captured_at, the #3637 census's one spelling for a latest read's stamp - see
                   DarlingMcpDataTools.GetServerProperties for why it is a cut-over and not an alias. */
                captured_at = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                file_count = rows.Count,
                note,
                databases
            }, McpHelpers.JsonOptions);
        }

        return JsonSerializer.Serialize(new
        {
            server = serverName,
            database_name = databaseEcho,
            /* #3653: captured_at, the #3637 census's one spelling for a latest read's stamp - see
               DarlingMcpDataTools.GetServerProperties for why it is a cut-over and not an alias. */
            captured_at = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
            file_count = rows.Count,
            databases
        }, McpHelpers.JsonOptions);
    }

    /// <summary>One file of a database in the payload. The note key is added to the one row another database on an
    /// Azure SQL Database server gets, and to no other.</summary>
    private static Dictionary<string, object?> FilePayload(DarlingObjectStatsReader.DatabaseSizeRow r, bool hyperscaleDatabase)
    {
        var file = new Dictionary<string, object?>
        {
            ["file_name"] = r.FileName,
            ["file_type"] = r.FileTypeDesc,
            ["total_size_mb"] = McpHelpers.RoundTo(r.TotalSizeMb, 2),
            ["used_size_mb"] = McpHelpers.RoundTo(r.UsedSizeMb, 2)
        };
        if (r.IsAzureSiblingRow)
            file[AzureSiblingDatabaseSize.RowNoteKey] = AzureSiblingDatabaseSize.LogNote;
        else if (HyperscaleLogSize.IsDataFileWithFileCap(r.FileTypeDesc, hyperscaleDatabase, r.MaxSizeMb is > 0))
            file[AzureSiblingDatabaseSize.RowNoteKey] = HyperscaleLogSize.DataFileMaxSizeNote;
        file["auto_growth_mb"] = r.AutoGrowthMb;
        /* #5633 item 6: a file that grows by a percentage has no fixed MB step; is_percent_growth says which, growth_pct is the step. */
        file["is_percent_growth"] = r.IsPercentGrowth;
        file["growth_pct"] = r.GrowthPct;
        file["max_size_mb"] = r.MaxSizeMb;
        file["volume_mount_point"] = r.VolumeMountPoint;
        file["volume_total_mb"] = r.VolumeTotalMb;
        file["volume_free_mb"] = r.VolumeFreeMb;
        return file;
    }

    /// <summary>The used space of the files whose size counts toward their database's total, or null when none of
    /// them has a used size: a database whose used space is not known is not using 0 MB.</summary>
    private static double? UsedSizeTotalMb(IEnumerable<DarlingObjectStatsReader.DatabaseSizeRow> files)
    {
        double? used = null;
        foreach (var file in files)
        {
            if (file.TotalSizeMb is not null && file.UsedSizeMb is double fileUsed)
                used = (used ?? 0) + fileUsed;
        }

        return used;
    }
}
