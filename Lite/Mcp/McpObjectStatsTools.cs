using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Mcp;

[McpServerToolType]
public sealed class McpObjectStatsTools
{
    /// <summary>Lite's default result cap for get_table_index_sizes (the tool takes no top parameter) — the same 100 Darling uses.</summary>
    private const int TableSizesTop = 100;

    /// <summary>The largest <c>offset</c> get_table_index_sizes takes (#8655), the figure Darling's paged reads use.</summary>
    internal const int MaxPageOffset = 10_000;

    /// <summary>
    /// get_index_usage's default <c>limit</c>, the same as Darling's (#2636, #4198). 200 rows exceeded twice
    /// <see cref="McpResponseBudget.DefaultBytes"/> at default arguments, so 75 rows leaves headroom. An explicit <c>limit</c> still applies.
    /// </summary>
    private const int IndexUsageTop = 75;

    /// <summary>
    /// get_object_locking's default row cap, mirroring Darling's (#4198). 200 rows exceeded twice <see cref="McpResponseBudget.DefaultBytes"/>.
    /// An explicit <c>limit</c> still applies, up to <see cref="McpHelpers.MaxTop"/>.
    /// </summary>
    private const int ObjectLockingTop = 75;

    [McpServerTool(Name = "get_table_index_sizes"), Description("Gets the 100 largest tables with per-table size, growth (7d/30d/daily rate), and row counts from the latest daily snapshot. Indexes are rolled up per table. Use to find storage hot-spots and fast-growing tables for capacity planning. Growth is measured only over history the store actually holds: each baseline is the snapshot nearest 7 or 30 days before the newest one, within a day, named in the history block (baseline_7d_snapshot / baseline_30d_snapshot, null when none lies that near) with the days of snapshots held and whether each is reachable; growth_7d_mb / growth_30d_mb / growth_pct_30d are null (with the reason in growth_note) when no snapshot lies within a day of the mark, never re-labelled from another, and growth_over_available_history_* always spans exactly growth_window_days. daily_growth_rate_mb is over the measured time from the earliest to the latest snapshot, null under half a day. A table absent from a baseline snapshot (created since) reports null growth for that window, not 0. tables_returned and truncated bound the page: truncated is true when more tables follow it, and next_offset is then the offset that reads on. The page is also held to the 32,768-byte response budget, whole tables only: budget_truncated = true says tables were left off the end for the budget, and budget_note says how many of how many fit.")]
    public static async Task<string> GetTableIndexSizes(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Tables to skip, largest first (a page start). Default 0; use next_offset when truncated is true.")] int offset = 0,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null)
    {
        if (offset < 0 || offset > MaxPageOffset)
        {
            return McpHelpers.Refusal("offset", $"Invalid offset value '{offset}'. Must be 0-{MaxPageOffset}.");
        }

        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            /* Over-fetch by one so truncation is observed, not inferred from a full page (#3541 A3's rule). The read is
               largest first with a full tie-break, so the tables before the offset are the ones earlier pages listed. */
            /* #5244: database_name appended LAST (H1). A blank is "no filter"; any other value is kept exactly (no trim). The cap and the
               over-fetch row follow the filter, so the page is the largest tables of the chosen database; the history block stays the
               server's own span. */
            var names = string.IsNullOrWhiteSpace(database_name) ? null : new[] { database_name };
            var rows = await dataService.GetObjectSizeGrowthAsync(resolved.ServerId, offset + TableSizesTop + 1, names);
            if (rows.Count == 0)
            {
                /* A filter that matches no table is a different answer from a server that collects no index stats (Darling's twin
                   words it the same, minus the count of the server's other rows, which Lite has no read for). */
                if (names != null && (await dataService.GetObjectSizeGrowthAsync(resolved.ServerId, 1)).Count > 0)
                {
                    return McpHelpers.StatusForDatabase("empty",
                        $"No table size rows for {McpDatabaseSelection.Scope(names)} on {resolved.DisplayName} at the latest snapshot, "
                        + "though the server has index rows in its other databases. Check the database name against get_database_sizes: "
                        + "the filter matches exactly, and an excluded or renamed database looks identical to one with no tables.",
                        McpDatabaseSelection.Describe(names));
                }

                /* #5244: every answer shape says which database it was limited to (null for every database). */
                return McpHelpers.WithDatabase(
                           await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "index_object_stats", awsRdsKind: AwsRdsKind.None),
                           McpDatabaseSelection.Describe(names))
                    ?? await HealthyEmptyAsync(dataService, resolved.ServerId, resolved.DisplayName, "table size rows", McpDatabaseSelection.Describe(names))
                    ?? McpHelpers.StatusForDatabase("unavailable", "No object size data available. Index/object stats are collected daily.", McpDatabaseSelection.Describe(names));
            }

            if (offset >= rows.Count)
            {
                return McpHelpers.StatusForDatabase(
                    "empty", $"offset {offset} is past the {CountText.Plural(rows.Count, "table")} this read lists.", McpDatabaseSelection.Describe(names));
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
                   carried. */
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

            /* #8655: the first `kept` tables of the page, as many whole tables as fit the response budget, as Darling's twin
               keeps them. The count, both flags and next_offset are worked out from the tables the answer really lists. */
            string Reply(int kept) => JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                database_name = McpDatabaseSelection.Describe(names),
                history = new
                {
                    earliest_snapshot = McpHelpers.FormatUtcInstant(span.EarliestSnapshotTime),
                    latest_snapshot = McpHelpers.FormatUtcInstant(span.LatestSnapshotTime),
                    history_days_available = span.DaysOfData,
                    /* The snapshot each nominal-window baseline was read from (the snapshot nearest its mark within a day either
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

            return McpResponseBudget.FitPrefix(page.Count, Reply).Json;
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_table_index_sizes", ex);
        }
    }

    /// <summary>
    /// #6453: the <c>empty</c> answer for an index_object_stats read with no stored snapshot when the collector's newest run
    /// completed clean, or null so the caller keeps its <c>unavailable</c> text. Darling's twin.
    /// </summary>
    private static async Task<string?> HealthyEmptyAsync(
        LocalDataService dataService, int serverId, string serverName, string what, string? databaseName)
    {
        /* #10202: a newest run that recorded a named skip (the Azure grant the collector's databases lack) is a stronger answer than a
           clean run, and it is asked first. Darling's twin. */
        var precondition = await McpRuntimePrecondition.StatusAsync(dataService, serverId, serverName, "index_object_stats");
        if (precondition is not null)
        {
            return McpHelpers.WithDatabase(precondition, databaseName);
        }

        var message = await McpRuntimePrecondition.HealthyEmptyMessageAsync(
            dataService, serverId, serverName, "index_object_stats", what);
        return message is null ? null : McpHelpers.StatusForDatabase("empty", message, databaseName);
    }

    /// <summary>
    /// The history block's note: why a nominal window is not covered. Null when both are. A window has no baseline when the store is
    /// younger than the window, has a gap there, or the nearest snapshot sits outside <see cref="GrowthBaselineReach"/>. Darling's twin words it identically.
    /// </summary>
    internal static string? HistoryNote(ObjectSizeGrowthBaselineRow span)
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

    /// <summary>Why one window has no covering baseline: no snapshot is that old, none lies within a day of the mark, or the nearest one is out of the window's reach.</summary>
    private static string BaselineClause(DateTime? snapshot, DateTime latest, int daysOfData, int windowDays) =>
        snapshot is null
            ? GrowthBaselineReach.StoreYoungerThan(daysOfData, windowDays) ? GrowthBaselineReach.NoneThatOldClause(windowDays) : GrowthBaselineReach.NoneWithinToleranceClause(windowDays)
            : GrowthBaselineReach.OutOfReachClause(snapshot, latest, windowDays)!;

    /// <summary>
    /// Why a row's growth figures are null (#3541 A12): no snapshot old enough, none within a day of the mark, the nearest outside
    /// the span, the table absent from the snapshot, or no span at all. Null when every figure is defined. Darling's twin words it identically.
    /// </summary>
    internal static string? GrowthNote(ObjectSizeGrowthBaselineRow r)
    {
        var notes = new List<string>();
        if (r.DaysOfData < 1)
            notes.Add("the store holds a single day of snapshots for this server, so no growth is knowable yet: every growth figure is null, not 0");
        if (r.Snapshot7dTime is null)
            notes.Add((GrowthBaselineReach.StoreYoungerThan(r.DaysOfData, GrowthBaselineReach.ShortWindowDays) ? GrowthBaselineReach.NoneThatOldClause(GrowthBaselineReach.ShortWindowDays) : GrowthBaselineReach.NoneWithinToleranceClause(GrowthBaselineReach.ShortWindowDays)) + ", so growth_7d_mb is null");
        else if (!r.Covers7d)
            notes.Add("the 7-day baseline snapshot is outside the span a 7-day figure may cover (history.baseline_7d_snapshot names it and history.note says where it sits), so growth_7d_mb is null");
        else if (r.ReservedMb7dAgo is null)
            notes.Add($"this table was not in the {r.Snapshot7dTime:o} snapshot (created since), so growth_7d_mb is null: its whole current size is newer than that snapshot");
        if (r.Snapshot30dTime is null)
            notes.Add((GrowthBaselineReach.StoreYoungerThan(r.DaysOfData, GrowthBaselineReach.LongWindowDays) ? GrowthBaselineReach.NoneThatOldClause(GrowthBaselineReach.LongWindowDays) : GrowthBaselineReach.NoneWithinToleranceClause(GrowthBaselineReach.LongWindowDays)) + ", so growth_30d_mb and growth_pct_30d are null");
        else if (!r.Covers30d)
            notes.Add("the 30-day baseline snapshot is outside the span a 30-day figure may cover (history.baseline_30d_snapshot names it and history.note says where it sits), so growth_30d_mb and growth_pct_30d are null");
        else if (r.ReservedMb30dAgo is null)
            notes.Add($"this table was not in the {r.Snapshot30dTime:o} snapshot (created since), so growth_30d_mb and growth_pct_30d are null");
        else if (r.ReservedMb30dAgo <= 0)
            notes.Add("the table was empty in the 30-day baseline snapshot, so growth_pct_30d has no denominator and is null (growth_30d_mb carries the absolute)");
        if (r.DaysOfData >= 1 && r.ReservedMbOldest is null)
            notes.Add($"this table was not in the earliest snapshot ({r.EarliestSnapshotTime:o}), so growth_over_available_history_* and daily_growth_rate_mb are null");
        else if (r.DaysOfData >= 1 && r.ReservedMbOldest <= 0)
            notes.Add("the table was empty at the earliest snapshot, so growth_over_available_history_pct has no denominator and is null");
        if (r.GrowthOverAvailableHistoryMb is not null && r.DailyGrowthRateMb is null)
            notes.Add("the earliest and latest snapshots are under half a day apart, so daily_growth_rate_mb is null");
        return notes.Count == 0 ? null : string.Join("; ", notes) + ".";
    }

    [McpServerTool(Name = "get_index_usage"), Description("Per-index usage (seeks, scans, lookups, updates) from the latest daily snapshot, classed Unused, Write-only, or Active. Unused/write-only sort first as drop candidates: on a server with many, results can be one database's unused indexes, hiding Active ones elsewhere. Counters reset at the last restart or index rebuild, so Write-only means no reads since then. last_user_access is UTC (de-skewed): compare directly with get_collection_log and list_servers. <<GUIDE>> Gets per-index usage (seeks, scans, lookups, updates) from the latest daily snapshot, classifying each index as Unused, Write-only, or Active. Unused and write-only indexes are listed FIRST because they are drop candidates - which means that on a server with many unused indexes the row limit can be filled entirely by one database's unused indexes, hiding every Active index elsewhere. Pass database_name to ask about one database, which is almost always what you want; the response carries matching_index_count and truncated so a short answer is never mistaken for an absent one. Counters are cumulative since they were last cleared, which is not always the instance restart (see the caveat below). last_user_access is UTC - the underlying sys.dm_db_index_usage_stats columns are in the monitored server's local clock and this read de-skews them - so it compares directly against get_collection_log and list_servers. Classification: Unused is zero seeks, scans and lookups AND zero updates; Write-only is zero of the first three but at least one update; everything else is Active. That is the rule for a nonclustered index; a heap or a clustered index (the table itself, never a drop candidate) with no reads is Table not read, with reads it is Active. sys.dm_db_index_usage_stats clears on an instance restart, a database restore, a detach and attach, the database going offline, and (for that index) a rebuild, so a heavily-used index that was just rebuilt can read as Unused until it accrues new activity - check the index's maintenance history before treating an Unused row as a drop candidate. Empty results are two different things here. If database_name is given and matches no rows there, but the server has index data in other databases, status is empty, not unavailable, with a note to check the name against get_database_sizes. If nothing matches anywhere on the server, whether or not database_name was given, the result is not_collected (if the engine's collection state says so) or unavailable instead - this tool never reports a truly empty server as empty. readable_secondary_note is present when a returned database is a readable secondary on this server, whose counters hold only its own reads, or was a secondary copy here in the 14 days before the snapshot, or when that role could not be read. The note field says whether the answer is complete or truncated. Truncated means more indexes matched than the cap returned; every Active index that did not fit is among the omitted rows, since Active is never returned ahead of an Unused or write-only one, and if unused/write-only indexes alone outnumber the cap, none of them appear either - a truncated, all-Unused answer says nothing about how many Active indexes exist.")]
    public static async Task<string> GetIndexUsage(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Limit to one database. Strongly recommended: without it, unused-first ordering can fill the whole result from one database.")] string? database_name = null,
        [Description("Maximum rows to return. Default 75.")] int limit = IndexUsageTop)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        var validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;

            /* The stamps below are THIS server's local wall clock in the store, so putting them in the
               naive-UTC frame every other field on this payload uses needs THIS server's clock, not the
               desktop tab's, and converts each stamp at its own instant so one from before a daylight
               saving change is not an hour off (#4793). See McpServerLocalWindow. De-skewed HERE and not
               inside LocalDataService because the WPF grids read the same rows and render them through
               ServerTimeHelper — that surface has its own frame defect and its own issue, and folding the
               two together would fix one by breaking the other. */
            var serverClock = await McpServerLocalWindow.ClockForAsync(dataService, resolved.ServerId);

            var rows = await dataService.GetIndexUsageAsync(resolved.ServerId, limit, database);
            if (rows.Count == 0)
            {
                /* #2636: a database filter that matches nothing is a DIFFERENT answer from a server that
                   collects no index stats at all — the capability check still runs first (a wrong-engine
                   target has no index_object_stats at all), and only then does the filter get blamed for
                   its own empty result. */
                if (database is not null)
                {
                    var anyOnServer = await dataService.GetIndexUsageMatchCountAsync(resolved.ServerId);
                    if (anyOnServer > 0)
                    {
                        return McpHelpers.Status(
                            "empty",
                            $"No index usage rows for database '{database}' on {resolved.DisplayName} at the "
                            + $"latest snapshot, though the server has {anyOnServer:N0} across its other "
                            + "databases. Check the database name against get_database_sizes: the filter "
                            + "matches exactly, and an excluded or renamed database looks identical to one "
                            + "with no indexes.");
                    }
                }

                return await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "index_object_stats", awsRdsKind: AwsRdsKind.None)
                    ?? await HealthyEmptyAsync(dataService, resolved.ServerId, resolved.DisplayName, "index usage rows", null)
                    ?? McpHelpers.Status("unavailable", "No index usage data available. Index/object stats are collected daily.");
            }

            /* Counted BEFORE the cap, by a second query. A count taken over the returned rows is a count of
               the page, which is the whole defect this answers. */
            var matching = await dataService.GetIndexUsageMatchCountAsync(resolved.ServerId, database);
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
                last_user_access = r.LastUserAccess is { } lastAccess ? McpHelpers.FormatUtcInstant(serverClock.ToUtc(lastAccess)) : null
            });

            /* The role only explains the counters, so its failure never costs the rows (#13879). */
            var secondary = await ExplainingRead.OrElseAsync(
                _ => dataService.GetReadableSecondaryDatabasesAsync(resolved.ServerId, rows.Select(r => ((string?)r.DatabaseName, (DateTime?)r.CollectionTime))),
                SecondaryCopies.NotKnown,
                ex => AppLogger.Warn("Mcp", $"The readable-secondary role could not be read, so get_index_usage answers that it is not known: {ex.Message}"),
                System.Threading.CancellationToken.None);
            return McpHelpers.WithReadableSecondaryNote(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                database_name = database,
                returned_index_count = rows.Count,
                matching_index_count = matching,
                truncated,
                note = truncated
                    ? $"TRUNCATED: {matching:N0} indexes match and {rows.Count:N0} were returned. Rows are "
                      + "ordered UNUSED FIRST across the whole server, so the ones omitted are the ACTIVE "
                      + "indexes and they may be concentrated in databases with no rows here at all. This is "
                      + "not evidence that a database was not collected: pass database_name to ask about "
                      + "one, or raise limit."
                    : "Complete: every index matching this filter at the latest snapshot is included.",
                indexes = result
            }, McpHelpers.JsonOptions), secondary.NoteFor(rows.Select(r => r.DatabaseName)));
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_index_usage", ex);
        }
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [McpServerTool(Name = "get_object_locking"), Description("Gets per-index locking and latch contention (row/page lock waits in ms, lock escalations, page-latch and page-IO-latch waits) from the latest daily snapshot, top contended objects first. Use to find tables/indexes driving blocking and contention. Counters are cumulative since the last instance restart. LATEST IS A TIME: this reads the newest index/object snapshot for the server, not a window, and captured_at is the instant it was collected - these are the databases and indexes that existed AT that stamp, and because object stats are collected DAILY the stamp can be most of a day old on a healthy server and older still on one whose collector has stalled. It has no time window, so it cannot show locking during a past incident: use get_blocking_trend or get_blocking_stats for that.")]
    public static async Task<string> GetObjectLocking(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Maximum rows to return. Default 75.")] int limit = ObjectLockingTop,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        var validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            /* #4198: limit + 1 as the fetch, the extra row as the OBSERVED truncation signal (#3653's
               dialect) -- McpHelpers.BoundPage trims the page back to `limit`, so objects_returned below is
               always a count of the page and never of the over-fetch. Darling's twin mirrors this. */
            /* #5231: database_name appended LAST (#5244 H1). GetIndexLockingAsync already filters on one
               name (the FinOps tab's picker), so the argument is passed straight through; a blank is "no
               filter", the same reading get_index_usage gives it. */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;
            var fetched = await dataService.GetIndexLockingAsync(resolved.ServerId, limit + 1, database);
            var (rows, truncated) = McpHelpers.BoundPage(fetched, limit);

            /* #5372 M2: with a database chosen the optimized-locking note covers only that database, as Darling's
               twin does, so the same call carries the note in both apps or in neither. */
            var optimizedLockingNote = await dataService.GetOptimizedLockingNoteAsync(resolved.ServerId, database);
            var inScope = database is null ? "" : $" in database '{database}'";

            if (rows.Count == 0)
            {
                /* #5372 M2: a chosen database with no contention is a DIFFERENT answer from a server with none (the
                   server instructions: `empty` is "looked, found nothing", `unavailable` is "could have it, does
                   not"), so a filtered empty read looks at the whole server once (limit 1, the same anchor), the
                   probe get_index_usage runs above and Darling's twin runs. */
                if (database is not null
                    && (await dataService.GetIndexLockingAsync(resolved.ServerId, 1)).Count > 0)
                {
                    return McpHelpers.Status("empty",
                        $"No lock/latch contention{inScope} on {resolved.DisplayName} at the latest snapshot, though other databases on "
                        + "the server have some. Check the database name against get_database_sizes "
                        + ": the filter matches exactly, and an excluded or renamed database looks identical to one with no contention."
                        + (optimizedLockingNote is null ? "" : " " + optimizedLockingNote),
                        optimizedLockingNote is null ? null : new { optimized_locking_note = optimizedLockingNote });
                }

                var notCollected = await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "index_object_stats", awsRdsKind: AwsRdsKind.None);
                if (notCollected is not null) return notCollected;

                /* #5372 (r2 Low): a latest snapshot that holds index rows, none of them contended, is a TRUE negative:
                   the collector looked and found nothing, so the word is `empty` (the server instructions' "looked,
                   found nothing"). `unavailable` is kept for a server with no snapshot at all, data it could have
                   and does not have now. The same sentence shape as Darling's twin. */
                if ((await dataService.GetIndexUsageMatchCountAsync(resolved.ServerId)) > 0)
                {
                    return McpHelpers.Status("empty",
                        "No lock/latch contention"
                        + (database is null ? "" : $"{inScope} or in any other database")
                        + $" on {resolved.DisplayName} at the latest snapshot."
                        + (optimizedLockingNote is null ? "" : " " + optimizedLockingNote),
                        optimizedLockingNote is null ? null : new { optimized_locking_note = optimizedLockingNote });
                }

                /* #10202: the newest run recorded a named skip (a grant the collector's databases lack): that is the answer, not a clean run. */
                var contentionPrecondition = await McpRuntimePrecondition.StatusAsync(
                    dataService, resolved.ServerId, resolved.DisplayName, "index_object_stats");
                if (contentionPrecondition is not null) return contentionPrecondition;

                /* #6453: no snapshot stored, but the index_object_stats collector's newest run completed clean: it looked and
                   the server had nothing to report, which collection health calls HEALTHY. Darling's twin. */
                var healthyEmpty = await McpRuntimePrecondition.HealthyEmptyMessageAsync(
                    dataService, resolved.ServerId, resolved.DisplayName, "index_object_stats", "locking or contention rows");
                if (healthyEmpty != null)
                {
                    return McpHelpers.Status("empty",
                        healthyEmpty + (optimizedLockingNote is null ? "" : " " + optimizedLockingNote),
                        optimizedLockingNote is null ? null : new { optimized_locking_note = optimizedLockingNote });
                }

                return McpHelpers.Status("unavailable",
                        (database is null
                            ? "No locking/contention data recorded."
                            : $"No locking/contention data recorded for database '{database}', or for any other database on this server.")
                        + " Index/object stats are collected daily."
                        + (optimizedLockingNote is null ? "" : " " + optimizedLockingNote),
                        optimizedLockingNote is null ? null : new { optimized_locking_note = optimizedLockingNote });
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

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                /* #3880: captured_at, the #3637 census's one spelling for a latest read's stamp - see
                   McpServerInfoTools.GetServerProperties for why it is a cut-over and not an alias. Erik's
                   ruling on the call Darling's twin recorded in #3878/#3879 (stamp it, do not roster it as
                   unstamped debt), taken on BOTH SKUs in one lane: the two get_object_locking bodies mirror
                   each other field-for-field, and #3876/#3877 fixed this half's anchor first. Every row
                   comes from ONE capture, so rows[0] is the stamp for all of them. */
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
                separately_monitored_note = PerformanceMonitorLite.Analysis.SeparatelyMonitoredScope.ListNote(resolved.ServerId),
                objects = result
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_object_locking", ex);
        }
    }
}
