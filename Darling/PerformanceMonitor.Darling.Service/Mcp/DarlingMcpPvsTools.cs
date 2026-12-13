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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The ADR persistent version store MCP surface (#2029) — PVS was reachable over MCP only indirectly (the
/// alert-settings knob group and the custom-view compose measures), which an agent scanning tool names for
/// "what's my version store doing" would never find. One browsable tool tells the same story the FinOps
/// grid, the #2018 trend chart, and the #1984 pressure alert tell: per-database PVS size with
/// percent-of-database from the same data-file denominator, aborted-transaction counts, cleaner-run state
/// (Microsoft's start-time-without-end-time shape), and the transaction-id lag — presented as the gap
/// itself, never a verdict, for the same reason the grids refuse to invent a threshold Microsoft does not
/// document.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPvsTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pvs_stats"), Description(
        "ADR PVS state per database: size, % of database, aborted-txn count, cleaner times (a start with no end = mid-run). LATEST IS A TIME: the newest snapshot, not a window; as_of is when it was taken. trend_hours_back (0 = off) looks back from now, not from as_of, over the top-5 databases by current size. Cleaner times are de-skewed to UTC, like as_of. pct_of_database is null only if PVS size is unmeasured (pvs_measured false) or database size is missing or 0 (pct_of_database_reason says why); else measured 0 MB = 0.00. No rows: not_collected if this engine can't collect PVS, else empty. <<GUIDE>> Gets the Accelerated Database Recovery (ADR) persistent version store state per database: PVS size and percent-of-database, online-index version store size, aborted transaction count, version-cleaner run state (a start time without an end time means the cleaner is mid-run), and the oldest active/aborted transaction ids. Use when a database's size is growing without table growth, when ADR cleanup looks stuck, or alongside the PVS pressure alert. A large PVS is pinned by long-running or aborted transactions; the id gap shows how far cleanup is behind. Optionally returns the size trend for the top-5 databases over a window. The trend is held to the 32,768-byte response budget: when it is over, the newest points are kept, each database's points stay oldest first, budget_truncated is true, and budget_note says how many of how many points fit, the first point returned and the narrower call (database_name for one database, or a smaller trend_hours_back, because the trend looks back from now and has no window end). With nothing left off budget_truncated is false and budget_note is null, and a call without trend_hours_back carries neither key. Every timestamp here is UTC, the four cleaner times included - the DMV reports those in the monitored server's local clock and this read de-skews them - so a cleaner time compares directly against as_of. pvs_measured says whether the DMV reported a size for that database at all; a measured 0 MB is published as pvs_size_mb 0 and pct_of_database 0.00 (the healthy, fully-cleaned state), and pct_of_database is null only when the numerator was not measured or the denominator is absent or zero, with pct_of_database_reason saying which. secondary_replica_note is on the reply that has database rows (null when there is nothing to say) and on the empty reply (present only when there is something to say), so a database filter that picks only secondary copies still gets it. It has a sentence only when this server holds a secondary copy, in an availability group, of a database that has no row in this snapshot and is among the databases chosen. It is not added when this server's SQL Server version has no persistent version store (before 2019), where the primary has none either, and never on a not_collected reply. It then says how many: the DMV reports no row for a secondary copy here, so check the primary replica for its persistent version store.")]
    public static Task<string> GetPvsStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of size-trend history for the top-5 databases; 0 (default) returns the latest snapshot only.")] int trend_hours_back = 0,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        CancellationToken cancellationToken = default) =>
        GetPvsStats(postgres, server_name, trend_hours_back, DatabaseFilter.One(database_name), McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>
    /// #7699 item 7, #7822: the server's engine facts from the registry, the way the hints tool reads them. They pick the empty sentence for a
    /// server with no PVS rows (no persistent version store before SQL Server 2019, or the collector has not completed a cycle) and decide whether
    /// the availability group secondary note applies. A registry that cannot be read keeps the unknown-version target, which is assumed newest.
    /// </summary>
    internal static async Task<PerformanceMonitor.Collectors.CollectorTargetInfo> ReadTargetAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var target = new PerformanceMonitor.Collectors.CollectorTargetInfo();
        try
        {
            await using var command = postgres.CreateCommand(DarlingMcpForcedPlanTools.HintsTargetFactsSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.AddWithValue(serverId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                var edition = reader.IsDBNull(0) ? 0 : reader.GetInt32(0);
                target = new PerformanceMonitor.Collectors.CollectorTargetInfo
                {
                    IsAzureSqlDb = edition == PerformanceMonitor.Collectors.CollectorEngineCapability.AzureSqlDatabaseEngineEdition,
                    IsAzureManagedInstance = edition == PerformanceMonitor.Collectors.CollectorEngineCapability.AzureManagedInstanceEngineEdition,
                    SqlMajorVersion = reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                };
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The version only picks between two sentences about an answer that is already empty, so a failed registry read keeps the
               unknown-version target (assumed newest), which gets the "not completed a cycle" sentence. */
        }

        return target;
    }

    /// <summary>
    /// #5244: get_pvs_stats over a SET of databases (<see cref="DatabaseFilter.All"/> = every database): the chosen databases'
    /// rows at the server's newest snapshot (<c>as_of</c> is the server's snapshot, so it does not move with the filter), and a
    /// trend over the top five of the CHOSEN databases (the cap applies after the filter).
    /// <para>One-name consumers made list-aware (#5244 M4), on the empty path: when the server has a PVS snapshot and the chosen
    /// databases are not in it, the answer is <c>empty</c> for the chosen databases, with how many databases the snapshot does
    /// hold. It never says "no PVS data collected for this server", which would be a verdict about the server. The
    /// <c>not_collected</c> and unfiltered <c>empty</c> envelopes keep their words. Every answer shape carries the
    /// <c>database_name</c> echo (the name, "the chosen databases", or null for every database), including those two.
    /// The latest snapshot has no truncation sentence. This entry has no byte budget: the web dashboard reads it and draws every point.</para>
    /// </summary>
    internal static Task<string> GetPvsStats(
        NpgsqlDataSource postgres, string? server_name, int trend_hours_back, DatabaseFilter databaseFilter, CancellationToken cancellationToken = default) =>
        GetPvsStats(postgres, server_name, trend_hours_back, databaseFilter, responseByteBudget: null, cancellationToken);

    /// <summary>
    /// The answer <see cref="GetPvsStats(NpgsqlDataSource, string?, int, DatabaseFilter, CancellationToken)"/> describes. #10097: with a
    /// <paramref name="responseByteBudget"/> (the MCP tool passes <see cref="McpResponseBudget.DefaultBytes"/>) a trend over that size keeps
    /// its newest collection times for every chosen database, so the points left off are the oldest ones, and says so in
    /// <c>budget_truncated</c> and <c>budget_note</c>. Null is no budget.
    /// </summary>
    internal static async Task<string> GetPvsStats(
        NpgsqlDataSource postgres, string? server_name, int trend_hours_back, DatabaseFilter databaseFilter, int? responseByteBudget,
        CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        if (trend_hours_back != 0)
        {
            var validation = DarlingReadWindow.ValidateHoursBack(trend_hours_back);
            if (validation != null) return validation;
        }

        try
        {
            var rows = await DarlingPvsReader.GetPvsStatsLatestAsync(postgres, resolved.ServerId, databaseFilter, cancellationToken);

            /* #7706: the note for a chosen database this server holds only as an availability group secondary copy, which has no PVS row.
               Judged at the snapshot's own time, not today's roles for an old snapshot, and built on the empty replies too: a filter that
               picks only such copies returns no rows, which is exactly the case the note explains. */
            /* #7822: and only for a server whose version has a persistent version store. Before SQL Server 2019 no database has a row and the
               primary has no PVS either, so "check the primary replica" is wrong there. The registry read happens only when a note would be added. */
            PerformanceMonitor.Collectors.CollectorTargetInfo? target = null;
            async Task<PerformanceMonitor.Collectors.CollectorTargetInfo> TargetAsync() =>
                target ??= await ReadTargetAsync(postgres, resolved.ServerId, cancellationToken);
            async Task<string?> SecondaryNoteAsync(DateTime? snapshotUtc)
            {
                var note = PvsSecondaryNote.WithoutRow(
                    await PgSecondaryReplicaScope.ReadAsync(postgres, resolved.ServerId, PvsSecondaryNote.ScopeTimeUtc(snapshotUtc), null, cancellationToken),
                    rows.Select(r => r.DatabaseName), databaseFilter.Names, databaseFilter.ExcludedNames);
                return note is not null && PerformanceMonitor.Collectors.PvsStatsCollector.Instance.AppliesTo(await TargetAsync()) ? note : null;
            }

            if (rows.Count == 0)
            {
                /* #5244: a filter that matches no database is a different answer from a server with no PVS data. The probe is the
                   same newest-snapshot read, unfiltered, so "there is a snapshot, just not for these databases" is observed. */
                if (!databaseFilter.IsAll)
                {
                    var serverRows = await DarlingPvsReader.GetPvsStatsLatestAsync(postgres, resolved.ServerId, DatabaseFilter.All, cancellationToken);
                    if (serverRows.Count > 0)
                    {
                        return McpHelpers.WithSecondaryReplicaNote(McpHelpers.StatusForDatabase("empty",
                            $"No PVS rows for {DarlingMcpObjectStatsTools.DescribeScope(databaseFilter)} on {resolved.DisplayName} in the snapshot taken at "
                            + $"{serverRows[0].CollectionTime:o}, though it holds {CountText.Plural(serverRows.Count, "other database")}. Check the database "
                            + $"{(databaseFilter.Names.Count == 1 ? "name" : "names")}: the filter matches exactly, and a database with no row at that "
                            + "snapshot looks identical to one that does not exist.",
                            databaseFilter.Describe()),
                            await SecondaryNoteAsync(serverRows[0].CollectionTime))!;
                    }
                }

                /* #7822: a not_collected reply is about the engine and never carries the note. */
                var notCollected = McpHelpers.WithDatabase(
                    await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pvs_stats", cancellationToken),
                    databaseFilter.Describe());
                if (notCollected != null) return notCollected;

                /* #10204: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                var precondition = McpHelpers.WithDatabase(
                    await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pvs_stats", cancellationToken),
                    databaseFilter.Describe());
                if (precondition != null) return precondition;

                /* #10204: a collector with no run ever logged looked at nothing, so the empty answer is unavailable. The read's own sentence
                   ("its pvs_stats collector has not completed a cycle", #7699) is the better one, so the unavailable answer carries it. Lite's twin. */
                var noRows = PerformanceMonitor.Collectors.PvsStatsCollector.NoRowsMessage(await TargetAsync());
                return McpHelpers.WithSecondaryReplicaNote(
                    await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "pvs_stats",
                        McpHelpers.StatusForDatabase("empty", noRows, databaseFilter.Describe()), noRows, cancellationToken),
                    await SecondaryNoteAsync(null))!;
            }

            var databases = rows.Select(r => new
            {
                database_name = r.DatabaseName,
                is_adr_on = r.IsAdrOn,
                pvs_size_mb = r.PvsSizeMb,
                /* Whether the DMV reported a size at all (#3541 A12, contract rule 5). A measured 0 MB — the
                   healthy, fully-cleaned state — used to be indistinguishable from a NULL the collector
                   could not read: both fell through to pct_of_database = null. */
                pvs_measured = r.PvsSizeMb.HasValue,
                /* The SAME denominator the FinOps grid and the pressure alert use, so no surface disagrees.
                   Any MEASURED size divides — 0 MB of a 100 GB database is 0.00%, a measurement — and only an
                   unmeasured numerator or an absent/zero denominator yields null, with the reason beside it. */
                pct_of_database = r.PvsSizeMb is { } pvsMb && r.DatabaseDataSizeMb is > 0
                    ? Math.Round(pvsMb / r.DatabaseDataSizeMb.Value * 100.0, 2)
                    : (double?)null,
                pct_of_database_reason = PctReason(r.PvsSizeMb.HasValue, r.DatabaseDataSizeMb),
                online_index_version_store_mb = r.OnlineIndexVersionStoreMb,
                database_data_size_mb = r.DatabaseDataSizeMb,
                aborted_transaction_count = r.AbortedTransactionCount,
                /* Cleaner state, Microsoft's shape: a start without an end means mid-run. The PAIRING is
                   presented as the DMV reports it; the FRAME is not. These four are server-local in the store
                   and the read de-skews them, so they compare directly against as_of above instead of reading
                   one whole UTC offset stale — 4 hours on the production fleet, on a value that is usually
                   seconds old, for the one question this tool exists to answer. */
                aborted_version_cleaner_start_time = McpHelpers.FormatUtcInstant(r.AbortedCleanerStartTimeUtc),
                aborted_version_cleaner_end_time = McpHelpers.FormatUtcInstant(r.AbortedCleanerEndTimeUtc),
                offrow_version_cleaner_start_time = McpHelpers.FormatUtcInstant(r.OffrowCleanerStartTimeUtc),
                offrow_version_cleaner_end_time = McpHelpers.FormatUtcInstant(r.OffrowCleanerEndTimeUtc),
                /* The lag between these ids is how far cleanup is behind — the gap itself, never a verdict. */
                oldest_active_transaction_id = r.OldestActiveTransactionId,
                oldest_aborted_transaction_id = r.OldestAbortedTransactionId,
                /* How far the oldest aborted transaction trails the oldest active one, the desktop grid's
                   "Aborted Lag". Null unless BOTH ids are non-zero: zero is the DMV's "none tracked"
                   sentinel, not a low value, so subtracting through it would invent a huge gap. */
                aborted_transaction_lag = AbortedLag(r.OldestActiveTransactionId, r.OldestAbortedTransactionId),
                /* The desktop grid's "Cleanup": Running when either cleaner has a start and no end, Idle when
                   one has finished, Never run when neither has. Computed from the UTC pair above. */
                cleanup_state = CleanupState(r),
                /* Off-row pages the cleaner skipped, by reason: skipped_low_water_mark is "Skipped: Secondary"
                   (a query on a secondary replica), skipped_min_useful_xts is "Skipped: Snapshot" (a long
                   snapshot scan), skipped_oldest_aborted is "Skipped: Aborted" (space held by aborted
                   transactions). Null = the server never reported the counter; 0 is a reported zero. */
                skipped_low_water_mark = r.SkippedLowWaterMark,
                skipped_min_useful_xts = r.SkippedMinUsefulXts,
                skipped_oldest_aborted = r.SkippedOldestAborted,
            });

            List<DarlingPvsReader.PvsTrendPoint>? trendPoints = null;
            var trendNowUtc = DateTime.UtcNow;
            if (trend_hours_back > 0)
            {
                trendPoints = await DarlingPvsReader.GetPvsTrendAsync(
                    postgres, resolved.ServerId, trendNowUtc.AddHours(-trend_hours_back), databaseFilter, cancellationToken);
            }

            var envelope = new
            {
                server = resolved.DisplayName,
                database_name = databaseFilter.Describe(),
                as_of = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                /* #7706: null when every secondary copy here has a row (or there is none); the empty replies carry the same key. Fails open like every AG note. */
                secondary_replica_note = await SecondaryNoteAsync(rows[0].CollectionTime),
                databases,
                trend_hours_back = trend_hours_back > 0 ? trend_hours_back : (int?)null,
                trend = trendPoints is null ? null : TrendGroups(trendPoints),
            };

            if (trendPoints is null)
            {
                return JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
            }

            /* #10097: a trend over the response budget keeps the newest collection times, for every chosen database at once, so each database's
               points stay oldest first and the cut is one moment in time. The budget counts the whole reply, the cut note included. A read with
               no budget (the web dashboard draws every point) is held to a budget no reply exceeds, so it keeps every point and carries the same
               keys, budget_truncated false and budget_note null. */
            var byteBudget = responseByteBudget ?? int.MaxValue;
            var payload = JsonSerializer.SerializeToNode(envelope, McpHelpers.JsonOptions)!.AsObject();
            var collectionTimes = trendPoints.Select(p => p.CollectionTime).Distinct().Order().ToList();

            string Measure(int keptTimes)
            {
                var cut = keptTimes < collectionTimes.Count;
                var firstKept = cut ? collectionTimes[collectionTimes.Count - keptTimes] : (DateTime?)null;
                var kept = firstKept is { } since ? trendPoints.Where(p => p.CollectionTime >= since).ToList() : trendPoints;
                payload["trend"] = JsonSerializer.SerializeToNode(TrendGroups(kept), McpHelpers.JsonOptions);
                payload["budget_truncated"] = cut;
                payload["budget_note"] = firstKept is { } first
                    ? McpResponseBudget.PageCutNote(trendPoints.Count, kept.Count, "newest points kept, oldest first", "points", TrendCutRemedy(trend_hours_back, trendNowUtc, first))
                    : null;
                return payload.ToJsonString(McpHelpers.JsonOptions);
            }

            var fit = McpResponseBudget.RowsThatFit(collectionTimes.Count, n => System.Text.Encoding.UTF8.GetByteCount(Measure(n)), byteBudget);
            return Measure(fit);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pvs_stats", ex);
        }
    }

    /// <summary>The trend as the reply writes it: one entry per database, its points oldest first.</summary>
    private static List<object> TrendGroups(IEnumerable<DarlingPvsReader.PvsTrendPoint> points) =>
        points
            .GroupBy(p => p.DatabaseName)
            .Select(g => (object)new
            {
                database_name = g.Key,
                points = g.Select(p => new
                {
                    collection_time = McpHelpers.FormatUtcInstant(p.CollectionTime),
                    /* #3653: an unmeasured point is null, with the same pvs_measured flag the latest
                       snapshot carries — never a fabricated 0 MB in the series. Lite's twin
                       (McpPvsTools.cs, #3666) spells these two keys identically. */
                    pvs_size_mb = p.PvsSizeMb,
                    pvs_measured = p.PvsSizeMb.HasValue,
                    pct_of_database = p.PctOfDatabase is { } pct ? Math.Round(pct, 2) : (double?)null,
                }).ToList(),
            })
            .ToList();

    /// <summary>
    /// The sentence a trend budget cut ends its <c>budget_note</c> with (#10097): the first point the reply starts at (the oldest points are the ones
    /// left off), then the two calls that narrow it. The trend looks back from <paramref name="nowUtc"/> and takes no window end, so the points
    /// before the first one returned are read one database at a time with <c>database_name</c>, and <c>trend_hours_back</c> set to the span the
    /// reply covers, rounded up to a whole hour so the window still starts at or before the first point, reads the same points.
    /// </summary>
    internal static string TrendCutRemedy(int trendHoursBack, DateTime nowUtc, DateTime firstKept)
    {
        var stamp = firstKept.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
        var span = Math.Clamp((int)Math.Ceiling((nowUtc - firstKept).TotalHours), 1, trendHoursBack);
        return $"The oldest points were left off and the first point returned is at {stamp}. The trend looks back from now and takes no window end, so pass database_name to read one database's points over the same trend_hours_back, or set trend_hours_back to {span.ToString(System.Globalization.CultureInfo.InvariantCulture)} to read from that first point on.";
    }

    /// <summary>Oldest active minus oldest aborted transaction id; null unless both are non-zero.</summary>
    internal static long? AbortedLag(long? oldestActive, long? oldestAborted) =>
        oldestAborted > 0 && oldestActive > 0 ? oldestActive - oldestAborted : null;

    /// <summary>Running / Idle / Never run, from the two cleaners' start and end pairs.</summary>
    internal static string CleanupState(DarlingPvsReader.PvsStatsRow r)
    {
        var running = (r.AbortedCleanerStartTimeUtc.HasValue && !r.AbortedCleanerEndTimeUtc.HasValue)
            || (r.OffrowCleanerStartTimeUtc.HasValue && !r.OffrowCleanerEndTimeUtc.HasValue);
        if (running) return "Running";
        return r.AbortedCleanerEndTimeUtc.HasValue || r.OffrowCleanerEndTimeUtc.HasValue ? "Idle" : "Never run";
    }

    /// <summary>
    /// Why <c>pct_of_database</c> is null, when it is (#3541 A12): the numerator was not measured, or the
    /// denominator was absent or zero. Null when the percent is defined — including a defined 0.00 — so the
    /// healthy row carries no note. Lite's twin words it identically.
    /// </summary>
    internal static string? PctReason(bool pvsMeasured, double? databaseDataSizeMb)
    {
        if (!pvsMeasured)
            return "pvs_size_mb was not reported by sys.dm_tran_persistent_version_store_stats in this capture, so the share is unknown, not zero.";
        if (databaseDataSizeMb is null)
            return "database_data_size_mb was not captured for this database, so there is no denominator: the share is unknown, not zero.";
        if (databaseDataSizeMb <= 0)
            return "database_data_size_mb is 0, so the share has no denominator: the share is unknown, not zero.";
        return null;
    }
}
