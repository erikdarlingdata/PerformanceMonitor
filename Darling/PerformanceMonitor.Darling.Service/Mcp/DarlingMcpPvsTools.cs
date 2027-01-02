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
/// The ADR persistent version store MCP surface (#2029): per-database PVS size, aborted-transaction counts, cleaner-run state and the
/// transaction-id lag, shown as the gap itself and never a verdict, because Microsoft documents no threshold.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPvsTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pvs_stats"), Description(
        "ADR PVS state per database: size, % of DB, aborted-txn count, cleaner times (a start with no end = mid-run). LATEST IS A TIME: the newest snapshot, not a window; as_of is when it was taken. as_of for an old one. trend_hours_back (0 = off) ends there, else now: the top-5 databases by size. Cleaner times are de-skewed to UTC, like as_of. pct_of_database is null only if PVS size is unmeasured (pvs_measured false) or database size is missing or 0 (pct_of_database_reason says why); else measured 0 MB = 0.00. No rows: not_collected if engine can't, unavailable if never read, else empty. <<GUIDE>> Gets the Accelerated Database Recovery (ADR) persistent version store state per database: PVS size and percent-of-database, online-index version store size, aborted transaction count, version-cleaner run state (a start time without an end time means the cleaner is mid-run), and the oldest active/aborted transaction ids. Use when a database's size is growing without table growth, when ADR cleanup looks stuck, or alongside the PVS pressure alert. A large PVS is pinned by long-running or aborted transactions; the id gap shows how far cleanup is behind. Optionally returns the size trend for the top-5 databases over a window. The trend is held to the 32,768-byte response budget: when it is over, the newest points are kept, each database's points stay oldest first, budget_truncated is true, and budget_note says how many of how many points fit, the first point returned and the narrower call (database_name for one database, or a smaller trend_hours_back). With nothing left off budget_truncated is false and budget_note is null, and a call without trend_hours_back carries neither key. Every timestamp here is UTC, the four cleaner times included - the DMV reports those in the monitored server's local clock and this read de-skews them - so a cleaner time compares directly against as_of. pvs_measured says whether the DMV reported a size for that database at all; a measured 0 MB is published as pvs_size_mb 0 and pct_of_database 0.00 (the healthy, fully-cleaned state), and pct_of_database is null only when the numerator was not measured or the denominator is absent or zero, with pct_of_database_reason saying which. secondary_replica_note is on the reply that has database rows (null when there is nothing to say) and on the empty reply (present only when there is something to say), so a database filter that picks only secondary copies still gets it. It has a sentence only when this server holds a secondary copy, in an availability group or as the forwarder of a distributed one, of a database that has no row in this snapshot and is among the databases chosen. It is not added when this server's SQL Server version has no persistent version store (before 2019), where the primary has none either, and never on a not_collected reply. It then says how many: the DMV reports no row for a secondary copy here, so check the primary replica (the global primary for a distributed availability group) for its persistent version store. The empty reply for a database that is on the newest list of databases says what is known about it and does not question the name.")]
    public static Task<string> GetPvsStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of size-trend history for the top-5 databases; 0 (default) returns the latest snapshot only.")] int trend_hours_back = 0,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default) =>
        GetPvsStats(postgres, server_name, trend_hours_back, DatabaseFilter.One(database_name), McpResponseBudget.DefaultBytes, as_of, cancellationToken);

    /// <summary>
    /// #7699, #7822: the server's engine facts from the registry. They pick the empty sentence for a server with no PVS rows and decide
    /// whether the availability group secondary note applies. An unreadable registry keeps the unknown-version target, assumed newest.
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
    /// #5244: get_pvs_stats over a set of databases (<see cref="DatabaseFilter.All"/> = every database). Rows come from the server's newest
    /// snapshot, so <c>as_of</c> does not move with the filter. The trend covers the top five of the chosen databases.
    /// When the snapshot exists but holds none of the chosen databases, the answer is <c>empty</c> for them, never a verdict on the server.
    /// This entry has no byte budget: the web dashboard reads it.
    /// </summary>
    internal static Task<string> GetPvsStats(
        NpgsqlDataSource postgres, string? server_name, int trend_hours_back, DatabaseFilter databaseFilter, string? as_of = null, CancellationToken cancellationToken = default) =>
        GetPvsStats(postgres, server_name, trend_hours_back, databaseFilter, responseByteBudget: null, as_of, cancellationToken);

    /// <summary>
    /// The answer <see cref="GetPvsStats(NpgsqlDataSource, string?, int, DatabaseFilter, string?, CancellationToken)"/> describes. #10097: with a
    /// <paramref name="responseByteBudget"/> a trend over that size drops its oldest points and sets <c>budget_truncated</c> and
    /// <c>budget_note</c>. Null is no budget.
    /// </summary>
    internal static async Task<string> GetPvsStats(
        NpgsqlDataSource postgres, string? server_name, int trend_hours_back, DatabaseFilter databaseFilter, int? responseByteBudget,
        string? as_of = null, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var asOfError = AsOfSnapshot.Resolve(as_of, out var asOfUtc);
        if (asOfError != null) return asOfError;

        if (trend_hours_back != 0)
        {
            var validation = DarlingReadWindow.ValidateHoursBack(trend_hours_back, nameof(trend_hours_back));
            if (validation != null) return validation;
        }

        try
        {
            var rows = await DarlingPvsReader.GetPvsStatsLatestAsync(postgres, resolved.ServerId, databaseFilter, asOfUtc, cancellationToken);

            /* #7706: the note for a chosen database this server holds only as an availability group secondary copy, which has no PVS row.
               Judged at the snapshot's own time, not today's roles for an old snapshot, and built on the empty replies too: a filter that
               picks only such copies returns no rows, which is exactly the case the note explains. */
            /* #7822: and only for a server whose version has a persistent version store. Before SQL Server 2019 no database has a row and the
               primary has no PVS either, so "check the primary replica" is wrong there. The registry read happens only when a note would be added. */
            PerformanceMonitor.Collectors.CollectorTargetInfo? target = null;
            async Task<PerformanceMonitor.Collectors.CollectorTargetInfo> TargetAsync() =>
                target ??= await ReadTargetAsync(postgres, resolved.ServerId, cancellationToken);
            /* #13738: a distributed availability group's forwarder reports PRIMARY, so its databases come from a read of their own. */
            async Task<(string? Note, IReadOnlyCollection<string> Copies)> SecondaryAsync(DateTime? snapshotUtc)
            {
                var at = PvsSecondaryNote.ScopeTimeUtc(snapshotUtc);
                var secondary = await PgSecondaryReplicaScope.ReadAsync(postgres, resolved.ServerId, at, withForwarders: false, null, cancellationToken);
                var forwarder = await PgPvsMissingRowReads.ForwarderDatabasesAsync(postgres, resolved.ServerId, at, McpCommandDeadlines.ReadSeconds, cancellationToken);
                var note = PvsSecondaryNote.WithoutRow(secondary, rows.Select(r => r.DatabaseName), databaseFilter.Names, databaseFilter.ExcludedNames, forwarder);
                return (note is not null && PerformanceMonitor.Collectors.PvsStatsCollector.Instance.AppliesTo(await TargetAsync()) ? note : null,
                    secondary.Concat(forwarder).ToHashSet(StringComparer.Ordinal));
            }

            if (rows.Count == 0)
            {
                /* #5244: a filter that matches no database is a different answer from a server with no PVS data. The probe is the
                   same newest-snapshot read, unfiltered, so "there is a snapshot, just not for these databases" is observed. */
                if (!databaseFilter.IsAll)
                {
                    var serverRows = await DarlingPvsReader.GetPvsStatsLatestAsync(postgres, resolved.ServerId, DatabaseFilter.All, asOfUtc, cancellationToken);
                    if (serverRows.Count > 0)
                    {
                        var (note, copies) = await SecondaryAsync(serverRows[0].CollectionTime);
                        var listed = await PgPvsMissingRowReads.ListedDatabasesAsync(
                            postgres, resolved.ServerId, databaseFilter.Names, asOfUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);
                        return McpHelpers.WithSecondaryReplicaNote(McpHelpers.StatusForDatabase("empty",
                            $"No PVS rows for {DarlingMcpObjectStatsTools.DescribeScope(databaseFilter)} on {resolved.DisplayName} in the snapshot taken at "
                            + $"{serverRows[0].CollectionTime:o}, though it holds {CountText.Plural(serverRows.Count, "other database")}. "
                            + PvsSecondaryNote.EmptyReason(databaseFilter.Names, listed, copies),
                            databaseFilter.Describe()),
                            note)!;
                    }
                }

                /* #7822: a not_collected reply is about the engine and never carries the note. */
                var notCollected = McpHelpers.WithDatabase(
                    await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pvs_stats", cancellationToken),
                    databaseFilter.Describe());
                if (notCollected != null) return notCollected;

                if (asOfUtc is DateTime at)
                    return McpHelpers.StatusForDatabase("unavailable", AsOfSnapshot.NoneMessage("PVS", AsOfSnapshot.HourlyLookback, at), databaseFilter.Describe());

                /* #10204: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                var precondition = McpHelpers.WithDatabase(
                    await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pvs_stats", cancellationToken),
                    databaseFilter.Describe());
                if (precondition != null) return precondition;

                /* #10204: a collector with no run that succeeded looked at nothing, so the empty answer is unavailable. When it never ran, the
                   answer carries the read's own sentence (#7699). When every run failed, it carries the collection log's. Lite's twin. */
                var noRows = PerformanceMonitor.Collectors.PvsStatsCollector.NoRowsMessage(await TargetAsync());
                return McpHelpers.WithSecondaryReplicaNote(
                    await DarlingRuntimePrecondition.NoRunSucceededAsync(postgres, resolved.ServerId, resolved.DisplayName, "pvs_stats",
                        await DarlingRuntimePrecondition.NeverRanAsync(postgres, resolved.ServerId, resolved.DisplayName, "pvs_stats",
                            McpHelpers.StatusForDatabase("empty", noRows, databaseFilter.Describe()), noRows, cancellationToken), cancellationToken),
                    (await SecondaryAsync(null)).Note)!;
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
            var trendNowUtc = AsOfSnapshot.EndOrNow(asOfUtc);
            if (trend_hours_back > 0)
            {
                trendPoints = await DarlingPvsReader.GetPvsTrendAsync(
                    postgres, resolved.ServerId, trendNowUtc.AddHours(-trend_hours_back), databaseFilter, asOfUtc, cancellationToken);
            }

            var envelope = new
            {
                server = resolved.DisplayName,
                database_name = databaseFilter.Describe(),
                as_of = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                /* #7706: null when every secondary copy here has a row (or there is none); the empty replies carry the same key. Fails open like every AG note. */
                secondary_replica_note = (await SecondaryAsync(rows[0].CollectionTime)).Note,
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
                    ? McpResponseBudget.PageCutNote(trendPoints.Count, kept.Count, "newest points kept, oldest first", "points", TrendCutRemedy(trend_hours_back, trendNowUtc, first, trendPoints.Select(p => p.DatabaseName).Distinct().Skip(1).Any()))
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
    /// The sentence a trend budget cut ends its <c>budget_note</c> with (#10097): the first point returned, then the two calls that narrow it.
    /// The trend looks back from <paramref name="nowUtc"/>, so <c>trend_hours_back</c> is the span to
    /// <paramref name="firstKept"/> rounded up to a whole hour.
    /// </summary>
    internal static string TrendCutRemedy(int trendHoursBack, DateTime nowUtc, DateTime firstKept, bool severalDatabases)
    {
        var stamp = firstKept.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
        var span = Math.Clamp((int)Math.Ceiling((nowUtc - firstKept).TotalHours), 1, trendHoursBack);
        return $"The oldest points were left off and the first point returned is at {stamp}. The trend ends at as_of (default now), so {(severalDatabases ? "pass database_name to read one database's points over the same trend_hours_back" : "it cannot list the older points")}, or set trend_hours_back to {span.ToString(System.Globalization.CultureInfo.InvariantCulture)} to read from that first point on.";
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
    /// Why <c>pct_of_database</c> is null (#3541): the numerator was not measured, or the denominator was absent or zero.
    /// Null when the percent is defined, a defined 0.00 included. Lite's twin words it identically.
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
