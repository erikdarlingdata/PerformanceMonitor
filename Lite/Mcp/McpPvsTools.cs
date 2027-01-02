/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// The ADR persistent version store MCP tool (#2029), Lite's twin of Darling's <c>DarlingMcpPvsTools</c>, over the
/// <see cref="LocalDataService"/> FinOps PVS reads.
/// </summary>
[McpServerToolType]
public sealed class McpPvsTools
{
    [McpServerTool(Name = "get_pvs_stats"), Description(
        "ADR PVS state per database: size, % of DB, aborted-txn count, cleaner times (a start with no end = mid-run). LATEST IS A TIME: the newest snapshot, not a window; as_of is when it was taken. as_of for an old one. trend_hours_back (0 = off) ends there, else now: the top-5 databases by size. Cleaner times are de-skewed to UTC, like as_of. pct_of_database is null only if PVS size is unmeasured (pvs_measured false) or database size is missing or 0 (pct_of_database_reason says why); else measured 0 MB = 0.00. No rows: not_collected if engine can't, unavailable if never read, else empty. <<GUIDE>> Gets the Accelerated Database Recovery (ADR) persistent version store state per database: PVS size and percent-of-database, online-index version store size, aborted transaction count, version-cleaner run state (a start time without an end time means the cleaner is mid-run), and the oldest active/aborted transaction ids. Use when a database's size is growing without table growth, when ADR cleanup looks stuck, or alongside the PVS pressure alert. A large PVS is pinned by long-running or aborted transactions; the id gap shows how far cleanup is behind. Optionally returns the size trend for the top-5 databases over a window. The trend is held to the 32,768-byte response budget: when it is over, the newest points are kept, each database's points stay oldest first, budget_truncated is true, and budget_note says how many of how many points fit, the first point returned and the narrower call (database_name for one database, or a smaller trend_hours_back). With nothing left off budget_truncated is false and budget_note is null, and a call without trend_hours_back carries neither key. Every timestamp here is UTC, the four cleaner times included - the DMV reports those in the monitored server's local clock and this read de-skews them - so a cleaner time compares directly against as_of. pvs_measured says whether the DMV reported a size for that database at all; a measured 0 MB is published as pvs_size_mb 0 and pct_of_database 0.00 (the healthy, fully-cleaned state), and pct_of_database is null only when the numerator was not measured or the denominator is absent or zero, with pct_of_database_reason saying which. secondary_replica_note is on the reply that has database rows (null when there is nothing to say) and on the empty reply (present only when there is something to say), so a database filter that picks only secondary copies still gets it. It has a sentence only when this server holds a secondary copy, in an availability group or as the forwarder of a distributed one, of a database that has no row in this snapshot and is among the databases chosen. It is not added when this server's SQL Server version has no persistent version store (before 2019), where the primary has none either, and never on a not_collected reply. It then says how many: the DMV reports no row for a secondary copy here, so check the primary replica (the global primary for a distributed availability group) for its persistent version store. The empty reply for a database that is on the newest list of databases says what is known about it and does not question the name.")]
    public static Task<string> GetPvsStats(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of size-trend history for the top-5 databases; 0 (default) returns the latest snapshot only.")] int trend_hours_back = 0,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null) =>
        GetPvsStats(dataService, serverManager, server_name, trend_hours_back, database_name, McpResponseBudget.DefaultBytes, as_of);

    /// <summary>
    /// The answer the MCP tool gives. #10097: with a <paramref name="responseByteBudget"/> a trend over that size keeps its newest
    /// collection times for every chosen database and says so in <c>budget_truncated</c> and <c>budget_note</c>. Null is no budget.
    /// Darling's twin (<c>DarlingMcpPvsTools.GetPvsStats</c>) cuts and words the note the same way. The tool is the only caller.
    /// </summary>
    internal static async Task<string> GetPvsStats(
        LocalDataService dataService,
        ServerManager serverManager,
        string? server_name,
        int trend_hours_back,
        string? database_name,
        int? responseByteBudget,
        string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        var asOfError = AsOfSnapshot.Resolve(as_of, out var asOfUtc);
        if (asOfError != null) return asOfError;

        try
        {
            if (trend_hours_back != 0)
            {
                var hoursError = McpHelpers.ValidateHoursBack(trend_hours_back, nameof(trend_hours_back));
                if (hoursError != null) return hoursError;
            }

            /* The stamps below are THIS server's local wall clock in the store, so putting them in the
               naive-UTC frame every other field on this payload uses needs THIS server's clock, not the
               desktop tab's, and converts each stamp at its own instant so one from before a daylight
               saving change is not an hour off (#4793). See McpServerLocalWindow. De-skewed HERE and not
               inside LocalDataService because the WPF grids read the same rows and render them through
               ServerTimeHelper — that surface has its own frame defect and its own issue, and folding the
               two together would fix one by breaking the other. */
            var serverClock = await McpServerLocalWindow.ClockForAsync(dataService, resolved.ServerId);
            string? UtcOrNull(DateTime? serverLocal) => serverLocal is { } stamp ? McpHelpers.FormatUtcInstant(serverClock.ToUtc(stamp)) : null;

            /* #5244: database_name appended LAST (H1). A blank is "no filter"; any other value is kept exactly (no trim). The filter is on the
               newest snapshot's ROWS (as_of is the server's), and the trend's top five are the top five of the chosen database. */
            var names = string.IsNullOrWhiteSpace(database_name) ? null : new[] { database_name };
            /* #7822: the secondary note only for a server whose version has a persistent version store (before SQL Server 2019 no database has a
               row and the primary has none either), and never on a not_collected reply. The read hands back the unfiltered newest snapshot it
               had to read for a filter that matched nothing, so the probe below does not read it again. */
            var (rows, secondaryNote, serverRows, secondaryCopies) = await dataService.ReadPvsStatsLatestAsync(
                resolved.ServerId, serverManager, names, asOfUtc);
            if (rows.Count == 0)
            {
                /* A filter that matches no database at the newest snapshot is an answer about the chosen database, not about the
                   server's PVS collection: the probe is the same newest-snapshot read, unfiltered. */
                if (serverRows is { Count: > 0 })
                {
                    var listed = await dataService.GetPvsListedDatabasesAsync(resolved.ServerId, names!, asOfUtc);
                    /* The exclusion list is in memory and is today's, so a past snapshot is not judged by it. */
                    var excluded = asOfUtc is null
                        ? serverManager.GetEnabledServers().FirstOrDefault(s =>
                            RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s)) == resolved.ServerId)?.ExcludedDatabases
                        : null;
                    var excludedNames = names!.Where(n => DatabaseNamePattern.MatchesAny(excluded, n)).ToList();
                    return McpHelpers.WithSecondaryReplicaNote(McpHelpers.StatusForDatabase("empty",
                        $"No PVS rows for {McpDatabaseSelection.Scope(names)} on {resolved.DisplayName} in the snapshot taken at "
                        + $"{serverRows[0].CollectionTime:o}, though it holds {CountText.Plural(serverRows.Count, "other database")}. "
                        + PvsSecondaryNote.EmptyReason(names!, listed, secondaryCopies, excludedNames),
                        McpDatabaseSelection.Describe(names)),
                        secondaryNote)!;
                }

                /* #5244: every answer shape says which database it was limited to (null for every database). */
                var notCollected = McpHelpers.WithDatabase(
                    await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "pvs_stats"),
                    McpDatabaseSelection.Describe(names));
                if (notCollected != null) return notCollected;

                if (asOfUtc is DateTime at)
                    return McpHelpers.StatusForDatabase("unavailable", AsOfSnapshot.NoneMessage("PVS", AsOfSnapshot.HourlyLookback, at), McpDatabaseSelection.Describe(names));

                /* #10204: the collector's newest run recorded a named skip: that is the answer. Darling's twin. */
                var precondition = McpHelpers.WithDatabase(
                    await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "pvs_stats"),
                    McpDatabaseSelection.Describe(names));
                if (precondition != null) return precondition;

                /* #10204: a collector with no run that succeeded looked at nothing, so the empty answer is unavailable. When it never ran, the
                   answer carries the read's own sentence (#7699). When every run failed, it carries the collection log's. Darling's twin. */
                var noRows = McpEngineCapability.PvsNoRowsMessage(serverManager, resolved.ServerId);
                return McpHelpers.WithSecondaryReplicaNote(
                    await McpRuntimePrecondition.NoRunSucceededAsync(dataService, resolved.ServerId, resolved.DisplayName, "pvs_stats",
                        await McpRuntimePrecondition.NeverRanAsync(dataService, resolved.ServerId, resolved.DisplayName, "pvs_stats",
                            McpHelpers.StatusForDatabase("empty", noRows, McpDatabaseSelection.Describe(names)), noRows)),
                    secondaryNote)!;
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
                    ? Math.Round((double)(pvsMb / r.DatabaseDataSizeMb.Value) * 100.0, 2)
                    : (double?)null,
                pct_of_database_reason = PctReason(r.PvsSizeMb.HasValue, r.DatabaseDataSizeMb),
                online_index_version_store_mb = r.OnlineIndexVersionStoreMb,
                database_data_size_mb = r.DatabaseDataSizeMb,
                aborted_transaction_count = r.AbortedTransactionCount,
                /* Cleaner state, Microsoft's shape: a start without an end means mid-run. The PAIRING is
                   presented as the DMV reports it; the FRAME is not — these four are server-local in the
                   store and are de-skewed above, so they compare directly against as_of instead of reading
                   one whole UTC offset stale on a value that is usually seconds old. */
                aborted_version_cleaner_start_time = UtcOrNull(r.AbortedCleanerStartTime),
                aborted_version_cleaner_end_time = UtcOrNull(r.AbortedCleanerEndTime),
                offrow_version_cleaner_start_time = UtcOrNull(r.OffrowCleanerStartTime),
                offrow_version_cleaner_end_time = UtcOrNull(r.OffrowCleanerEndTime),
                /* The lag between these ids is how far cleanup is behind — the gap itself, never a verdict. */
                oldest_active_transaction_id = r.OldestActiveTransactionId,
                oldest_aborted_transaction_id = r.OldestAbortedTransactionId,
            });

            List<PvsTrendPoint>? trendPoints = null;
            var trendNowUtc = AsOfSnapshot.EndOrNow(asOfUtc);
            if (trend_hours_back > 0)
            {
                trendPoints = await dataService.GetPvsTrendAsync(resolved.ServerId, trendNowUtc.AddHours(-trend_hours_back), names, asOfUtc);
            }

            var envelope = new
            {
                server = resolved.DisplayName,
                database_name = McpDatabaseSelection.Describe(names),
                as_of = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                /* #7706: null when every secondary copy here has a row (or there is none); the empty replies carry the same key. Fails open like
                   every AG note. Darling's twin carries the same key and sentence. */
                secondary_replica_note = secondaryNote,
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
               no budget is held to a budget no reply exceeds, so it keeps every point and carries the same keys, budget_truncated false and
               budget_note null. Darling's twin (DarlingMcpPvsTools.GetPvsStats) cuts the same way. */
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
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_pvs_stats", ex);
        }
    }

    /// <summary>The trend as the reply writes it: one entry per database, its points oldest first. Darling's twin spells the same keys.</summary>
    private static List<object> TrendGroups(IEnumerable<PvsTrendPoint> points) =>
        points
            .GroupBy(p => p.DatabaseName)
            .Select(g => (object)new
            {
                database_name = g.Key,
                points = g.Select(p => new
                {
                    collection_time = McpHelpers.FormatUtcInstant(p.CollectionTime),
                    /* #3653: an unmeasured point is null, with the same pvs_measured flag the latest
                       snapshot carries — never a fabricated 0 MB in the series. */
                    pvs_size_mb = p.PvsSizeMb,
                    pvs_measured = p.PvsSizeMb.HasValue,
                    pct_of_database = p.PctOfDatabase is { } pct ? Math.Round(pct, 2) : (double?)null,
                }).ToList(),
            })
            .ToList();

    /// <summary>
    /// The sentence a trend budget cut ends its <c>budget_note</c> with (#10097), the same words as Darling's
    /// <c>DarlingMcpPvsTools.TrendCutRemedy</c>. The trend looks back from <paramref name="nowUtc"/>, so it
    /// names <c>database_name</c> and a <c>trend_hours_back</c> rounded up to a whole hour so the window starts at or before the first point.
    /// </summary>
    internal static string TrendCutRemedy(int trendHoursBack, DateTime nowUtc, DateTime firstKept, bool severalDatabases)
    {
        var stamp = firstKept.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
        var span = Math.Clamp((int)Math.Ceiling((nowUtc - firstKept).TotalHours), 1, trendHoursBack);
        return $"The oldest points were left off and the first point returned is at {stamp}. The trend ends at as_of (default now), so {(severalDatabases ? "pass database_name to read one database's points over the same trend_hours_back" : "it cannot list the older points")}, or set trend_hours_back to {span.ToString(System.Globalization.CultureInfo.InvariantCulture)} to read from that first point on.";
    }

    /// <summary>
    /// Why <c>pct_of_database</c> is null (#3541 A12): the numerator was not measured, or the denominator was absent or zero.
    /// Null when the percent is defined, including 0.00. Darling's twin words it identically.
    /// </summary>
    internal static string? PctReason(bool pvsMeasured, decimal? databaseDataSizeMb)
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
