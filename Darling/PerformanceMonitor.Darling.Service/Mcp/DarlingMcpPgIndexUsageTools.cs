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
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP surface for per-index usage, from the <c>pg_index_usage_stats</c> collector (#2541). Every remedy is gated on the catalog facts stored beside
/// the counters, and the default answer is "investigate", not "drop".
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgIndexUsageTools
{
    /// <summary>The collector table the tool reads, named in its window notice (#4966).</summary>
    private const string UsageTable = "pg_index_usage_stats";

    /// <summary>
    /// Fewer samples than this cannot support a disuse claim: two is the minimum at which <c>scans_in_window</c> is a difference, not one reading.
    /// </summary>
    internal const int MinimumSamplesForADisuseClaim = DarlingPgIndexUsageReader.MinimumSamplesForADisuseClaim;

    /// <summary>
    /// Why an index that nothing scanned may still not be droppable. The blockers are checked before the finding: a unique index backing a PRIMARY KEY or
    /// UNIQUE constraint enforces uniqueness without an <c>idx_scan</c> the counter records, so the counter alone would advise dropping a primary key.
    /// </summary>
    internal static string DroppabilityFinding(DarlingPgIndexUsageReader.PgIndexUsageRow r, long? scansInWindow, int sampleCount)
    {
        /* Invalid first: it is the one state where "unused" and "safe to remove" genuinely coincide, and it
           is a finding regardless of the scan counters or how long we have been watching. */
        if (!r.IsValid)
        {
            return "INVALID index - this is what a failed CREATE INDEX CONCURRENTLY leaves behind. The "
                 + "planner will never use it, so it reports zero scans forever, while INSERTs and UPDATEs "
                 + "still maintain it and every VACUUM still cleans it. This is the one case where the scan "
                 + "count needs no corroboration: it is dead weight by construction. Rebuild it with "
                 + "REINDEX INDEX CONCURRENTLY"
                 + (r.IsAttached == true
                     ? ". It is attached to a partitioned index of the parent table, so it cannot be dropped on its own."
                     : ", or drop it - but confirm first that no application is waiting on the index it was meant to become.");
        }

        /* #8572: the text is chosen from the row's own flags and its scans. A constraint index that was scanned is not "zero scans", and a
           unique index that backs no constraint (supports_constraint false) is not a constraint index at all. */
        if (r.IsPrimaryKey && scansInWindow > 0)
        {
            return "Backs the PRIMARY KEY and was scanned during this window, so it is in use for reads as well. This cannot be "
                 + "dropped without dropping the constraint.";
        }

        if (r.IsPrimaryKey)
        {
            return "Backs the PRIMARY KEY. " + (scansInWindow is null ? "A scan count of zero, or no count yet, " : "Zero scans ") + "does NOT mean unused: enforcing the key on every "
                 + "INSERT and UPDATE is not a scan and is not counted here. This cannot be dropped without "
                 + "dropping the constraint.";
        }

        if (r.SupportsConstraint && scansInWindow > 0)
        {
            return "Backs a UNIQUE or EXCLUSION constraint and was scanned during this window, so it is in use for reads as "
                 + "well. Dropping the index drops the constraint with it, which changes what data the table will accept.";
        }

        if (r.SupportsConstraint)
        {
            return "Backs a UNIQUE or EXCLUSION constraint. " + (scansInWindow is null ? "A scan count of zero, or no count yet, " : "Zero scans ") + "does NOT mean unused - a uniqueness "
                 + "check is not counted as a scan - and dropping the index drops the constraint with it, "
                 + "which changes what data the table will accept. Treat the scan count as irrelevant here "
                 + "unless you have already decided the constraint itself is not wanted.";
        }

        if (r.IsAttached == true)
        {
            return (scansInWindow > 0 ? "In use: scanned during this window. " : string.Empty)
                 + "This index is attached to an index on the partitioned parent table, so PostgreSQL refuses to drop it on its own. "
                 + "Only the parent's index can be dropped, which removes it from every partition, so judge that by the scans on all the partitions.";
        }

        if (r.IsUnique && scansInWindow > 0)
        {
            return "In use: scanned during this window. It is also a UNIQUE index that backs no constraint, so dropping it would "
                 + "remove the uniqueness check it enforces as well as the reads it serves.";
        }

        if (r.IsUnique)
        {
            return "This is a UNIQUE index that backs no constraint. " + (scansInWindow is null ? "A scan count of zero, or no count yet, " : "Zero scans ") + "does NOT mean unused: a uniqueness check is not "
                 + "counted as a scan, and dropping the index removes the uniqueness it enforces. Decide whether that uniqueness is "
                 + "wanted (if it is, a UNIQUE constraint should own it) before treating the scan count as a reason to drop it.";
        }

        if (r.IsReplicaIdentity)
        {
            return "This index is the table's REPLICA IDENTITY. Dropping it breaks logical replication of "
                 + "UPDATE and DELETE for this table - downstream subscribers would start erroring or "
                 + "silently missing rows. Not droppable while logical replication is in use.";
        }

        if (sampleCount < MinimumSamplesForADisuseClaim)
        {
            return "Not enough history to say anything about disuse: this read has "
                 + CountText.Plural(sampleCount, "sample") + " of this index, and a "
                 + "windowed scan count is a DIFFERENCE that needs at least two. PostgreSQL records no "
                 + "index creation time anywhere, so how long we have been watching is the only evidence "
                 + "available that an index is old enough to judge.";
        }

        if (scansInWindow > 0)
        {
            return "In use - scanned during this window. Nothing to do.";
        }

        /* #7456: the counters were lost inside the window, so the zero is "none since they were lost", not
           "none in the window". Crash recovery does this without recording a reset anywhere. */
        if (r.StatsWereResetInWindow)
        {
            return "Zero scans since the statistics counters were lost or reset inside this window, which "
                 + "is not evidence of disuse: the scans before that point are gone from the counter. "
                 + "Crash recovery and an immediate shutdown discard the counters without recording a "
                 + "reset. Wait for a full cycle of your slowest scheduled job after the restart, then "
                 + "read again before judging this index.";
        }

        /* Zero scans in the window, no structural blocker, enough history to say so. Even here the remedy
           is qualified, because two things the data cannot see remain. */
        var qualifier = r.IsPartial
            ? " This is a PARTIAL index, which reads as unused in two very different situations: nothing "
            + "needs it, or the planner cannot MATCH its predicate to how the queries are now written. "
            + "Those want opposite fixes, and only the index definition and the query text together can "
            + "tell them apart - check the definition below before deciding."
            : r.IsExpression
                ? " This is an EXPRESSION index, which the planner only uses when a query repeats the "
                + "expression exactly as indexed. Zero scans may mean the expression drifted rather than "
                + "that the index is unwanted - compare the definition below against the queries."
                : string.Empty;

        return "No scans recorded in this window and no constraint, key or replica-identity role that would "
             + "stop it being dropped." + qualifier
             + (r.IsAttached is null
                 ? " Whether it is attached to a partitioned index was not recorded for this sample, so check that before any drop: PostgreSQL refuses to drop an attached index on its own."
                 : string.Empty)
             + " Two things this data still cannot see: a query that runs less often than the window is "
             + "long - a monthly or quarterly report will look identical to a dead index over 90 days - and "
             + "a rare query whose plan is only acceptable because this index exists. Widen hours_back to "
             + "the longest interval any scheduled job runs on before acting. Keep the output of "
             + "pg_get_indexdef first, so the index can be built again, and use DROP INDEX CONCURRENTLY, which does not block writes.";
    }

    /// <summary>
    /// What the lifetime scan count covers (#7456). A NULL <c>stats_reset</c> does not mean no reset happened: crash recovery and an immediate shutdown
    /// discard statistics without recording one. A counter that fell between two stored samples is the store's own evidence of that.
    /// </summary>
    internal static string StatsResetNote(DarlingPgIndexUsageReader.PgIndexUsageRow r)
    {
        if (r.StatsReset is not null)
        {
            return "Lifetime scan counts cover only the period since this reset.";
        }

        return r.StatsWereResetInWindow
            ? "No reset is recorded for this database, but this index's scan counter fell between two samples "
              + "in the window. That is what crash recovery or an immediate shutdown does: they discard the "
              + "statistics without recording a reset. The lifetime scan count covers only the period since "
              + "then; get_pg_write_stats reports the postmaster restart."
            : "No reset is recorded for this database. That does not prove the lifetime scan count covers its "
              + "whole life: crash recovery and an immediate shutdown discard the statistics without "
              + "recording a reset. The postmaster start time says when the counters last restarted; "
              + "get_pg_write_stats reports postmaster_restarted for a restart inside the window.";
    }

    /// <summary>
    /// What the index costs. Size is the headline because storage, write amplification and vacuum cleanup scale with it. <c>blocks_hit</c> shows the
    /// cost of an index that is never read: those accesses are the write path maintaining it.
    /// </summary>
    internal static string CostFinding(long indexBytes, long tableBytes, long blocksHit, long blocksRead, long? scansInWindow = 0)
    {
        if (indexBytes < 0)
        {
            return "Index size was not measured for this sample.";
        }

        var share = tableBytes > 0
            ? $" That is {Math.Round((double)indexBytes / tableBytes * 100, 1).ToString(CultureInfo.InvariantCulture)}% of its table's heap."
            : string.Empty;

        var maintenance = blocksHit + blocksRead > 0
            ? $" The server recorded {(blocksHit + blocksRead).ToString("N0", CultureInfo.InvariantCulture)} block "
            + (scansInWindow is null
                ? "accesses against it. Scans that read it are part of that figure, beside the WRITE path maintaining it and "
                  + "VACUUM cleaning it. How many of them fell in this window is not yet known, because that count needs a second sample."
                : scansInWindow > 0
                ? "accesses against it. The scans that read it are part of that figure, beside the WRITE path maintaining it and "
                  + "VACUUM cleaning it."
                : "accesses against it. On an index with no scans those are the WRITE path maintaining it and "
                  + "VACUUM cleaning it, which is the cost being paid stated in the server's own units.")
            : string.Empty;

        if (scansInWindow is null or > 0)
        {
            return $"{DescribeBytes(indexBytes)}." + share + maintenance
                 + " Every write maintains it and every VACUUM cleans it, so its size is also paid on the write path.";
        }

        return $"{DescribeBytes(indexBytes)}." + share + maintenance
             + " On PostgreSQL an unused index costs more than the space: it is maintained by every write "
             + "AND cleaned by every VACUUM, and index cleanup is a large share of vacuum work - so a dead "
             + "index on a hot table slows the maintenance that keeps the table healthy.";
    }

    /// <summary>
    /// The row's severity band, computed here because the web renderer never re-derives one. It mirrors the desktop ranking: INVALID is <c>Critical</c>,
    /// an unscanned index with no structural blocker and enough history is <c>Warning</c>, everything else is <c>Healthy</c>. An index not watched long
    /// enough is Healthy so that too-early-to-say does not look like a finding.
    /// </summary>
    internal static string IndexSeverity(DarlingPgIndexUsageReader.PgIndexUsageRow r)
    {
        if (!r.IsValid)
        {
            return "Critical";
        }

        var blocked = r.IsPrimaryKey || r.SupportsConstraint || r.IsUnique || r.IsReplicaIdentity || r.IsAttached == true;
        return !blocked && r.ScansInWindow == 0 && r.SampleCount >= MinimumSamplesForADisuseClaim
            ? "Warning"
            : "Healthy";
    }

    /// <summary>
    /// Bytes rendered for PROSE only. The payload carries raw <c>_bytes</c> plus a numeric <c>_mb</c>.
    /// </summary>
    internal static string DescribeBytes(long bytes)
    {
        if (bytes < 0)
        {
            return "an unmeasured size";
        }

        if (bytes >= 1024L * 1024 * 1024)
        {
            return Math.Round(bytes / 1024.0 / 1024 / 1024, 2).ToString("0.##", CultureInfo.InvariantCulture) + " GB";
        }

        if (bytes >= 1024L * 1024)
        {
            return Math.Round(bytes / 1024.0 / 1024, 1).ToString("0.#", CultureInfo.InvariantCulture) + " MB";
        }

        return Math.Round(bytes / 1024.0, 0).ToString("0", CultureInfo.InvariantCulture) + " KB";
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_index_usage")]
    [Description(
        "Per-index usage and droppability advice, beyond raw pg_stat_user_indexes. scans_in_window, not "
        + "lifetime total_scans_since_stats_reset, is the disuse figure; needs 2+ samples (no index-creation "
        + "timestamp exists). Droppability is GATED on primary key/unique/exclusion/replica-identity/partial/"
        + "expression/invalid facts: unscanned_without_a_structural_blocker is a candidate, never a "
        + "conclusion. WRITERS ONLY - a replica's scan counts are its own, not the writer's. Floors at 64 kB "
        + "(plus any INVALID index), so counts run lower than get_pg_index_bloat's floor-free census. "
        + "<<GUIDE>> PostgreSQL per-index usage: how often each index was scanned, what it costs, and - the part a raw "
        + "pg_stat_user_indexes query cannot give you - whether it is actually safe to drop. Reports BOTH the "
        + "server's lifetime scan count since its statistics were last reset AND the scans observed across "
        + "the stored window, which is the more useful figure: an index with millions of lifetime scans and "
        + "none in ninety days is dead weight today, and only collected history can show that. Every index "
        + "carries the catalog facts that decide droppability - primary key, unique or exclusion constraint, "
        + "replica identity, partial, expression, invalid - and the tool refuses to recommend dropping "
        + "anything those facts do not support, including an index it has not watched for at least two "
        + "samples. Ranked by the bytes of an index nothing scanned, largest first, with invalid indexes on "
        + "top. Collected DAILY per database on writers only - a replica reports its own scan counts, not "
        + "the writer's, so calling an index unused from a replica would be confidently wrong. This census "
        + "reports only indexes of at least 64 kB, plus any INVALID index at any size, so it counts FEWER "
        + "indexes than get_pg_index_bloat, which is the complete btree census with no size floor - 1,517 "
        + "against 2,500 on one measured target, a difference that is entirely that floor. Neither is "
        + "missing objects, and for indexes too large for get_pg_index_bloat to measure this is the only "
        + "collector carrying their size over time. This is what bounds the page - read truncated to know "
        + "whether the server held more indexes than were returned; it is observed by fetching one row past "
        + "this cap, never inferred from a full page. A page over the 32 KB reply budget is cut to its "
        + "highest ranked rows, and budget_note says so.")]
    public static Task<string> GetPgIndexUsage(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 168 (seven days). Widen this to the longest interval any scheduled job runs on before calling an index unused.")] int hours_back = 168,
        [Description("Maximum indexes to return, biggest unscanned first. Default 25. See the tool's reading guide.")] int limit = 25,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetPgIndexUsageCore(postgres, server_name, hours_back, limit, as_of, logger, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>get_pg_index_usage with every row of the page (#12829): the web mirror draws them all.</summary>
    internal static Task<string> GetPgIndexUsageUncapped(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int limit, string? as_of, CancellationToken cancellationToken) =>
        GetPgIndexUsageCore(postgres, server_name, hours_back, limit, as_of, null, null, cancellationToken);

    private static async Task<string> GetPgIndexUsageCore(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int limit, string? as_of, ILogger? logger,
        int? responseByteBudget, CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            var end = windowEnd;
            var start = end.AddHours(-hours_back);
            /* #3653 (one vocabulary): the page cut is OBSERVED off a limit + 1 fetch through McpHelpers.BoundPage
               (the #3594 dialect), replacing `limit_reached = indexes.Count >= limit` — which read a server with
               exactly `limit` reportable indexes as a cut page. */
            var fetched = await DarlingPgIndexUsageReader.GetPgIndexUsageAsync(
                postgres, resolved.ServerId, start, end, limit + 1, cancellationToken);
            var (rows, truncated) = McpHelpers.BoundPage(fetched, limit);

            if (rows.Count == 0)
            {
                return await EmptyAsync(postgres, resolved.ServerId, resolved.ServerName, resolved.DisplayName, hours_back, start, end, logger, cancellationToken);
            }

            /* #4966: scans_in_window is a DIFFERENCE between the first and last sample, and this collector runs daily, so a short
               history gives a small difference that can make an index look unused. The keys come from coverage (the collector's
               table), and a failed probe costs the keys, never the rows. */
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, UsageTable, resolved.ServerName, start, end, cancellationToken),
                start, end, UsageTable,
                "scans_in_window is a difference between samples and covers only effective_start onward, so a short history undercounts: an index can look unused only because it has been watched briefly.",
                logger: logger, cancellationToken: cancellationToken);

            /* #7575: the tiles are the whole window's, from one aggregate read that splices in the same unscanned and invalid
               conditions the page selects, so a server with more indexes than the limit no longer undercounts them. Read only when
               the page was cut: an uncut page IS the window, and its rows carry the same SQL-classed flag. A cut page runs two reads, the page
               and this one, and indexes_in_window below comes from this one too, so the tiles and the count are one snapshot. */
            var totals = truncated
                ? await DarlingPgIndexUsageReader.GetPgIndexUsageTotalsAsync(postgres, resolved.ServerId, start, end, cancellationToken)
                : new DarlingPgIndexUsageReader.PgIndexUsageTotals(
                    rows.Count,
                    rows.Count(r => r.IsUnscannedCandidate),
                    rows.Where(r => r.IsUnscannedCandidate).Sum(r => Math.Max(r.IndexBytes, 0)),
                    rows.Count(r => !r.IsValid),
                    rows.Any(r => r.StatsWereResetInWindow));
            var unscannedCount = totals.UnscannedCount;
            var reclaimable = totals.UnscannedBytes;
            var invalidCount = totals.InvalidCount;
            var resetSeen = totals.StatsWereResetInWindow;

            var indexes = rows.Select(r => new
            {
                database = r.DatabaseName,
                schema = r.SchemaName,
                table = r.TableName,
                index = r.IndexName,
                /* Server-computed, because the browser never re-derives a band. Drives the web grid's cell
                   colour and matches what the WPF row-style triggers paint. */
                severity = IndexSeverity(r),
                index_bytes = r.IndexBytes,
                index_mb = r.IndexBytes >= 0 ? Math.Round(r.IndexBytes / 1024.0 / 1024, 2) : (double?)null,
                table_bytes = r.TableBytes,
                /* Both scan figures travel, always. The lifetime count is what anyone querying the server
                   directly would see, so omitting it would make this read look like it disagreed with
                   psql; the windowed one is the answer to the question actually being asked. */
                total_scans_since_stats_reset = r.TotalScans,
                scans_in_window = r.ScansInWindow,
                /* #8915: null above means unknown, not zero. The read has fewer than two samples of this index, so there is no difference to report. */
                scans_in_window_note = r.ScansInWindow is null
                    ? "Unknown: this read has fewer than two samples of this index, and a windowed scan count is a difference between samples. total_scans_since_stats_reset is the lifetime count."
                    : null,
                tuples_read = r.TuplesRead,
                tuples_fetched = r.TuplesFetched,
                blocks_read = r.BlocksRead,
                blocks_hit = r.BlocksHit,
                /* NULL on PostgreSQL 15 and below, where the server does not record it at all, and on 16+
                   for an index never scanned since the reset. The note says which rather than letting a
                   null be read as either. */
                last_scan = McpHelpers.FormatUtcInstant(r.LastScan),
                last_scan_note = r.LastScan is null
                    ? "No last-scan timestamp. On PostgreSQL 16+ this means the index has not been scanned "
                    + "since the statistics were last reset; on 15 and below the server does not record "
                    + "this at all, so its absence says nothing."
                    : null,
                /* The denominator for the lifetime counter. NULL means no reset was RECORDED, which is not the
                   same as never reset (#7456): crash recovery and an immediate shutdown discard every counter
                   without writing a stats_reset, and from PostgreSQL 15 the column then stays NULL. */
                stats_reset = McpHelpers.FormatUtcInstant(r.StatsReset),
                stats_reset_note = StatsResetNote(r),
                stats_were_reset_in_window = r.StatsWereResetInWindow,
                is_unique = r.IsUnique,
                is_primary_key = r.IsPrimaryKey,
                is_valid = r.IsValid,
                is_ready = r.IsReady,
                is_replica_identity = r.IsReplicaIdentity,
                is_partial = r.IsPartial,
                is_expression = r.IsExpression,
                supports_constraint = r.SupportsConstraint,
                is_attached = r.IsAttached,
                index_method = r.IndexMethod,
                column_count = r.ColumnCount,
                /* The definition travels because it is what turns a name into a decision - a human can see
                   a partial index's predicate, or an expression index's expression, without opening psql
                   against production. */
                index_definition = r.IndexDefinition,
                droppability_finding = DroppabilityFinding(r, r.ScansInWindow, r.SampleCount),
                cost_finding = CostFinding(r.IndexBytes, r.TableBytes, r.BlocksHit, r.BlocksRead, r.ScansInWindow),
                sample_count = r.SampleCount,
                first_seen_at = McpHelpers.FormatUtcInstant(r.FirstSeenAt),
                measured_at = McpHelpers.FormatUtcInstant(r.MeasuredAt),
            })
            .ToList();

            string Reply(int kept, bool truncated)
            {
                var budgetCut = kept < indexes.Count;
                var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                status = "index_usage",
                /* The page's count under the page's name (#3594). */
                indexes_returned = kept,
                /* Every index the window held (#7551), so a cut page can say how much of the server it shows: the totals read's count on a cut page. */
                indexes_in_window = totals.IndexCount,
                /* Deliberately NOT called "droppable". These are the indexes with no scans in the window
                   and no structural blocker - which is a shortlist to investigate, not a work queue. The
                   field name has to survive being read by something that will act on it. */
                unscanned_without_a_structural_blocker = unscannedCount,
                bytes_held_by_those_indexes = reclaimable,
                mb_held_by_those_indexes = Math.Round(reclaimable / 1024.0 / 1024, 2),
                invalid_index_count = invalidCount,
                statistics_were_reset_in_window = resetSeen,
                /* The tiles above cover the whole window (#7575), not the rows the LIMIT let through; this says the grid below is cut. */
                truncated,
                budget_truncated = budgetCut,
                budget_note = budgetCut
                    ? McpResponseBudget.PageCutNote(indexes.Count, kept, "invalid first, then the answer's order", "indexes",
                        "The totals still cover every index in the window. There is no offset: a lower limit asks for only the highest ranked rows.")
                    : null,
                note = "An index with no scans is a CANDIDATE, never a conclusion. Three things this data "
                     + "cannot see, in the order they bite: an index backing a constraint enforces it "
                     + "without ever registering a scan; a query that runs less often than "
                     + $"{CountText.Plural(hours_back, "hour")} looks identical to a dead index; and a rare query may only be "
                     + "acceptable because this index exists. Counts are cumulative since each database's "
                     + "statistics were last reset, which is reported per index. Indexes under 64 kB are "
                     + "deliberately not reported here, so this count is LOWER than get_pg_index_bloat's "
                     + "complete btree census: the difference is that floor, not a missing read."
                     + (resetSeen
                         ? " At least one index's database had its statistics RESET, or lost to a crash restart, inside "
                         + "this window, so its windowed scan count is clamped at zero rather than negative "
                         + "and is a lower bound. A zero there is not counted among the unscanned indexes."
                         : string.Empty)
                     + (invalidCount > 0
                         ? $" {CountText.Plural(invalidCount, "INVALID index", "INVALID indexes")} {(invalidCount == 1 ? "is" : "are")} present and sorted to the top - those are "
                         + "failed CREATE INDEX CONCURRENTLY leftovers, maintained by writes and used by "
                         + "nobody."
                         : string.Empty)
                     + (truncated && !budgetCut
                         ? $" TRUNCATED: the server held more indexes than the {limit} returned. The totals cover every "
                         + "index in the window, but the indexes list is cut. Raise limit to see the rest."
                         : string.Empty),
                indexes = indexes.Take(kept),
            }, McpHelpers.JsonOptions);

                /* A failed probe costs the notice, never the rows (see DarlingMcpWindowNotice.ReadAsync). */
                return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
            }

            return responseByteBudget is int budget
                ? McpResponseBudget.FitPrefix(indexes.Count, kept => Reply(kept, truncated || kept < indexes.Count), budget).Json
                : Reply(indexes.Count, truncated);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_index_usage", ex);
        }
    }

    /// <summary>
    /// Which KIND of nothing an empty result is. The engine question is asked FIRST (#2532): "no unused indexes" is false for a SQL Server target,
    /// where <c>get_index_usage</c> is the tool. One snapshot is reported apart from none, because a windowed scan count is a difference and needs two.
    /// </summary>
    private static async Task<string> EmptyAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string displayName, int hoursBack, DateTime start, DateTime end,
        ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var gated = await DarlingEngineCapability.NotCollectedStatusAsync(
            postgres, serverId, displayName, "pg_index_usage_stats", cancellationToken);
        if (gated != null)
        {
            return gated;
        }

        var probe = await DarlingPgIndexUsageReader.ProbePgIndexUsageAsync(postgres, serverId, start, end, cancellationToken);

        /* #4966: the window keys ride under hints on the empty and the unavailable answers (nothing was read, so a short store reads as
           "nothing happened" otherwise); not_collected, decided above, stays bare. */
        var notice = await DarlingMcpWindowNotice.ReadAsync(
            () => DarlingMcpWindowNotice.Probe(postgres, UsageTable, serverName, start, end, cancellationToken),
            start, end, UsageTable, emptyAnswer: true, logger: logger, cancellationToken: cancellationToken,
            watched: DarlingMcpWindowNotice.WatchedByTable(postgres, UsageTable, serverName, start, end, logger, cancellationToken));

        var cleanRun = probe.SnapshotsInWindow == 0
            ? await DarlingRuntimePrecondition.CleanRunInWindowAsync(postgres, serverId, "pg_index_usage_stats", start, end, cancellationToken)
            : null;
        if (cleanRun is not null)
        {
            notice = notice.WithCleanRun();
        }

        var hints = new Dictionary<string, object?>
        {
            ["server"] = displayName,
            ["hours_back"] = hoursBack,
            ["rows_in_window"] = probe.RowsInWindow,
            ["snapshots_in_window"] = probe.SnapshotsInWindow,
            ["ever_collected"] = probe.RowsEver > 0,
        };
        if (!notice.IsUnavailable)
        {
            /* A failed probe has no verdict, so no key rather than a false one. */
            hints["effective_start"] = notice.EffectiveStart;
            hints["window_truncated"] = notice.WindowTruncated;
            hints["truncation_note"] = notice.TruncationNote;
            if (notice.WindowState is { } state)
            {
                hints["effective_end"] = notice.EffectiveEnd;
                hints["window_state"] = state;
            }
        }

        /* This "empty" branch cannot be reached today: snapshots are counted from the same rows the read walks, so two or more
           snapshots in the window mean rows were returned. It stays, with its NothingFoundStatusByRead entry, in case the two ever diverge. */
        if (probe.SnapshotsInWindow >= MinimumSamplesForADisuseClaim)
        {
            return await DarlingServerOfflineNote.EmptyAsync(postgres, serverId, displayName, end, McpHelpers.Status(
                "empty",
                notice.QuietUnlessCut(
                    factual: $"No indexes were recorded for {displayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))} even though "
                        + "collection ran - at least two snapshots exist. Every index on every collected database is "
                        + "under the collector's 64 KB size floor, which is the state of a schema whose indexes are "
                        + "all trivially small",
                    coveredClaim: ". That is a genuine all-clear rather than missing data."),
                hints), cancellationToken, start);
        }

        if (probe.SnapshotsInWindow == 1)
        {
            return await DarlingServerOfflineNote.UnavailableAsync(
                postgres, serverId, displayName,
                $"Only ONE index snapshot exists for {displayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}, so this "
                + "is NOT a report about index usage. A windowed scan count is a DIFFERENCE and needs two "
                + "snapshots before it produces anything. This collector runs DAILY, so on a newly added "
                + "server it clears itself within a day or two; widen hours_back in the meantime.",
                hints, cancellationToken);
        }

        if (cleanRun is { } ranAt)
        {
            var answer = McpHelpers.Status(
                "empty",
                notice.QuietUnlessCut(
                    factual: $"No indexes are stored for {displayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}. The pg_index_usage_stats collector completed a clean run at "
                        + ranAt.ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture)
                        + ", and it keeps only indexes of 64 KB and more",
                    coveredClaim: ", so none was that large. That is a genuine all-clear rather than missing data."),
                hints);
            return await DarlingServerOfflineNote.EmptyAsync(
                postgres, serverId, displayName, end, DarlingMcpWindowNotice.FinishEmpty(answer, notice), cancellationToken, start);
        }

        if (probe.SnapshotsInWindow == 0
            && await DarlingServerOfflineNote.AddedAfterRangeAsync(postgres, serverId, start, end, hints, cancellationToken) is { } addedLater)
        {
            return addedLater;
        }

        return await DarlingServerOfflineNote.UnavailableAsync(
            postgres, serverId, displayName,
            probe.RowsEver > 0
                ? $"No index snapshots were collected for {displayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}, so "
                + "the window says nothing either way. Collection HAS run for this server outside the "
                + "window - this collector runs DAILY, so a window shorter than about 48 hours can "
                + "legitimately contain fewer than two samples. Widen hours_back, or use "
                + "get_collection_health to find where it stopped."
                : $"No index snapshots have EVER been collected for {displayName}, so there is nothing to "
                + "read. Check that collection is running and enabled for this server - and note this "
                + "collector is gated OFF on read replicas, because a replica reports its own scan counts "
                + "rather than the writer's, which would make every index on it look unused.",
            hints, cancellationToken);
    }
}
