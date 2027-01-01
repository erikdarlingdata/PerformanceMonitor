/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;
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
/// The MCP surface for per-table bloat, from the <c>pg_table_bloat_stats</c> collector (#2542). The rule: never present an estimate as a measurement.
/// The figure is arithmetic over column-width statistics, so it is named <c>_estimate</c> in every field, SUPPRESSED when its inputs are missing,
/// downgraded when the statistics are stale, and shipped beside the exact command that would settle it.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgTableBloatTools
{
    /// <summary>#7010: the collector table this read windows on, for the window-floor notice.</summary>
    private const string BloatTable = "pg_table_bloat_stats";

    /// <summary>
    /// The threshold, re-exported from <see cref="DarlingPgTableBloatReader.StaleStatisticsChurnRatio"/> (the one place the rule lives) so tests can pin it.
    /// </summary>
    internal const double StaleStatisticsChurnRatio = DarlingPgTableBloatReader.StaleStatisticsChurnRatio;

    /// <summary>
    /// The REASON the estimate may not be shown, or null when it is fit to publish. The decision is <see cref="DarlingPgTableBloatReader.EstimateIsUnpublishable"/>,
    /// shared with the WPF grid. Only the prose lives here. A non-null return means the caller nulls the estimate fields: a footnote under a large
    /// red percentage is not a safeguard.
    /// </summary>
    internal static string? EstimateSuppressionReason(DarlingPgTableBloatReader.PgTableBloatRow r)
    {
        if (!DarlingPgTableBloatReader.EstimateIsUnpublishable(r))
        {
            return null;
        }

        if (r.EstimateUnavailable)
        {
            return "SUPPRESSED: the estimate has no basis for this table. "
                 + (r.LastAnalyzed is null
                     ? "Either the table has never been analyzed, or - much more likely in production - the monitoring login cannot "
                       + "SELECT from it, so pg_stats returned no column widths to compute from. "
                     : "The table has been analyzed, so most likely the monitoring login cannot SELECT from it and pg_stats returned no "
                       + "column widths to compute from. Less often, a column was added after the last ANALYZE (run ANALYZE on the table), "
                       + "or a column has the type name, whose width pg_stats does not give correctly (no grant changes that). ")
                 + "pg_monitor does NOT confer "
                 + "SELECT on user tables, and in that state the estimator does not fail: it silently "
                 + "returns a large number. Measured against a pg_monitor-only role on a real target it "
                 + "reported 88.59% for a table whose true bloat was 0.50%. Grant pg_read_all_data "
                 + "(PostgreSQL 14+) or SELECT on the schema to the monitoring role, then re-read.";
        }

        if (r.LiveTuples < 0)
        {
            return "SUPPRESSED: this table has never been analyzed, so PostgreSQL does not know how many "
                 + "rows it holds (reltuples is -1, its explicit 'unknown'). There is no row count to "
                 + "compare the page count against. Run ANALYZE on the table and re-read.";
        }

        if (r.LastAnalyzed is null)
        {
            /* #7456: statistics exist (the first two branches ruled out "no pg_stats" and "never analyzed")
               but last_analyze and last_autoanalyze are both empty. PostgreSQL clears them, and
               n_mod_since_analyze, whenever its statistics counters are lost, so the churn test below would
               read 0 and call months-old widths fresh. The cause is not named as a crash: pg_stat_reset()
               leaves the same trace. */
            return "SUPPRESSED: PostgreSQL holds column statistics for this table but has no record of when "
                 + "it was last analyzed (last_analyze and last_autoanalyze are both empty), so how stale "
                 + "those statistics are cannot be judged. PostgreSQL discards that record, and the count of "
                 + "rows modified since, when its statistics counters are lost: at crash recovery, after an "
                 + "immediate shutdown, or after pg_stat_reset(). Stale statistics can put this estimate "
                 + "tens of points off, so it is withheld rather than shown as fresh. Run ANALYZE on the "
                 + "table, then re-read once the collector has run again.";
        }

        {
            var pct = r.LiveTuples > 0
                ? Math.Round((double)r.ModsSinceAnalyze / r.LiveTuples * 100, 1)
                : 0;
            return "SUPPRESSED: the column-width statistics this estimate depends on are STALE - "
                 + pct.ToString("0.#", CultureInfo.InvariantCulture) + "% of this table's rows have been "
                 + "modified since it was last analyzed. This is the estimator's worst failure mode and it "
                 + "is not a small one: on a test pair differing only in this, the stale table's estimate "
                 + "was 92.64% against a true 10.93%, an error of 81 percentage points, with nothing in the "
                 + "arithmetic to show it. Run ANALYZE on the table and re-read.";
        }
    }

    /// <summary>
    /// What to do about the number once it is fit to show. Remedies run least destructive first, and <c>VACUUM FULL</c> never leads: it takes an
    /// ACCESS EXCLUSIVE lock and needs free space equal to the finished table.
    /// </summary>
    internal static string BloatFinding(decimal bloatPct, long bloatBytes, bool pgstattupleAvailable, string qualifiedName)
    {
        var confirm = pgstattupleAvailable
            ? $"pgstattuple is installed on this database, so the exact figure is one query away: SELECT * FROM pgstattuple('{qualifiedName}'). It reads the WHOLE relation, so run it deliberately rather than on a schedule."
            : $"pgstattuple is NOT installed on this database, so the exact figure is not reachable from here. CREATE EXTENSION pgstattuple, then SELECT * FROM pgstattuple('{qualifiedName}') - and note it reads the whole relation, which is expensive on a large table.";

        if (bloatPct < 20)
        {
            return "Estimated bloat is low. Nothing to do - and at this level the estimate's own error bar "
                 + "is a meaningful share of the number, so treat it as 'not a problem' rather than as a "
                 + "precise figure. " + confirm;
        }

        if (bloatPct < 50)
        {
            return "Estimated bloat is moderate. This is usually autovacuum keeping up but running behind a "
                 + "steady write rate rather than a problem needing intervention - check "
                 + "get_pg_autovacuum_health for this table first, because if autovacuum is being BLOCKED "
                 + "(a long transaction, an idle-in-transaction session, an orphaned replication slot) then "
                 + "reclaiming the space now only buys time until the same thing happens again. "
                 + "get_pg_xmin_horizon names which of those it is. " + confirm;
        }

        return "Estimated bloat is high - roughly "
             + DescribeBytes(bloatBytes) + " of the heap is estimated to be reclaimable. CONFIRM IT BEFORE "
             + "ACTING: this is arithmetic over column-width statistics, not a measurement of the table. "
             + confirm
             + " Once confirmed, the remedy order matters. Fix the CAUSE first (get_pg_xmin_horizon and "
             + "get_pg_autovacuum_health) or the space comes straight back. To reclaim it, prefer VACUUM - "
             + "which returns space to the table's free space map for reuse without a lock - or pg_repack, "
             + "which rewrites the table with only a brief lock. VACUUM FULL returns space to the operating "
             + "system but holds an ACCESS EXCLUSIVE lock for the entire rewrite, blocking every read and "
             + "write against the table, and needs free disk equal to the finished table plus its indexes. "
             + "It is the last option, not the first.";
    }

    /// <summary>
    /// The dead-tuple fraction, a narrower but measured quantity from the server's own counters that needs no grants. It is the fallback when the
    /// estimate is suppressed, so a permissions gap degrades the answer instead of removing it.
    /// </summary>
    internal static string DeadTupleFinding(long liveTuples, long deadTuples)
    {
        if (liveTuples < 0)
        {
            return "This table has never been analyzed, so PostgreSQL has no row count to compare its dead "
                 + "tuples against.";
        }

        var total = liveTuples + deadTuples;
        if (total <= 0)
        {
            return "No live or dead tuples recorded - the table is empty or its statistics have not been "
                 + "gathered yet.";
        }

        var pct = Math.Round((double)deadTuples / total * 100, 2);
        return pct.ToString("0.##", CultureInfo.InvariantCulture) + "% of this table's tuples are dead. "
             + "This is measured rather than estimated - it comes from the server's own counters and needs "
             + "no width model, so it is the number to trust when the bloat estimate is suppressed. It is "
             + "also NARROWER than bloat: it counts dead tuples awaiting vacuum, and NOT the free space a "
             + "completed vacuum already left behind and did not return to the operating system, which is "
             + "usually the larger share on a table that has been churning for a while.";
    }

    /// <summary>
    /// The row's severity band, computed here because the web renderer never re-derives one. <c>Unknown</c> for a SUPPRESSED estimate: colouring a
    /// row with no trustworthy number would assert what the suppression denies. It matches the neutral grey the WPF grid paints.
    /// </summary>
    internal static string BloatSeverity(DarlingPgTableBloatReader.PgTableBloatRow r)
    {
        if (DarlingPgTableBloatReader.EstimateIsUnpublishable(r))
        {
            return "Unknown";
        }

        return r.BloatPctEstimate >= 50m ? "Critical"
             : r.BloatPctEstimate >= 20m ? "Warning"
             : "Healthy";
    }

    /// <summary>Bytes for PROSE only; the payload carries raw <c>_bytes</c> and a numeric <c>_mb</c>.</summary>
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
    [McpServerTool(Name = "get_pg_table_bloat")]
    [Description(
        "PostgreSQL per-table bloat. ESTIMATE, NOT MEASUREMENT: about 2 points off with current "
        + "statistics, up to 81 when stale - so it is SUPPRESSED (nulled), not shown, when statistics "
        + "are stale, the table was never analyzed, or the login lacks SELECT (pg_monitor alone does "
        + "not grant it; unsuppressed this silently misreports). Sizes, dead-tuple pct and growth are "
        + "always reported. Scan/HOT counts. Rows ship the exact pgstattuple command. PAGE BOUNDED BY limit: "
        + "tables_returned/truncated. empty: every table under the 1 MB floor, real all-clear. "
        + "unavailable: no snapshots ever or in window. <<GUIDE>> "
        + "PostgreSQL per-table bloat - the damage autovacuum lag causes, next to the cause chain "
        + "get_pg_autovacuum_health, get_pg_wraparound_risk and get_pg_xmin_horizon already report. THE BLOAT "
        + "FIGURE IS AN ESTIMATE, NOT A MEASUREMENT: it is arithmetic over PostgreSQL's column-width "
        + "statistics and never reads the table, which is what makes it cheap enough to collect hourly. "
        + "Against pgstattuple on real tables with current statistics it was within about 2 percentage "
        + "points; with STALE statistics it was wrong by 81 percentage points, so the tool suppresses the "
        + "number outright rather than captioning it when the statistics behind it are stale, when the table "
        + "has never been analyzed, when PostgreSQL holds statistics for it but no record of when they were "
        + "taken (statistics counters are lost at crash recovery, an immediate shutdown or pg_stat_reset(), so "
        + "freshness cannot be judged until an ANALYZE runs), or when the monitoring login cannot SELECT from the table (pg_monitor "
        + "alone does not confer that, and in that state the estimator silently returns large numbers). "
        + "Measured sizes, the dead-tuple fraction from the server's own counters, and the growth across the "
        + "window are always reported, so a suppressed estimate degrades the answer rather than removing it. "
        + "ACCESS COUNTERS: each table also carries windowed differences of its server counters, clamped per "
        + "interval so a statistics reset gives a lower bound rather than a negative. An interval across a failover is left out. seq_tup_read with a high "
        + "seq_scan_pct_of_scans on a large table is the missing-index signal, avg_rows_per_seq_scan says how much "
        + "each scan reads, and hot_update_pct low on a heavily updated table says updates are rewriting indexes "
        + "(fillfactor and unneeded indexes are the levers). Null means no interval counted, as on rows "
        + "stored before they were kept, and is not zero. "
        + "Every row ships the exact pgstattuple command that would settle the question. Collected hourly per "
        + "database on writers only, for tables of at least 1 MB. Maximum tables to return, biggest "
        + "estimated waste first. Default 25. This is what bounds the page - read truncated to know "
        + "whether the server held more measured tables than were returned; it is observed by fetching "
        + "one row past this cap, never inferred from a full page.")]
    public static async Task<string> GetPgTableBloat(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 168 (seven days), which shows whether the waste is growing or being reclaimed.")] int hours_back = 168,
        [Description("Maximum tables to return, biggest estimated waste first. Default 25. This is what bounds the page - read truncated to know whether the server held more measured tables than were returned.")] int limit = 25,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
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
               (the #3594 dialect), replacing `limit_reached = tables.Count >= limit` — which read a server with
               exactly `limit` measured tables as a cut page. The table list is the page; the counts and the estimate sum
               below come from the whole-window totals read (#7551), not from this page. */
            var fetched = await DarlingPgTableBloatReader.GetPgTableBloatAsync(
                postgres, resolved.ServerId, start, end, limit + 1, cancellationToken);
            var (rows, truncated) = McpHelpers.BoundPage(fetched, limit);

            if (rows.Count == 0)
            {
                return await EmptyAsync(postgres, resolved.ServerId, resolved.ServerName, resolved.DisplayName, hours_back, start, end, logger, cancellationToken);
            }

            /* #7010: heap_bytes_growth_in_window and first_seen_at are read across the window, so a store that starts later than the window
               undercounts the growth. A failed probe costs the keys, never the rows. */
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, BloatTable, resolved.ServerName, start, end, cancellationToken),
                start, end, BloatTable,
                "heap_bytes_growth_in_window and first_seen_at cover only effective_start onward, so a short history understates how much the waste grew.",
                logger: logger, cancellationToken: cancellationToken);

            /* #7551: the tally is over the WHOLE window, not the page. Suppressed rows sort last, so a page cut at the limit is all
               suppressed rows on a server whose published estimates are few, and "25 suppressed" then described the page. */
            var totals = await DarlingPgTableBloatReader.GetPgTableBloatTotalsAsync(
                postgres, resolved.ServerId, start, end, cancellationToken);
            var suppressedCount = totals.SuppressedCount;
            var trustedCount = totals.TrustedCount;
            /* Null when no estimate was published, never 0: a sum over no estimates is not a measured nothing, and 0 reads as an all-clear. */
            long? trustedBloatBytes = trustedCount > 0 ? totals.TrustedBloatBytes : null;
            /* Whole window as well: suppressed rows sort last, so a cut page drops the estimate_unavailable rows this hint counts. */
            var anyPgstattuple = totals.PgstattupleAvailableAnywhere;
            var permissionsSuspected = totals.EstimateUnavailableCount;

            /* #12051: the access counters of the page's own tables, a second statement so the page above is unchanged. */
            var counterRows = await DarlingPgTableBloatReader.GetPgTableCountersAsync(
                postgres, resolved.ServerId, start, end, rows, cancellationToken);
            var counterByTable = counterRows.ToDictionary(c => (c.DatabaseName, c.SchemaName, c.TableName));

            var tables = rows.Select(r =>
            {
                var suppression = EstimateSuppressionReason(r);
                counterByTable.TryGetValue((r.DatabaseName, r.SchemaName, r.TableName), out var k);
                /* A ratio over nothing is absent, never zero. */
                double? seqScanPct = k is { SeqScan: { } sq, IdxScan: { } ix } && sq + ix > 0
                    ? Math.Round((double)sq / (sq + ix) * 100, 2)
                    : null;
                double? hotUpdatePct = k is { TupUpd: > 0 and var upd, TupHotUpd: { } hot }
                    ? Math.Round((double)hot / upd * 100, 2)
                    : null;
                long? avgRowsPerSeqScan = k is { SeqScan: > 0 and var scans, SeqTupRead: { } read } ? read / scans : null;
                /* Identifier-quoted then literal-escaped, for the reasons PgIdentifier.Qualify
                   records: regclass text input folds an unquoted part to lower
                   case, and a name created through a double-quoted CREATE may contain a single
                   quote that would close this literal inside a command an operator is invited to
                   paste privileged. Pre-dates #3234 and is fixed here rather than left as the half
                   nobody owns. */
                var qualified = PgIdentifier.Qualify(r.SchemaName, r.TableName);
                var heapGrowth = r.HeapBytes >= 0 && r.FirstHeapBytes >= 0
                    ? r.HeapBytes - r.FirstHeapBytes
                    : (long?)null;

                return new
                {
                    database = r.DatabaseName,
                    schema = r.SchemaName,
                    table = r.TableName,
                    /* Server-computed, because the browser never re-derives a band. Drives the web grid's
                       cell colour and matches what the WPF row-style triggers paint. */
                    severity = BloatSeverity(r),

                    /* MEASURED, always reported. These are pg_relation_size readings and are true whatever
                       the statistics or the grants look like. */
                    heap_bytes = r.HeapBytes,
                    heap_mb = r.HeapBytes >= 0 ? Math.Round(r.HeapBytes / 1024.0 / 1024, 2) : (double?)null,
                    toast_bytes = r.ToastBytes,
                    index_bytes = r.IndexBytes,
                    /* Beside the heap estimate, never inside it: the estimator models heap tuples and has
                       no model for TOAST, and pg_stattuple on a relation measures its heap and not its
                       TOAST either - so folding TOAST in would make the accuracy claim meaningless. */
                    toast_note = r.ToastBytes > 0
                        ? "This table has out-of-line TOAST storage. The bloat estimate covers the HEAP "
                        + "only - TOAST is reported here as a measured size because the estimator has no "
                        + "model for it, and a TOAST relation can be bloated independently of its heap."
                        : null,

                    /* THE ESTIMATE - nulled, not captioned, when it cannot be trusted. */
                    bloat_bytes_estimate = suppression is null ? r.BloatBytesEstimate : (long?)null,
                    bloat_mb_estimate = suppression is null
                        ? Math.Round(r.BloatBytesEstimate / 1024.0 / 1024, 2)
                        : (double?)null,
                    bloat_pct_estimate = suppression is null ? r.BloatPctEstimate : (decimal?)null,
                    estimate_is_an_estimate = true,
                    estimate_suppressed = suppression != null,
                    estimate_suppression_reason = suppression,
                    bloat_finding = suppression is null
                        ? BloatFinding(r.BloatPctEstimate, r.BloatBytesEstimate, r.PgstattupleAvailable, qualified)
                        : null,

                    /* MEASURED fallback, always reported - this is what a suppressed estimate degrades to
                       rather than to nothing. */
                    live_tuples = r.LiveTuples,
                    dead_tuples = r.DeadTuples,
                    dead_tuple_pct = r.LiveTuples >= 0 && r.LiveTuples + r.DeadTuples > 0
                        ? Math.Round((double)r.DeadTuples / (r.LiveTuples + r.DeadTuples) * 100, 2)
                        : (double?)null,
                    dead_tuple_finding = DeadTupleFinding(r.LiveTuples, r.DeadTuples),

                    /* The trust signals, reported whether or not they fired, so a reader can see WHY the
                       estimate was or was not published rather than having to take it on faith. */
                    mods_since_analyze = r.ModsSinceAnalyze,
                    mods_since_analyze_pct_of_rows = r.LiveTuples > 0
                        ? Math.Round((double)r.ModsSinceAnalyze / r.LiveTuples * 100, 1)
                        : (double?)null,
                    last_analyzed = McpHelpers.FormatUtcInstant(r.LastAnalyzed),
                    fillfactor = r.FillFactor,
                    fillfactor_note = r.FillFactor < 100
                        ? "This table has a non-default fillfactor, so it reserves free space for HOT updates. "
                        + "The estimate accounts for that reservation; pgstattuple's free_space does not, and "
                        + "will therefore report a larger figure for the same healthy table."
                        : null,

                    /* The estimator's own inputs, so the number can be argued with rather than believed. */
                    estimated_tuple_bytes = r.EstimatedTupleBytes,
                    estimated_heap_pages = r.EstimatedHeapPages,
                    heap_pages = r.HeapPages,
                    alignment_bytes = r.AlignmentBytes,

                    /* The escalation path, per table, with the command already written out. */
                    pgstattuple_available = r.PgstattupleAvailable,
                    exact_measurement_command = r.PgstattupleAvailable
                        ? $"SELECT * FROM pgstattuple('{qualified}');"
                        : $"CREATE EXTENSION pgstattuple; SELECT * FROM pgstattuple('{qualified}');",

                    /* The trend, on the MEASURED size, so it survives a suppressed estimate. */
                    heap_bytes_growth_in_window = heapGrowth,
                    bloat_bytes_estimate_growth_in_window = suppression is null
                        ? r.BloatBytesEstimate - r.FirstBloatBytesEstimate
                        : (long?)null,
                    sample_count = r.SampleCount,
                    first_seen_at = McpHelpers.FormatUtcInstant(r.FirstSeenAt),
                    measured_at = McpHelpers.FormatUtcInstant(r.MeasuredAt),

                    /* #12051 (V367): the table's access counters, windowed differences. Null, never zero, when no
                       step between two samples counted (rows stored before V367, a failover). A statistics reset in the window
                       makes each a lower bound. seq_tup_read is rows read by sequential scans, the missing-index
                       signal: a large table scanned whole again and again. */
                    seq_scan = k?.SeqScan,
                    seq_tup_read = k?.SeqTupRead,
                    avg_rows_per_seq_scan = avgRowsPerSeqScan,
                    idx_scan = k?.IdxScan,
                    idx_tup_fetch = k?.IdxTupFetch,
                    seq_scan_pct_of_scans = seqScanPct,
                    rows_inserted = k?.TupIns,
                    rows_updated = k?.TupUpd,
                    rows_deleted = k?.TupDel,
                    hot_updates = k?.TupHotUpd,
                    hot_update_pct = hotUpdatePct,
                };
            })
            .ToList();

            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #7010: the window floor, right after hours_back. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                status = "table_bloat",
                /* The page's count under the page's name (#3594). */
                tables_returned = tables.Count,
                /* Named for what it is: a sum of ESTIMATES over the tables whose estimates were fit to
                   publish. Not "reclaimable bytes", which is a promise the arithmetic cannot make. */
                estimated_bloat_bytes_over_trusted_rows = trustedBloatBytes,
                estimated_bloat_mb_over_trusted_rows = trustedBloatBytes is { } sum ? Math.Round(sum / 1024.0 / 1024, 2) : (double?)null,
                /* What a viewer shows in place of the null above (#7551). */
                estimated_bloat_state = trustedBloatBytes is null ? "No estimate published" : null,
                /* The three counts are over every table the window held (#7551); tables_returned is the page. */
                tables_in_window = totals.TableCount,
                trusted_estimate_count = trustedCount,
                suppressed_estimate_count = suppressedCount,
                pgstattuple_available_anywhere = anyPgstattuple,
                truncated,
                /* Named at the top so it is read before any number below it. */
                figures_are_estimates_not_measurements = true,
                note = "Every bloat figure here is an ESTIMATE computed from PostgreSQL's column-width "
                     + "statistics; the table itself is never read, which is what makes hourly collection "
                     + "affordable. Sizes, tuple counts and the dead-tuple fraction ARE measured. Against "
                     + "pgstattuple on real tables the estimate was within about 2 percentage points where "
                     + "the statistics were current, and wrong by 81 percentage points where they were not "
                     + "- so estimates whose inputs cannot be trusted are suppressed rather than captioned, "
                     + "and each row carries the pgstattuple command that would settle it exactly."
                     + (permissionsSuspected > 0
                         ? $" {CountText.Plural(permissionsSuspected, "table")} {(permissionsSuspected == 1 ? "has" : "have")} NO usable column statistics. The usual "
                         + "cause is permissions rather than a missing ANALYZE: pg_stats is filtered by "
                         + "SELECT privilege and pg_monitor does not grant it on user tables. Granting "
                         + "pg_read_all_data (PostgreSQL 14+) to the monitoring role fixes this for the "
                         + "whole instance; on PostgreSQL 13 that role does not exist and explicit GRANT "
                         + "SELECT is the only route."
                         : string.Empty)
                     + (truncated
                         ? $" TRUNCATED: the server held more measured tables than the {limit} returned. The estimate "
                         + "totals and counts cover every table in the window, and only the tables list is cut. Raise limit for more rows."
                         : string.Empty)
                     + (trustedBloatBytes is null
                         ? " NO ESTIMATE WAS PUBLISHED for any table in the window, so the estimated bloat total is null: that is "
                         + "not a zero. Nothing here says the tables are free of bloat."
                         : string.Empty),
                tables,
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_table_bloat", ex);
        }
    }

    /// <summary>
    /// Which KIND of nothing an empty result is. The engine question is asked FIRST (#2532): "no bloat" is false for a SQL Server target.
    /// <para>The denominator is the data. <c>pg_table_bloat_stats</c> is periodic, so any stored sample proves somebody looked, and zero rows on a
    /// collected server means every table is under the 1 MB floor.</para>
    /// </summary>
    private static async Task<string> EmptyAsync(
        NpgsqlDataSource postgres, int serverId, string registeredName, string serverName, int hoursBack, DateTime start, DateTime end,
        ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var gated = await DarlingEngineCapability.NotCollectedStatusAsync(
            postgres, serverId, serverName, "pg_table_bloat_stats", cancellationToken);
        if (gated != null)
        {
            return gated;
        }

        var probe = await DarlingPgTableBloatReader.ProbePgTableBloatAsync(postgres, serverId, start, end, cancellationToken);

        /* #7010: the window keys ride under hints on the empty and the unavailable answers (nothing was read, so a short store reads as
           "nothing happened" otherwise); not_collected, decided above, stays bare. */
        var notice = await DarlingMcpWindowNotice.ReadAsync(
            () => DarlingMcpWindowNotice.Probe(postgres, BloatTable, registeredName, start, end, cancellationToken),
            start, end, BloatTable, emptyAnswer: true, logger: logger, cancellationToken: cancellationToken,
            watched: DarlingMcpWindowNotice.WatchedByTable(postgres, BloatTable, registeredName, start, end, logger, cancellationToken));

        var cleanRun = probe.SnapshotsInWindow == 0
            ? await DarlingRuntimePrecondition.CleanRunInWindowAsync(postgres, serverId, "pg_table_bloat_stats", start, end, cancellationToken)
            : null;
        if (cleanRun is not null)
        {
            notice = notice.WithCleanRun();
        }

        var hints = DarlingMcpWindowNotice.AttachToHints(new
        {
            server = serverName,
            hours_back = hoursBack,
            rows_in_window = probe.RowsInWindow,
            snapshots_in_window = probe.SnapshotsInWindow,
            ever_collected = probe.RowsEver > 0,
        }, notice);

        if (probe.SnapshotsInWindow >= 1)
        {
            return await DarlingServerOfflineNote.EmptyAsync(postgres, serverId, serverName, end, McpHelpers.Status(
                "empty",
                notice.QuietUnlessCut(
                    factual: $"No tables were recorded for {serverName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))} even though "
                        + "collection ran. Every table on every collected database is under the collector's 1 MB "
                        + "floor, below which bloat is not an actionable amount of space",
                    coveredClaim: ". That is a genuine all-clear rather than missing data."),
                hints), cancellationToken, start);
        }

        if (cleanRun is { } ranAt)
        {
            var answer = McpHelpers.Status(
                "empty",
                notice.QuietUnlessCut(
                    factual: $"No tables are stored for {serverName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}. The pg_table_bloat_stats collector completed a clean run at "
                        + ranAt.ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture)
                        + ", and it keeps only tables of 1 MB and more",
                    coveredClaim: ", so none was that large. That is a genuine all-clear rather than missing data."),
                hints);
            return await DarlingServerOfflineNote.EmptyAsync(
                postgres, serverId, serverName, end, DarlingMcpWindowNotice.FinishEmpty(answer, notice), cancellationToken, start);
        }

        if (probe.SnapshotsInWindow == 0
            && await DarlingServerOfflineNote.AddedAfterRangeAsync(postgres, serverId, start, end, hints, cancellationToken) is { } addedLater)
        {
            return addedLater;
        }

        return await DarlingServerOfflineNote.UnavailableAsync(
            postgres, serverId, serverName,
            probe.RowsEver > 0
                ? $"No bloat snapshots were collected for {serverName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}, so "
                + "the window says nothing either way. Collection HAS run for this server outside the "
                + "window: widen hours_back, or use get_collection_health to find where it stopped."
                : $"No bloat snapshots have EVER been collected for {serverName}, so there is nothing to "
                + "read and this is NOT an all-clear. Check that collection is running and enabled for this "
                + "server - and note this collector is gated OFF on read replicas, because the statistics "
                + "it needs to judge its own accuracy read as zero there.",
            hints, cancellationToken);
    }
}
