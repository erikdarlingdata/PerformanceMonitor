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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP surface for four server-state reads (#2629): buffer pool residency, extensions, sampled locking and the checkpoint and WAL write picture.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgServerStateTools
{
    /// <summary>What the database_overrides rows are, attached to the answer only when the cluster has any. Prose
    /// the statement filter (#4348) must pass through, so it names the scoped SET without spelling the role form.</summary>
    internal const string DatabaseOverridesNote =
        "database_overrides are values one DATABASE or one ROLE was given with a scoped SET "
        + "(ALTER DATABASE ... SET, or the same statement for a role), read from pg_db_role_setting. A session connecting to that "
        + "database, or as that role, runs with the override rather than with the server-wide "
        + "value listed above - so a setting that appears in both places has TWO answers and "
        + "which one applies depends on who is connecting. The stored text is what was SET, "
        + "not a resolved value: PostgreSQL resolves database, role and session scopes per "
        + "connection at connect time, and the catalog records only the instruction. No unit, "
        + "default or context is carried on these rows because the catalog does not hold them "
        + "- read those off the server-wide row for the same setting name.";

    /// <summary>The collector table get_pg_extensions reads, named in its window notice (#7010).</summary>
    private const string ExtensionsTable = "pg_extension_availability";

    /// <summary>The collector table get_pg_write_stats reads, named in its window notice (#4966).</summary>
    private const string WriteStatsTable = "pg_write_stats";

    /// <summary>
    /// The major that removed <c>buffers_backend</c> and <c>buffers_backend_fsync</c> from <c>pg_stat_bgwriter</c> (#2653). The fact lives in
    /// <c>pg_stat_io</c> from 17 on, so <see cref="PgWriteStatsCollector"/> writes NULL for both at this major and above. The read names that so a
    /// structural absence is not read as a missing measurement.
    /// </summary>
    private const int BuffersBackendRemovedInMajor = 17;

    [ReadsLatestSnapshot(LatestSnapshotShape.SearchBound)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_buffer_usage"), Description("Gets what is actually resident in the PostgreSQL shared buffer pool, per relation, from the pg_buffercache extension: how many buffers each table or index occupies, how many of those are dirty, and the average usage count that PostgreSQL's clock-sweep eviction reads. This answers which objects the cache is actually spent on, which is a different question from which objects are read most - a small hot table and a large one scanned once can produce similar read counts and completely different residency. High dirty counts concentrated in one relation point at write pressure. Note that scanning pg_buffercache takes a lock on the buffer mapping, so the collector runs it sparingly. LATEST IS A TIME: this is the newest buffer pool snapshot in the search span, captured_at is when it was taken and age_seconds is how old it is at the window end. Not a window of snapshots. Each relation carries buffer_bytes (buffers x 8192, exact) beside the rounded buffer_mb.")]
    public static async Task<string> GetPgBufferUsage(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to search for the latest snapshot. Default 24.")] int hours_back = 24,
        [Description("Maximum rows to return. Default 25. This is what bounds the page - read truncated to know whether the snapshot held more relations than were returned.")] int limit = 25,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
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
            var rows = await DarlingPgBufferUsageReader.GetPgBufferUsageAsync(
                postgres, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, limit, cancellationToken);

            if (rows.Count == 0)
            {
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_buffer_usage", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_buffer_usage", cancellationToken)
                    ?? McpHelpers.Status(
                        "empty",
                        $"No buffer pool contents recorded for {resolved.DisplayName} "
                        + $"{McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. This needs the pg_buffercache extension in the database "
                        + "the collector connects to."), cancellationToken, windowEnd.AddHours(-hours_back));
            }

            var newest = rows[0];
            /* #9508: a snapshot whose per-relation scan was skipped is one totals-only row, never a relation. */
            var listed = rows.Where(r => !r.IsTotalsOnly).ToList();
            var pageBuffers = listed.Sum(r => r.Buffers);
            /* #7455: counted in the read (relations_in_snapshot), not guessed from a full page. */
            var truncated = listed.Count < newest.RelationsInSnapshot;

            var relations = listed.Select(r => new
            {
                database_name = r.DatabaseName,
                relation_name = r.RelationName,
                /* #7455: a word where the name is missing, null where there is one. relation_display is the
                   column a table shows: the name when there is one, else the label, never a blank. */
                relation_label = r.NameLabel,
                relation_display = r.RelationName ?? r.NameLabel,
                relation_kind = r.RelationKind,
                buffers = r.Buffers,
                /* #7556: the exact size beside the rounded one, so a page shows 0.2 MB of residency as bytes and not as a digit the rounding made up. */
                buffer_bytes = r.Buffers * 8192L,
                buffer_mb = Math.Round(r.Buffers * 8.0 / 1024.0, 1),
                dirty_buffers = r.DirtyBuffers,
                pct_dirty = Math.Round(r.PctDirty, 1),
                pct_of_pool = Math.Round(r.PctOfPool, 1),
                /* The eviction signal: PostgreSQL's clock sweep decrements this on each pass and evicts at
                   zero, so a high average means the relation is being touched faster than it decays. */
                avg_usage_count = r.AvgUsageCount,
            });

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #7010: the snapshot's own stamp and age (the read answers the newest snapshot, not a window). */
                captured_at = McpHelpers.FormatUtcInstant(newest.CaptureTime),
                age_seconds = LatestSnapshotStamp.AgeSeconds(newest.CaptureTime, windowEnd),
                relation_count = listed.Count,
                /* #9508: relations (the rows are the relations), skipped_over_cap (the pool was over the cap, so the scan was
                   not run and there are no relation rows by design) or precondition (the same, and the target has no
                   pg_buffercache_summary(), so the used count is unknown). */
                relation_breakdown = newest.RelationBreakdown,
                cap_buffers = PgBufferUsageCollector.PoolCapBuffers,
                /* #7455: the real size of the snapshot this page was cut from, counted in the same read before
                   the cut and never inferred from a full page. A page of `limit` rows is not the pool. Only
                   relations of 8 buffers or more are stored, so this is the stored set. */
                relations_in_snapshot = newest.RelationsInSnapshot,
                truncated,
                buffers_not_shown = Math.Max(0, newest.SnapshotBuffers - pageBuffers),
                /* 8 kB is PostgreSQL's near-universal block size but it IS a compile-time setting, so the
                   buffer COUNT is the measurement and the megabyte figure is a convenience beside it. */
                pool_buffers_total = newest.PoolBuffersTotal,
                /* #9508: null when the used count is unknown (relation_breakdown precondition), never a zero that reads as an empty pool. */
                pool_buffers_used = newest.IsTotalsOnly && newest.RelationBreakdown == DarlingPgBufferUsageReader.Precondition
                    ? (long?)null
                    : newest.PoolBuffersUsed,
                note = "Residency, not read volume: a small hot table and a large one scanned once can "
                     + "read alike and occupy the pool completely differently. avg_usage_count is what the "
                     + "clock-sweep eviction reads; buffer sizes assume the standard 8 kB block."
                     + (newest.IsTotalsOnly
                         ? " " + DarlingPgBufferUsageReader.BreakdownNote(newest.RelationBreakdown, newest.PoolBuffersTotal)
                         : truncated
                         ? $" This page holds {listed.Count} of the {newest.RelationsInSnapshot} relations in the "
                           + $"snapshot and leaves out {Math.Max(0, newest.SnapshotBuffers - pageBuffers)} buffers: "
                           + "raise limit to see the rest."
                         : " This page holds every relation in the snapshot.")
                     + (listed.Any(r => r.NameLabel != null)
                         ? " A relation_name of null is not an error: the pool is cluster-wide and the collector "
                           + "names a relation only in the database it is connected to. relation_label says which "
                           + "kind it is. "
                           + DarlingPgBufferUsageReader.NotResolvedLabel + " is a buffer whose relation was not resolved here: usually a "
                           + "buffer in another database, but the stored row does not say which database the collector "
                           + "connected to, so a relation in that database that did not resolve reads the same. "
                           + DarlingPgBufferUsageReader.SharedOrDroppedLabel + " is a buffer whose database is in "
                           + "no pg_database row, the shared catalogs on a stock server."
                         : string.Empty),
                relations,
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_buffer_usage", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_extensions"), Description("Gets which PostgreSQL extensions are installed, outdated, available or absent, per database, as of as_of (daily collector). Explains why another extension-backed tool is empty. Per-DATABASE, not per-cluster. Rows are databases x extension names, so a multi-database host overflows limit; truncated withholds state totals, and installed rows like plpgsql are cut first. Read install_census for the complete picture, or pass database_name for one database's full slice. <<GUIDE>> Gets which PostgreSQL extensions are installed, outdated, merely available, or absent, per database. Use this to answer why another read is empty: pg_stat_statements, pg_wait_sampling, pg_stat_kcache, pg_qualstats, pgstattuple, pg_buffercache and hypopg each back a specific tool, and 'absent' here is the reason that tool has nothing to show. The one exception is pg_stat_statements on Amazon Aurora: get_pg_top_queries reads aurora_stat_statements() there, which needs no extension, so that tool serves rows while this one shows pg_stat_statements as available or absent in the collector's database, and what the missing extension costs there is only the eviction counter (get_pg_top_queries' evictions.note says so). State is one of installed, outdated, available or absent - 'available' means the files are on the server and CREATE EXTENSION would work, which is a different situation from absent and usually a one-line fix. Extensions are per-DATABASE, so installed_version reflects the database the row names and not the cluster; an extension can be installed in the application database and absent from postgres. Rows are therefore the PRODUCT of databases and extension names - 102 extension names per database on the measured fleet - so a ten-database host needs 1,020 rows against a 1000-row maximum and cannot be completed in one call. Do NOT read a truncated row list as an install census: the ordering puts non-relevant 'installed' rows behind every non-relevant 'available' one, so plpgsql, which is installed in every database of every server, has no row at all once a host reaches ten databases. Read install_census instead - one row per extension created anywhere on the server with databases_installed against databases_total, aggregated so no row limit touches it - and pass database_name to complete one database's 102 rows at a time. The census and reach fields report the population and whether a larger limit would help; sampling this tool at a small limit returns exactly the 8 monitoring-relevant extensions per database and looks like a complete per-database answer. A sixteen-database host's product is 1,632 rows against the 1,000-row maximum; database_name completes one database at a time instead, sixteen calls that each finish.")]
    public static async Task<string> GetPgExtensions(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 168 (7 days) - this collector runs daily.")] int hours_back = 168,
        [Description("Maximum rows to return. Default 50.")] int limit = 50,
        [Description("One database, or omit for all. Rows are (database x extension): pass this for one database's full slice. See the tool's reading guide.")]
            string? database_name = null,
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
            var windowStart = windowEnd.AddHours(-hours_back);

            /* NORMALISED ONCE, and everything downstream uses THIS value - the reads, the echo, and the
               empty-path message. The reader's own bind applies the same helper, so the query and the label
               cannot disagree: a whitespace-only database_name from the web surface produces server-wide
               rows, and echoing the caller's raw string beside them claimed a scope the response did not
               have. That is the "one response, one scope" guarantee the census and reach blocks rest on,
               contradicted by its own label. */
            var scope = DarlingPgExtensionAvailabilityReader.NormalizeDatabaseFilter(database_name);

            var fetched = await DarlingPgExtensionAvailabilityReader.GetPgExtensionAvailabilityAsync(
                postgres, resolved.ServerId, windowStart, windowEnd, limit + 1, scope, cancellationToken);

            if (fetched.Count == 0)
            {
                /* #7010: the empty answer carries the window floor under hints. not_collected is decided first and stays
                   bare, so the probe is only paid for when that gate did not answer. */
                var notCollected = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_extension_availability", cancellationToken);
                if (notCollected != null)
                {
                    return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, notCollected, cancellationToken, windowStart);
                }

                var emptyNotice = await DarlingMcpWindowNotice.ReadAsync(
                    () => DarlingMcpWindowNotice.Probe(postgres, ExtensionsTable, resolved.ServerName, windowStart, windowEnd, cancellationToken),
                    windowStart, windowEnd, ExtensionsTable, emptyAnswer: true, logger: logger, cancellationToken: cancellationToken);
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    DarlingMcpWindowNotice.FinishEmpty(McpHelpers.Status(
                        "empty",
                        $"No extension inventory for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}"
                        + ". This collector runs DAILY, so a short window can be empty on a healthy "
                        + "server: widen it before concluding anything."
                        + (scope is null
                            ? string.Empty
                            : $" You filtered to database_name '{scope}': check the spelling and "
                              + "that the collector enumerates it, because a name that matches nothing is "
                              + "indistinguishable here from a server with no inventory. Re-run without the "
                              + "filter to see which databases are reported."),
                        emptyNotice.AsHints()), emptyNotice), cancellationToken, windowStart);
            }

            /* The result is capped at `limit`, so a summary count taken over the returned rows describes
               the PAGE and reads as a fact about the SERVER. Measured while writing this: at limit=50 the
               tool reported "installed: 10" for a server with more than that, because 50 was all it had
               looked at. Suppressed rather than renamed — "installed_in_this_page" is a number nobody
               wants.

               #3653 (the #3541 A3 class): truncation is OBSERVED off the limit + 1 fetch above, not inferred
               from a page that happens to be exactly `limit` long — a one-database host whose slice is
               exactly the limit is complete, and the old `>= limit` withheld its state totals for it. */
            var truncated = fetched.Count > limit;
            var rows = truncated ? fetched.Take(limit).ToList() : fetched;

            /* THE POPULATION FIGURES AND THE INSTALL CENSUS, from their own query that no row limit touches
               (#3425) — the #3278 pattern, applied to a read whose truncation removes precisely the rows a
               census needs. Rows here are databases x extension names, so the row list outgrows any cap;
               this is aggregated per extension, so it is bounded by what the PostgreSQL build offers and
               does not grow as databases are added.

               Asked on the POPULATED path too, and not only when truncated. A reader with 50 rows of a
               1,632-row product has the same wrong impression as one with 1,000 of them, and a census that
               only appeared once the response was capped would be missing exactly when somebody was
               sampling.

               SAME SCOPE AS THE ROWS: database_name goes to both, so one response describes one
               population. Found in review of this change: a server-wide census beside one database's rows
               put 1,632 against a complete 102-row answer and the reach classifier correctly answered
               Unreachable, telling a filtered caller they could not see what they were holding. */
            var census = await DarlingPgExtensionAvailabilityReader.GetInstallCensusAsync(
                postgres, resolved.ServerId, windowStart, windowEnd, scope, cancellationToken);

            /* #7010: the rows are the newest inventory per (database, extension) the window holds, so a window that starts before the store's
               data reads as "nothing older existed" without this. A failed probe costs the keys, never the rows. */
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, ExtensionsTable, resolved.ServerName, windowStart, windowEnd, cancellationToken),
                windowStart, windowEnd, ExtensionsTable,
                "The inventory holds only what the collector recorded from effective_start onward, so a database or extension seen only before then is absent.",
                logger: logger, cancellationToken: cancellationToken);

            /* FROM THE CENSUS, not from the rows. Every row carries the same two scalars — they hang off a
               one-row relation the per-extension groups join to — so the first row is the whole answer, and
               an empty census still produces that row. Zero here means the census read nothing rather than
               that the server has no databases, which is why it is reported rather than divided by. */
            var databasesTotal = census.Count > 0 ? census[0].DatabasesTotal : 0;
            var extensionNameCount = census.Count > 0 ? census[0].ExtensionNameCount : 0;
            var rowsAvailable = census.Count > 0 ? census[0].RowsAvailable : 0;

            /* WHICH DATABASES THE PAGE ACTUALLY FINISHED. A truncated response mixes complete databases
               with ones cut to their first few rows and nothing per row says which, so this counts them:
               measured on a sixteen-database host, nine databases complete, one at 43 rows and six holding
               only their 8 monitoring-relevant rows, all in the same payload.

               COMPLETE means "as many rows as the server has extension names", and when collection was
               uneven that test calls a genuinely complete database partial. That is the direction to be
               wrong in — see PgCappedReach on failing toward the worse label — and it is why
               databases_complete is reported beside databases_in_page rather than as a share of it. */
            var perDatabase = rows
                .GroupBy(r => r.DatabaseName, StringComparer.Ordinal)
                .ToList();
            var databasesComplete = extensionNameCount > 0
                ? perDatabase.Count(group => group.Count() >= extensionNameCount)
                : 0;

            /* THE CREATED ROWS ARE WHAT THE ORDERING PUTS LAST, so they are what a cap removes: every
               non-relevant AVAILABLE row of every database sorts ahead of every non-relevant installed one,
               and plpgsql is the only non-relevant installed extension on the measured fleet. So the
               population a reader of this tool most often wants — what is actually created — is precisely
               the one the truncation takes, and `reach` is the arithmetic for whether it was reachable at
               all.

               COMPUTED ONCE and passed to both arguments through a local. Two copies of this subtraction
               would have to agree, and a disagreement's failure is a verdict whose own figures contradict
               each other — a read that half works, for a reason no reader could see.

               `rowsAvailable - createdRows` IS A CONSERVATIVE BOUND on the leading block, and deliberately
               so. It counts every non-created row as being ahead of the created ones, while the non-relevant
               ABSENT rows in fact sort behind them — so it over-states the block by exactly that count and
               the verdict can only ever be pessimistic. On the measured fleet the error is zero: of 102
               extension names per database, 93 non-relevant rows are `available`, one is `installed`
               (plpgsql) and none is non-relevant `absent`, giving a bound of 100 against an exact 100.

               The alternative is a second copy of PgExtensionAvailabilitySql's ORDER BY inside a window
               function, to position the last created row exactly. That trades a documented bound that
               cannot flatter for two ordering expressions that have to agree and whose disagreement nothing
               would catch — the worse hazard, and the one this file's SQL comments already warn about.

               Under database_name the product collapses to one database's slice, which is two orders of
               magnitude under the cap, so nothing displaces anything and the page is that database's whole
               answer.

               GROUPED, and it is a property of this read's ORDER BY rather than a judgement (#3435). The
               order is relevance band, then state band, then database and extension name - a partition,
               not a ranking of the created rows by anything a reader would act on. So a cut here leaves
               SOME DATABASES AND NOT OTHERS, and RankedTail's claim that the withheld rows rank below the
               returned ones is false on this surface at every row count.

               Declared rather than left to the figures, because the figures cannot carry it: the arm turns
               on whether anything sorts ahead of the created rows, which is a count this server's contents
               decide. A declaration makes the false claim unreachable at every count. */
            var createdRows = census.Sum(row => row.DatabasesInstalled + row.DatabasesOutdated);

            var reach = PgCappedRead.Classify(
                rowsAhead: rowsAvailable - createdRows,
                wantedRows: createdRows,
                returnedRows: rows.Count,
                limit: limit,
                maxLimit: McpHelpers.MaxTop,
                order: PgOrderSemantics.Grouped,
                remedy: "install_census in this response answers what is created where, aggregated per "
                      + "extension and unaffected by any row limit. For the per-database ROWS, pass "
                      + "database_name: one database is "
                      + CountText.Plural(extensionNameCount, "row")
                      + " here, so a host is that many completable calls.");

            var extensions = rows.Select(r => new
            {
                database_name = r.DatabaseName,
                extension_name = r.ExtensionName,
                state = r.State,
                installed_version = r.InstalledVersion,
                default_version = r.DefaultVersion,
                /* Whether THIS PRODUCT can use it, not merely whether it exists — the distinction that
                   makes this list actionable rather than an inventory. */
                monitoring_relevant = r.IsMonitoringRelevant,
                comment = r.Comment,
            });

            return DarlingMcpWindowNotice.Attach(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                extension_count = rows.Count,
                truncated,
                /* ECHOED NORMALISED, so a saved payload says which population it actually describes: one
                   database's complete 102 rows and a 102-row slice of a sixteen-database product look
                   identical otherwise, and a blank filter that the query ignored must not come back looking
                   like a filter that applied. */
                database_name = scope,
                installed = truncated
                    ? (int?)null
                    : rows.Count(r => string.Equals(r.State, "installed", StringComparison.OrdinalIgnoreCase)),
                available_not_installed = truncated
                    ? (int?)null
                    : rows.Count(r => string.Equals(r.State, "available", StringComparison.OrdinalIgnoreCase)),

                /* THE POPULATION, measured by its own query and unaffected by the row limit (#3425). The
                   two figures whose PRODUCT is what a caller's limit is really being compared against, and
                   which no reader could obtain from the rows: a capped response names some databases and
                   not others, so counting the ones it shows answers a question about the page. */
                census = new
                {
                    databases_total = databasesTotal,
                    extension_name_count = extensionNameCount,
                    rows_available = rowsAvailable,
                    /* The product beside the count, because they differ when a database's collection was
                       partial and the difference is the only evidence of it available here. */
                    rows_expected_if_uniform = databasesTotal * extensionNameCount,
                    databases_in_page = perDatabase.Count,
                    /* Complete for the databases it names, not complete for the server. Counted rather
                       than shared, and pessimistic when collection was uneven - see the comment above. */
                    databases_complete_in_page = databasesComplete,
                    databases_absent_from_page = Math.Max(0, databasesTotal - perDatabase.Count),
                },

                /* WHETHER THE CREATED ROWS COULD APPEAR AT ALL, which `truncated` cannot say. The ordering
                   puts non-relevant installed rows behind every non-relevant available one, so `installed`
                   is the state a cap removes first - and once the rows ahead of it reach the surface
                   maximum, no limit shows a single one of them. */
                reach = new
                {
                    arm = reach.Reach.ToString(),
                    /* WHAT THE ORDER MEANS, and on this read it is Grouped (#3435). The field is why the arm
                       can never be RankedTail here: the rows a cap removes are other databases, so "what
                       you lost ranks below what you got" would be false, and the type refuses to say it
                       rather than saying it with a caveat. */
                    order_semantics = reach.Order.ToString(),
                    is_complete = reach.IsComplete,
                    a_raised_limit_would_help = reach.ARaisedLimitWouldHelp,
                    rows_ahead_of_created = reach.RowsAhead,
                    created_rows_on_server = reach.WantedRows,
                    created_rows_reachable_here = reach.ReachableRows,
                    created_rows_reachable_at_max_limit = reach.ReachableAtMaxRows,
                    created_rows_withheld = reach.WithheldRows,
                    limit,
                    max_limit = McpHelpers.MaxTop,
                },

                /* THE INSTALL CENSUS: one row per extension somebody created anywhere in this response's
                   SCOPE, with the database count it is created in and the denominator beside it. Aggregated,
                   so it CANNOT be truncated away while its siblings survive - which is what happens to
                   plpgsql in the row list above on any host of ten databases or more. This is the answer to
                   "is X installed everywhere", and it is complete whatever the row limit did.

                   Scope, not server, because database_name narrows this too: one response describes one
                   population, and databases_total says which. Unfiltered, the scope IS the server. */
                install_census = census
                    .Where(row => row.ExtensionName is not null)
                    .Select(row => new
                    {
                        extension_name = row.ExtensionName,
                        databases_installed = row.DatabasesInstalled,
                        databases_outdated = row.DatabasesOutdated,
                        /* Created at all: installed plus outdated. Both mean the extension exists in that
                           database and only one of them means it is current, so they are reported apart and
                           summed here rather than being collapsed at the source. */
                        databases_created = row.DatabasesInstalled + row.DatabasesOutdated,
                        databases_reporting = row.DatabasesReporting,
                        databases_total = row.DatabasesTotal,
                    }),

                note = "Per DATABASE, not per cluster: installed_version describes the database the row "
                     + "names. 'available' means the files are present and CREATE EXTENSION would work, "
                     + "usually a one-line fix for an empty panel elsewhere. Rows are the PRODUCT of "
                     + "databases and extension names, so this row list outgrows any row limit on a "
                     + "multi-database host: read install_census for what is installed where, because it "
                     + "is aggregated per extension and no limit touches it."
                     + (truncated
                         ? " TRUNCATED at the row limit, so the state totals are WITHHELD: counting them "
                           + "over a capped result would describe this page rather than the server. And the "
                           + "cut is NOT a random slice: the ordering places non-relevant 'installed' rows "
                           + "behind every non-relevant 'available' one, so what a cap removes first is "
                           + "precisely what an install census needs. Do not read this page as one; use "
                           + "install_census, or pass database_name to complete one database at a time."
                         : string.Empty)
                     + " " + reach.Message,
                extensions,
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_extensions", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_lock_stats"), Description("Gets PostgreSQL lock activity as SAMPLED by the collector: lock type, mode, whether it was granted, the relation involved, how many captures saw it and the worst wait observed. This is a SAMPLE, not an event log - the collector periodically photographs pg_locks, so a lock held briefly between two samples is invisible here and an absence is not proof nothing was locked. Ungranted rows are the ones that matter: a granted lock is normal operation, while a lock waiting to be granted is a session blocked behind another. For a blocking chain with the root blocker attributed, use get_pg_blocking instead - this tool answers which lock modes and relations are contended over time rather than who is blocking whom right now. Each row carries relation_oid beside relation_name: pg_locks is cluster-wide and the collector names a relation only in the database it is connected to, so a null relation_name with a relation_oid is a relation in another database - database_name says which, and SELECT <oid>::regclass there resolves it. Rows that differ only in relation_oid are different relations.")]
    public static async Task<string> GetPgLockStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description("Maximum rows to return. Default 25.")] int limit = 25,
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
            /* #3653 (the #3541 A3 class): limit + 1 as the fetch, the extra row as the observed truncation
               signal. Under the old `rows.Count >= limit`, a window holding exactly `limit` contended
               (type, mode, relation) groups read as truncated and its ungranted total was withheld. */
            var fetched = await DarlingPgLockStatsReader.GetPgLockStatsAsync(
                postgres, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, limit + 1, cancellationToken);

            if (fetched.Count == 0)
            {
                var bare = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_lock_stats", cancellationToken);
                if (bare is not null)
                {
                    return bare;
                }

                /* #4966: where the store's coverage of the window starts, probed on the web's own source for this read (WebDataStartNote).
                   Rows are windowed on the probe's time column over [start, now]. A data answer over 90 minutes or less starts no probe;
                   a failed probe costs the notice, never the rows. */
                var emptyStart = windowEnd.AddHours(-hours_back);
                var emptyNotice = await DarlingMcpWindowNotice.ReadForToolAsync(
                    postgres, "get_pg_lock_stats", resolved.ServerName, emptyStart, windowEnd, emptyAnswer: true, logger, cancellationToken);

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, McpHelpers.Status(
                        "empty",
                        emptyNotice.QuietUnlessCut(
                            factual: $"No lock activity sampled on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}"
                                + ". This is a SAMPLE of pg_locks rather than an event log",
                            coveredClaim: ", so this is the "
                                + "healthy state on a server without sustained contention, and it is not proof "
                                + "that nothing was ever locked."),
                        emptyNotice.AsHints()), cancellationToken, emptyStart);
            }

            /* #4966: where the store's coverage of the window starts, probed on the web's own source for this read (WebDataStartNote).
               Rows are windowed on the probe's time column over [start, now]. A data answer over 90 minutes or less starts no probe;
               a failed probe costs the notice, never the rows. */
            var windowStart = windowEnd.AddHours(-hours_back);
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_lock_stats", resolved.ServerName, windowStart, windowEnd, emptyAnswer: false, logger, cancellationToken);

            var truncated = fetched.Count > limit;
            var rows = truncated ? fetched.Take(limit).ToList() : fetched;
            var ungranted = rows.Count(r => !r.Granted);

            var locks = rows.Select(r => new
            {
                database_name = r.DatabaseName,
                lock_type = r.LockType,
                mode = r.Mode,
                granted = r.Granted,
                /* #8092: the oid beside the name. pg_locks is cluster-wide and the collector resolves the name
                   only in the database it is connected to, so a relation in another database has an oid and a
                   null name; the oid is what tells two such rows apart and what resolves in that database. */
                relation_oid = r.RelationOid,
                relation_name = r.RelationName,
                captures = r.Captures,
                /* The denominator: how many captures happened at all, so `captures` can be read as a rate
                   of presence rather than an unanchored count. */
                total_captures = r.TotalCaptures,
                max_backends = r.MaxBackends,
                max_wait_ms = r.MaxWaitMs,
                last_seen = r.LastSeen,
            });

            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                lock_count = rows.Count,
                truncated,
                /* Counted over the returned rows, and reported only when they are all of them. */
                ungranted_count = truncated ? (int?)null : ungranted,
                note = (truncated
                         ? "TRUNCATED at the row limit: the ungranted total is WITHHELD, because counting "
                           + "over a capped result would describe this page rather than the server. "
                         : string.Empty)
                     + "A SAMPLE of pg_locks, not an event log: a lock taken and released between two "
                     + "captures does not appear. Read `captures` against `total_captures`, that ratio is "
                     + "how much of the window the lock was present for. `total_captures` counts the "
                     + "collector's successful runs in the window, the runs that saw no lock included, so a "
                     + "lock seen in 3 of 60 runs reads as 3 of 60. Ungranted rows are the contended "
                     + "ones; for who is blocking whom, use get_pg_blocking. A null max_wait_ms means the wait was "
                     + "not measured, not zero: a granted lock, PostgreSQL 13 and earlier, or a wait that had only "
                     + "just begun. max_backends counts sessions, each prepared transaction as one.",
                locks,
            }, McpHelpers.JsonOptions);
            return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_lock_stats", ex);
        }
    }

    /// <summary>The most restarts and promotions the write stats reply lists together, newest first (#12098): a window with more has a server that is crash looping, and the newest are the ones that matter. <c>restarts_truncated</c> says when the list was cut.</summary>
    private const int MaxRestartsListed = 20;

    /// <summary>
    /// The promotion entries of the restart reply (#12106): one per stored promotion, then one per log promotion line no stored promotion took. A log line
    /// inside a stored promotion's gap merges into it, and is never merged into a second, so two promotions whose gaps share a sample time each keep their own line.
    /// </summary>
    internal static List<(DateTime At, object Entry)> MergePromotionEntries(
        IReadOnlyList<DarlingPgWriteStatsReader.PgStoredPromotionRow> storedPromotions,
        IReadOnlyList<DarlingPgWriteStatsReader.PgPromotionRow> logPromotions)
    {
        var mergedLogPromotions = new HashSet<DateTime>();
        var promotionEntries = new List<(DateTime At, object Entry)>();
        foreach (var stored in storedPromotions)
        {
            var fromLog = logPromotions.FirstOrDefault(l => l.RequestedUtc >= stored.PreviousSampleUtc && l.RequestedUtc <= stored.TimeUtc
                && !mergedLogPromotions.Contains(l.RequestedUtc));
            if (fromLog is not null)
            {
                mergedLogPromotions.Add(fromLog.RequestedUtc);
            }

            promotionEntries.Add((stored.TimeUtc, new
            {
                kind = "promotion",
                detected_at = stored.TimeUtc,
                last_sample_before = stored.PreviousSampleUtc,
                previous_timeline_id = stored.PreviousTimelineId,
                new_timeline_id = stored.TimelineId ?? fromLog?.NewTimelineId,
                in_recovery_before = stored.InRecoveryBefore,
                in_recovery_after = stored.InRecoveryAfter,
                promote_requested_at = fromLog?.RequestedUtc,
                completed_at = fromLog?.CompletedUtc,
                source = "stored_samples",
            }));
        }

        foreach (var fromLog in logPromotions.Where(l => !mergedLogPromotions.Contains(l.RequestedUtc)))
        {
            promotionEntries.Add((fromLog.RequestedUtc, new
            {
                kind = "promotion",
                detected_at = fromLog.RequestedUtc,
                promote_requested_at = fromLog.RequestedUtc,
                completed_at = fromLog.CompletedUtc,
                new_timeline_id = fromLog.NewTimelineId,
                source = "server_log",
            }));
        }

        return promotionEntries;
    }

    /// <summary>
    /// The reply with <c>checkpoint_note</c> (<see cref="PgWriteStatsText.AuroraCheckpointNote"/>, shared with the Viewer) placed after <c>checkpoint_sync_time_ms</c>, or last when that key is absent (#12148).
    /// The key is present only for an Aurora target, so a stock target's reply is the serialized payload untouched.
    /// </summary>
    internal static string WithCheckpointNote(string json)
    {
        var node = JsonNode.Parse(json)!.AsObject();
        var at = node.IndexOf("checkpoint_sync_time_ms");
        if (at < 0)
        {
            node.Add("checkpoint_note", PgWriteStatsText.AuroraCheckpointNote);
        }
        else
        {
            node.Insert(at + 1, "checkpoint_note", PgWriteStatsText.AuroraCheckpointNote);
        }

        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// The restart note's closing sentence, naming only the figures the row still carries (#12451): the timed count when <c>checkpoints_timed</c> is not NULL
    /// (a checkpointer reset inside the window blanks it) and the WAL figures when the row holds them. Empty when the row carries neither.
    /// </summary>
    private static string RestartStatedSentence(bool timedStated, bool walStated) => (timedStated, walStated) switch
    {
        (true, true) => " The timed count (which a restart does not move) and the WAL figures are still stated.",
        (true, false) => " The timed count (which a restart does not move) is still stated.",
        (false, true) => " The WAL figures are still stated.",
        _ => string.Empty,
    };

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_write_stats"), Description("Gets PostgreSQL checkpoint and WAL activity for the window ending at as_of, as ONE row, not a series. checkpoints_requested is the signal (not Aurora, see checkpoint_note): a high share means max_wal_size filled early. buffers_backend/buffers_backend_fsync are NULL on PostgreSQL 17+ (see get_pg_io_stats), not unmeasured. wal_* columns are NULL on Aurora and below PG 14; get_pg_top_queries has per-statement WAL. A restart inside the window nulls checkpoints_requested, its percent, checkpoint times and buffers_written_checkpoint. restarts: restarts, promotions. crashes: survived ones. <<GUIDE>> Gets PostgreSQL checkpoint and WAL write activity across the window: how many checkpoints were timed versus REQUESTED, how long they spent writing and syncing, how many buffers were written by checkpoints, by the background writer and by backends themselves, and the WAL record, full-page-image and byte totals. Requested checkpoints are the signal to look for - a timed checkpoint is the scheduled one, while a requested checkpoint means WAL filled max_wal_size before the interval elapsed, so a high requested share means checkpoints are being forced by write volume. On Aurora the checkpointer counters tick on a clock and carry no buffers, so the reply adds checkpoint_note after the checkpoint figures and no checkpoint figure is a write signal there. buffers_backend counts writes a query had to do itself because no clean buffer was available, which is backpressure landing on user queries - PostgreSQL 17 removed that column from pg_stat_bgwriter, so it is null on 17 and later and the note says so. wal_fpi counts full-page images, which is why write volume spikes immediately after each checkpoint. restartpoints_timed, restartpoints_requested and restartpoints_done count a standby's restart points, its equivalent of a checkpoint: null below PostgreSQL 17, 0 on a primary. checkpoints_done and slru_written_checkpoint are null below PostgreSQL 18, and slru_written_checkpoint also across a restart. The wal_* columns are NULL on Aurora and on a server below PostgreSQL 14, neither of which has pg_stat_wal, and wal_availability says which. restarts lists up to 20 restarts and promotions, newest first (restarts_returned); read restarts_truncated before counting them. It lists each restart the window holds (found from the postmaster start time every sample carries, so any PostgreSQL target has it) and each standby promotion, told apart by kind (restart or promotion). A restart has detected_at (the first sample after it), postmaster_start_time, previous_postmaster_start_time and cause, which is read from the server log lifecycle lines in that gap (signal 9 is the Linux out-of-memory killer, not properly shut down is crash recovery, a shutdown request is an asked-for stop) and is null when the log is off or not English, never a claim of a clean restart. A promotion does not move the start time, so it is found from two stored values every sample carries: the timeline id (pg_control_checkpoint, stored only when the login can execute it, otherwise null) and pg_is_in_recovery. A promotion is a sample whose recovery state went from true to false on the same postmaster as the sample before it (source stored_samples). A timeline change alone is not one, because a following standby, a re-point or a rewind also moves it. detected_at is the first sample after it, last_sample_before the one before. new_timeline_id is the first different id seen at or after detected_at: null until a checkpoint moves it, or when it is not stored. previous_timeline_id is the id before (null when not stored). in_recovery_before and in_recovery_after the two states. That needs no readable log and works with any lc_messages. The server log only adds the cause: promote_requested_at is the 'received promote request' line and completed_at the 'archive recovery complete' or 'ready to accept connections' line after it, null when none was logged. A promotion the stored samples cannot show (a window edge, or samples stored before the upgrade) is still listed from the log lines alone (source server_log, English text only). A promotion is listed, never alerted: Instance Restarted fires on restarts only. A restart inside the window leaves checkpoints_requested, pct_checkpoints_requested, checkpoint_write_time_ms, checkpoint_sync_time_ms and buffers_written_checkpoint null, with postmaster_restarted true: PostgreSQL counts a shutdown checkpoint as requested and keeps the count across the restart, and that checkpoint's own write and sync work lands in the same counters, so across one those figures cannot be told from the workload's (postmaster_start_time says when the server last started, so a window after it can be chosen). crashes (up to 20, crashes_truncated) lists crashes the postmaster survived, which move no start time, so they are not restarts, leave postmaster_restarted false and are never alerted: a signal-kill log line outside a restart's gap, followed by a ready or not properly shut down line (crashed_at, recovered_at, null until seen, cause). A non-English lc_messages lists none.")]
    public static async Task<string> GetPgWriteStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        try
        {
            var requestedStart = windowEnd.AddHours(-hours_back);
            var row = await DarlingPgWriteStatsReader.GetPgWriteStatsAsync(
                postgres, resolved.ServerId, requestedStart, windowEnd, cancellationToken);

            if (row is null)
            {
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_write_stats", cancellationToken)
                    ?? McpHelpers.Status(
                        "empty",
                        $"No checkpoint or WAL activity recorded for {resolved.DisplayName} "
                        + $"{McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. These are differenced across snapshots, so a single "
                        + "collection has nothing to difference against and the window fills on the "
                        + "second one.",
                        /* #4966: the window keys ride on an empty answer under hints, from the coverage probe; not_collected (above) stays bare. */
                        (await DarlingMcpWindowNotice.ReadAsync(
                            () => DarlingMcpWindowNotice.Probe(postgres, WriteStatsTable, resolved.ServerName, requestedStart, windowEnd, cancellationToken),
                            requestedStart, windowEnd, WriteStatsTable, emptyAnswer: true, logger: logger, cancellationToken: cancellationToken)).AsHints()), cancellationToken, requestedStart);
            }

            /* #4966: ONE row whose every figure is a first-to-last difference, so the span it covers IS the row's own first sample
               (window_start) to its last. The keys are derived from that span, with no coverage probe: a first sample more than the
               slack after the asked start reads as a cut window, as the desktop viewer's banner reads it. The keys can also mean a gap in
               collection across the window's start, not only a short history. */
            var notice = DarlingMcpWindowNotice.Build(
                row.WindowStartUtc, requestedStart, WriteStatsTable, "The figures cover only effective_start to window_end.");

            var timed = row.CheckpointsTimed ?? 0;
            var requested = row.CheckpointsRequested ?? 0;

            /* Both registry facts in ONE read, because this payload has two kinds of structurally
               absent column and neither is distinguishable from an unmeasured one without asking.

               VERSION (#2653): 17 removed buffers_backend / buffers_backend_fsync from
               pg_stat_bgwriter with no successor there, so the collector writes NULL and the fact
               lives in pg_stat_io.

               FLAVOUR (#3156): Aurora does not implement pg_stat_wal at all - pg_stat_get_wal()
               raises 0A000 there - so every wal_* column is NULL on an Aurora target.

               Two reads would let one axis be answered from this server's row and the other from a
               stale copy, which is the hazard PostgresTargetFactsSql is a single statement for. Same
               discipline on both axes: a registry making no claim produces no claim here. */
            /* #12098: the restarts the window's consecutive samples hold, each with the cause the lifecycle log lines in its gap give. Read
               from rows already stored (postmaster_start_time on every sample), so a stock server and Aurora get the same list. A promotion
               moves no start time, so it comes from the same log lines, and is read whether or not the window saw a restart. */
            var restartRows = row.PostmasterRestartedDuringWindow
                /* Every restart, not only the listed page: each gap keeps its signal lines out of crashes (#12707). */
                ? await DarlingPgWriteStatsReader.GetPgRestartsAsync(postgres, resolved.ServerId, requestedStart, windowEnd, int.MaxValue, cancellationToken)
                : new List<DarlingPgWriteStatsReader.PgRestartRow>();
            var causeLines = await DarlingPgWriteStatsReader.GetPgRestartCauseLinesAsync(postgres, resolved.ServerId, requestedStart, windowEnd, cancellationToken);
            /* #12106: the promotions the stored samples hold (the recovery state going true to false between two samples of one postmaster), which need no
               readable log. The log's promotion lines give the cause: one inside a stored promotion's gap is merged into it, and one with no stored promotion (a
               sample written before V377, or a window edge) still lists as before. */
            var storedPromotions = await DarlingPgWriteStatsReader.GetPgStoredPromotionsAsync(postgres, resolved.ServerId, requestedStart, windowEnd, MaxRestartsListed + 1, cancellationToken);
            var logPromotions = DarlingPgWriteStatsReader.Promotions(causeLines);
            var promotionEntries = MergePromotionEntries(storedPromotions, logPromotions);

            var listed = restartRows.Take(MaxRestartsListed + 1).Select(r => (At: r.TimeUtc, Entry: (object)new
            {
                kind = "restart",
                detected_at = r.TimeUtc,
                postmaster_start_time = r.NewStartUtc,
                previous_postmaster_start_time = r.PreviousStartUtc,
                last_sample_before = r.PreviousSampleUtc,
                cause = DarlingPgWriteStatsReader.RestartCause(
                    causeLines.Where(l => l.OccurredAtUtc >= r.PreviousSampleUtc && l.OccurredAtUtc <= r.TimeUtc).Select(l => l.Message)),
            }))
            .Concat(promotionEntries);
            /* The restart read fetched one past the cap, so this page is cut only when the window held more entries than it lists, and the reply says so:
               a crash loop of 48 restarts in a day must not read as 20. */
            var (restarts, restartsTruncated) = McpHelpers.BoundPage(
                listed.OrderByDescending(x => x.At).Select(x => x.Entry).ToList(), MaxRestartsListed);

            /* #12707: a crash the postmaster survives moves no start time, so it has its own list, from the same log lines. */
            var (crashes, crashesTruncated) = McpHelpers.BoundPage(
                DarlingPgWriteStatsReader.SurvivedCrashes(causeLines, restartRows)
                    .OrderByDescending(c => c.CrashedUtc)
                    .Select(c => new { crashed_at = c.CrashedUtc, recovered_at = c.RecoveredUtc, cause = c.Cause })
                    .ToList(),
                MaxRestartsListed);

            var (postgresMajor, engineKind) = await DarlingEngineCapability.PostgresTargetFactsAsync(
                postgres, resolved.ServerId, cancellationToken);
            var backendCountersRemoved = postgresMajor >= BuffersBackendRemovedInMajor;
            var walAbsentOnAurora = MonitoredEngineKind.IsAurora(engineKind);
            /* #12416: the note's WAL claims follow the row's WAL values, so a registry major that lags an upgrade never contradicts figures the row carries. */
            var walCarried = row.WalRecords is not null || row.WalBytes is not null;
            var walAbsentBelowView = PgWriteStatsText.WalAbsentBelowView(postgresMajor, walCarried);
            /* #12451: a checkpointer reset inside the window blanks checkpoints_timed, so the restart sentence states the timed count only when the row carries it. */
            var timedCarried = row.CheckpointsTimed is not null;

            /* #12136: the SLRU caches, from rows already stored. Three answers that are not interchangeable: below PostgreSQL 13 the view does not exist (not collected on this
               major), a server with no rows in the window has had no sample yet, and a cache under the block floor is too quiet to judge, which is not the same as healthy. */
            var slruNotCollected = postgresMajor > 0 && postgresMajor < PgSlruStatsCollector.FirstMajor;
            var slruRows = slruNotCollected
                ? new List<DarlingPgWriteStatsReader.PgSlruRow>()
                : await DarlingPgWriteStatsReader.GetPgSlruAsync(postgres, resolved.ServerId, requestedStart, windowEnd, cancellationToken);
            /* #12302: a cache stored only when a counter moves has no row in a quiet window, so the run log says whether the collector looked: a window it looked at whole (a run near its end, no interval left out, no reset) where nothing moved is no_change, not no_sample_yet. */
            var slruRan = !slruNotCollected
                && await DarlingPgWriteStatsReader.GetPgSlruCollectorRanAsync(postgres, resolved.ServerId, requestedStart, windowEnd, cancellationToken);
            var slruStatus = slruNotCollected ? "not_collected" : DarlingPgWriteStatsReader.SlruStatus(slruRows, slruRan);
            var slruList = slruRows.Select(s => new
            {
                name = s.Name,
                blocks_hit = s.BlksHit,
                blocks_read = s.BlksRead,
                read_pct = s.ReadPct is { } p ? Math.Round(p, 2) : (double?)null,
                meets_block_floor = s.BlksHit + s.BlksRead >= PgTargetScorer.SlruMinimumBlocks,
                blocks_zeroed = s.BlksZeroed,
                blocks_written = s.BlksWritten,
                flushes = s.Flushes,
                old_segment_removals = s.Truncates,
                samples = s.Samples,
                counter_reset = s.ResetDuringWindow,
                /* #12302: an interval with no logged run is left out of the figures. samples counts the rows inside the window (#12327), so a cache with only a base reads 0 and has_base true. */
                interval_left_out = s.LeftOut,
                has_base = s.HasBase,
            }).ToList();
            var slruLeftOut = slruRows.Any(s => s.LeftOut);
            /* #12327: a no_change window is observed from the latest first row of a cache with no base, so the reply names that time. */
            var slruObservedFrom = slruStatus == "no_change" ? DarlingPgWriteStatsReader.SlruObservedFrom(slruRows) : null;


            var payload = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                window_start = row.WindowStartUtc,
                window_end = row.WindowEndUtc,
                checkpoints_timed = row.CheckpointsTimed,
                checkpoints_requested = row.CheckpointsRequested,
                /* The whole reason both numbers are here. Null rather than 0 when there were no
                   checkpoints at all — 0% requested would claim a healthy result from no evidence — and null when
                   the requested count itself is (a restart inside the window, #3955): a share computed from the
                   timed count alone would read as 0% requested, a clean result from no evidence again. */
                pct_checkpoints_requested = row.CheckpointsRequested is not null && timed + requested > 0
                    ? Math.Round((double)requested / (timed + requested) * 100, 1)
                    : (double?)null,
                checkpoint_write_time_ms = row.CheckpointWriteTimeMs,
                checkpoint_sync_time_ms = row.CheckpointSyncTimeMs,
                buffers_written_checkpoint = row.BuffersWrittenCheckpoint,
                checkpoints_done = row.CheckpointsDone,
                slru_written_checkpoint = row.SlruWritten,
                restartpoints_timed = row.RestartpointsTimed,
                restartpoints_requested = row.RestartpointsRequested,
                restartpoints_done = row.RestartpointsDone,
                buffers_clean = row.BuffersClean,
                /* Backpressure landing on user queries: a backend writing its own buffer is a query
                   paying for the write because no clean buffer was free. */
                buffers_backend = row.BuffersBackend,
                buffers_backend_fsync = row.BuffersBackendFsync,
                /* Named only when the registry actually carries a major that removed them: absent from the
                   payload otherwise, so a server whose version is unknown gets no claim rather than a
                   guessed one. */
                buffers_backend_availability = backendCountersRemoved
                    ? $"not_collected: removed from pg_stat_bgwriter in PostgreSQL 17 (this server runs {postgresMajor}); the fact now lives in pg_stat_io, read by get_pg_io_stats"
                    : null,
                buffers_alloc = row.BuffersAlloc,
                maxwritten_clean = row.MaxwrittenClean,
                wal_records = row.WalRecords,
                wal_fpi = row.WalFpi,
                wal_bytes = row.WalBytes,
                wal_buffers_full = row.WalBuffersFull,
                wal_write_time_ms = row.WalWriteTimeMs,
                wal_sync_time_ms = row.WalSyncTimeMs,
                /* The flavour sibling of buffers_backend_availability, named for the same reason: without
                   it a permanently absent column and an idle server both render as NULL. Absent from the
                   payload unless the registry says Aurora, or a major below 14 with no WAL values in the row (#12416), so a target whose
                   kind and major are unknown gets no claim rather than a guessed one. */
                wal_availability = walAbsentOnAurora
                    ? "not_collected: Aurora does not implement pg_stat_wal, so the CLUSTER-WIDE WAL "
                      + "volume and timing are not available on this server - pg_stat_get_wal() raises "
                      + "0A000 there. Per-statement WAL volume is collected from pg_stat_statements and "
                      + "read by get_pg_top_queries, and the background-writer counters beside these are "
                      + "collected, while checkpoint_note says what the checkpoint figures mean."
                    : walAbsentBelowView
                        ? "not_collected: " + PgWriteStatsText.WalBelowViewReason(postgresMajor)
                        : null,
                counter_reset = row.ResetDuringWindow,
                slru_status = slruStatus,
                slru_observed_from = slruObservedFrom,
                slru_note = slruNotCollected
                    ? $"not_collected: pg_stat_slru exists from PostgreSQL 13 (this server runs {postgresMajor}), so no SLRU cache counters are collected here."
                    : slruStatus == "no_change"
                        ? (slruObservedFrom is null
                            ? "no_change: the collector looked at pg_stat_slru in this window, every interval of it was observed and no counter moved, so every cache reads 0 and the figures are not missing. A cache with no stored row is unchanged, not unmeasured."
                            : "no_change: the collector looked at pg_stat_slru in this window and no counter moved from slru_observed_from to its end, so every cache reads 0 for that part. A listed cache with no base has no stored row before its own first row, the latest of which is slru_observed_from, so its figures before that row are missing.")
                        : slruStatus == "no_sample_yet"
                            ? "no_sample_yet: the slru list is empty, or no successful collector run lies near the window's end and no cache has two samples to difference, so a listed sample is not known to be current. The collector runs every 5 minutes."
                            : "Per SLRU cache over the window: read_pct is blocks_read over hit plus read. A cache with meets_block_floor false saw too few block accesses to judge, which is not the same as healthy. High Subtrans (named subtransaction from PostgreSQL 17) means subtransaction overflow (SAVEPOINT, EXCEPTION blocks), high MultiXactOffset or MultiXactMember (multixact_offset and multixact_member from 17) means many sessions locking the same rows."
                              + (slruLeftOut ? " An interval with no logged run is left out of the figures, so a movement in it is not shown." : ""),
                /* #12302: Aurora keeps almost nothing in pg_stat_slru, so its own field says what a quiet cache means there without turning slru_status into a claim the rows do not make. Null on a stock server. */
                slru_engine_note = walAbsentOnAurora
                    ? "Aurora keeps almost nothing in pg_stat_slru, so a cache under meets_block_floor here is the engine and not a quiet hour. Subtransaction (Subtrans, subtransaction) and MultiXact (MultiXactOffset, MultiXactMember, multixact_offset, multixact_member) pressure on Aurora shows in the wait reads, get_pg_wait_stats and get_pg_wait_sampling, as SubtransSLRU and MultiXact waits."
                    : null,
                slru = slruList,
                /* #3955: a restart inside the window, found from consecutive rows' postmaster start times; it is
                   why checkpoints_requested, the checkpoint write and sync time and the checkpoint buffer counts are
                   null. postmaster_start_time is the window's last sample's. */
                postmaster_restarted = row.PostmasterRestartedDuringWindow,
                postmaster_start_time = row.PostmasterStartTimeUtc,
                restarts,
                restarts_returned = restarts.Count,
                restarts_truncated = restartsTruncated,
                crashes,
                crashes_truncated = crashesTruncated,
                /* #12148: an Aurora target's checkpoint counters are no write-pressure signal (checkpoint_note says so), so its note does not read them as one. */
                note = (walAbsentOnAurora
                         ? string.Empty
                         : "Requested checkpoints mean max_wal_size filled before the scheduled interval, so a "
                           + "high requested share means write volume is forcing them. ")
                     + (!walAbsentOnAurora && (row.RestartpointsTimed > 0 || row.RestartpointsRequested > 0)
                         ? "This server was a standby in this window. A standby makes restart points and not checkpoints, so the restartpoints figures count "
                           + "its work, and the checkpoint times and buffers include it. "
                         : string.Empty)
                     + (backendCountersRemoved
                         ? "buffers_backend and buffers_backend_fsync are NULL because PostgreSQL 17 removed "
                           + "them from pg_stat_bgwriter, not because nothing was measured: the question they "
                           + "answered - whether backends are writing their own buffers - is answered on this "
                           + "server by pg_stat_io, which get_pg_io_stats reads."
                         : "buffers_backend is a write a QUERY had to perform itself for want of a clean "
                           + "buffer.")
                     + (walAbsentOnAurora
                         ? " The wal_* columns are NULL because Aurora does not implement pg_stat_wal, not "
                           + "because no WAL was written: Aurora replaced the WAL layer with its own "
                           + "distributed storage. The cluster-wide total is unavailable here, but "
                           + "per-statement WAL volume is collected and get_pg_top_queries reads it, so "
                           + "which statement is generating WAL is still answerable. The "
                           + "background-writer figures above are collected, and checkpoint_note says what the checkpoint figures mean."
                         : walAbsentBelowView
                             ? " The wal_* columns are NULL because " + PgWriteStatsText.WalBelowViewClause(postgresMajor) + ", "
                               + "not because no WAL was written. wal_availability says so."
                             : walCarried && row.WalFpi is not null
                                 ? " wal_fpi counts full-page images, which is why WAL volume spikes just after "
                                   + "each checkpoint."
                                 : string.Empty)
                     + (row.ResetDuringWindow
                         ? " At least one statistics family was RESET inside this window, so its figures are NULL rather than "
                           + "differenced across the reset. The figures this row carries cover the whole window."
                         : string.Empty)
                     + (row.PostmasterRestartedDuringWindow
                         ? " PostgreSQL RESTARTED inside this window"
                           + (row.PostmasterStartTimeUtc is { } started
                               ? " (its postmaster started at "
                                 + started.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + " UTC)"
                               : string.Empty)
                           + (walAbsentOnAurora
                               /* #12169: an Aurora target's checkpoint figures are no write signal, so its note neither explains the shutdown checkpoint nor sends the reader to a later window to see them. */
                               ? ". Across the restart, checkpoints_requested, pct_checkpoints_requested, checkpoint_write_time_ms, "
                                 + "checkpoint_sync_time_ms, buffers_written_checkpoint and slru_written_checkpoint are null, because a checkpoint figure is not stated across a restart."
                                 + RestartStatedSentence(timedCarried, walStated: false)
                               : ". A shutdown checkpoint is counted as REQUESTED and the count survives the restart, and "
                                 + "its own write and sync phases and the buffers it flushed land in the same counters, where "
                                 + "nothing can separate them from the workload's checkpoints. So checkpoints_requested, "
                                 + "pct_checkpoints_requested, checkpoint_write_time_ms, checkpoint_sync_time_ms, "
                                 + "buffers_written_checkpoint and slru_written_checkpoint are null rather than figures that would read "
                                 + "the restart as write pressure. Set hours_back (or as_of) so the window starts after that "
                                 + "restart to see them."
                                 + RestartStatedSentence(timedCarried, walCarried))
                         : string.Empty),
            }, McpHelpers.JsonOptions);

            return walAbsentOnAurora ? WithCheckpointNote(payload) : payload;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_write_stats", ex);
        }
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_server_config"), Description("Gets the PostgreSQL server's configuration from pg_settings: value, default, source, restart-or-reload need. LATEST IS A TIME: the newest stored snapshot, not a window or the live server; captured_at is when it was taken. Differing settings list FIRST, then file-pinned defaults; include_defaults adds the rest. pending_restart=true means the file and server disagree, with no other symptom. Bounded by limit (truncated says if more existed); non_default_count is the snapshot's, not the page's. database_overrides (present only if any exist) is what sessions actually run with. <<GUIDE>> Gets the PostgreSQL server's configuration from pg_settings - what each parameter is set to, whether it differs from the compiled-in default, where the value came from (configuration file, command line, ALTER SYSTEM, per-database or per-role), and whether changing it needs a restart or only a reload. Settings whose value differs from the default are listed FIRST, because a server has several hundred parameters and only the ones somebody changed are an answer. Next come settings written into a configuration file at exactly their default value (initdb does this for max_connections, for example): is_default is true for them and source says where they were set, so a setting somebody pinned on purpose stays visible without counting as a difference. default_value is shown in the same base as value, so the octal settings (log_file_mode, unix_socket_permissions, data_directory_mode) compare directly. Reports pending_restart loudly: that means postgresql.conf was edited and reloaded but the running server is still using the old value, so the file and the server disagree with no symptom until the next restart. Where pg_file_settings is read, true can also mean the file holds a value PostgreSQL rejected, which would stop the next start; the server log names the rejected setting. Session-scoped rows are excluded - pg_settings is a per-connection view and its client-source rows describe the monitoring connection, not the server. LATEST IS A TIME: this is the newest stored snapshot, not a window and not the live server - captured_at is the instant it was taken. The collector runs hourly, so a value here is 'as of' that stamp: a setting changed since (ALTER SYSTEM, a reload, a parameter-group edit) is not reflected until the next collection, and on a server whose collector has stalled the stamp is the only thing that says how stale the answer is. Compare captured_at against get_collection_log before trusting a value in an incident. THE PAGE IS BOUNDED BY limit: settings_returned is how many rows you got, truncated says the population you asked for (the non-default settings, or every setting when include_defaults is true) held more, and the rows are the chosen ones first. COUNTS ARE OF THE SNAPSHOT, NOT OF THE PAGE: non_default_count is how many settings in the whole snapshot differ from their default, computed in the same statement as the rows before the cap, so it is the same number at any limit; non_default_returned is how many of those are on this page, and the gap between the two is what the cap left out. PER-DATABASE AND PER-ROLE OVERRIDES ARE A SEPARATE SECTION: the settings list is the SERVER's configuration, and database_overrides - present only when the cluster has any - carries the values one database or one role was given with ALTER DATABASE/ROLE SET, which are what sessions there actually run with rather than the server-wide value beside them. A setting marked pending_restart is kept in the non-default view whatever its source, because it is the row that says the file and the server disagree. offset skips that many settings (a page start). The page is also held to the 32,768-byte response budget, whole settings only: budget_truncated = true says settings were left off the end for the budget (truncated is then true as well), budget_note says how many of how many fit, and next_offset is the offset that reads on. base_backup_seen, present when a pg_disk_usage snapshot is stored, says when a base backup was last seen: the newest .backup history file in pg_wal, a lower bound and information only (no finding, no score). none_seen is not \"no backup\" (WAL cleanup removes the file, standby or snapshot backups and pgBackRest, Barman or WAL-G leave none), precondition means the login cannot list pg_wal and the message names the grant, and not_collected_yet means the stored snapshot predates the read. tls_certificate is on every page: the certificate the server last presented to the collector (subject, issuer, not_before, not_after, days_left, thumbprint, seen_at), with expiry more_than_30_days, within_30_days, within_7_days, expired or not_yet_valid (the start date is ahead, so clients that verify it fail until then). Its status is ok, stale (seen more than two days ago), not_collected (the connection does not use TLS) or unavailable (not recorded yet). A server whose connection verifies the certificate (SSL Mode VerifyCA, VerifyFull, or a Root Certificate) is probed once a day with a separate TLS handshake that sends no credentials. A renewed certificate takes effect after pg_ctl reload or SELECT pg_reload_conf().")]
    public static Task<string> GetPgServerConfig(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Maximum settings to return. Default 100. This is what bounds the page - read truncated to know whether the population held more; non_default_count stays the whole snapshot's whatever this is set to.")] int limit = 100,
        [Description("When true, include settings still at their default. Default false: differing or file-pinned settings, plus any pending_restart row. See the tool's reading guide.")] bool include_defaults = false,
        [Description("Settings to skip before the page (a page start). Default 0; use next_offset when truncated is true.")] int offset = 0,
        CancellationToken cancellationToken = default) =>
        GetPgServerConfig(postgres, server_name, limit, include_defaults, offset, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>The furthest page start get_pg_server_config and get_pg_session_states accept (#8568).</summary>
    internal const int MaxPageOffset = 10_000;

    /// <summary>
    /// get_pg_server_config under an explicit <paramref name="responseByteBudget"/> (#8568): the MCP tool ends its page at the last setting that fits
    /// <see cref="McpResponseBudget.DefaultBytes"/>, the web <c>/api/read</c> mirror passes null and keeps its page.
    /// </summary>
    internal static async Task<string> GetPgServerConfig(
        NpgsqlDataSource postgres, string? server_name, int limit, bool include_defaults, int offset, int? responseByteBudget,
        CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var limitError = McpHelpers.ValidateTop(limit);
        if (limitError != null) return limitError;
        if (offset < 0 || offset > MaxPageOffset)
        {
            return McpHelpers.Refusal("offset", $"Invalid offset value '{offset}'. Must be 0-{MaxPageOffset}.");
        }

        try
        {
            /* #3653 (the #3541 A3 residue on this tool): the caller's limit + 1 as the fetch, the extra row as
               the OBSERVED truncation signal, and the include_defaults filter inside the statement so the cap
               cuts the population the caller asked for. The first shape fetched exactly `limit` rows of the
               whole snapshot, filtered the defaults out in C#, and published `rows.Count >= limit` as
               truncated: a snapshot of exactly `limit` non-session rows read as truncated, and the default
               view read as truncated on nearly every call because a server has several hundred parameters. */
            var page = await DarlingPgServerConfigReader.GetCurrentConfigPageAsync(
                postgres, resolved.ServerId, offset + limit + 1, include_defaults, cancellationToken);

            if (page.Rows.Count == 0)
            {
                /* Empty on the default view can mean two things: no snapshot, or a snapshot in which nothing
                   is set and nothing is pending. SnapshotNonDefaultCount cannot tell them apart (it rides on
                   rows that did not come back), so the capability read decides as it always has. */
                var configMinutes = await DarlingCollectorCadence.MinutesAsync(postgres, "pg_server_config", resolved.ServerId, 60, cancellationToken);
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, DateTime.UtcNow, await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_server_config", cancellationToken)
                    ?? McpHelpers.Status(
                        "empty",
                        $"No configuration snapshot has been collected for {resolved.DisplayName} yet. "
                        + $"This collector runs {CollectorCadenceText.Every(configMinutes)}, so a server registered in the last {CollectorCadenceText.Span(configMinutes)} has not "
                        + "reached its first collection."), cancellationToken);
            }

            /* #8568: the page starts at offset. The snapshot's first row stamps the answer, so a page past the last
               setting still says when the snapshot was taken. */
            var capturedAt = page.Rows[0].CollectionTimeUtc;
            var afterOffset = page.Rows.Skip(offset).ToList();
            var truncated = afterOffset.Count > limit;
            var pageRows = truncated ? afterOffset.Take(limit).ToList() : afterOffset;

            /* #3691 (V138): the per-database and per-role overrides, from the same newest snapshot as the
               rows above (both statements anchor on MAX(collection_time) for this server, so they agree
               without an instant threaded between them). A second read on a tool path, not the alert path,
               behind the table's (server_id, collection_time) index on a snapshot of a few hundred rows.

               UNCAPPED, deliberately, where the settings list is paged: pg_db_role_setting holds one row per
               scope that has ever been given a setting, which on a real cluster is a handful and on the
               measured population is zero - and a truncated override list is worse than none, because the
               question it answers is "is my value overridden anywhere" and a cap turns a No into a maybe. */
            var overrides = await DarlingPgServerConfigReader.GetOverridesAsync(postgres, resolved.ServerId, cancellationToken);

            /* #4251: attached like database_overrides below, from the collector's own cached verdict (no
               store read - PgFileSettingsCapability is process-wide and this Darling process is the same one
               that ran the collector). TryGetCachedVerdict returns false with fileSettingsReadable/
               fileSettingsIsWindows unset for a target never checked (collector has not run yet, or is SQL
               Server), which correctly shows no caveat rather than a false one - "readable" is not claimed,
               only "known unreadable" is. #4251 round-1 review, H1(a): also gated on Windows - the grants
               this caveat asks for fix nothing on a non-Windows target, where pending_restart is already
               correct off pg_settings alone, so an unreadable verdict there is not worth a caveat. */
            var fileSettingsUnreadable =
                PgFileSettingsCapability.TryGetCachedVerdict(
                    resolved.DisplayName, out var fileSettingsReadable, out var fileSettingsIsWindows)
                && fileSettingsIsWindows
                && !fileSettingsReadable;

            /* #12190: when a base backup was last seen, from the newest pg_disk_usage snapshot of the last day. Information only, never a finding. NULL (the key is absent)
               when no snapshot is stored, as on an Aurora target or before the first disk-usage run, so a page without one is unchanged. */
            var baseBackup = PgBaseBackupSeenSection.Node(await PgBaseBackupSeenSection.ReadNewestRowAsync(postgres, resolved.ServerId, cancellationToken));

            /* #8568: the answer for the first `kept` settings of the page. Under a response budget that is as many whole
               settings as fit it, and the page's counts are those of the settings the answer lists. Its `truncated` is
               the page's: true when the snapshot held more settings than the answer lists, whether the limit or the
               budget ended it. */
            var tlsCertificate = await PgTlsCertificateBlock.ReadAsync(postgres, resolved.ServerId, DateTime.UtcNow, cancellationToken);

            string Reply(int kept, bool truncated)
            {
                var rows = pageRows.Take(kept).ToList();
                var budgetCut = kept < pageRows.Count;
                var pendingRestart = rows.Where(r => r.PendingRestart).Select(r => r.Name).ToList();
                var configPage = new
                {
                    server = resolved.DisplayName,
                    status = "server_config",
                    /* #3653 (from #3541 A10): the snapshot's own clock, read off the row statement — every row of
                       this call carries the same collection_time because the reader pins the newest one — so the
                       answer says when it was true. No age_seconds and no as_of: this read takes no window to
                       anchor against (the Stamped dialect, declared by [ReadsLatestSnapshot] on this tool). */
                    captured_at = McpHelpers.FormatUtcInstant(capturedAt),
                    /* Three counts, each with its denominator in its name (#3653). settings_returned is the page.
                       non_default_count is the SNAPSHOT's: computed on the reader's statement above the LIMIT, so
                       it is the same figure at limit = 5 and at limit = 500 — the old `rows.Count(!IsDefault)`
                       counted the rows fetched and, at a limit below the number of chosen settings, reported the
                       limit as a fact about the server. non_default_returned is how many of the snapshot's
                       chosen settings are on THIS page; when it equals non_default_count every chosen setting is
                       here, whatever truncated says about the rest of the population. */
                    settings_returned = rows.Count,
                    non_default_count = page.SnapshotNonDefaultCount,
                    non_default_returned = rows.Count(r => !r.IsDefault),
                    truncated,
                    offset,
                    next_offset = truncated ? offset + rows.Count : (int?)null,
                    budget_truncated = budgetCut,
                    budget_note = budgetCut
                        ? McpResponseBudget.PageCutNote(pageRows.Count, rows.Count, "non-default settings first", "settings",
                            $"Call again with offset {offset + rows.Count} for the next page.")
                        : null,
                    pending_restart_count = pendingRestart.Count,
                    pending_restart_settings = pendingRestart.Count > 0 ? pendingRestart : null,
                    note = pendingRestart.Count > 0
                        ? "One or more settings are marked PENDING RESTART: the configuration file has been "
                          + "changed and reloaded, but the running server is still using the previous value. "
                          + "The file and the server disagree until the next restart, at which point the "
                          + "behaviour changes with no deployment to explain it."
                        : "Non-default settings first. 'source' says where the value came from; 'context' says "
                          + "what changing it would take - postmaster needs a restart, sighup a reload, user "
                          + "nothing. Session-scoped rows are excluded: pg_settings is a per-connection view "
                          + "and those describe the monitoring connection rather than the server.",
                    settings = rows.Select(r => new
                    {
                        name = r.Name,
                        setting = r.Setting,
                        unit = r.Unit,
                        /* The compiled-in default, so a reader can see what was moved away FROM without
                           needing a table of defaults that would rot at every major. */
                        default_value = r.BootValue,
                        is_default = r.IsDefault,
                        source = r.Source,
                        context = r.Context,
                        requires_restart_to_change = string.Equals(r.Context, "postmaster", StringComparison.Ordinal),
                        pending_restart = r.PendingRestart,
                        category = r.Category,
                        description = r.ShortDescription,
                    }),
                };

                /* #3691 (V138): the overrides section is ATTACHED, never a property. McpHelpers.JsonOptions writes
                   nulls, so `database_overrides = overrides.Count > 0 ? … : null` would put "database_overrides": null
                   on every page of every cluster with no overrides — and on every pre-V138 snapshot, where the truth is
                   that the collector was not reading the catalog yet. Absent means "nothing to say"; a caller that
                   sees no key reads the description, not the value. The live pin holds the whole page string
                   byte-identical with and without overrides planted (PgServerConfigOverrideLivePostgresTests).

                   Why this is not folded into the settings list: an override is keyed by SCOPE plus name while a
                   server setting is keyed by name, so two rows called work_mem on one page would need a column read
                   to tell which one a session actually gets — and every count above (settings_returned,
                   non_default_count, non_default_returned) is a count of the server-wide population, which is what
                   those names have always promised. The overrides sit beside them, not among them. */
                var node = JsonSerializer.SerializeToNode(configPage, McpHelpers.JsonOptions)?.AsObject()
                    ?? throw new InvalidOperationException("the server-config page did not serialize to a JSON object");

                if (overrides.Count > 0)
                {
                    node["database_overrides"] = JsonSerializer.SerializeToNode(overrides.Select(o => new
                    {
                        /* NULL means "not scoped to one": a database with no role is ALTER DATABASE ... SET, a role with no
                           database is ALTER ROLE ... SET (that role in every database), and both is ALTER ROLE ... IN
                           DATABASE ... SET. Neither-NULL cannot appear here — that is a server-wide row, and the read
                           excludes it. */
                        database_name = o.DatabaseName,
                        role_name = o.RoleName,
                        name = o.Name,
                        setting = o.Setting,
                    }).ToList(), McpHelpers.JsonOptions);
                    node["database_overrides_note"] = DatabaseOverridesNote;
                }

                if (baseBackup is not null)
                {
                    node["base_backup_seen"] = JsonSerializer.SerializeToNode(baseBackup, McpHelpers.JsonOptions);
                }

                /* #4251: ATTACHED like database_overrides_note just above, and for the same reason — present only
                   when it applies, so every other snapshot's JSON is untouched. */
                if (fileSettingsUnreadable)
                {
                    node["pending_restart_caveat"] = PgFileSettingsCapability.UnreadableCaveat;
                }

                /* #12189: the TLS certificate the target last presented, attached on every page (status says when there is none and why). */
                node["tls_certificate"] = JsonSerializer.SerializeToNode(tlsCertificate, McpHelpers.JsonOptions);
                return node.ToJsonString(McpHelpers.JsonOptions);
            }

            return responseByteBudget is int budget
                ? McpResponseBudget.FitPrefix(pageRows.Count, kept => Reply(kept, truncated || kept < pageRows.Count), budget).Json
                : Reply(pageRows.Count, truncated);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_server_config", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_server_config_changes"), Description("Gets PostgreSQL configuration parameters whose value CHANGED in the window ending at as_of, newest first, old and new value side by side. Nothing else can reconstruct this after the fact. A setting appearing for the FIRST time (an upgrade, a new extension) is NOT reported as a change. Session-scoped rows are excluded. Per-database/per-role overrides (ALTER DATABASE/ROLE SET) interleave by changed_at with change_kind: changed, set (old_value null) or reset (new_value null); one already present when first read is not reported as set. Platform-resized rows carry resized_by_platform. <<GUIDE>> Gets PostgreSQL configuration parameters whose value CHANGED during the window, newest first, with the old and new value side by side. This is the read that answers 'this got slow sometime last month, what changed' - and nothing else in the stack can reconstruct it after the fact, because a configuration history that was not recorded cannot be recovered from the server. A setting appearing for the first time is deliberately NOT reported as a change: the first snapshot after an upgrade, or after an extension is loaded, would otherwise manufacture hundreds of changes nobody made. Session-scoped rows are excluded, so a monitoring reconnect does not read as a configuration change. PER-DATABASE AND PER-ROLE OVERRIDES (ALTER DATABASE/ROLE SET) are reported too, interleaved with the server-wide rows by changed_at: such a row carries database_name and/or role_name (only the ones it is scoped to) and change_kind - changed, set (old_value null: the override appeared) or reset (new_value null: it was removed) - while a server-wide row carries neither, and overrides already present when the collector first read them are not reported as set. PLATFORM-RESIZED ROWS: on a serverless PostgreSQL target the platform resizes shared_buffers with the allocated capacity, so the value moves with no restart and no edit. A server-wide row for a postmaster-context setting that moved while the server stayed up (the newest pg_write_stats start time before the previous snapshot and before this one are both known and equal) on an Aurora PostgreSQL target is kept and carries resized_by_platform true, and one resized_by_platform_note is attached to the page. Such a row is not a configuration change anyone made. Any other row, including every row where a start time is unknown, is reported without the field.")]
    public static async Task<string> GetPgServerConfigChanges(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 168 (one week).")] int hours_back = 168,
        [Description("Maximum changes to return. Default 100.")] int limit = 100,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        var limitError = McpHelpers.ValidateTop(limit);
        if (limitError != null) return limitError;

        try
        {
            /* #3653 (the #3541 A3 class): limit + 1 as the fetch, the extra row as the observed truncation
               signal, so a week with exactly `limit` changes is not reported as holding more. */
            var fetched = await DarlingPgServerConfigReader.GetConfigChangesAsync(
                postgres, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, limit + 1, cancellationToken);

            if (fetched.Count == 0)
            {
                var bare = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_server_config", cancellationToken);
                if (bare is not null)
                {
                    return bare;
                }

                /* #4966: where the store's coverage of the window starts, probed on the web's own source for this read (WebDataStartNote).
                   Rows are windowed on the probe's time column over [start, now]. A data answer over 90 minutes or less starts no probe;
                   a failed probe costs the notice, never the rows. */
                var emptyStart = windowEnd.AddHours(-hours_back);
                var emptyNotice = await DarlingMcpWindowNotice.ReadForToolAsync(
                    postgres, "get_pg_server_config_changes", resolved.ServerName, emptyStart, windowEnd, emptyAnswer: true, logger, cancellationToken);

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, McpHelpers.Status(
                        "empty",
                        emptyNotice.QuietUnlessCut(
                            factual: $"No configuration parameter changed value on {resolved.DisplayName} "
                                + $"{McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                            coveredClaim: ". That is a real finding rather than missing data - this "
                                + "read compares consecutive snapshots, so an unchanged server produces no rows."),
                        emptyNotice.AsHints()), cancellationToken, emptyStart);
            }

            var truncated = fetched.Count > limit;
            var rows = truncated ? fetched.Take(limit).ToList() : fetched;

            /* #4966: the window floor, always COVERAGE. Coverage is the web's source for this read (WebDataStartNote): a snapshot in the
               window proves the store held the server from that snapshot on, and one before the window is not counted. Changes are
               snapshot diffs stamped at the snapshot's collection_time, not backfilled events, so the plain coverage rule applies
               whether or not the row cap cut the page. The cap is reported by truncated, never by the notice. */
            var windowStart = windowEnd.AddHours(-hours_back);
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_server_config_changes", resolved.ServerName, windowStart, windowEnd, emptyAnswer: false, logger, cancellationToken);
            var changesMinutes = await DarlingCollectorCadence.MinutesAsync(postgres, "pg_server_config", resolved.ServerId, 60, cancellationToken);

            /* #3937: the rows are typed `object` so one list can carry two shapes. A server-wide row is the SAME
               anonymous shape it always was, and System.Text.Json serializes an object-typed element by its
               runtime type, so its bytes do not move. An override row is built as a JsonObject because
               McpHelpers.JsonOptions writes nulls: a shared shape with database_name / role_name / change_kind
               would put `"database_name": null` on every server-wide row, and an override scoped to one role
               would say `"database_name": null` where the truth is "every database". So a scoped row names only
               the scope it has, plus change_kind, and omits unit / context / description, which the
               pg_db_role_setting catalog does not hold (read them off the server-wide row for the same name, as
               get_pg_server_config's database_overrides_note says). old_value and new_value stay on it even
               when NULL, because there NULL is the answer: set had nothing before, reset has nothing after. */
            var page = new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                status = "config_changes",
                change_count = rows.Count,
                truncated,
                note = "changed_at is the time of the snapshot that FIRST reported the new value, so the "
                     + $"change happened at some point in the {CollectorCadenceText.Span(changesMinutes)} before it - this collector runs {CollectorCadenceText.Every(changesMinutes)}. "
                     + "A setting appearing for the first time is not reported here.",
                changes = rows.Select(r => r.DatabaseName is null && r.RoleName is null
                    ? (r.PlatformResized
                        ? PlatformResizedChange(r)
                        : (object)new
                        {
                            changed_at = McpHelpers.FormatUtcInstant(r.ChangedAtUtc),
                            name = r.Name,
                            old_value = r.OldValue,
                            new_value = r.NewValue,
                            unit = r.Unit,
                            source = r.Source,
                            context = r.Context,
                            description = r.ShortDescription,
                        })
                    : ScopedChange(r)),
            };

            /* The override note is ATTACHED, like get_pg_server_config's database_overrides, so a page with no
               override row - every page on a cluster with none, and every page before V138 - is byte-identical
               to what this tool returned before #3937. */
            var anyScoped = rows.Any(r => r.DatabaseName is not null || r.RoleName is not null);
            var anyResized = rows.Any(r => r.PlatformResized);
            if (!anyScoped && !anyResized)
            {
                var plain = JsonSerializer.Serialize(page, McpHelpers.JsonOptions);
                return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(plain) : plain;
            }

            var node = JsonSerializer.SerializeToNode(page, McpHelpers.JsonOptions)?.AsObject()
                ?? throw new InvalidOperationException("the config-changes page did not serialize to a JSON object");
            /* #9500: attached like scoped_changes_note, only on a page that holds a flagged row. */
            if (anyResized)
            {
                node["resized_by_platform_note"] = PlatformResizedNote;
            }

            if (!anyScoped)
            {
                var resizedOnly = node.ToJsonString(McpHelpers.JsonOptions);
                return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(resizedOnly) : resizedOnly;
            }

            node["scoped_changes_note"] = "Rows carrying database_name and/or role_name are per-database or per-role "
                + "overrides (ALTER DATABASE/ROLE SET), interleaved with the server-wide rows by changed_at. "
                + "change_kind says what happened between two consecutive snapshots of the server: changed (the "
                + "override's value moved), set (it appeared - old_value is null) or reset (it was removed - "
                + "new_value is null). An override already present on the first snapshot after the collector "
                + "began reading overrides is not reported as set: nobody set it then, the collector started "
                + "seeing it. An override row has no unit, context or description; read those off the "
                + "server-wide setting of the same name.";
            var scoped = node.ToJsonString(McpHelpers.JsonOptions);
            return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(scoped) : scoped;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_server_config_changes", ex);
        }
    }

    /// <summary>The note attached to a config-changes page that holds a platform-resized row (#9500).</summary>
    internal const string PlatformResizedNote = "Rows with resized_by_platform true are settings the platform resized with "
        + "capacity, with no restart. On a serverless PostgreSQL target a postmaster-context setting such as shared_buffers "
        + "follows the allocated capacity, and the server's start time was the same before the previous snapshot and after "
        + "this change. They are not configuration edits, and Change Watch does not report them.";

    /// <summary>
    /// A server-wide row the platform resized (#9500): the same fields in the same order as an ordinary server-wide
    /// row, then <c>resized_by_platform</c>. An ordinary row is untouched, so every other page keeps its bytes.
    /// </summary>
    private static JsonObject PlatformResizedChange(DarlingPgServerConfigReader.PgConfigChangeRow r) => new()
    {
        ["changed_at"] = McpHelpers.FormatUtcInstant(r.ChangedAtUtc),
        ["name"] = r.Name,
        ["old_value"] = r.OldValue,
        ["new_value"] = r.NewValue,
        ["unit"] = r.Unit,
        ["source"] = r.Source,
        ["context"] = r.Context,
        ["description"] = r.ShortDescription,
        ["resized_by_platform"] = true,
    };

    /// <summary>
    /// One override change as the payload renders it (#3937): the scope names it HAS and none it does not, then
    /// change_kind, then the value pair. Property order follows the server-wide row's where the two share names.
    /// </summary>
    private static JsonObject ScopedChange(DarlingPgServerConfigReader.PgConfigChangeRow r)
    {
        var o = new JsonObject
        {
            ["changed_at"] = McpHelpers.FormatUtcInstant(r.ChangedAtUtc),
            ["name"] = r.Name,
        };
        if (r.DatabaseName is not null)
        {
            o["database_name"] = r.DatabaseName;
        }

        if (r.RoleName is not null)
        {
            o["role_name"] = r.RoleName;
        }

        o["change_kind"] = r.ChangeKind;
        o["old_value"] = r.OldValue;
        o["new_value"] = r.NewValue;
        o["source"] = r.Source;
        return o;
    }

}
