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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP surface for the per-database <c>pg_stat_database</c> counters, from the <c>pg_database_stats</c> collector (#2539): temp-file spills,
/// buffer-cache hit ratio, deadlocks and the commit/rollback split.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgDatabaseTools
{
    /// <summary>
    /// What a temp-file figure means. File count against bytes point at different fixes: many small files is a slightly low <c>work_mem</c>, a handful
    /// of enormous ones is usually a plan or index problem.
    /// </summary>
    internal static string SpillFinding(long tempFiles, long tempBytes)
    {
        if (tempFiles <= 0)
        {
            return "No temp files written in this window - every sort, hash and materialization fit inside "
                 + "work_mem. This is the all-clear for the spill question.";
        }

        var averageBytes = tempBytes / tempFiles;
        var scale = averageBytes >= 256L * 1024 * 1024
            ? "A handful of very large spill files. work_mem is unlikely to be the whole answer at this "
            + "size: something is sorting or hashing far more data than it should, so look for a missing "
            + "index, a bad row estimate, or a plan that materializes an intermediate it does not need."
            : averageBytes >= 8L * 1024 * 1024
                ? "Mid-sized spill files. This is the shape a work_mem increase usually does fix - but raise "
                + "it per session or per role rather than globally, because work_mem is charged PER SORT OR "
                + "HASH NODE per query, and a global bump multiplies across every concurrent connection."
                : "Many small spill files. work_mem is a little under what the plan needs, so a modest "
                + "increase often removes them entirely - and small files are also the cheapest to leave "
                + "alone if the queries are meeting their deadline.";

        return "This database wrote temp files, which means work_mem could not hold a sort, hash or "
             + "materialization and PostgreSQL pushed it to disk. That is the single most common reason a "
             + "query is slow for a reason invisible in its plan shape. " + scale
             + " pg_stat_database is database-scoped and cannot name the QUERY: on an Amazon Aurora target, "
             + "get_pg_top_queries carries per-statement temp_blks_written (in 8 kB blocks) and is where the "
             + "attribution comes from; on stock PostgreSQL this counter is the only temp-file evidence "
             + "available at all.";
    }

    /// <summary>
    /// The cache hit ratio. <c>blks_read</c> is "not found in shared_buffers", not "read from disk" (the OS page cache and Aurora's storage cache sit
    /// underneath), so a low ratio bounds the problem rather than measuring it.
    /// </summary>
    internal static string CacheHitFinding(double? hitPct)
    {
        if (hitPct is not { } pct)
        {
            return "No block accesses in this window, so there is no hit ratio to report - not a ratio of "
                 + "zero.";
        }

        var verdict = pct >= 99
            ? "At or above the conventional 99% target: shared_buffers is absorbing effectively all of this "
            + "database's block accesses."
            : pct >= 95
                ? "Below the conventional 99% target but not alarming on its own. Worth pairing with "
                + "get_pg_io_stats, which splits the misses by CONTEXT - a ratio dragged down by bulkread "
                + "(sequential scans deliberately using a small ring buffer) will not improve with more "
                + "memory, and one dragged down by the normal context might."
                : "Well below the conventional 99% target. Before adding memory, check get_pg_io_stats for "
                + "which context the misses are in and get_pg_autovacuum_health for table bloat, because "
                + "scanning bloated heaps produces exactly this signature and more shared_buffers only "
                + "caches the bloat.";

        return $"{pct.ToString("0.##", CultureInfo.InvariantCulture)}% of block accesses were served from "
             + "shared_buffers. " + verdict
             + " Read this as an upper bound on the problem rather than a disk-I/O measurement: blks_read "
             + "means 'not in shared_buffers', and the OS page cache - or, on Aurora, the storage layer's "
             + "own cache - may still have served it without touching a disk.";
    }

    /// <summary>
    /// The commit/rollback split. The RATIO is the finding, because a busy database legitimately rolls back more than a quiet one.
    /// </summary>
    internal static string RollbackFinding(long commits, long rollbacks)
    {
        var total = commits + rollbacks;
        if (total <= 0)
        {
            return "No transactions completed in this window.";
        }

        var pct = (double)rollbacks / total * 100;

        var verdict = pct >= 10
            ? "A rollback storm. At this share something is failing systematically rather than "
            + "occasionally - a deploy that broke a constraint, a deadlock victim loop, a client timing out "
            + "mid-transaction and abandoning it."
            : pct >= 2
                ? "Higher than a healthy application usually runs. Worth finding out whether it is one code "
                + "path or a general rise."
                : "A normal share for a healthy application.";

        return $"{pct.ToString("0.##", CultureInfo.InvariantCulture)}% of completed transactions rolled "
             + $"back ({rollbacks:N0} of {total:N0}). " + verdict
             + " PostgreSQL counts an ERROR-aborted transaction as a rollback, so this includes constraint "
             + "violations and statement timeouts, not only explicit ROLLBACK statements.";
    }

    /// <summary>
    /// Whether the cause of a null <c>checksum_failures</c> belongs to the whole server (#12433), by what the registry says about the target: Aurora reads
    /// NULL by design, a server older than PostgreSQL 12 has no column, and a target whose engine or major the registry does not give gets no engine
    /// claim. That cause is written once at the top level, not on every row.
    /// </summary>
    internal static bool ChecksumCauseIsServerWide(int? postgresMajor, string? engineKind) =>
        MonitoredEngineKind.IsAurora(engineKind) || postgresMajor is null or < 12 || !MonitoredEngineKind.IsPostgres(engineKind);

    /// <summary>
    /// Why <c>checksum_failures</c> is null (#12411). A server-wide cause (<see cref="ChecksumCauseIsServerWide"/>) comes first. On known PostgreSQL 12 or
    /// later the database's own samples decide: <paramref name="windowHadSamples"/> false (fewer than two filled samples) is a thin window, a newest
    /// filled sample whose count is still NULL (<paramref name="newestChecksumIsNull"/>) is most likely data checksums off (a capture made while the
    /// collector did not know a 12 or later major reads the same), and a newest sample that carries a count means the window mixes such captures with
    /// later ones (#12433). <paramref name="checksumSamples"/> is how many of
    /// the window's filled samples carried a count: below two, there was no difference to take, and two or more means those samples were never consecutive.
    /// </summary>
    internal static string ChecksumNullFinding(int? postgresMajor, string? engineKind, bool windowHadSamples, bool newestChecksumIsNull = true, int checksumSamples = 0)
    {
        if (MonitoredEngineKind.IsAurora(engineKind))
        {
            return "checksum_failures is null on Amazon Aurora PostgreSQL: pg_stat_database reports NULL because its storage layer owns page integrity "
                 + "and data_checksums is platform-managed. Null is not zero, and no checksum failure was observed or ruled out here.";
        }

        if (postgresMajor is < 12)
        {
            return "checksum_failures is null because this server is older than PostgreSQL 12, which has no checksum_failures column. "
                 + "Null is not zero.";
        }

        if (postgresMajor is null || !MonitoredEngineKind.IsPostgres(engineKind))
        {
            return "checksum_failures was not collected for this target, and the registry does not say which engine and PostgreSQL version it runs, "
                 + "so the cause is not known. Null is not zero.";
        }

        if (!windowHadSamples)
        {
            return "checksum_failures is null because the window held fewer than two samples that carried the counter. Null is not zero.";
        }

        return newestChecksumIsNull
            ? "checksum_failures is null most likely because data checksums are off on this cluster (check the data_checksums setting): "
              + "pg_stat_database reports NULL then, and the other counters in this window were sampled. The newest filled capture may predate the "
              + "collector knowing a PostgreSQL 12 or later major, including a capture from before an upgrade from 11, and reads the same. Null is not zero."
            : "checksum_failures is null because the window mixes samples that carry no checksum count (captured while the collector did not know a "
              + "PostgreSQL 12 or later major, including before an upgrade from 11, or while data checksums were off) with a newest sample that has one, and "
              + (checksumSamples < 2
                  ? "fewer than two samples carried the counter. Null is not zero."
                  : "no two consecutive samples both carried the counter. Null is not zero.");
    }

    /// <summary>
    /// The finding for a collected count (#12411): zero is the all-clear, and a positive count names the count and the database.
    /// </summary>
    internal static string ChecksumCountFinding(long failures, string database) => failures <= 0
        ? "0 checksum failures in this window: no page this database read failed its checksum. This is the all-clear for the page corruption question."
        : $"CHECKSUM FAILURES: {failures.ToString(CultureInfo.InvariantCulture)} in database {database} in this window, pages read whose checksum did not match. "
          + "That is storage or memory corruption evidence, not a tuning signal.";

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_database_stats"), Description("Gets per-database PostgreSQL pg_stat_database counters, differenced over the window ending at as_of (default 24h): temp-file spills, cache_hit_pct (an upper bound, not disk I/O), deadlocks (0 is a real all-clear), commit/rollback, peak_numbackends (a LEVEL, never differenced or summed), tup_*, session, conflict and parallel_workers_* counters (null if unsampled). limit bounds databases[] only; total_* and cache_hit_pct always cover the whole window. A statistics reset makes totals a lower bound. Empty is a real all-clear once 2+ snapshots exist; fewer is unavailable, not quiet. <<GUIDE>> Gets the per-database PostgreSQL counters from pg_stat_database, differenced across the requested window - four separate questions one cheap cluster-wide view answers. (1) TEMP FILE SPILLS: temp_files / temp_bytes are work that did not fit in work_mem and went to disk, which is the most common reason a PostgreSQL query is slow for a reason its plan shape does not show; on stock PostgreSQL this is the only temp-file evidence available anywhere, and on Aurora get_pg_top_queries carries the per-statement attribution. (2) CACHE HIT RATIO: blks_hit versus blks_read, conventionally targeted above 99% - reported as an upper bound rather than a disk measurement, because a miss here may still be served by the OS page cache or by Aurora's storage layer. (3) DEADLOCKS: a server-recorded count, so a zero really is an all-clear for the window rather than 'none was sampled'. (4) COMMIT vs ROLLBACK: the ratio a rollback storm shows up in. (6) ACCESS AND SESSIONS: tup_returned / tup_fetched are rows scanned versus rows sent, tup_inserted / tup_updated / tup_deleted the write mix, conflicts the standby query cancellations, checksum_failures corrupt pages read (any is serious; null is not zero. In checksum_finding a collected 0 reads as 0 checksum failures in this window and a positive count names the count and the database. A null counter names its cause. A cause for the whole server is written once at the top level in checksum_server_finding, with checksum_finding null on the rows it covers: Amazon Aurora (the column reads NULL there because storage owns page integrity and data_checksums is platform-managed), a server older than PostgreSQL 12 (no such column), or a target whose engine or version the registry does not give (cause unknown). A cause of one database is its checksum_finding: a window with fewer than two samples that carried the counter, most likely data checksums off on the cluster (on known PostgreSQL 12 or later the newest filled sample is still null, though it may predate the collector knowing a 12 or later major, including just after an upgrade from 11; initdb --data-checksums or pg_checksums --enable on a stopped cluster turns them on), or a window that mixes samples that carry no count (captured while the collector did not know a 12 or later major, including before an upgrade from 11, or while data checksums were off) with a newest sample that has one). On PostgreSQL 14 and later session_time_ms, active_time_ms and idle_in_transaction_time_ms (idle_in_transaction_pct of session time) show where connected time goes, and sessions, sessions_abandoned, sessions_fatal and sessions_killed show how clients leave. The collector keeps these on one capture in 15 minutes, so a figure is the newest such sample less the oldest in the window, clamped per interval on a reset. A window with fewer than two such samples reads as not enough samples (null), and so does a server older than 14 for the session group, which is not zero. parallel_workers_to_launch and parallel_workers_launched (PostgreSQL 18 and later, kept on the same captures) are the workers queries were planned to start and the workers that started: a launched count well below the planned one means max_parallel_workers or max_worker_processes is exhausted (the PG_PARALLEL_WORKER_STARVATION fact grades it), and a server older than 18 reads null, never zero. (5) CONNECTED BACKENDS: peak_numbackends is the window's peak of pg_stat_database.numbackends for the database - a LEVEL sampled every minute, never differenced, null on rows an older collector wrote; the per-database peaks land at different instants and are deliberately not summed, so for 'how full is max_connections' read the PG_CONNECTION_SATURATION fact (get_analysis_facts source=pg_sessions), which sums at one instant. Every counter figure is a windowed difference clamped per interval, and a statistics RESET is reported explicitly (stats_reset_count, counter_rewind_count) rather than being allowed to surface as a negative rate or a spike. Per-database rows, plus PostgreSQL's own shared-relations row. Works on every PostgreSQL major and on a standby, where sorts spill exactly the way they do on a writer. THE PAGE IS BOUNDED BY limit AND THE TOTALS ARE NOT: databases[] holds the databases_returned biggest spillers, truncated says the window held more, and total_temp_files / total_temp_bytes / total_deadlocks and cache_hit_pct are the WHOLE window's figures across every database that moved (database_count of them), computed in the same statement as the rows - so raising limit changes the rows and never the totals. The page's own sums travel as returned_temp_files / returned_temp_bytes / returned_deadlocks and cache_hit_pct_of_returned; the gap between them and the totals is what the cap left out.")]
    public static async Task<string> GetPgDatabaseStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description("Maximum databases to return, most temp bytes first. Default 20. Bounds databases[] only; read truncated to know whether more exist; totals stay of the whole window regardless.")] int limit = 20,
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
            /* #3653 (after #3541 A7): the caller's limit + 1 as the fetch, the extra row as the observed
               truncation signal - and the window's totals ride on the same statement, so the figures below
               have a scope the cap cannot shrink. */
            var page = await DarlingPgDatabaseReader.GetPgDatabaseStatsPageAsync(
                postgres, resolved.ServerId, start, end, limit + 1, cancellationToken);

            if (page.Rows.Count == 0)
            {
                return await EmptyAsync(postgres, resolved.ServerId, resolved.ServerName, resolved.DisplayName, hours_back, start, end, logger, cancellationToken);
            }

            /* #4966: decided after the empty branch, whose not-collected answer carries no notice. */
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_database_stats", resolved.ServerName, start, end, emptyAnswer: false, logger, cancellationToken);
            /* #12053: the V367 counters, a second small statement so the page above is unchanged. */
            var counters = await DarlingPgDatabaseReader.GetPgDatabaseCountersAsync(
                postgres, resolved.ServerId, start, end, cancellationToken);
            var (postgresMajor, engineKind) = await DarlingEngineCapability.PostgresTargetFactsAsync(postgres, resolved.ServerId, cancellationToken);
            return BuildDatabaseStatsJson(resolved.DisplayName, hours_back, page, limit, notice, counters, postgresMajor, engineKind);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_database_stats", ex);
        }
    }

    /// <summary>
    /// The response body, split out so the wire shape can be asserted without a live store.
    /// <para>The totals are the window's, not the page's (#3653): <paramref name="page"/> brings them off the same statement as its rows, and the page's own
    /// sums travel as <c>returned_*</c>.</para>
    /// <para><c>truncated</c> is observed off the <c>limit + 1</c> fetch, not inferred from <c>Count &gt;= limit</c> (#3594, #3679).
    /// <paramref name="page"/> holds up to <c>limit + 1</c> rows and the extra one is cut before the projection.</para>
    /// </summary>
    internal static string BuildDatabaseStatsJson(
        string serverName, int hoursBack, DarlingPgDatabaseReader.PgDatabasePage page, int limit,
        McpWindowNotice? windowNotice = null,
        IReadOnlyList<DarlingPgDatabaseReader.PgDatabaseCounterRow>? counters = null,
        int? postgresMajor = null, string? engineKind = null)
    {
        var notice = windowNotice ?? McpWindowNotice.Unavailable;
        /* Keyed by (IsShared, name): the shared-relations row has a NULL name, which a Dictionary cannot hold, and a database
           may legally be named "(shared relations)", so the label alone would collide with it (#12059 review). */
        var counterByName = (counters ?? []).ToDictionary(c => (c.DatabaseName is null, c.DatabaseName ?? string.Empty));
        var truncated = page.Rows.Count > limit;
        var rows = truncated ? page.Rows.Take(limit).ToList() : page.Rows;

        var windowAccesses = page.WindowTotalBlksHit + page.WindowTotalBlksRead;
        var returnedTempFiles = rows.Sum(r => r.TempFiles);
        var returnedTempBytes = rows.Sum(r => r.TempBytes);
        var returnedDeadlocks = rows.Sum(r => r.Deadlocks);
        var returnedHits = rows.Sum(r => r.BlksHit);
        var returnedReads = rows.Sum(r => r.BlksRead);
        var returnedAccesses = returnedHits + returnedReads;
        /* Off the WINDOW, not the page (#3653): a database reset off the page makes every total above a lower
           bound, and a flag summed over the rows returned would say no reset happened. */
        var resetsSeen = page.WindowResetCount;

        var serverWideChecksumCause = ChecksumCauseIsServerWide(postgresMajor, engineKind);

        var databases = rows.Select(r =>
        {
            var accesses = r.BlksHit + r.BlksRead;
            double? hitPct = accesses > 0 ? Math.Round((double)r.BlksHit / accesses * 100, 2) : null;
            var transactions = r.XactCommit + r.XactRollback;
            counterByName.TryGetValue((r.DatabaseName is null, r.DatabaseName ?? string.Empty), out var k);
            /* A ratio of nothing is absent, never zero: a pre-14 server or a pre-V367 window has no session time. */
            double? idleInTransactionPct = k?.SessionTimeMs is > 0 && k.IdleInTransactionTimeMs is { } idleMs
                ? Math.Round(idleMs / k.SessionTimeMs.Value * 100, 2)
                : null;

            return new
            {
                /* PostgreSQL's NULL name is a real value, not missing data, so it is LABELLED rather
                   than passed through as null - a null here reads as "the read could not tell", which
                   is the one thing it does not mean. */
                database = r.DatabaseName ?? DarlingPgDatabaseReader.SharedRelationsLabel,
                is_shared_relations = r.DatabaseName is null,
                temp_files = r.TempFiles,
                temp_bytes = r.TempBytes,
                avg_temp_file_bytes = r.TempFiles > 0 ? r.TempBytes / r.TempFiles : (long?)null,
                spill_finding = SpillFinding(r.TempFiles, r.TempBytes),
                blks_hit = r.BlksHit,
                blks_read = r.BlksRead,
                cache_hit_pct = hitPct,
                cache_finding = CacheHitFinding(hitPct),
                deadlocks = r.Deadlocks,
                xact_commit = r.XactCommit,
                xact_rollback = r.XactRollback,
                transactions,
                rollback_pct = transactions > 0
                    ? Math.Round((double)r.XactRollback / transactions * 100, 2)
                    : (double?)null,
                rollback_finding = RollbackFinding(r.XactCommit, r.XactRollback),
                /* The reset evidence, per database, because stats_reset is per database. Both counts
                   travel even when zero: their absence from the payload would be indistinguishable from
                   a reader that never looked. */
                stats_reset = r.StatsReset,
                stats_reset_count = r.StatsResetCount,
                counter_rewind_count = r.CounterRewindCount,
                counters_were_reset = r.StatsResetCount > 0 || r.CounterRewindCount > 0,
                reset_note = r.StatsResetCount > 0 || r.CounterRewindCount > 0
                    ? "This database's statistics were RESET during the window (pg_stat_reset, or a "
                    + "crash restart discarding them). The interval spanning the reset contributes zero "
                    + "rather than a negative figure, so every total above is a LOWER BOUND on the real "
                    + "activity - work done between the reset and the next collection is not counted."
                    : null,
                sample_count = r.SampleCount,
                first_sample_at = McpHelpers.FormatUtcInstant(r.FirstSampleAt),
                last_sample_at = McpHelpers.FormatUtcInstant(r.LastSampleAt),
                /* The one LEVEL in the row (V133 numbackends, read since the third between-waves batch of
                   #3691). Null travels as null: it means the column was not sampled in this window, which
                   is a different statement from zero connections, and coalescing it would make a pre-V133
                   history read as an idle database. */
                peak_numbackends = r.PeakNumbackends,
                /* #12053 (V367): the rest of pg_stat_database, windowed differences. Each is null, never zero, when
                   no sample in the window carried it: a row written before V367, or the session group on a server
                   older than 14. A reset in the window makes each a lower bound, like every figure above. */
                tup_returned = k?.TupReturned,
                tup_fetched = k?.TupFetched,
                tup_inserted = k?.TupInserted,
                tup_updated = k?.TupUpdated,
                tup_deleted = k?.TupDeleted,
                conflicts = k?.Conflicts,
                checksum_failures = k?.ChecksumFailures,
                /* #12411: a counted row carries its count's finding and a null row its own cause, so a null counter never reads as a gap in the read.
                   A cause for the whole server is the top-level checksum_server_finding, and the row's is null (#12433). */
                checksum_finding = k?.ChecksumFailures is { } checksumFailures
                    ? ChecksumCountFinding(checksumFailures, r.DatabaseName ?? DarlingPgDatabaseReader.SharedRelationsLabel)
                    : serverWideChecksumCause
                        ? null
                        : ChecksumNullFinding(postgresMajor, engineKind, k?.TupReturned is not null, k?.NewestChecksumIsNull ?? true, k?.ChecksumSamples ?? 0),
                session_time_ms = k?.SessionTimeMs is { } sessionTimeMs ? Math.Round(sessionTimeMs, 3) : (double?)null,
                active_time_ms = k?.ActiveTimeMs is { } activeTimeMs ? Math.Round(activeTimeMs, 3) : (double?)null,
                idle_in_transaction_time_ms = k?.IdleInTransactionTimeMs is { } idleInTransactionTimeMs ? Math.Round(idleInTransactionTimeMs, 3) : (double?)null,
                idle_in_transaction_pct = idleInTransactionPct,
                sessions = k?.Sessions,
                sessions_abandoned = k?.SessionsAbandoned,
                sessions_fatal = k?.SessionsFatal,
                sessions_killed = k?.SessionsKilled,
                /* #12134 (V386): the PostgreSQL 18 parallel worker counters, windowed differences like the group above. Null, never
                   zero, below 18 and when fewer than two filled samples are in the window. */
                parallel_workers_to_launch = k?.ParallelWorkersToLaunch,
                parallel_workers_launched = k?.ParallelWorkersLaunched,
            };
        })
        .ToList();

        /* The server-wide cause is said once, and only when a returned row has a null counter for it to explain (#12433). */
        var serverChecksumFinding = serverWideChecksumCause && databases.Any(d => d.checksum_failures is null)
            ? ChecksumNullFinding(postgresMajor, engineKind, windowHadSamples: true)
            : null;

        return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
        {
            server = serverName,
            hours_back = hoursBack,
            /* #4966: the window floor, right after hours_back. */
            effective_start = notice.EffectiveStart,
            window_truncated = notice.WindowTruncated,
            truncation_note = notice.TruncationNote,
            status = "database_activity",
            /* #3541 A3 dialect: the page described as a page. database_count is the WINDOW's - how many
               databases moved or were reset in it, COUNT(*) OVER () on the row statement - which is what
               a count beside window totals has to mean; databases_returned is the page's; truncated is
               observed off the limit + 1 fetch, never inferred from the cap. No time bounds: each row is
               one database differenced across the whole window, so there is no page reach to report. */
            database_count = page.WindowDatabaseCount,
            databases_returned = databases.Count,
            truncated,
            order = "temp_bytes_desc_then_blks_read_desc",
            /* The WINDOW's totals, across every database that moved - off the same statement as the
               rows, so raising limit changes databases[] and never these. NOT the sums of the rows; those
               are returned_* below. */
            total_temp_files = page.WindowTotalTempFiles,
            total_temp_bytes = page.WindowTotalTempBytes,
            total_deadlocks = page.WindowTotalDeadlocks,
            returned_temp_files = returnedTempFiles,
            returned_temp_bytes = returnedTempBytes,
            returned_deadlocks = returnedDeadlocks,
            /* The cluster-wide hit ratio, over the window's blocks. Null when nothing was accessed - a
               ratio of nothing is not a ratio of zero (#3642). */
            cache_hit_pct = windowAccesses > 0
                ? Math.Round((double)page.WindowTotalBlksHit / windowAccesses * 100, 2)
                : (double?)null,
            /* OF_RETURNED, and still spelled that way: this is the ratio over the rows the cap let through,
               which was the one honest figure this payload could offer before the window's blocks rode on
               the statement (#3613 named it as the house rule's other arm). Kept beside cache_hit_pct so
               the gap between the two is visible - a hot top-N under a cold long tail, or the reverse. */
            cache_hit_pct_of_returned = returnedAccesses > 0
                ? Math.Round((double)returnedHits / returnedAccesses * 100, 2)
                : (double?)null,
            /* Named at the top so a reader sees it before drawing a conclusion from any total below - and
               true of the window the totals cover, whether or not the reset database made the page. */
            statistics_were_reset_in_window = resetsSeen > 0,
            /* The page is ordered by spilled bytes, so its first row IS the window's biggest spiller
               whenever anything in the window spilled - which is the window total's question, not the
               page's. */
            top_spiller = page.WindowTotalTempBytes > 0 ? databases[0].database : null,
            note = (resetsSeen > 0
                ? "All figures are windowed differences, clamped per interval so a statistics reset "
                + "cannot produce a negative rate or a spike. At least one database's statistics WERE "
                + "reset in this window - see stats_reset_count / counter_rewind_count per database, and "
                + "raise limit if none of the databases returned shows one - so its totals, and every "
                + "total_* above, are lower bounds rather than exact counts."
                : "All figures are windowed differences, clamped per interval so a statistics reset "
                + "cannot produce a negative rate or a spike. No reset was detected in this window, so "
                + "the totals are complete for the samples collected.")
                + " TOTALS ARE OF THE WINDOW, NOT OF THE PAGE: total_temp_files / total_temp_bytes / "
                + "total_deadlocks and cache_hit_pct cover every database that moved in the window "
                + $"({page.WindowDatabaseCount}), computed in the same statement as the rows; returned_* "
                + "and cache_hit_pct_of_returned are the page's own figures."
                + (truncated
                    ? $" The row limit of {limit} was REACHED: databases[] holds the {limit} biggest "
                    + "spillers and the totals above still cover every database - raise limit to see the "
                    + "rest of the rows."
                    : string.Empty),
            checksum_server_finding = serverChecksumFinding,
            databases,
        }, McpHelpers.JsonOptions), notice);
    }

    /// <summary>
    /// Which KIND of nothing an empty result is. The engine question is asked first (#2532): "this database was quiet" is false for a SQL Server target.
    /// <para>The denominator is the stored data. A cumulative counter needs a SECOND sample before it can be differenced, so a single-sample window is
    /// not reported as quiet.</para>
    /// </summary>
    private static async Task<string> EmptyAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string displayName, int hoursBack, DateTime start, DateTime end,
        ILogger? logger, CancellationToken cancellationToken = default)
    {
        var gated = await DarlingEngineCapability.NotCollectedStatusAsync(
            postgres, serverId, displayName, "pg_database_stats", cancellationToken);
        if (gated != null)
        {
            return gated;
        }

        var (samplesInWindow, everCollected) = await DarlingPgDatabaseReader.GetCoverageAsync(
            postgres, serverId, start, end, cancellationToken);

        var hints = new
        {
            server = displayName,
            hours_back = hoursBack,
            samples_in_window = samplesInWindow >= 2 ? "2+" : samplesInWindow.ToString(CultureInfo.InvariantCulture),
            ever_collected = everCollected,
        };

        if (samplesInWindow >= 2)
        {
            /* #4966: the empty answer carries the window floor under hints; the unavailable ones below stay as they were. */
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_database_stats", serverName, start, end, emptyAnswer: true, logger, cancellationToken);
            return await DarlingServerOfflineNote.EmptyAsync(postgres, serverId, displayName, end, McpHelpers.Status(
                "empty",
                McpHelpers.QuietUnlessCut(
                    notice.WindowTruncated, notice.EffectiveStart,
                    factual: $"No database recorded transactions, block accesses, temp files or deadlocks for {displayName} "
                        + $"{McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}, and no statistics reset either. Collection DID run over "
                        + "this window - at least two snapshots exist to difference",
                    coveredClaim: " - so this is a genuine all-clear "
                        + "rather than missing data."),
                notice.IsUnavailable ? hints : new
                {
                    hints.server,
                    hints.hours_back,
                    hints.samples_in_window,
                    hints.ever_collected,
                    effective_start = notice.EffectiveStart,
                    window_truncated = notice.WindowTruncated,
                    truncation_note = notice.TruncationNote,
                }), cancellationToken, start);
        }

        if (samplesInWindow == 1)
        {
            return await DarlingServerOfflineNote.UnavailableAsync(
                postgres, serverId, displayName,
                $"Only ONE pg_stat_database snapshot exists for {displayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}, "
                + "so this is NOT a report of a quiet server. These are cumulative counters and a windowed "
                + "difference needs two snapshots before it produces anything at all. On a newly added "
                + "server this clears itself on the next collection cycle; otherwise widen hours_back.",
                hints, cancellationToken);
        }

        return await DarlingServerOfflineNote.UnavailableAsync(
            postgres, serverId, displayName,
            everCollected
                ? $"No pg_stat_database snapshots were collected for {displayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}"
                + ", so this is NOT an all-clear - the window says nothing either way. Collection HAS "
                + "run for this server outside the window, so this is a gap rather than a dead collector: "
                + "widen hours_back, or use get_collection_health to find where it stopped."
                : $"No pg_stat_database snapshots have EVER been collected for {displayName}, so there is "
                + "nothing to read and this is NOT a report of a quiet server. Check that collection is "
                + "running for this server and that it is enabled.",
            hints, cancellationToken);
    }
}
