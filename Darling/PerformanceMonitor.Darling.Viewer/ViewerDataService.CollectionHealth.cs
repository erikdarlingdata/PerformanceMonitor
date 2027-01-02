/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Collection Health tab's reads, on the <c>v_collection_log</c> passthrough view. The SQL ports between DuckDB and
/// Postgres. Only binding differs: window <see cref="DateTime"/>s go in as <c>DateTimeKind.Unspecified</c> (naive UTC),
/// and Postgres returns <c>bigint</c> counts and <c>numeric</c> AVG, read type-agnostically.
/// <para>The Health Summary keeps a fixed 7-day horizon for staleness banding. The Collection Log read bounds
/// <c>collection_time</c> both sides. Duration Trends has its own bucketed read
/// (<see cref="GetCollectorDurationTrendAsync"/>, #4966).</para>
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>
    /// Lite's 7-day per-collector health aggregate (<c>GetCollectionHealthAsync</c>): SKIPPED counts as healthy in the
    /// last-success MAX and PERMISSIONS is split out for NO_PERMISSIONS banding. $1 server_id, $2 window start (naive UTC).
    /// <para>last_error, last_note and latest_run_note are keyed lookups, not ranks (#4955): a LATERAL join reads the row
    /// through <c>idx_collection_log_watermark</c> (<c>CollectionHealthKeyedLookupParityTests</c>).</para>
    /// </summary>
    public const string CollectionHealthSql = $"""
        WITH health AS
        (
            SELECT
                collector_name,
                COUNT(*) AS total_runs,
                -- #2926: SUCCESS excludes an abandonment that predates #2803, so the Success column beside
                -- Abandoned cannot count the same run twice. Post-#2803 rows need no exclusion - ABANDONED
                -- is not SUCCESS - and an ordinary empty run stays counted, which is what the COALESCE in
                -- the shared predicate is for: NULL under this NOT would have dropped it.
                SUM(CASE WHEN status = 'SUCCESS'
                          AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql}
                         THEN 1 ELSE 0 END) AS success_count,
                SUM(CASE WHEN status = 'ERROR' THEN 1 ELSE 0 END) AS error_count,
                AVG(duration_ms) AS avg_duration_ms,
                -- SKIPPED counts as a healthy run (dedup / version-gated collectors no-op without being stale)
                MAX(CASE WHEN status IN ('SUCCESS', 'SKIPPED') THEN collection_time END) AS last_success_time,
                MAX(collection_time) AS last_run_time,
                -- The newest failure OUTRIGHT, text or not — "when did this last fail" means the run, not
                -- the message. It can only name a different row than last_error if a failure was written
                -- with no text.
                MAX(CASE WHEN status IN ('ERROR', 'PERMISSIONS', 'EXTENSION_MISSING') THEN collection_time END) AS last_error_time,
                -- #4955: the instant the last_error lookup below starts from — the newest failure that
                -- CARRIED text. It can be older than last_error_time when a later failure was written with
                -- none, and it is the class (a failing status AND a message), not the status alone, so a
                -- SUCCESS row's note at the same instant cannot be the row the lookup lands on.
                MAX(CASE WHEN status IN ('ERROR', 'PERMISSIONS', 'EXTENSION_MISSING')
                          AND error_message IS NOT NULL
                         THEN collection_time END) AS last_failure_text_time,
                SUM(CASE WHEN status = 'PERMISSIONS' THEN 1 ELSE 0 END) AS permission_denied_count,
                -- YIELDED = the 1s LOCK_TIMEOUT guard fired (#1805): deliberate, benign for collection,
                -- counted apart from errors because clustering here is a signal about the TARGET's lock
                -- contention rather than a monitoring fault.
                SUM(CASE WHEN status = 'YIELDED' THEN 1 ELSE 0 END) AS yield_count,
                -- #4955: the instant the last_note lookup below starts from — the newest SUCCESS run that
                -- CARRIED a note (see last_note).
                MAX(CASE WHEN status = 'SUCCESS' AND error_message IS NOT NULL THEN collection_time END) AS last_note_time,
                -- How many of the window's runs carried one. note_count = total_runs is the
                -- persistently-empty signal: EVERY run this week came back with nothing.
                COUNT(CASE WHEN status = 'SUCCESS' THEN error_message END) AS note_count,
                -- #1852: the one thing that makes a persistently-empty enumeration interesting — does this
                -- target actually HAVE user databases? Zero items on a server with none is legitimate and
                -- stays quiet; zero items on a server that HAS them is a login that cannot enter any, or a
                -- filter that swallowed everything. database_size_stats rather than database_config for
                -- three reasons: it runs on the scheduled loop (60 min) where database_config is on-load
                -- and can age past this window on a long-running service; it is indexed on
                -- (server_id, collection_time) where database_config has no index at all; and it reads
                -- sys.master_files, so it still sees databases the monitoring login cannot ENTER — exactly
                -- the case being diagnosed. database_id > 4 excludes the system databases, tempdb
                -- included: the size collector takes every ONLINE database, so a bare row check
                -- would be true on every server alive. A NULL database_id is an Azure sibling row
                -- (#2643/#3262): sys.resource_stats carries no id, and it bills only USER databases,
                -- so those rows are inventory too — without the IS NULL arm a master-connected Azure
                -- target with fifty user databases would read as having none.
                --
                -- The inventory window is the health read's OWN ($2) — no second parameter, and an
                -- inventory that aged out says nothing rather than something stale. Uncorrelated, so both
                -- engines evaluate it once per query (a Postgres InitPlan) instead of per row, and it
                -- needs no GROUP BY entry and no join. Feeds display text only, through the shared
                -- formatter; the banding never sees it.
                CASE
                    WHEN EXISTS
                         (
                             SELECT 1
                             FROM v_database_size_stats
                             WHERE server_id = $1
                             AND   collection_time >= $2
                             AND   (database_id > 4 OR database_id IS NULL)
                         )
                    THEN 1
                    ELSE 0
                END AS has_user_databases,
                -- #2804: runs the #2673 wall-clock budget abandoned. Appended last — this result set is
                -- read positionally by one shared mapper serving BOTH the per-server and fleet reads.
                --
                -- #2926: keyed on the ROW, not on the status alone. collection_log is append-only, so a
                -- window can still hold cycles written before #2803 gave abandonment its own status:
                -- status = 'SUCCESS' beside rows_collected = 0 and the budget note. Counted by status
                -- alone this read 0 for them, and the collector banded HEALTHY while losing cycles - a
                -- filter correct against current writes and silently wrong against older ones, failing in
                -- the reassuring direction. The pattern is one LIKE because the budget is INTERPOLATED and
                -- the shipped values differ (120 s for procedure_stats/query_stats/plan_correction, 600 s
                -- for query_store), so equality against one rendered sentence matches one collector.
                SUM(CASE WHEN {EnumeratedCollectorDriver.AbandonedRunPredicateSql}
                         THEN 1 ELSE 0 END) AS abandoned_count,
                -- #3240: runs skipped because a PostgreSQL extension the collector DECLARES is not installed
                -- — the EXTENSION_MISSING status the fault mapper split out of PERMISSIONS, counted apart so
                -- the banding stops calling an uninstalled optional extension NO_PERMISSIONS. APPENDED, never
                -- inserted: this result set is read positionally by one shared mapper.
                SUM(CASE WHEN status = 'EXTENSION_MISSING' THEN 1 ELSE 0 END) AS extension_missing_count,
                -- #3819: the two instants that, with last_run_time above, say whether this collector
                -- STOPPED producing rather than never having produced here. The same named skip carries
                -- opposite meanings on those two rows, and the band read both as the benign resting state.
                -- This grid bands through the SAME shared classifier as the service's reads, so it has to
                -- feed it the same inputs — left unselected they default to null, this COMPILES, and the
                -- grid would call a regressed collector HEALTHY while get_collection_health called it
                -- WARNING. That is #3240's lesson and #2804's before it. The FINDING that names the rows and
                -- the status is deliberately not carried here: this projection has no rows_stored to count
                -- and the grid has no column to render prose in, so the band is the whole of what this
                -- surface needs to agree about. APPENDED, read positionally by the one shared mapper.
                MAX(CASE WHEN status IS NULL
                          OR status NOT IN ({CollectorRuntimePrecondition.NamedSkipStatusSqlList})
                         THEN collection_time END) AS last_non_skip_time,
                MAX(CASE WHEN rows_collected > 0 THEN collection_time END) AS last_productive_time,
                -- #6828: the newest run that was NOT a zero-row SUCCESS, the fleet read's own aggregate, so this grid bands a
                -- collector that stopped storing rows the way the Overview card and get_collection_health do. APPENDED.
                MAX(CASE WHEN NOT (status = 'SUCCESS'
                                   AND COALESCE(rows_collected, 0) = 0
                                   AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql})
                         THEN collection_time END) AS last_zero_row_streak_break_time
            FROM v_collection_log
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   {CollectionCycleRow.NotCycleRowSql}
            GROUP BY collector_name
        )
        SELECT
            h.collector_name,
            h.total_runs,
            h.success_count,
            h.error_count,
            h.avg_duration_ms,
            h.last_success_time,
            h.last_run_time,
            -- #1855: the message from the NEWEST failing run, not MAX()'s lexicographically greatest
            -- one. The lookup is filtered to the failing class rather than to the instant alone, which is
            -- load-bearing rather than belt-and-braces: a run of ANY other class at the same instant (a
            -- SUCCESS row's note) must not surface here as a fake last error, and when no failing run in
            -- the window carried text the lookup finds nothing and this is NULL. error_message DESC only
            -- breaks an exact-timestamp tie, and breaks it identically here and in Lite's DuckDB twin,
            -- which binary-vs-locale collation would not.
            -- #3240: EXTENSION_MISSING is in the exemplar set because its stored sentence IS the remedy
            -- (it names the extension and the database) — without it an EXTENSION_MISSING band would sit
            -- beside a blank Last Error and the operator would have to open the run log to learn why.
            failed.error_message AS last_error,
            h.last_error_time,
            h.permission_denied_count,
            h.yield_count,
            -- #1837: the note a SUCCEEDING run can leave behind (an enumeration that yielded 0 items,
            -- items whose enumeration probe failed). Gated on SUCCESS specifically, rather than on
            -- every non-failure status: the runners attach a note only to the SUCCESS write, and the looser
            -- complement would drag SESSION_MISSING and CANCELLED messages into a column whose whole
            -- claim is that it is NOT an error. Display text only: no band, no count, no threshold
            -- reads it, and a legitimately empty target stays HEALTHY exactly as before. The NEWEST run
            -- that carried one (#1855): a later clean run no longer blanks a note the window still holds.
            -- MAX() was never wrong about WHICH rows to consider, only about which of them wins, and text
            -- does not sort like the number #1837's probe note carries: 12 item(s) sorts below 9 item(s).
            -- collection_time settles it; error_message DESC only breaks an exact-timestamp tie.
            noted.error_message AS last_note,
            h.note_count,
            h.has_user_databases,
            h.abandoned_count,
            h.extension_missing_count,
            h.last_non_skip_time,
            h.last_productive_time,
            -- #4748: the note the collector's NEWEST run left, which is not last_note above (that is the
            -- newest run that CARRIED a note, so a clean run after a partial-failure cycle still shows the
            -- older cycle's note there). The band reads only this one, because the loss an older note names
            -- is not the collector's current state. APPENDED, read positionally by the one shared mapper.
            CASE WHEN newest.status = 'SUCCESS' THEN newest.error_message END AS latest_run_note,
            -- #5646: how many of the NEWEST runs in a row succeeded, counted to 3 and no further. Newest first on
            -- the full timestamp, then log_id DESC (unique), the Darling service read's own statement.
            -- APPENDED, read positionally by the one shared mapper.
            COALESCE(recent.trailing_success_runs, 0) AS trailing_success_runs,
            -- #6828: see the aggregate. APPENDED, read positionally by the one shared mapper.
            h.last_zero_row_streak_break_time
        FROM health h
        -- #4955: the keyed lookups. Each reads ONE collector's rows through
        -- idx_collection_log_watermark (server_id, collector_name, collection_time DESC), at an instant the
        -- aggregate above already found, instead of ranking every run of the window to reach them. The
        -- window bound ($2) is repeated on each so a chunk older than the window is excluded at plan time.
        --
        -- The newest run: the rows at the window's newest instant, the greater status first (the order
        -- the rank this replaces broke an exact tie in, the way the Darling service read breaks it;
        -- PostgreSQL's DESC puts a NULL status first).
        LEFT JOIN LATERAL
        (
            SELECT n.status,
                   n.error_message
            FROM v_collection_log n
            WHERE n.server_id = $1
            AND   n.collector_name = h.collector_name
            AND   n.collection_time >= $2
            AND   n.collection_time = h.last_run_time
            ORDER BY n.status DESC
            LIMIT 1
        ) newest ON TRUE
        -- The newest failing run that carried text. No such run: no row, and last_error is NULL.
        LEFT JOIN LATERAL
        (
            SELECT f.error_message
            FROM v_collection_log f
            WHERE f.server_id = $1
            AND   f.collector_name = h.collector_name
            AND   f.collection_time >= $2
            AND   f.collection_time = h.last_failure_text_time
            AND   f.status IN ('ERROR', 'PERMISSIONS', 'EXTENSION_MISSING')
            AND   f.error_message IS NOT NULL
            ORDER BY f.error_message DESC
            LIMIT 1
        ) failed ON TRUE
        -- The newest SUCCESS run that carried a note.
        LEFT JOIN LATERAL
        (
            SELECT t.error_message
            FROM v_collection_log t
            WHERE t.server_id = $1
            AND   t.collector_name = h.collector_name
            AND   t.collection_time >= $2
            AND   t.collection_time = h.last_note_time
            AND   t.status = 'SUCCESS'
            AND   t.error_message IS NOT NULL
            ORDER BY t.error_message DESC
            LIMIT 1
        ) noted ON TRUE
        -- #5646: the newest three runs, newest first, then the highest log_id.
        LEFT JOIN LATERAL
        (
            SELECT {CollectorTrailingRuns.StreakFromFlagsSql} AS trailing_success_runs
            FROM
            (
                -- An ordered aggregate over the three rows, not a window function: the keyed lookups
                -- above rank nothing over the window.
                SELECT array_agg(x.ok ORDER BY x.collection_time DESC, x.log_id DESC) AS flags
                FROM
                (
                    SELECT {CollectorTrailingRuns.RunOkSql} AS ok,
                           v.collection_time,
                           v.log_id
                    FROM v_collection_log v
                    WHERE v.server_id = $1
                    AND   v.collector_name = h.collector_name
                    AND   v.collection_time >= $2
                    ORDER BY v.collection_time DESC, v.log_id DESC
                    LIMIT 3
                ) x
            ) r
        ) recent ON TRUE
        ORDER BY h.collector_name
        """;

    /// <summary>
    /// #3691 part a2: <c>collect.analysis_collection_caveats</c> (V141, part a1) — the data families the
    /// scheduled analysis pass could not read on this server, as of its most recent run. $1 server_id.
    /// </summary>
    public const string CollectionCaveatsSql = """
        SELECT family, reason, first_seen_utc, last_seen_utc
        FROM collect.analysis_collection_caveats
        WHERE server_id = $1
        ORDER BY family
        """;

    /// <summary>
    /// Reads <see cref="CollectionCaveatsSql"/> for one server, gated on the connect-time schema probe
    /// (<see cref="GetStoreSchemaVersionAsync"/>) because a store behind V141 has no
    /// <c>collect.analysis_collection_caveats</c> table. Returns an empty list below V141. A failed read throws, because
    /// an empty list says that analysis missed nothing (#13660).
    /// </summary>
    public async Task<List<CollectionCaveatRow>> GetCollectionCaveatsAsync(int serverId, CancellationToken cancellationToken = default)
    {
        var items = new List<CollectionCaveatRow>();

        /* #4767: the cached field the Query Store and trend reads use. This tab refreshes every 30 seconds by
           default and the probe is one round trip of about 130 EXISTS arms, so it is read once per session; a
           null result (the probe could not answer) is not cached and reads again. A store upgraded mid-session
           keeps reading as the older rung until the viewer reconnects, the same as those two reads. */
        var storeVersion = _cachedStoreSchemaVersion ??= await GetStoreSchemaVersionAsync(cancellationToken);
        if (storeVersion is not int version)
        {
            throw new InvalidOperationException("The store's version could not be read.");
        }

        if (version < 141)
        {
            return items;
        }

        await using var command = _dataSource.CreateCommand(CollectionCaveatsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new CollectionCaveatRow
            {
                Family = reader.GetString(0),
                Reason = reader.GetString(1),
                FirstSeenUtc = reader.GetDateTime(2),
                LastSeenUtc = reader.GetDateTime(3),
            });
        }

        return items;
    }

    /// <summary>
    /// The tab header's count (#1591, #7241) of collectors refused on their latest attempt after their last success, the
    /// <c>denied_since_last_success</c> rule (<see cref="CollectorHealthClassifier.DeniedSinceLastSuccess"/>).
    /// <c>EngineGated</c> collectors are not counted. Reads the 7-day fleet aggregate (#4226) for this server
    /// (<see cref="ReadServerCollectionHealthForBadgeAsync"/>, #10111).
    /// <para>The fleet rows have no last-refusal time, so <see cref="CollectorHealthRow.LastRunTime"/> stands in when the
    /// window has a refusal and no ERROR. It differs from the MCP field only when the newest run after an earlier refusal
    /// and success ended SESSION_MISSING, YIELDED or ABANDONED.</para>
    /// </summary>
    public async Task<int> GetPermissionDeniedCollectorCountAsync(int serverId, CancellationToken cancellationToken = default)
    {
        var rows = await ReadServerCollectionHealthForBadgeAsync(serverId, cancellationToken);
        var denied = 0;
        foreach (var row in rows)
        {
            if (!row.EngineGated && CollectorHealthClassifier.DeniedSinceLastSuccess(
                    row.PermissionDeniedCount, row.ErrorCount, row.LastSuccessTime, row.LastRunTime))
            {
                denied++;
            }
        }

        return denied;
    }

    /// <summary>
    /// #10111: the one server's rows of <see cref="FleetCollectionHealthByServerSql"/> (or its rollup-composed form), for the
    /// tab header's count. Wrapped and filtered on <c>server_id</c>, a grouping column, so PostgreSQL pushes the filter into
    /// every part and reads no other server's rows. The count needs only the aggregate columns and the engine gate, so the
    /// cadence, trailing-run and quiet-run follow-ups of the fleet read do not run.
    /// </summary>
    private async Task<List<CollectorHealthRow>> ReadServerCollectionHealthForBadgeAsync(int serverId, CancellationToken cancellationToken)
    {
        cancellationToken = ViewerReadScope.Effective(cancellationToken);
        var engineGatedServers = await FleetEngineGatedCollectors.ReadAsync(_dataSource, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        var gatedNames = engineGatedServers.GetValueOrDefault(serverId);
        var windowStart = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-CollectionHealthWindow.Days), DateTimeKind.Unspecified);
        var headEnd = CollectionHealthRollupSupport.CeilingHour(windowStart);
        var plan = await CollectionHealthRollupSupport.RollupPlanAsync(_dataSource, headEnd, cancellationToken);
        var composedSql = plan.Usable
            ? (plan.HoleHours.Count > 0
                ? CollectionHealthRollupSupport.ComposeFleetSql(FleetCollectionHealthByServerSql, plan.HoleHours)
                : FleetCollectionHealthByServerComposedSql)
            : null;
        /* The composed statement takes $2 (and $3 for hole hours), the raw one only $1: the filter is the next number. */
        var serverParameter = plan.Usable ? (plan.HoleHours.Count > 0 ? 4 : 3) : 2;
        var sql = $"SELECT * FROM ({composedSql ?? FleetCollectionHealthByServerSql}) AS fleet WHERE fleet.server_id = ${serverParameter}";

        var rows = new List<CollectorHealthRow>();
        await using var batch = CollectionHealthRollupSupport.CreateWorkMemReadBatch(_dataSource, sql, ViewerCommandDeadlines.CurrentInteractiveReadSeconds);
        var command = batch.BatchCommands[^1];
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = windowStart });
        if (plan.Usable)
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = headEnd });
            if (plan.HoleHours.Count > 0)
            {
                command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = plan.HoleHours as DateTime[] ?? plan.HoleHours.ToArray() });
            }
        }

        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        await using var reader = await batch.ExecuteReaderAsync(cancellationToken);
        await reader.NextResultAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = MapFleetByServerRow(reader);
            row.EngineGated = gatedNames is not null && gatedNames.Contains(row.CollectorName);
            rows.Add(row);
        }

        return rows;
    }

    /// <summary>
    /// The Collection Log sub-tab's recent-log read, adapted from Lite's <c>GetRecentCollectionLogAsync</c>: the
    /// collection_log rows for one server between the window's start and end, newest first, capped. Bounds
    /// <c>collection_time</c> on both sides so a custom From/To is honored exactly. $1 server_id, $2 window start,
    /// $3 window end (all naive UTC), $4 row cap.
    /// </summary>
    public const string RecentCollectionLogSql = """
        SELECT
            collector_name,
            collection_time,
            duration_ms,
            sql_duration_ms,
            duckdb_duration_ms,
            rows_collected,
            status,
            error_message,
            server_name,
            read_source,
            plan_fetch_probe_ms,
            plan_fetch_write_ms,
            text_fetch_probe_ms,
            text_fetch_write_ms
        FROM v_collection_log
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        ORDER BY collection_time DESC, log_id DESC
        LIMIT $4
        """;

    /// <summary>
    /// The Duration Trends chart's read (#4966): successful runs with a duration over the toolbar range, per collector and
    /// bucket (max, average, count), with no row cap. <see cref="CollectorDurationBucketMinutes"/> widens the bucket to fit
    /// the chart budget, on <see cref="TrendBucketSql.OriginSql"/>. The first bucket start is clamped to the window start.
    /// $1 server_id, $2 window start, $3 window end (naive UTC), $4 bucket minutes.
    /// </summary>
    public const string CollectorDurationTrendSql = $$"""
        SELECT
            collector_name,
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
            MAX(duration_ms) AS max_duration_ms,
            AVG(duration_ms) AS avg_duration_ms,
            COUNT(*) AS run_count
        FROM v_collection_log
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   status = 'SUCCESS'
        AND   duration_ms IS NOT NULL
        GROUP BY collector_name, 2
        ORDER BY collector_name, 2
        """;

    /// <summary>
    /// When a collector ran in the window, and whether it looked at the server then: the runs <see cref="CollectorWatchRules.GoodRunPredicateSql"/> calls good (#13614).
    /// $1 server_id, $2 collector_name, $3 window start, $4 window end (naive UTC).
    /// </summary>
    public const string StripRunsSql = $"""
        SELECT collection_time, ({CollectorWatchRules.GoodRunPredicateSql}) IS TRUE AS looked
        FROM v_collection_log
        WHERE server_id = $1
        AND   collector_name = $2
        AND   collection_time > $3
        AND   collection_time <= $4
        """;

    /// <summary>
    /// Lite's per-collector drill read (<c>GetCollectionLogByCollectorAsync</c>), bounded on both sides like
    /// <see cref="RecentCollectionLogSql"/> (#4966): every collection_log row for one collector on one server between
    /// the window's start and end, newest first. $1 server_id, $2 collector_name, $3 window start, $4 window end (naive UTC).
    /// </summary>
    public const string CollectionLogByCollectorSql = """
        SELECT
            collector_name,
            collection_time,
            duration_ms,
            sql_duration_ms,
            duckdb_duration_ms,
            rows_collected,
            status,
            error_message,
            server_name,
            read_source,
            plan_fetch_probe_ms,
            plan_fetch_write_ms,
            text_fetch_probe_ms,
            text_fetch_write_ms
        FROM v_collection_log
        WHERE server_id = $1
        AND   collector_name = $2
        AND   collection_time > $3
        AND   collection_time <= $4
        ORDER BY collection_time DESC
        """;

    /// <summary>
    /// Per-collector health summary for one server over the trailing 7 days. Copied from Lite's
    /// <c>GetCollectionHealthAsync</c> — same window, same columns, HealthStatus computed on the row.
    /// </summary>
    public async Task<List<CollectorHealthRow>> GetCollectionHealthAsync(int serverId, CancellationToken cancellationToken = default)
    {
        var items = new List<CollectorHealthRow>();

        /* #4999: read before the health statement's reader opens, so one call never holds two. */
        var scheduleOverrides = await ReadScheduleOverridesForHealthAsync(cancellationToken);
        /* #8533: the Collection Health window, shared by every read of these rows and by the sentence that words it. */
        var windowStart = DateTime.UtcNow.AddDays(-CollectionHealthWindow.Days);
        await using (var command = _dataSource.CreateCommand(CollectionHealthSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime>
            {
                TypedValue = DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified),
            });

            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            while (await reader.ReadAsync(cancellationToken))
            {
                items.Add(MapHealthRow(reader));
            }
        }

        ApplyScheduledFrequencies(items, serverId, scheduleOverrides);

        /* #7242: the tab bands the same activity quiet bar as the Overview card and get_collection_health, in observed time. */
        await ApplyObservedQuietRunsAsync(
            _dataSource, new() { [serverId] = items }, windowStart, DateTime.UtcNow, cancellationToken);
        await ApplyReadSourceAsync(items, serverId, cancellationToken);
        return items;
    }

    /// <summary>
    /// #12805: stamps p95, rows stored, runs with rows and the facts the Output and Regression sentences read onto
    /// <paramref name="rows"/>, from the statement <c>get_collection_health</c> runs, over the same 7 days.
    /// A failed read leaves the rows unstamped. A cancellation is not swallowed.
    /// </summary>
    public async Task ApplyCollectorCostAsync(int serverId, IReadOnlyList<CollectorHealthRow> rows, CancellationToken cancellationToken = default)
    {
        try
        {
            var byName = rows.ToDictionary(r => r.CollectorName, StringComparer.Ordinal);
            await using var command = _dataSource.CreateCommand(CollectionHealthStatements.ComposedSql);
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime>
            {
                TypedValue = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-CollectionHealthWindow.Days), DateTimeKind.Unspecified),
            });

            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            while (await reader.ReadAsync(cancellationToken))
            {
                if (!byName.TryGetValue(reader.GetString(0), out var row))
                {
                    continue;
                }

                /* The ordinals are DarlingDataReader.GetCollectionHealthAsync's. */
                row.P95DurationMs = reader.IsDBNull(6) ? null : Convert.ToDouble(reader.GetValue(6), System.Globalization.CultureInfo.InvariantCulture);
                row.LastDeniedTime = reader.IsDBNull(21) ? null : reader.GetDateTime(21);
                row.RowsStored = reader.IsDBNull(22) ? 0 : Convert.ToInt64(reader.GetValue(22));
                row.RunsWithRows = reader.IsDBNull(23) ? 0 : Convert.ToInt64(reader.GetValue(23));
                row.SessionMissingCount = reader.IsDBNull(25) ? 0 : Convert.ToInt64(reader.GetValue(25));
                row.CurrentStatus = reader.IsDBNull(26) ? null : reader.GetString(26);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("CollectionHealth", $"#12805 the collector cost read failed for server {serverId}; those columns are left empty: {ex.GetType().Name}: {ex.Message}");
        }
    }

    /// <summary>
    /// #12805: Run at, Next run and Run time, read as the web and <c>get_collection_health</c> read them. A store or role
    /// that cannot answer (42P01, 42501) or any other failed read leaves them empty and is logged.
    /// #13585: also adds a row to <paramref name="rows"/> for each enabled collector with a run time and no run in the window,
    /// in place of the ones the last load left there.
    /// </summary>
    public async Task ApplyCollectorRunTimesAsync(int serverId, List<CollectorHealthRow> rows, CancellationToken cancellationToken = default)
    {
        rows.RemoveAll(r => r.NoRunInWindow);
        try
        {
            var (readings, noRun) = await CollectorRunTimeReads.ReadAsync(
                _dataSource, serverId, rows.Select(r => new CollectorLastRunRow(r.CollectorName, r.LastRunTime, r.FrequencyMinutes)).ToList(),
                DateTime.UtcNow, ViewerCommandDeadlines.CurrentInteractiveReadSeconds,
                async token => (await GetRunTimeClockAsync(serverId, token) ?? PerformanceMonitor.Analysis.Baselines.ServerClock.Utc).ToUtc,
                () => ViewerLogger.Warn("CollectionHealth", "#12805 the viewer role cannot read config.config_collector_run_times (42501), so collector run times are not shown."),
                ViewerReadScope.Effective(cancellationToken));
            rows.AddRange(noRun.Select(NoRunRow));
            ApplyRunTimes(rows, readings);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("CollectionHealth", $"#12805 the collector run time read failed for server {serverId}; those columns are left empty: {ex.GetType().Name}: {ex.Message}");
        }
    }

    /// <summary>#13585: the grid row of a collector with no run in the window.</summary>
    internal static CollectorHealthRow NoRunRow(CollectorNoRunRow row) => new()
    {
        CollectorName = row.CollectorName,
        NoRunInWindow = true,
        LastRunTime = row.LastRunTime,
        LastSuccessTime = row.LastSuccessTime,
        EffectiveFrequencyMinutes = row.IntervalMinutes,
    };

    /// <summary>#12805: puts each collector's reading on its row. A row with no reading is left blank.</summary>
    internal static void ApplyRunTimes(
        IEnumerable<CollectorHealthRow> rows, IReadOnlyDictionary<string, CollectorRunTimeReading> readings)
    {
        foreach (var row in rows)
        {
            readings.TryGetValue(row.CollectorName, out var reading);
            row.RunAt = reading?.RunAt;
            row.NextRunUtc = reading?.NextRunUtc;
            row.SkippedDayNote = reading?.SkippedDayNote;
        }
    }

    /* #8533: the Sweep Pressure tab captions the two panels GetSweepPressureAsync feeds in literals, "Sweep Pressure (trailing 7
       days)" and "Heaviest Collectors (trailing 7 days)", and that read takes its window from CollectionHealthWindow.Days. This
       constant compiles only while the window is seven days, so the window cannot change under a caption that says otherwise. */
    internal const byte SweepPressureCaptionDays = CollectionHealthWindow.Days == 7 ? 7 : -1;

    /// <summary>
    /// #6384: data for the Sweep Pressure and Heaviest Collectors panels, over the 7 days <c>get_collection_health</c> reads.
    /// Feeds the web's <see cref="CollectionHealthStatements.ComposedSql"/> durations (null when none) and each cadence
    /// (<see cref="ApplyScheduledFrequencies"/>) to <see cref="SweepPressureReport"/>. A failed schedule read falls back to
    /// shipped cadences.
    /// </summary>
    /// <param name="engineGated">#6912: collectors this engine does not run (<see cref="FleetEngineGatedCollectors.For"/>),
    /// left out as <c>get_collection_health</c> does so both name the same peak. Null keeps every row.</param>
    public async Task<SweepPressureReport?> GetSweepPressureAsync(
        int serverId, IReadOnlySet<string>? engineGated = null, CancellationToken cancellationToken = default)
    {
        var scheduleOverrides = await ReadScheduleOverridesForHealthAsync(cancellationToken);
        var costs = new List<(CollectorHealthRow Row, double Avg, double P95, double Max)>();
        await using (var command = _dataSource.CreateCommand(CollectionHealthStatements.ComposedSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime>
            {
                /* #8533: the Collection Health window, so this covers the same days as the rows beside it. */
                TypedValue = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-CollectionHealthWindow.Days), DateTimeKind.Unspecified),
            });

            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            while (await reader.ReadAsync(cancellationToken))
            {
                /* Ordinals 0, 4, 5 and 6 of the statement: collector_name, avg_duration_ms, max_duration_ms, p95_duration_ms. */
                costs.Add((
                    new CollectorHealthRow { CollectorName = reader.GetString(0) },
                    reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4), System.Globalization.CultureInfo.InvariantCulture),
                    reader.IsDBNull(6) ? 0 : Convert.ToDouble(reader.GetValue(6), System.Globalization.CultureInfo.InvariantCulture),
                    reader.IsDBNull(5) ? 0 : Convert.ToDouble(reader.GetValue(5), System.Globalization.CultureInfo.InvariantCulture)));
            }
        }

        /* No collection log rows in the window: no report, as the web's get_collection_health answers "unavailable" for the same server. */
        if (costs.Count == 0)
        {
            return null;
        }

        return BuildSweepPressure(costs, serverId, scheduleOverrides, engineGated);
    }

    /// <summary>
    /// The pure half of <see cref="GetSweepPressureAsync"/>: stamps each collector's cadence, leaves the <paramref name="engineGated"/> collectors
    /// out (#6912) and builds the report from the rest. Pure, so a test drives it without a store.
    /// </summary>
    internal static SweepPressureReport BuildSweepPressure(
        List<(CollectorHealthRow Row, double Avg, double P95, double Max)> costs, int serverId,
        IReadOnlyList<CollectorScheduleRow> scheduleOverrides, IReadOnlySet<string>? engineGated)
    {
        /* #13511: a collector switched off on this server keeps its old runs in the window and costs the next sweep nothing. */
        var running = costs
            .Where(c => engineGated?.Contains(c.Row.CollectorName) != true && !IsSwitchedOff(c.Row.CollectorName, serverId, scheduleOverrides))
            .ToList();

        /* A name the catalog does not know is left unstamped (frequency 0), which the ranking and the roll-up both skip: the service's rule. */
        ApplyScheduledFrequencies(
            running.Select(c => c.Row).Where(r => CollectorScheduleDefaults.All.ContainsKey(r.CollectorName)), serverId, scheduleOverrides);

        /* The statement's p95 is always the upper bound of a duration bucket (P95Bucketed), as the service's reader marks it. */
        return SweepPressureReport.Build(running.Select(c =>
            new SweepCollectorCost(c.Row.CollectorName, c.Avg, c.P95, P95Bucketed: true, c.Max, c.Row.FrequencyMinutes)));
    }

    private static bool IsSwitchedOff(string collectorName, int serverId, IReadOnlyList<CollectorScheduleRow> overrides)
    {
        if (!CollectorScheduleDefaults.All.TryGetValue(collectorName, out var shipped))
        {
            return false;
        }

        var (perServer, fleet) = CollectorScheduleDefaults.SelectScheduleOverrides(collectorName, serverId, overrides);
        return !(perServer?.Enabled ?? fleet?.Enabled ?? shipped.DefaultEnabled);
    }

    /// <summary>
    /// #6254: the newest Query Store run's <c>read_source</c> on this server in the trailing 7 days. The newest run, not the
    /// newest that had one, so a server whose replica setting was turned off stops showing a source once its runs stop writing one.
    /// </summary>
    internal const string CollectionHealthReadSourceSql = @"
SELECT read_source
FROM v_collection_log
WHERE server_id = $1
AND   collector_name = 'query_store'
AND   collection_time >= $2
ORDER BY collection_time DESC, log_id DESC
LIMIT 1";

    /// <summary>
    /// #6254: stamps the Query Store row with <see cref="CollectionHealthReadSourceSql"/>'s value. A failed read leaves
    /// the rows unstamped. A cancellation is not swallowed.
    /// </summary>
    private async Task ApplyReadSourceAsync(List<CollectorHealthRow> rows, int serverId, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = _dataSource.CreateCommand(CollectionHealthReadSourceSql);
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime>
            {
                /* #8533: the Collection Health window, shared by every read of these rows and by the sentence that words it. */
                TypedValue = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-CollectionHealthWindow.Days), DateTimeKind.Unspecified),
            });
            var value = await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken));
            ApplyReadSource(rows, value as string);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("CollectionHealth", $"#6254 collection health could not read the Query Store read source for server {serverId}; it is shown without one: {ex.GetType().Name}");
        }
    }

    /// <summary>#6254: puts <paramref name="readSource"/> on the <c>query_store</c> row. Blank or null changes nothing. Pure, so a test needs no store.</summary>
    internal static void ApplyReadSource(IEnumerable<CollectorHealthRow> rows, string? readSource)
    {
        if (string.IsNullOrWhiteSpace(readSource))
        {
            return;
        }

        foreach (var row in rows)
        {
            if (string.Equals(row.CollectorName, "query_store", StringComparison.Ordinal))
            {
                row.ReadSource = readSource;
            }
        }
    }

    /// <summary>
    /// #11009: the schedule rows with each row's run time laid on it (<see cref="CollectorScheduleOverlay.WithRunTimes"/>),
    /// so a <c>server_config</c> row that sets only a run time resolves daily here as in the service. A failed schedule
    /// read propagates. A failed run-time read costs only the run times.
    /// </summary>
    public async Task<IReadOnlyList<CollectorScheduleRow>> GetCollectorSchedulesWithRunTimesAsync(CancellationToken cancellationToken = default)
    {
        var schedules = await GetCollectorSchedulesAsync(cancellationToken);
        try
        {
            return CollectorScheduleOverlay.WithRunTimes(schedules, await GetCollectorRunTimesAsync(cancellationToken));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("CollectionHealth", $"#11009 the collector run times could not be read; intervals are resolved without them: {ex.GetType().Name}: {ex.Message}");
            return schedules;
        }
    }

    /// <summary>
    /// #4999: every collector schedule override row (fleet-wide and per server) for the collection-health reads, which band a
    /// collector against its scheduled interval. A failed read keeps the shipped cadences. A cancellation is not swallowed.
    /// </summary>
    private async Task<IReadOnlyList<CollectorScheduleRow>> ReadScheduleOverridesForHealthAsync(CancellationToken cancellationToken)
    {
        try
        {
            return await GetCollectorSchedulesWithRunTimesAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("CollectionHealth", $"#4999 collection health could not read the collector schedule overrides; its collectors are judged by their shipped cadences: {ex.GetType().Name}: {ex.Message}");
            return Array.Empty<CollectorScheduleRow>();
        }
    }

    /// <summary>
    /// #4999: stamps each catalog collector's row with its interval on <paramref name="serverId"/>: the per-server override,
    /// else the fleet-wide one, else the shipped default, through <see cref="CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes{T}"/>
    /// (in <c>PerformanceMonitor.Collectors</c> because the viewer cannot reach the service's resolver). A name the catalog
    /// does not know is left unstamped.
    /// </summary>
    internal static void ApplyScheduledFrequencies(
        IEnumerable<CollectorHealthRow> rows, int serverId, IReadOnlyList<CollectorScheduleRow> overrides)
    {
        foreach (var row in rows)
        {
            row.EffectiveFrequencyMinutes = CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes(row.CollectorName, serverId, overrides);
        }
    }

    /// <summary>
    /// The per-(server, collector) health breakdown (#4226, #4999), <c>server_id</c> as column 0, in the column order
    /// <see cref="CollectionHealthRollupSupport.ComposeFleetSql"/> requires (#4812).
    /// <para>Scoped to <c>server_id &lt;&gt; 0</c> (the fleet-maintenance sentinel), not to enabled servers: callers need
    /// rows for a server that is disabled or not yet registered. The status bar filters to enabled itself. Mirrors
    /// <c>DarlingFleetReader.FleetCollectionHealthSql</c> and <see cref="TimescaleSupport.CreateCollectionHealthHourlySql"/>.</para>
    /// </summary>
    public const string FleetCollectionHealthByServerSql = CollectionHealthRollupSupport.FleetCollectionHealthRawSql;

    /// <summary><see cref="FleetCollectionHealthByServerSql"/> served from
    /// <c>collect.collection_health_hourly</c> when <see cref="CollectionHealthRollupSupport.RollupUsableAsync"/>
    /// says the rollup is usable, computed once (#4226).</summary>
    private static readonly string FleetCollectionHealthByServerComposedSql =
        CollectionHealthRollupSupport.ComposeFleetSql(FleetCollectionHealthByServerSql);

    /// <summary>#4477: the single-flight, TTL-memoized gate <see cref="GetFleetCollectionHealthByServerAsync"/> reads
    /// through (<see cref="SingleFlightTtlCache{T}"/> in <c>PerformanceMonitor.Common</c>). Concurrent callers that miss a
    /// cold cache share one fleet-wide scan. Re-probed at most every 20 s (#4226).</summary>
    private readonly SingleFlightTtlCache<Dictionary<int, List<CollectorHealthRow>>> _fleetHealthByServerCache =
        new(TimeSpan.FromSeconds(20));

    /// <summary>
    /// The 7-day per-(server, collector) health breakdown in one store round trip (rollup-backed when usable, else the
    /// raw scan), grouped by server, for the Overview cards and status bar (#4226). Memoized for the 20 s TTL of
    /// <see cref="_fleetHealthByServerCache"/> and single-flighted (#4477).
    /// </summary>
    public Task<Dictionary<int, List<CollectorHealthRow>>> GetFleetCollectionHealthByServerAsync(CancellationToken cancellationToken = default)
        => _fleetHealthByServerCache.GetOrStartAsync(FetchFleetCollectionHealthByServerAsync, cancellationToken);

    /// <summary>What the newest fleet health read books for the slow-load line. A load that joined the read reports it too.</summary>
    private volatile FleetHealthReadLog _fleetHealthLog = new();

    /// <summary>One fleet health read (#13938): whether its batch failed, and the milliseconds of each step.</summary>
    private sealed class FleetHealthReadLog
    {
        private readonly List<string> _steps = new();
        private readonly System.Diagnostics.Stopwatch _step = System.Diagnostics.Stopwatch.StartNew();

        public bool OneByOne { get; set; }

        public string Steps => string.Join(", ", _steps);

        /// <summary>Books the time since the step before as <paramref name="step"/>.</summary>
        public void EndStep(string step)
        {
            _steps.Add($"{step} {_step.ElapsedMilliseconds}");
            _step.Restart();
        }
    }

    /// <summary>The steps of the fleet health read that started last, in milliseconds.</summary>
    internal string FleetHealthReadSteps => _fleetHealthLog.Steps;

    /// <summary><see cref="GetFleetCollectionHealthByServerAsync(CancellationToken)"/> for a load that books its reads (#13938). <c>Source</c>, asked once
    /// the read has ended, says whether this call started the read, joined a running one or got the cached answer, and whether its batch failed.</summary>
    internal (Task<Dictionary<int, List<CollectorHealthRow>>> Read, Func<string> Source) StartFleetCollectionHealthRead(CancellationToken cancellationToken)
    {
        var startedHere = false;
        var read = _fleetHealthByServerCache.GetOrStartAsync(
            () =>
            {
                Volatile.Write(ref startedHere, true);
                return FetchFleetCollectionHealthByServerAsync();
            },
            cancellationToken);
        var answeredAtOnce = read.IsCompletedSuccessfully;
        return (read, () => answeredAtOnce && !Volatile.Read(ref startedHere)
            ? "cached"
            : (Volatile.Read(ref startedHere) ? "started here" : "joined") + (_fleetHealthLog.OneByOne ? " one by one" : ""));
    }

    /// <summary>What the fleet health read needs before its main statement. A null <paramref name="Rollup"/> is not read yet.</summary>
    private sealed record FleetHealthInputs(
        IReadOnlyList<CollectorScheduleRow> Schedules, HashSet<int> AlwaysOnOff, Dictionary<int, HashSet<string>> EngineGated,
        CollectionHealthRollupSupport.RollupMark? Rollup);

    /// <summary>#13938: the six statements that need no other's answer, sent as one batch, so they cost one trip to the store. When one
    /// fails, the batch gives no answer and each is read alone, because each has its own answer for a failure. The connection the batch ran on
    /// is the caller's for the rest of the read, so a load that wants many connections cannot take it in between.</summary>
    private async Task<(NpgsqlConnection Connection, FleetHealthInputs Inputs)> ReadFleetHealthInputsAsync(FleetHealthReadLog log)
    {
        var seconds = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        NpgsqlConnection? connection = null;
        try
        {
            connection = await _dataSource.OpenConnectionAsync(CancellationToken.None);
            log.EndStep("connection");
            await using var batch = connection.CreateBatch();
            batch.Timeout = seconds;
            batch.BatchCommands.Add(new NpgsqlBatchCommand(CollectorSchedulesSelectSql));
            batch.BatchCommands.Add(new NpgsqlBatchCommand(CollectorRunTimesSelectSql));
            batch.BatchCommands.Add(new NpgsqlBatchCommand(FleetAlwaysOnOff.Sql));
            var extensions = new NpgsqlBatchCommand(ExtensionsNotOffered.Sql);
            ExtensionsNotOffered.AddParameters(extensions.Parameters, null);
            batch.BatchCommands.Add(extensions);
            batch.BatchCommands.Add(new NpgsqlBatchCommand(FleetEngineGatedCollectors.Sql));
            batch.BatchCommands.Add(new NpgsqlBatchCommand(CollectionHealthRollupSupport.RollupMarkSql));

            await using var reader = await batch.ExecuteReaderAsync(CancellationToken.None);
            var schedules = await ReadScheduleRowsAsync(reader, CancellationToken.None);
            await reader.NextResultAsync(CancellationToken.None);
            var runTimes = await ReadRunTimeRowsAsync(reader, CancellationToken.None);
            await reader.NextResultAsync(CancellationToken.None);
            var alwaysOnOff = await FleetAlwaysOnOff.ReadRowsAsync(reader, CancellationToken.None);
            await reader.NextResultAsync(CancellationToken.None);
            var notOffered = await ExtensionsNotOffered.ReadRowsAsync(reader, CancellationToken.None);
            await reader.NextResultAsync(CancellationToken.None);
            var engineGated = await FleetEngineGatedCollectors.ReadRowsAsync(reader, notOffered, CancellationToken.None);
            await reader.NextResultAsync(CancellationToken.None);
            var rollup = await CollectionHealthRollupSupport.ReadRollupMarkAsync(reader, CancellationToken.None);
            return (connection, new FleetHealthInputs(CollectorScheduleOverlay.WithRunTimes(schedules, runTimes), alwaysOnOff, engineGated, rollup));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("CollectionHealth", $"#13938 the fleet health read's first statements failed as one batch and are read one by one: {ex.GetType().Name}: {ex.Message}");
            log.OneByOne = true;
            if (connection is not null)
            {
                await connection.DisposeAsync();
            }
        }

        var inputs = new FleetHealthInputs(
            await ReadScheduleOverridesForHealthAsync(CancellationToken.None),
            await FleetAlwaysOnOff.ReadAsync(_dataSource, seconds, CancellationToken.None),
            await FleetEngineGatedCollectors.ReadAsync(_dataSource, seconds, CancellationToken.None),
            null);
        return (await _dataSource.OpenConnectionAsync(CancellationToken.None), inputs);
    }

    /// <summary>The fleet-wide fetch behind <see cref="GetFleetCollectionHealthByServerAsync"/>'s single-flight gate.
    /// Runs with <see cref="CancellationToken.None"/> (via <see cref="SingleFlightTtlCache{T}"/>) because it is shared
    /// work, so one caller cancelling its wait must not cancel the read for the others.</summary>
    private async Task<Dictionary<int, List<CollectorHealthRow>>> FetchFleetCollectionHealthByServerAsync()
    {
        /* #9194: shared work, so it does not take the ambient token of whichever tab load started it. */
        ViewerReadScope.Clear();
        var log = new FleetHealthReadLog();
        _fleetHealthLog = log;
        /* Read before the health statement's reader opens, so this read holds one connection.
           #4999: the schedule rows give each server's collectors the interval they are scheduled at on THAT server.
           #6828, #6912: Always On collectors on a server with it off, and collectors the engine does not run, count as not collected. */
        var (connection, inputs) = await ReadFleetHealthInputsAsync(log);
        await using var ownConnection = connection;
        var (scheduleOverrides, alwaysOnOffServers, engineGatedServers, rollup) = inputs;
        log.EndStep("inputs");
        var now = DateTime.UtcNow;
        /* #8533: the Collection Health window, so this covers the same days as the rows beside it. */
        var windowStart = DateTime.SpecifyKind(now.AddDays(-CollectionHealthWindow.Days), DateTimeKind.Unspecified);
        var headEnd = CollectionHealthRollupSupport.CeilingHour(windowStart);
        var plan = await CollectionHealthRollupSupport.RollupPlanAsync(connection, headEnd, rollup, CancellationToken.None);
        /* A failed plan means the raw read. An error that also ended the session (57P01) leaves no connection to run it on. */
        if (connection.State != System.Data.ConnectionState.Open)
        {
            await connection.CloseAsync();
            await connection.OpenAsync(CancellationToken.None);
        }

        log.EndStep("plan");

        /* #4477: any hole hours below the watermark are read raw alongside the rollup instead of forcing this
           whole 7-day window to the raw scan — the shape that sent the Viewer's fleet health read to the raw
           arm 819 times in three days on a store measured at 6.6 s (raw) against 184 ms (composed). */
        var composedSql = plan.Usable
            ? (plan.HoleHours.Count > 0
                ? CollectionHealthRollupSupport.ComposeFleetSql(FleetCollectionHealthByServerSql, plan.HoleHours)
                : FleetCollectionHealthByServerComposedSql)
            : null;
        var byServer = new Dictionary<int, List<CollectorHealthRow>>();
        {
            /* #8570: the read runs with a larger work_mem in the transaction of its own batch (as #5812 does), so a store left at the
               4 MB default does not pick a sort-based aggregate for the grouping. */
            await using var batch = CollectionHealthRollupSupport.CreateWorkMemReadBatch(
                connection, composedSql ?? FleetCollectionHealthByServerSql, ViewerCommandDeadlines.CurrentInteractiveReadSeconds);
            var command = batch.BatchCommands[^1];
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = windowStart });
            if (plan.Usable)
            {
                command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = headEnd });
                if (plan.HoleHours.Count > 0)
                {
                    command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = plan.HoleHours as DateTime[] ?? plan.HoleHours.ToArray() });
                }
            }

            await using (var reader = await batch.ExecuteReaderAsync(CancellationToken.None))
            {
                await reader.NextResultAsync(CancellationToken.None);
                while (await reader.ReadAsync(CancellationToken.None))
                {
                    var serverId = reader.GetInt32(0);
                    if (!byServer.TryGetValue(serverId, out var rows))
                    {
                        rows = new List<CollectorHealthRow>();
                        byServer[serverId] = rows;
                    }

                    var row = MapFleetByServerRow(reader);
                    row.ServerAlwaysOnOff = alwaysOnOffServers.Contains(serverId);
                    row.EngineGated = engineGatedServers.TryGetValue(serverId, out var gatedNames) && gatedNames.Contains(row.CollectorName);
                    rows.Add(row);
                }
            }
        }

        log.EndStep("main");
        foreach (var (serverId, rows) in byServer)
        {
            ApplyScheduledFrequencies(rows, serverId, scheduleOverrides.Where(o => o.ServerId is null || o.ServerId == serverId).ToList());
        }

        /* #5666: after the cadence is stamped (the ladder reads it) and after the aggregate's reader has closed. */
        await ApplyNewestRunsAsync(connection, byServer, windowStart, now, CancellationToken.None);
        log.EndStep("newest runs");
        return byServer;
    }

    /// <summary>
    /// #7242: sets <see cref="CollectorHealthRow.ObservedQuietRuns"/> and <see cref="CollectorHealthRow.ObservedQuietGaps"/>
    /// on the rows the activity quiet bar turns on (<see cref="CollectorHealthClassifier.NeedsObservedQuietRuns"/>), through
    /// <see cref="CollectorObservedQuietRuns"/>, which the service's fleet card shares. One follow-up statement after the
    /// aggregate's reader has closed, and none when no row needs it.
    /// </summary>
    internal static async Task ApplyObservedQuietRunsAsync(
        NpgsqlDataSource dataSource,
        Dictionary<int, List<CollectorHealthRow>> byServer,
        DateTime windowStart,
        DateTime nowUtc,
        CancellationToken cancellationToken) =>
        SetObservedQuietRuns(byServer, await CollectorObservedQuietRuns.ReadAsync(
            dataSource, ObservedQuietRequests(byServer, nowUtc), windowStart, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken));

    private static List<(int ServerId, string CollectorName, DateTime? BreakTime)> ObservedQuietRequests(
        Dictionary<int, List<CollectorHealthRow>> byServer, DateTime nowUtc)
    {
        var requests = new List<(int ServerId, string CollectorName, DateTime? BreakTime)>();
        foreach (var (serverId, serverRows) in byServer)
        {
            foreach (var r in serverRows)
            {
                if (CollectorHealthClassifier.NeedsObservedQuietRuns(r.CollectorName, r.LastProductiveTime, nowUtc))
                {
                    requests.Add((serverId, r.CollectorName, r.LastZeroRowStreakBreakTime));
                }
            }
        }

        return requests;
    }

    private static void SetObservedQuietRuns(
        Dictionary<int, List<CollectorHealthRow>> byServer, Dictionary<(int ServerId, string CollectorName), ObservedQuietGaps> counts)
    {
        foreach (var (serverId, serverRows) in byServer)
        {
            foreach (var r in serverRows)
            {
                if (counts.TryGetValue((serverId, r.CollectorName), out var gaps))
                {
                    r.ObservedQuietRuns = gaps.Runs;
                    r.ObservedQuietGaps = gaps;
                }
            }
        }
    }

    /// <summary>
    /// #5666: sets <see cref="CollectorHealthRow.TrailingSuccessRuns"/> on the fleet rows whose band the newest runs could change
    /// (<see cref="CollectorHealthClassifier.RecoveryCouldChangeBand"/>), so a recovered collector bands HEALTHY on the Overview
    /// card as on its own tab, and what <see cref="ApplyObservedQuietRunsAsync"/> sets. One follow-up trip through
    /// <see cref="CollectorNewestRuns"/> (#3735, #13938), none when no row needs it. A row left unset keeps 0.
    /// </summary>
    internal static async Task ApplyNewestRunsAsync(
        NpgsqlConnection connection,
        Dictionary<int, List<CollectorHealthRow>> byServer,
        DateTime windowStart,
        DateTime nowUtc,
        CancellationToken cancellationToken)
    {
        var pairs = new List<(int ServerId, string CollectorName)>();
        foreach (var (serverId, serverRows) in byServer)
        {
            foreach (var r in serverRows)
            {
                if (r.RecoveryCouldChangeBand)
                {
                    pairs.Add((serverId, r.CollectorName));
                }
            }
        }

        var (streaks, quietGaps) = await CollectorNewestRuns.ReadAsync(
            connection, pairs, ObservedQuietRequests(byServer, nowUtc), windowStart, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        foreach (var (serverId, serverRows) in byServer)
        {
            foreach (var r in serverRows)
            {
                if (streaks.TryGetValue((serverId, r.CollectorName), out var streak))
                {
                    r.TrailingSuccessRuns = streak;
                }
            }
        }

        SetObservedQuietRuns(byServer, quietGaps);

        var notes = await CollectorNewestNotes.ReadAsync(
            connection,
            [.. byServer.SelectMany(s => s.Value
                .Where(r => r.LastRunTime is not null && CollectorNewestNotes.CouldChangeBand(r.CollectorName, r.HealthStatus))
                .Select(r => (s.Key, r.CollectorName, r.LastRunTime!.Value)))],
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        foreach (var (serverId, serverRows) in byServer)
        {
            foreach (var r in serverRows)
            {
                if (notes.TryGetValue((serverId, r.CollectorName), out var note))
                {
                    r.LatestRunNote = note;
                }
            }
        }
    }

    /// <summary>Maps one row of <see cref="FleetCollectionHealthByServerSql"/> or its composed twin (ordinals 0-13) to a
    /// <see cref="CollectorHealthRow"/>. Only the fields <see cref="CollectorHealthRow.HealthStatus"/> and
    /// <see cref="CollectorHealthRow.RegressedFromProductive"/> read are populated (#4226), since the cards and status bar
    /// render no exemplar message or note.</summary>
    internal static CollectorHealthRow MapFleetByServerRow(System.Data.Common.DbDataReader reader) => new()
    {
        CollectorName = reader.GetString(1),
        TotalRuns = reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
        SuccessCount = reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3)),
        ErrorCount = reader.IsDBNull(4) ? 0 : Convert.ToInt64(reader.GetValue(4)),
        LastSuccessTime = reader.IsDBNull(5) ? null : reader.GetDateTime(5),
        PermissionDeniedCount = reader.IsDBNull(6) ? 0 : Convert.ToInt64(reader.GetValue(6)),
        LastRunTime = reader.IsDBNull(7) ? null : reader.GetDateTime(7),
        AbandonedCount = reader.IsDBNull(8) ? 0 : Convert.ToInt64(reader.GetValue(8)),
        ExtensionMissingCount = reader.IsDBNull(9) ? 0 : Convert.ToInt64(reader.GetValue(9)),
        LastNonSkipTime = reader.IsDBNull(10) ? null : reader.GetDateTime(10),
        LastProductiveTime = reader.IsDBNull(11) ? null : reader.GetDateTime(11),
        /* Appended (#4812): the newest run's partial-database-failure note, which the band reads. Left unmapped,
           the Overview card would band a collector that lost half its databases HEALTHY beside its own tab's
           WARNING. */
        LatestRunNote = reader.IsDBNull(13) ? null : reader.GetString(13),
        /* #6828: the aggregate already selects it (ordinal 12). Left unmapped, the card banded a collector that stopped storing rows HEALTHY. */
        LastZeroRowStreakBreakTime = reader.IsDBNull(12) ? null : reader.GetDateTime(12),
    };

    /// <summary>Maps one row of the per-server health projection (<see cref="CollectionHealthSql"/>) to a
    /// <see cref="CollectorHealthRow"/>. The projection is read positionally through this one mapper, so the ordinals
    /// must match it exactly.</summary>
    private static CollectorHealthRow MapHealthRow(NpgsqlDataReader reader) => new()
    {
        CollectorName = reader.GetString(0),
        TotalRuns = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
        SuccessCount = reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
        ErrorCount = reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3)),
        AvgDurationMs = reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4)),
        LastSuccessTime = reader.IsDBNull(5) ? null : reader.GetDateTime(5),
        LastRunTime = reader.IsDBNull(6) ? null : reader.GetDateTime(6),
        LastError = reader.IsDBNull(7) ? null : reader.GetString(7),
        LastErrorTime = reader.IsDBNull(8) ? null : reader.GetDateTime(8),
        PermissionDeniedCount = reader.IsDBNull(9) ? 0 : Convert.ToInt64(reader.GetValue(9)),
        YieldCount = reader.IsDBNull(10) ? 0 : Convert.ToInt64(reader.GetValue(10)),
        LastNote = reader.IsDBNull(11) ? null : reader.GetString(11),
        NoteCount = reader.IsDBNull(12) ? 0 : Convert.ToInt64(reader.GetValue(12)),
        /* #1852: a NULL flag reads as "no inventory to go on", which is the same silence an install with no size
           stats gets. */
        TargetHasUserDatabases = !reader.IsDBNull(13) && Convert.ToInt64(reader.GetValue(13)) != 0,
        /* Appended (#2804). A real aggregate, never a NULL placeholder: an abandoned cycle is data loss. */
        AbandonedCount = reader.IsDBNull(14) ? 0 : Convert.ToInt64(reader.GetValue(14)),
        /* Appended (#3240). Computed for the same reason: the band it feeds must agree between the
           per-server grid and the fleet rollups. */
        ExtensionMissingCount = reader.IsDBNull(15) ? 0 : Convert.ToInt64(reader.GetValue(15)),
        /* Appended (#3819). Computed for the reason the two counts above are: the band floor they feed
           must agree between the grid and the fleet total. */
        LastNonSkipTime = reader.IsDBNull(16) ? null : reader.GetDateTime(16),
        LastProductiveTime = reader.IsDBNull(17) ? null : reader.GetDateTime(17),
        /* Appended (#4748). So the band agrees between the grid and the fleet total. */
        LatestRunNote = reader.IsDBNull(18) ? null : reader.GetString(18),
        /* Appended (#5646): the newest runs' success streak, the band's recovery input. */
        TrailingSuccessRuns = reader.IsDBNull(19) ? 0 : Convert.ToInt64(reader.GetValue(19)),
        /* Appended (#6828): the quiet streak's break, so the grid bands a collector that stopped storing rows as the card does. */
        LastZeroRowStreakBreakTime = reader.IsDBNull(20) ? null : reader.GetDateTime(20),
    };

    /// <summary>
    /// The Collection Log grid's row cap. <see cref="GetRecentCollectionLogAsync"/> binds it to <see cref="RecentCollectionLogSql"/>'s
    /// <c>LIMIT $4</c>, and the tab names the same number to the "Showing since" note (#4966): a read that returned this many
    /// runs names its oldest one, since the grid reaches back no further.
    /// </summary>
    public const int CollectionLogRowCap = 500;

    /// <summary>
    /// The per-collector drill's window in hours (the trailing 7 days), the default of
    /// <see cref="GetCollectionLogByCollectorAsync(int, string, int, CancellationToken)"/> and the source of the drill window's
    /// start and end for both its read and the "Showing since" probe (#4966). The read has no row cap.
    /// </summary>
    public const int CollectionLogDrillHours = 168;

    /// <summary>
    /// Where this server's collection log starts for the window (#4966), through <see cref="DataWindowFloor"/> over
    /// <see cref="DataWindowFloor.Source.ForCollectionLog"/>: the later of the server's first collection and the log's
    /// retention edge, or its first run in the window if that is earlier. Null when the window holds no logged run,
    /// lies wholly before the coverage, or is 90 minutes or less (the probe starts no query for one).
    /// </summary>
    public Task<DateTime?> GetCollectionLogDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectionLog(), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>
    /// Collection_log entries for one server between the window's naive-UTC bounds, newest first
    /// (<see cref="CollectionLogRowCap"/>-row cap). Feeds the Collection Log grid only: the Duration Trends chart reads
    /// its own buckets (<see cref="GetCollectorDurationTrendAsync"/>, #4966). A custom From/To bounds exactly, as
    /// <see cref="GetDistinctWaitTypesAsync"/> does.
    /// </summary>
    public async Task<List<CollectionLogRow>> GetRecentCollectionLogAsync(int serverId, DateTime startUtc, DateTime endUtc, int maxRows = CollectionLogRowCap, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(RecentCollectionLogSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = maxRows });

        return await ReadCollectionLogAsync(command, cancellationToken);
    }

    /// <summary>
    /// The bucket width in minutes the Duration Trends chart reads at (#4966): the shared ladder's narrowest width that keeps
    /// the range within <see cref="TrendBudget.Chart"/>'s point budget, sized like <see cref="GetCpuUtilizationAsync"/> and
    /// the blocking trends (one series). A function of its own so a test holds it to the shared helper without a store.
    /// </summary>
    public static int CollectorDurationBucketMinutes(DateTime startUtc, DateTime endUtc)
    {
        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        return TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);
    }

    /// <summary>
    /// The Duration Trends chart's feed (#4966): per collector and bucket, the longest and average duration of the successful
    /// runs and their count over the whole range (<see cref="CollectorDurationTrendSql"/>), in collector then time order.
    /// Read beside <see cref="GetRecentCollectionLogAsync"/> because the grid's page holds only the newest
    /// <see cref="CollectionLogRowCap"/> runs. Each bucket is <see cref="CollectorDurationBucketMinutes"/> wide.
    /// </summary>
    public async Task<List<CollectorDurationBucket>> GetCollectorDurationTrendAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(CollectorDurationTrendSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = CollectorDurationBucketMinutes(startUtc, endUtc) });

        var items = new List<CollectorDurationBucket>();
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            /* MAX and AVG read type-agnostically (an integer column's AVG is numeric); COUNT is bigint. The WHERE keeps NULL durations out,
               so no bucket here has a NULL maximum or average. */
            items.Add(new CollectorDurationBucket(
                reader.GetString(0),
                reader.GetDateTime(1),
                Convert.ToInt32(reader.GetValue(2)),
                Convert.ToDouble(reader.GetValue(3)),
                reader.GetInt64(4)));
        }

        return items;
    }

    /// <summary>
    /// Collection_log entries for a specific collector on one server, most recent first, from <paramref name="hoursBack"/> hours
    /// before now. Copied from Lite's <c>GetCollectionLogByCollectorAsync</c>. Reads the window
    /// <see cref="GetCollectionLogByCollectorAsync(int, string, DateTime, DateTime, CancellationToken)"/> takes, with one clock read for both bounds.
    /// </summary>
    public Task<List<CollectionLogRow>> GetCollectionLogByCollectorAsync(int serverId, string collectorName, int hoursBack = CollectionLogDrillHours, CancellationToken cancellationToken = default)
    {
        var endUtc = DateTime.UtcNow;
        return GetCollectionLogByCollectorAsync(serverId, collectorName, endUtc.AddHours(-hoursBack), endUtc, cancellationToken);
    }

    /// <summary>
    /// Collection_log entries for a specific collector on one server between <paramref name="startUtc"/> and
    /// <paramref name="endUtc"/> (naive UTC, both inclusive), most recent first, with no row cap. Feeds the CollectionLogWindow
    /// drill. Bounded on both sides like <see cref="GetRecentCollectionLogAsync"/> so the list, the
    /// <see cref="GetCollectionLogDataStartAsync"/> probe and its note describe the same window (#4966).
    /// </summary>
    public async Task<List<CollectionLogRow>> GetCollectionLogByCollectorAsync(int serverId, string collectorName, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(CollectionLogByCollectorSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = collectorName });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });

        return await ReadCollectionLogAsync(command, cancellationToken);
    }

    /// <summary>The runs <see cref="StripRunsSql"/> reads.</summary>
    public async Task<PerformanceMonitor.Ui.StripRuns> GetStripRunsAsync(int serverId, string collectorName, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(StripRunsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = collectorName });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });

        var (looked, all) = (new List<DateTime>(), new List<DateTime>());
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            all.Add(reader.GetDateTime(0));
            if (reader.GetBoolean(1)) looked.Add(reader.GetDateTime(0));
        }

        return new(looked, all);
    }

    /// <summary>
    /// #4825: the run records a manual <c>purge_now</c> writes. The purge is fleet-wide, so they sit under server_id 0
    /// (<c>DarlingObservability.FleetServerId</c>) as <c>data_retention</c> rows: the sweep totals, then (TimescaleDB) the
    /// <c>, raw tables:</c> line, both led by "Manual purge (purge_now". Oldest first. $1 is <c>startedAtUtc</c>
    /// (naive UTC).
    /// </summary>
    public const string ManualPurgeRunRecordsSql = """
        SELECT
            collection_time,
            status,
            error_message,
            rows_collected,
            duration_ms
        FROM collect.collection_log
        WHERE server_id = 0
        AND   collector_name = 'data_retention'
        AND   collection_time >= $1
        AND   error_message LIKE 'Manual purge (purge_now%'
        ORDER BY collection_time
        """;

    /// <summary>
    /// The manual purge's run records written at or after <paramref name="sinceUtc"/> (<see cref="ManualPurgeRunRecordsSql"/>),
    /// oldest first. <paramref name="sinceUtc"/> is the service's <c>startedAtUtc</c>, bound as naive UTC.
    /// </summary>
    public async Task<List<ManualPurgeRunRecord>> GetManualPurgeRunRecordsAsync(DateTime sinceUtc, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(ManualPurgeRunRecordsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(sinceUtc, DateTimeKind.Unspecified),
        });

        var items = new List<ManualPurgeRunRecord>();
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new ManualPurgeRunRecord(
                reader.GetDateTime(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : Convert.ToInt32(reader.GetValue(3)),
                reader.IsDBNull(4) ? null : Convert.ToInt32(reader.GetValue(4))));
        }

        return items;
    }

    private static long PhaseMs(NpgsqlDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? 0 : Convert.ToInt64(reader.GetValue(ordinal));

    /// <summary>Shared reader for the two collection-log projections (identical column list).</summary>
    private static async Task<List<CollectionLogRow>> ReadCollectionLogAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var items = new List<CollectionLogRow>();
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new CollectionLogRow
            {
                CollectorName = reader.GetString(0),
                CollectionTime = reader.GetDateTime(1),
                DurationMs = reader.IsDBNull(2) ? null : Convert.ToInt32(reader.GetValue(2)),
                SqlDurationMs = reader.IsDBNull(3) ? null : Convert.ToInt32(reader.GetValue(3)),
                DuckDbDurationMs = reader.IsDBNull(4) ? null : Convert.ToInt32(reader.GetValue(4)),
                RowsCollected = reader.IsDBNull(5) ? null : Convert.ToInt32(reader.GetValue(5)),
                Status = reader.GetString(6),
                ErrorMessage = reader.IsDBNull(7) ? null : reader.GetString(7),
                ServerName = reader.IsDBNull(8) ? null : reader.GetString(8),
                ReadSource = reader.IsDBNull(9) ? null : reader.GetString(9),
                /* #12805: get_collection_log's sql_store_ms, the same sum of the stored fetch phases: null when the run fetched nothing. */
                SqlStoreMs = reader.IsDBNull(10) && reader.IsDBNull(12)
                    ? null
                    : PhaseMs(reader, 10) + PhaseMs(reader, 11) + PhaseMs(reader, 12) + PhaseMs(reader, 13),
            });
        }

        return items;
    }
}

/// <summary>
/// One <c>data_retention</c> run record a manual <c>purge_now</c> wrote to collection_log (#4825): the sweep's totals
/// line, or the raw-table line (text contains <c>, raw tables:</c>). <see cref="ErrorMessage"/> carries the summary
/// text for every status, not only failures.
/// </summary>
public sealed record ManualPurgeRunRecord(
    DateTime CollectionTime, string Status, string? ErrorMessage, int? RowsCollected, int? DurationMs);

/// <summary>
/// One collector's successful runs in one bucket of the Duration Trends chart (#4966). <see cref="BucketStart"/> is
/// the bucket's start in naive UTC, clamped to the range's start for the first bucket. The chart draws
/// <see cref="MaxDurationMs"/>, so a slow run shows however wide the bucket is.
/// </summary>
public sealed record CollectorDurationBucket(
    string CollectorName, DateTime BucketStart, int MaxDurationMs, double AvgDurationMs, long RunCount);

/// <summary>
/// One Collection Log row. <see cref="CollectionTimeFormatted"/> routes the naive-UTC time through
/// <see cref="ViewerTimeHelper.ForDisplay"/>, and the chart plots <c>CollectionTime</c> as X (#4766).
/// <see cref="DuckDbDurationMs"/> keeps its column name but records the Postgres write phase, labeled "Store (ms)".
/// </summary>
public class CollectionLogRow
{
    public string CollectorName { get; set; } = "";
    public string? ServerName { get; set; }
    public DateTime CollectionTime { get; set; }
    public int? DurationMs { get; set; }
    public int? SqlDurationMs { get; set; }

    /// <summary>Stored under the legacy <c>duckdb_duration_ms</c> column name; in the Darling store it
    /// carries the Postgres storage-phase milliseconds. Surfaced as the grid's "Store (ms)" column.</summary>
    public int? DuckDbDurationMs { get; set; }

    /// <summary>#12805: the part of <see cref="SqlDurationMs"/> spent against the monitoring store, or null when the run did no deferred fetch.</summary>
    public long? SqlStoreMs { get; set; }

    public string SqlStoreFormatted => SqlStoreMs is long ms ? $"{ms} ms" : "--";
    public int? RowsCollected { get; set; }
    public string Status { get; set; } = "";
    public string? ErrorMessage { get; set; }

    /// <summary>#6254: where this run's Query Store rows were read from (for example <c>replica 12, primary 2</c>), or null: every run of a server with the
    /// replica setting off, every collector but Query Store, and every run stored before the column existed.</summary>
    public string? ReadSource { get; set; }

    /// <summary>#6254: the grids' message cell, <see cref="ErrorMessage"/> with the run's read source after it when it has one. Identical to
    /// <see cref="ErrorMessage"/> (blank for none) when it has none. Shared wording with the health views' Note column.</summary>
    public string MessageFormatted => CollectorHealthClassifier.FormatRunMessage(ErrorMessage, ReadSource);

    /// <summary>#7416: the Error cell. The stored message is an error only on a row that did not succeed, so a run's notes stay out of it.</summary>
    public string ErrorFormatted => CollectorHealthClassifier.FormatRunError(Status, ErrorMessage);

    /// <summary>#7416: the Note cell. The notes a successful run left, with the run's read source after them when it has one.</summary>
    public string NoteFormatted => CollectorHealthClassifier.FormatRunNoteCell(Status, ErrorMessage, ReadSource);

    public string CollectionTimeFormatted => ViewerTimeHelper.FormatForDisplay(CollectionTime, "yyyy-MM-dd HH:mm:ss");

    public string DurationFormatted => DurationMs.HasValue
        ? (DurationMs.Value < 1000 ? $"{DurationMs.Value} ms" : $"{DurationMs.Value / 1000.0:F1} s")
        : "";

    public string SqlDurationFormatted => SqlDurationMs.HasValue ? $"{SqlDurationMs.Value} ms" : "";

    public string DuckDbDurationFormatted => DuckDbDurationMs.HasValue ? $"{DuckDbDurationMs.Value} ms" : "";
}

/// <summary>
/// One Health Summary row. <see cref="HealthStatus"/> delegates to <see cref="CollectorHealthClassifier"/> (#1573) so
/// Lite, viewer and service band identically, with cadence from <see cref="CollectorScheduleDefaults"/>. The UtcNow
/// arithmetic in <see cref="HoursSinceLastSuccess"/> is right on naive UTC because subtraction ignores Kind.
/// </summary>
public class CollectorHealthRow
{
    public string CollectorName { get; set; } = "";
    public long TotalRuns { get; set; }
    public long SuccessCount { get; set; }
    public long ErrorCount { get; set; }
    public double AvgDurationMs { get; set; }
    public DateTime? LastSuccessTime { get; set; }
    public DateTime? LastRunTime { get; set; }
    public string? LastError { get; set; }
    public DateTime? LastErrorTime { get; set; }
    public long PermissionDeniedCount { get; set; }

    /// <summary>Runs skipped because a PostgreSQL extension the collector declares is not installed
    /// (#3240) — the <c>EXTENSION_MISSING</c> status split out of PERMISSIONS so an uninstalled optional
    /// extension stops banding NO_PERMISSIONS. Always 0 for SQL Server collectors.</summary>
    public long ExtensionMissingCount { get; set; }

    /* ── Regressed from productive (#3819) ────────────────────────────────────────────────────────
       A named skip on a collector that had been producing is a different fact from the same status on
       one that never has. These two instants are what tells them apart; the
       predicate below is composed from the shared classifier so this grid, the service's MCP tool and
       Lite's grid cannot answer differently. The SENTENCE that names the rows and the status stays with
       the two surfaces that have a rows_stored to count and a field to render it in. */

    /// <summary>
    /// The newest run whose status was not one of <c>CollectorRuntimePrecondition.NamedSkipStatuses</c>
    /// (<c>last_non_skip_time</c>), the instant the current skip streak began after. Null when every run in the
    /// window was a skip.
    /// </summary>
    public DateTime? LastNonSkipTime { get; set; }

    /// <summary>
    /// The newest run that stored anything (<c>last_productive_time</c>). Its order against
    /// <see cref="LastNonSkipTime"/> separates a regression from two unrelated facts.
    /// </summary>
    public DateTime? LastProductiveTime { get; set; }

    /// <summary>
    /// Whether this collector was producing rows and now reports a named skip every cycle (#3819). The benign skip
    /// bands in <see cref="HealthStatus"/> need a window with no success, which a regressed collector's window lacks.
    /// </summary>
    public bool RegressedFromProductive => CollectorHealthClassifier.RegressedFromProductive(
        LastRunTime, LastNonSkipTime, LastProductiveTime);

    /// <summary>
    /// #6828: the newest run that was NOT a zero-row SUCCESS (<c>last_zero_row_streak_break_time</c>), the instant the current quiet
    /// streak began after. The input <see cref="TrailingZeroRowSuccessRuns"/> is estimated from, as the service's fleet card does.
    /// </summary>
    public DateTime? LastZeroRowStreakBreakTime { get; set; }

    /// <summary>
    /// #6828: how many runs, counting back from the newest, were SUCCESS with zero rows, estimated like the service's
    /// fleet read (<see cref="CollectorHealthClassifier.EstimateTrailingZeroRowSuccessRuns"/>) at the cadence
    /// <see cref="ViewerDataService.ApplyScheduledFrequencies"/> stamped.
    /// </summary>
    public long TrailingZeroRowSuccessRuns => ObservedQuietRuns
        ?? CollectorHealthClassifier.EstimateTrailingZeroRowSuccessRuns(
            LastRunTime, LastZeroRowStreakBreakTime, TotalRuns, FrequencyMinutes);

    /// <summary>
    /// #7242: the exact count of zero-row runs after <see cref="LastZeroRowStreakBreakTime"/>, set for the rows the
    /// activity quiet bar turns on (<see cref="CollectorHealthClassifier.NeedsObservedQuietRuns"/>) and null otherwise.
    /// The estimate above divides elapsed time by the cadence, which counts hours the service was stopped.
    /// </summary>
    internal long? ObservedQuietRuns { get; set; }

    /// <summary>
    /// #7242: the gaps between those runs, set with <see cref="ObservedQuietRuns"/>. The observed quiet time the bar is measured in is
    /// the sum of the gaps, each counted at most three intervals (an hour at least), read at the cadence this row is banded against.
    /// </summary>
    internal ObservedQuietGaps? ObservedQuietGaps { get; set; }

    /// <summary>
    /// #6828: whether this collector was producing rows and now records SUCCESS with zero rows every cycle (#3885),
    /// matching the WARNING band <c>get_collection_health</c> gives it. Event and on-load collectors are excluded
    /// inside the shared predicate.
    /// </summary>
    public bool ProducedThenStopped => CollectorHealthClassifier.ProducedThenStopped(
        CollectorName, TrailingZeroRowSuccessRuns, LastProductiveTime, FrequencyMinutes,
        ObservedQuietGaps?.Minutes(FrequencyMinutes));

    /// <summary>Whether the server this row was read for reports Always On as off. Stamped by the fleet read, false for a row built outside it.</summary>
    internal bool ServerAlwaysOnOff { get; set; }

    /// <summary>#6828: an Always On collector, HEALTHY, on a server with Always On off, which <c>get_collection_health</c> lists as not_collected.</summary>
    internal bool NotCollected => EngineGated || CollectorHealthClassifier.IsNotCollectedWhenAlwaysOnOff(CollectorName, HealthStatus, ServerAlwaysOnOff);

    /// <summary>#6912: this collector does not run on the server's engine, so whatever it logged before the gate existed reads as not collected. Stamped by the fleet read.</summary>
    internal bool EngineGated { get; set; }

    /// <summary>#6912: the engine's own sentence for a gated collector (<see cref="CollectorEngineCapability.NotCollectedMessage"/>, the one
    /// <c>get_collection_health</c> lists beside <c>not_collected</c>), shown in the Note column. Null for a collector the engine runs.</summary>
    internal string? EngineNotCollectedMessage { get; set; }

    /// <summary>#6912: the word the Status column shows. A collector the server's engine does not run reads <c>not_collected</c>, as
    /// <c>get_collection_health</c> lists it, whatever band the runs it logged before the gate existed left it. Every other row shows its band.</summary>
    public string DisplayStatus => EngineGated ? EngineNotCollectedStatus : HealthStatus;

    /// <summary>The status word <c>get_collection_health</c> uses for a collector the engine does not run.</summary>
    internal const string EngineNotCollectedStatus = CollectorRuntimePrecondition.NotCollectedStatusWord;

    /// <summary>1s lock-timeout yields (#1805) — deliberate, benign, counted apart from errors.</summary>
    public long YieldCount { get; set; }

    /// <summary>Runs the #2673 whole-server wall-clock budget gave up on (#2804). Counted apart from
    /// errors for the same reason <see cref="YieldCount"/> is — a guard firing is not a fault — but unlike
    /// a yield it is data LOSS: the cycle stored nothing and advanced no watermark.</summary>
    public long AbandonedCount { get; set; }

    /// <summary>
    /// The note a non-failing run left behind (#1837), such as an enumeration that yielded 0 items. Null for an ordinary
    /// run. Informational only, see <see cref="NoteFormatted"/>.
    /// </summary>
    public string? LastNote { get; set; }

    /// <summary>How many of <see cref="TotalRuns"/> carried a <see cref="LastNote"/>.</summary>
    public long NoteCount { get; set; }

    /// <summary>
    /// The note the collector's newest run left (#4748), or null. Unlike <see cref="LastNote"/>, the newest note in the
    /// window from any run, a clean run after a partial-failure cycle clears it. The band reads it
    /// (<see cref="CollectorHealthClassifier.Classify"/>) because a cycle that lost half or more of its databases still
    /// records SUCCESS and the note is the only record of the loss.
    /// </summary>
    public string? LatestRunNote { get; set; }

    /// <summary>
    /// #5646: how many of the collector's newest runs in a row succeeded, counted to
    /// <see cref="CollectorHealthClassifier.RecoveryTrailingSuccessRuns"/> and no further. The per-server read sets it
    /// from the newest runs (full timestamp precision, then the unique log id). Rows from plain aggregates (the fleet
    /// roll-up) start at 0 and the roll-up sets it (#5666) where the band could change.
    /// </summary>
    public long TrailingSuccessRuns { get; set; }

    /// <summary>#5646: the "recovered" sentence for a collector the recovery rule kept off WARNING, or null. Only
    /// a row whose displayed <see cref="HealthStatus"/> is HEALTHY carries it, so a row another rung bands
    /// (abandon rate, lost databases, stopped, regression) never does. Display text only; it carries the last
    /// failure time.</summary>
    public string? RecoveredNote => CollectorHealthClassifier.FormatRecoveredNote(
        HealthStatus, TotalRuns, ErrorCount, TrailingSuccessRuns, LastErrorTime, FrequencyMinutes);

    /// <summary>
    /// #1852: whether the store saw user databases on this target inside the health window (<c>has_user_databases</c>),
    /// which tells a legitimately empty server from one enumerating nothing despite having databases. False also covers
    /// "no inventory" (a NULL in the fleet read). Informational like <see cref="LastNote"/>: <see cref="HealthStatus"/> never sees it.
    /// </summary>
    public bool TargetHasUserDatabases { get; set; }

    public double FailureRatePercent => TotalRuns > 0 ? (double)ErrorCount / TotalRuns * 100 : 0;

    /// <summary>Share of runs the #2673 budget abandoned (#2804) — its own rate, not folded into
    /// <see cref="FailureRatePercent"/>, because the two carry very different thresholds and merging
    /// them would report a 2%-abandoning collector as a 2%-erroring one.</summary>
    public double AbandonRatePercent => TotalRuns > 0 ? (double)AbandonedCount / TotalRuns * 100 : 0;
    public double HoursSinceLastSuccess => LastSuccessTime.HasValue
        ? (DateTime.UtcNow - LastSuccessTime.Value).TotalHours
        : 999;

    /// <summary>Hours since the newest run of any status, the input of <see cref="CollectorHealthClassifier"/>'s STOPPED band.
    /// Unlike <see cref="HoursSinceLastSuccess"/>, a collector that keeps failing has a small value here and one that
    /// stopped being invoked has a large one. Falls back to <see cref="HoursSinceLastSuccess"/> when the column is unset, so
    /// it never reads more dormant than the success clock says.</summary>
    public double HoursSinceLastRun => LastRunTime.HasValue
        ? (DateTime.UtcNow - LastRunTime.Value).TotalHours
        : HoursSinceLastSuccess;

    /// <summary>The cadence, through <c>EffectiveRecurringIntervalMinutes</c> (#4000) so an on-load collector's 0 bands as
    /// daily. An unknown name keeps 0 (classifier floors), since daily would keep a dark collector HEALTHY too long.
    /// <para>#4999: a stamped <see cref="EffectiveFrequencyMinutes"/> wins, so this band, the fleet roll-up and
    /// get_collection_health judge one interval.</para></summary>
    internal int FrequencyMinutes =>
        EffectiveFrequencyMinutes
        ?? (CollectorScheduleDefaults.All.TryGetValue(CollectorName, out var schedule)
            ? CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(schedule.FrequencyMinutes)
            : 0);

    /// <summary>#5666: whether the newest-runs streak could move this row's band
    /// (<see cref="CollectorHealthClassifier.RecoveryCouldChangeBand"/>), over the same inputs <see cref="HealthStatus"/> reads.</summary>
    internal bool RecoveryCouldChangeBand => CollectorHealthClassifier.RecoveryCouldChangeBand(
        TotalRuns, LadderSuccessCount, LadderErrorCount, PermissionDeniedCount, ExtensionMissingCount, AbandonedCount,
        HoursSinceLastSuccess, HoursSinceLastRun, FrequencyMinutes, LatestRunNote);

    /// <summary>
    /// #4999: the interval in minutes this collector is scheduled at on the row's server, as
    /// <see cref="ViewerDataService.ApplyScheduledFrequencies"/> resolves it, or null when nothing resolved one. Set inside the
    /// read that builds the row because the fleet read is cached and its rows are shared between callers.
    /// </summary>
    internal int? EffectiveFrequencyMinutes { get; set; }

    /// <summary>
    /// #9101: the success count the ladder reads (<see cref="CollectorHealthClassifier.SuccessCountForLadder"/>): zero when
    /// the window's successes all stored nothing and every run since is EXTENSION_MISSING, else <see cref="SuccessCount"/>.
    /// </summary>
    internal long LadderSuccessCount => CollectorHealthClassifier.SuccessCountForLadder(
        TotalRuns, SuccessCount, ExtensionMissingCount, LastRunTime, LastNonSkipTime, LastProductiveTime,
        CollectorName, HoursSinceLastSuccess, FrequencyMinutes, ErrorCount, HoursSinceLastNonSkip);

    /// <summary>#12407: hours since the newest run that was not a named skip (an error or a success), 999 when there is none.</summary>
    internal double HoursSinceLastNonSkip => LastNonSkipTime.HasValue
        ? (DateTime.UtcNow - LastNonSkipTime.Value).TotalHours
        : 999;

    /// <summary>#12407: the error count the ladder reads (<see cref="CollectorHealthClassifier.ErrorCountForLadder"/>): zero for a
    /// Performance Insights collector whose window ends in the setup state, else <see cref="ErrorCount"/>.</summary>
    internal long LadderErrorCount => CollectorHealthClassifier.ErrorCountForLadder(
        TotalRuns, SuccessCount, ErrorCount, ExtensionMissingCount, LastRunTime, LastNonSkipTime,
        CollectorName, HoursSinceLastNonSkip, FrequencyMinutes);

    /// <summary>
    /// The row's band: the shared ladder's verdict with #3819's regression floor applied over it (WARNING where the ladder
    /// said HEALTHY and this collector stopped producing). Applied outside <c>Classify</c> because that signature takes
    /// run-class counts and the newest run's note (#4748), nothing about output, a discipline both suites pin.
    /// </summary>
    public string HealthStatus => NoRunInWindow ? CollectorDetailNote.NoRunStatus(LastRunTime.HasValue) : CollectorHealthClassifier.BandWithRegression(
        CollectorHealthClassifier.Classify(
            TotalRuns, LadderSuccessCount, LadderErrorCount, PermissionDeniedCount, ExtensionMissingCount, AbandonedCount,
            HoursSinceLastSuccess, HoursSinceLastRun, FrequencyMinutes, LatestRunNote, TrailingSuccessRuns),
        RegressedFromProductive || ProducedThenStopped);

    /// <summary>#13585: an enabled collector with a run time and no run in the health window. The row has no durations and is no health row.</summary>
    public bool NoRunInWindow { get; init; }

    public string AvgDurationFormatted => NoRunInWindow ? "" : AvgDurationMs < 1000
        ? $"{AvgDurationMs:F0} ms"
        : $"{AvgDurationMs / 1000:F1} s";

    /* #12805: the figures the web's Collectors table carries beyond the health aggregate. Set by
       ViewerDataService.ApplyCollectorCostAsync and null until it has read them, so a failed read shows no value, never 0. */
    public double? P95DurationMs { get; set; }
    public long? RowsStored { get; set; }
    public long? RunsWithRows { get; set; }
    internal DateTime? LastDeniedTime { get; set; }
    internal long SessionMissingCount { get; set; }
    internal string? CurrentStatus { get; set; }

    public string P95DurationFormatted => NoRunInWindow ? "" : P95DurationMs is not double p95 ? "--"
        : p95 < 1000 ? $"{p95:F0} ms" : $"{p95 / 1000:F1} s";

    /// <summary>#12805: <c>get_collection_health</c>'s <c>output_finding</c>, from the same shared formatter. Null until the cost read ran.</summary>
    public string? OutputFinding =>
        RowsStored is not long stored || string.Equals(HealthStatus, CollectorHealthClassifier.ExtensionMissing, StringComparison.Ordinal)
            ? null
            : CollectorHealthClassifier.FormatOutputFindingForCollector(
                    CollectorName,
                    stored, TotalRuns,
                    CollectorHealthClassifier.DeniedSinceLastSuccess(PermissionDeniedCount, ErrorCount, LastSuccessTime, LastDeniedTime),
                    NoteCount,
                    faultedRuns: ErrorCount + SessionMissingCount,
                    bandedNoPermissions: string.Equals(HealthStatus, CollectorHealthClassifier.NoPermissions, StringComparison.Ordinal),
                    newestRunDidNotLook: CollectorHealthClassifier.IsDidNotLookNote(LatestRunNote))
                is { Length: > 0 } finding ? finding : null;

    /// <summary>#12805: <c>get_collection_health</c>'s <c>regression_finding</c>, from the same shared formatters.</summary>
    public string? AnyRegressionFinding =>
        RowsStored is not long stored ? null
        : RegressedFromProductive
            ? CollectorHealthClassifier.FormatRegressedFromProductiveFinding(stored, LastNonSkipTime, CurrentStatus, LastProductiveTime)
        : ProducedThenStopped
            ? CollectorHealthClassifier.FormatProducedThenStoppedFinding(stored, LastProductiveTime, TrailingZeroRowSuccessRuns)
        : null;

    public string LastSuccessFormatted => LastSuccessTime.HasValue
        ? ViewerTimeHelper.FormatForDisplay(LastSuccessTime.Value, "yyyy-MM-dd HH:mm:ss")
        : "Never";

    public string LastRunFormatted => LastRunTime.HasValue
        ? ViewerTimeHelper.FormatForDisplay(LastRunTime.Value, "yyyy-MM-dd HH:mm:ss")
        : "Never";

    public string LastErrorFormatted => LastErrorTime.HasValue
        ? ViewerTimeHelper.FormatForDisplay(LastErrorTime.Value, "yyyy-MM-dd HH:mm:ss")
        : "";

    /// <summary>#12805: the run time as <c>HH:MM</c> on the monitored server's clock, or null when the collector has none.</summary>
    public string? RunAt { get; set; }

    /// <summary>#12805: the next due time (UTC) of a collector with a run time, or null when it has none or is disabled.</summary>
    public DateTime? NextRunUtc { get; set; }

    public string NextRunFormatted => NextRunUtc.HasValue
        ? ViewerTimeHelper.FormatForDisplay(NextRunUtc.Value, "yyyy-MM-dd HH:mm:ss")
        : "";

    /// <summary>#12805: set only when a day was skipped.</summary>
    public string? SkippedDayNote { get; set; }

    /// <summary>
    /// The informational note plus its "all N runs" / "N of M runs" qualifier (#1837) and, for a persistently empty
    /// enumeration on a target with user databases, #1852's "target has user databases", or blank. Shared with Lite
    /// through <see cref="CollectorHealthClassifier.FormatCollectionNote"/>. Never feeds <see cref="HealthStatus"/>.
    /// </summary>
    public string NoteFormatted =>
        NoRunInWindow ? CollectorDetailNote.NoRunMessage(LastRunTime.HasValue) : EngineGated && EngineNotCollectedMessage is not null ? EngineNotCollectedMessage : CollectorHealthClassifier.FormatCollectionNoteForDisplay(LastNote, NoteCount, TotalRuns, CollectorName, TargetHasUserDatabases, RecoveredNote, ReadSource);

    /// <summary>#6254: where the newest Query Store run read its rows from (for example <c>replica 12, primary 2</c>), shown in the Note column.
    /// Null for every collector but Query Store and for every server with the replica setting off. Informational only: it never feeds <see cref="HealthStatus"/>.</summary>
    public string? ReadSource { get; set; }
}

/// <summary>
/// One row of <see cref="ViewerDataService.CollectionCaveatsSql"/> (#3691): a data family the analysis pass cannot read
/// on this server, and why. Feeds the Collection Health tab's "Analysis could not read these data families" section.
/// </summary>
public class CollectionCaveatRow
{
    public string Family { get; set; } = "";
    public string Reason { get; set; } = "";
    public DateTime FirstSeenUtc { get; set; }
    public DateTime LastSeenUtc { get; set; }

    public string FirstSeenFormatted => ViewerTimeHelper.FormatForDisplay(FirstSeenUtc, "yyyy-MM-dd HH:mm:ss");
    public string LastSeenFormatted => ViewerTimeHelper.FormatForDisplay(LastSeenUtc, "yyyy-MM-dd HH:mm:ss");
}
