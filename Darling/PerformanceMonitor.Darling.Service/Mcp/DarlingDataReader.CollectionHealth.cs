/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */


using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service;

namespace PerformanceMonitor.Darling.Service.Mcp;

/* #12489: the server list, collection health, schedule overrides, server properties and collection log reads. */
internal static partial class DarlingDataReader
{
    /* ─────────────────────────── discovery / health ─────────────────────────── */

    /// <summary>
    /// Names of the OTHER enabled registrations whose <c>machine_identity</c> equals the one on the row aliased <c>s</c>
    /// (#6351), as a text array (empty when none). Worked out at read time, never stored. NULL never matches. $-free.
    /// </summary>
    internal const string SameMachineAsColumnSql = """
        COALESCE((SELECT array_agg(COALESCE(NULLIF(m.display_name, ''), m.server_name) ORDER BY m.server_name)
                  FROM servers m
                  WHERE m.machine_identity = s.machine_identity AND m.server_id <> s.server_id
                    AND EXISTS (SELECT 1 FROM config.config_monitored_servers mc WHERE mc.server_id = m.server_id AND mc.is_enabled)), ARRAY[]::text[]) AS same_machine_as
        """;

    /// <summary>
    /// Every configured server plus its newest successful collection instant, the list_servers read. #9087: a server with collection
    /// off is a row too (<c>is_enabled</c> false). #8464: only a <c>SUCCESS</c> row counts (<see cref="CollectionRunSql.SuccessfulCollectorRun"/>),
    /// so failed attempts do not move <c>last_collection</c>. <c>created_date</c> rides along for <see cref="ServerListRow"/>'s
    /// retention rule (#3967). No parameters and no bare now(), so a test can pin the dialect ungated.
    /// <para>#6454: the definition (<c>config.config_monitored_servers</c>) is the truth for name and enabled, since the <c>servers</c>
    /// registry row mirrors it only on the next reload. Only a registry row that still has a definition is listed (the
    /// <c>DisableOrphanedServersSql</c> rule applied at once).</para>
    /// <para>#3976: a per-server LATERAL probe, not a correlated <c>MAX(collection_time)</c>, which any answer-preserving bound would
    /// still run over every chunk. <c>ORDER BY collection_time DESC LIMIT 1</c> (as in <c>ViewerDataService.ServerFreshnessSql</c>,
    /// #3895) stops at the newest chunk with a row. A dark-past-retention server still reads Offline through
    /// <see cref="ServerHealthClassifier.ClassifyFreshness(DateTime?, DateTime?, DateTime, DateTime)"/> (<c>DarkPastRetentionReadsOfflineTests</c>).</para>
    /// </summary>
    public const string ServerListSql = $"""
        SELECT
            s.server_id,
            s.server_name,
            COALESCE(NULLIF(c.name, ''), s.display_name) AS display_name,
            s.sql_major_version,
            latest.collection_time AS last_collection,
            s.engine_kind,
            s.postgres_major_version,
            s.created_date,
            s.sql_engine_edition,
            {SameMachineAsColumnSql},
            COALESCE(c.monthly_cost_usd, 0) AS monthly_cost_usd,
            {ConnectDownSinceSql.Healed} AS connect_down_since,
            s.last_connect_error,
            {CollectionAttemptSql.Attempted} AS attempted,
            c.is_enabled
        FROM servers s
        JOIN config.config_monitored_servers c ON c.server_id = s.server_id
        LEFT JOIN LATERAL
        (
            SELECT cl.collection_time
            FROM v_collection_log cl
            WHERE cl.server_id = s.server_id
            AND   {CollectionRunSql.SuccessfulCollectorRun}
            ORDER BY cl.collection_time DESC
            LIMIT 1
        ) AS latest ON TRUE
        ORDER BY s.server_name
        """;

    public static async Task<List<ServerListRow>> GetServerListAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken = default)
    {
        var rows = new List<ServerListRow>();
        await using var command = postgres.CreateCommand(ServerListSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ServerListRow(
                reader.GetInt32(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetInt32(3),
                reader.IsDBNull(4) ? null : reader.GetDateTime(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetInt32(6),
                reader.IsDBNull(7) ? null : reader.GetDateTime(7),
                reader.IsDBNull(8) ? null : reader.GetInt32(8),
                reader.IsDBNull(9) ? null : reader.GetFieldValue<string[]>(9),
                reader.GetDecimal(10),
                reader.IsDBNull(11) ? null : reader.GetDateTime(11),
                reader.IsDBNull(12) ? null : reader.GetString(12),
                reader.GetBoolean(13),
                reader.GetBoolean(14)));
        }

        return rows;
    }

    /// <summary>
    /// Per-collector 7-day health aggregate, Lite's <c>GetCollectionHealthAsync</c>: run, success and error counts, average / maximum /
    /// p95 run duration, last success/run/error times and the permission-denied count. SKIPPED counts as a healthy run. $1 server_id,
    /// $2 window start (naive UTC).
    /// <para>Columns are only APPENDED: both MCP surfaces and Lite's DuckDB read read this result set positionally. It is not
    /// column-identical to the viewer's <c>CollectionHealthSql</c>: the two duration statistics feed the tool's sweep-pressure arithmetic.</para>
    /// <para>#4955: the newest-row columns come from a LATERAL join through <c>idx_collection_log_watermark</c>, not ROW_NUMBER ranks over
    /// the whole week (<c>CollectionHealthKeyedLookupParityTests</c> holds the values). The aggregates read the raw columns because p95
    /// is an exact value the hourly rollup cannot give.</para>
    /// <para>#5810: p95 comes from a duration histogram, not <c>PERCENTILE_DISC ... WITHIN GROUP</c>, which forced a serial
    /// GroupAggregate with a per-collector tuplesort (<c>CollectionHealthP95HistogramLiveTests</c>). The value is identical.</para>
    /// </summary>
    public const string CollectionHealthSql = $"""
        WITH p95 AS
        (
            -- #5810: PERCENTILE_DISC(0.95) over the collector's non-NULL durations, computed from their
            -- histogram. PERCENTILE_DISC returns the value at 1-based sorted position ceil(0.95 * n), which is the
            -- smallest duration whose running count reaches 95% of n; "running * 20 >= timed * 19" is that test
            -- in integers, so no float rounding can move it off the exact answer. A collector with no timed run
            -- has no row here and reads NULL through the LEFT JOIN, as the aggregate did.
            SELECT
                collector_name,
                MIN(duration_ms) FILTER (WHERE running_runs * 20 >= timed_runs * 19) AS p95_duration_ms
            FROM
            (
                SELECT
                    collector_name,
                    duration_ms,
                    SUM(runs) OVER (PARTITION BY collector_name ORDER BY duration_ms) AS running_runs,
                    SUM(runs) OVER (PARTITION BY collector_name) AS timed_runs
                FROM
                (
                    SELECT
                        collector_name,
                        duration_ms,
                        COUNT(*) AS runs
                    FROM v_collection_log
                    WHERE server_id = $1
                    AND   collection_time >= $2
                    AND   {CollectionCycleRow.NotCycleRowSql}
                    AND   duration_ms IS NOT NULL
                    GROUP BY collector_name, duration_ms
                ) histogram
            ) running
            GROUP BY collector_name
        ),
        health AS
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
                -- #2460: the mean above describes a collector whose runs all cost about the same, and
                -- says nothing true about one whose runs come in two sizes. query_store on a dense shard
                -- reported a 13,834 ms average over 1,155 runs where 958 of them yielded nothing and cost
                -- ~36 ms, which puts the other 197 at ~80,900 ms EACH — each one on its own larger than
                -- the whole 60,000 ms sweep budget. duration_ms has been written per run since V2;
                -- nothing had ever read it as anything but a mean.
                --
                -- p95 rather than the max for the number a decision is made from: a max is one run, so a
                -- single pathological cycle would make a collector look permanently terrible for the rest
                -- of the window. p95 also scales itself to the sample — over 3,500 runs it discards the
                -- one bad cycle, and over the six runs a daily collector gets in a week it lands on the
                -- max, which is right, because with six samples there is no outlier anyone can afford to
                -- throw away. DISC rather than CONT so the answer is a duration some run actually took
                -- instead of an interpolation between the two modes, which would be a number describing
                -- no run at all — the exact defect this column exists to end. Both engines ignore NULL
                -- duration_ms here, as AVG already does. The same value as Lite's DuckDB read, which still
                -- calls PERCENTILE_DISC; here it comes from the p95 CTE above (#5810).
                MAX(duration_ms) AS max_duration_ms,
                MAX(CASE WHEN status IN ('SUCCESS', 'SKIPPED') THEN collection_time END) AS last_success_time,
                MAX(collection_time) AS last_run_time,
                -- The newest failure OUTRIGHT, text or not — "when did this last fail" means the run, not
                -- the message.
                MAX(CASE WHEN status IN ('ERROR', 'PERMISSIONS', 'EXTENSION_MISSING') THEN collection_time END) AS last_error_time,
                -- #4955: the instant the last_error lookup below starts from — the newest failure that
                -- CARRIED text. It can be older than last_error_time when a later failure was written with
                -- none, and it is the class (a failing status AND a message), not the status alone, so a
                -- SUCCESS row's note at the same instant cannot be the row the lookup lands on.
                MAX(CASE WHEN status IN ('ERROR', 'PERMISSIONS', 'EXTENSION_MISSING')
                          AND error_message IS NOT NULL
                         THEN collection_time END) AS last_failure_text_time,
                SUM(CASE WHEN status = 'PERMISSIONS' THEN 1 ELSE 0 END) AS permission_denied_count,
                SUM(CASE WHEN status = 'YIELDED' THEN 1 ELSE 0 END) AS yield_count,
                -- #4955: the instant the last_note lookup below starts from — the newest SUCCESS run that
                -- CARRIED a note (see last_note).
                MAX(CASE WHEN status = 'SUCCESS' AND error_message IS NOT NULL THEN collection_time END) AS last_note_time,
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
                -- #4955: the window's dearest single ITEM, whose run the fan-out lookup below reads
                -- (#2472). NULL when no run of the collector ever fanned out, which is most of them.
                MAX(slowest_item_ms) AS dearest_item_ms,
                -- #2804: runs the #2673 wall-clock budget abandoned. Appended LAST rather than placed beside
                -- yield_count, which is where it belongs by meaning: both MCP surfaces read this result set
                -- POSITIONALLY and Lite's DuckDB read mirrors these ordinals, so inserting mid-list would
                -- silently re-map every column after it in whichever surface was not edited in the same
                -- breath. An ABANDONED run was previously counted by total_runs and by nothing else, so it
                -- grew the failure-rate denominator while contributing nothing to the numerator.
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
                -- #3010: the newest DENIAL on its own, which is what dates the last_error slot above.
                -- last_error_time cannot stand in for it: that column is a MAX over ERROR and PERMISSIONS
                -- together, so on a collector carrying both it hands a reader an error's instant and lets
                -- them call it a denial. Compared against last_success_time this separates a collector
                -- still being refused from one whose refusals all predate a later success -- the exact
                -- distinction pg_deadlocks needed and no surface could make.
                --
                -- Appended LAST, like abandoned_count before it: both MCP surfaces read this result set
                -- POSITIONALLY and Lite's DuckDB read mirrors these ordinals, so a mid-list insert would
                -- silently re-map every column after it in whichever surface was not edited in the same
                -- breath.
                MAX(CASE WHEN status = 'PERMISSIONS' THEN collection_time END) AS last_denied_time,
                -- #3017: what the spend BOUGHT. Every other statistic on a health row describes cost --
                -- total_runs, the three durations, and the sweep-pressure roll-up built from them -- and the
                -- rows figure lived on get_collector_cost, a different tool over a different (hourly, fleet-
                -- wide) series. Correlating spend against output was a join a reader had to know to make.
                -- Measured: pg_deadlocks was the dearest collector on a managed store, 49,258,335 ms over
                -- 79,333 runs in seven days, and stored zero rows.
                --
                -- Read from THIS query's own window so cost and output cannot describe different runs. That
                -- is the same reason #3010's two instants come out of one aggregate: a rows figure taken
                -- from one window beside a duration taken from another composes into a ratio describing no
                -- collector that ever ran.
                --
                -- COALESCE so a zero is unambiguous at the STORE. Without it a collector whose every
                -- rows_collected is NULL returns NULL here, which a reader would have to guess between "this
                -- read did not measure output" and "it stored nothing" -- and the whole point of the column
                -- is that the second of those becomes a fact rather than an absence.
                COALESCE(SUM(rows_collected), 0) AS rows_stored,
                -- The DENOMINATOR's partner, and the honest half of a cost/output pair: 12 rows over 3 of
                -- 79,333 runs is a different collector from 12 rows over all of them. get_pg_blocking already
                -- reports captures_with_blocking beside captures_total for exactly this reason, off this same
                -- rows_collected > 0 test. total_runs above is the denominator; this is the numerator.
                --
                -- APPENDED, like every column since #2472: both MCP surfaces read this result set
                -- POSITIONALLY and Lite's DuckDB read mirrors these ordinals, so a mid-list insert would
                -- silently re-map every column after it in whichever surface was not edited in the same
                -- breath.
                SUM(CASE WHEN rows_collected > 0 THEN 1 ELSE 0 END) AS runs_with_rows,
                -- #3240: runs skipped because a PostgreSQL extension the collector DECLARES is not installed
                -- — the EXTENSION_MISSING status the fault mapper split out of PERMISSIONS, counted apart so
                -- the banding stops calling an uninstalled optional extension NO_PERMISSIONS. APPENDED, like
                -- every column since #2472, because this result set is read positionally.
                SUM(CASE WHEN status = 'EXTENSION_MISSING' THEN 1 ELSE 0 END) AS extension_missing_count,
                -- #3754: runs whose XE session was missing or could not be created - the SESSION_MISSING status
                -- the tolerant XE readers write for a permission-denied session read and, since #3754, the
                -- long-query reconcile writes for a session refused in every database. Until now this status
                -- reached this surface as total_runs and NOTHING else: not an error, not a success, not a
                -- denial, so a collector whose every run was SESSION_MISSING banded FAILING on the never-
                -- succeeded clock while the row said errors 0 and the output finding said it had read and
                -- found nothing. Counted apart from error_count on purpose - it is not fed to the band, whose
                -- capture-down story belongs to the self-alert - and fed with error_count to the output
                -- finding as the runs that could not read. APPENDED, like every column since #2472, because
                -- this result set is read positionally and Lite's DuckDB read mirrors the ordinals.
                SUM(CASE WHEN status = 'SESSION_MISSING' THEN 1 ELSE 0 END) AS session_missing_count,
                -- #3819: the instants that tell a collector which STOPPED producing apart from one that
                -- never produced here. The same named skip carries opposite meanings on those two rows, and
                -- until now the surface read both as the benign resting state -- which is how an install that
                -- took pg_statement_stats from 85% productive to EXTENSION_MISSING on 23 of 50 clusters was
                -- accepted by the countersign for 24 hours. APPENDED, like every column since #2472, because
                -- this result set is read positionally and Lite's DuckDB read mirrors the ordinals.
                --
                -- The instant the current skip streak began AFTER: the newest run that was NOT a named skip.
                -- The vocabulary is interpolated from CollectorRuntimePrecondition, which is where each of
                -- those statuses is declared, so this cannot ask about three of four after a fourth is split
                -- out. A NULL status counts as non-skip: it is not one of the declared skip words, and reading
                -- it as one would let an unwritten status manufacture a streak.
                MAX(CASE WHEN status IS NULL
                          OR status NOT IN ({CollectorRuntimePrecondition.NamedSkipStatusSqlList})
                         THEN collection_time END) AS last_non_skip_time,
                -- The newest run that stored anything. Off the same rows_collected > 0 test as runs_with_rows
                -- above, so productive means one thing on this row. Compared against last_non_skip_time it
                -- says the productivity sits BEFORE the streak rather than inside it, which is the ORDER that
                -- makes this a regression rather than two unrelated facts.
                MAX(CASE WHEN rows_collected > 0 THEN collection_time END) AS last_productive_time,
                -- #4955: the instant the trailing zero-row lookup below starts from — the newest run that
                -- BREAKS the streak #3885 counts, which is the negation of the zero-row success test that
                -- count is made of (see trailing_zero_row_success_runs). Inside a CASE WHEN so a run whose
                -- test is NULL (a NULL status) is no break, exactly as it never was one under MIN(CASE ...).
                MAX(CASE WHEN NOT (status = 'SUCCESS'
                                   AND COALESCE(rows_collected, 0) = 0
                                   AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql})
                         THEN collection_time END) AS last_streak_break_time
            FROM v_collection_log
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   {CollectionCycleRow.NotCycleRowSql}
            GROUP BY collector_name
        )
        """ + "\n" + CollectionHealthFinalSelectSql;

    private const string CollectionHealthFinalSelectSql = CollectionHealthStatements.FinalSelectSql;


    /// <summary>How long a per-server collection-health read is served from memory (#3856). The same 60 seconds as
    /// <see cref="DarlingFleetReader.CollectionHealthMemoLifetime"/>, read through it, so <c>get_collection_health</c> and
    /// <c>get_fleet_overview</c>'s collector dots cannot disagree about the same rows (#3735).</summary>
    internal static TimeSpan CollectionHealthMemoLifetime => DarlingFleetReader.CollectionHealthMemoLifetime;

    /// <summary>The memo the per-server 7-day collection-health read for <paramref name="postgres"/> is served
    /// through (#3856). Internal so a live test can ask the memo how many statements N racing
    /// <c>get_collection_health</c> calls actually cost the store.</summary>
    internal static PerServerCollectionHealthMemo CollectionHealthMemoFor(NpgsqlDataSource postgres) =>
        s_collectionHealthMemos.GetOrCreateValue(postgres);

    /// <summary>
    /// The per-collector 7-day health rows for one server, through the single-flight memo (#3856). <paramref name="nowUtc"/> is the
    /// freshness reference and the instant the window is cut from. The returned age is how many whole seconds older than it the
    /// reading is (0 when this call's own statement produced it).
    /// <para>A second memo, not a filter over the fleet rollup's: <see cref="DarlingFleetReader.FleetCollectionHealthSql"/> keeps no
    /// per-collector fact and refuses widening (#3735).</para>
    /// <para>The key is (server, window LENGTH), not the start (#3894): the caller cuts <c>DateTime.UtcNow.AddDays(-7)</c>, so a start
    /// in the key differed every call and the memo never hit.</para>
    /// </summary>
    internal static async Task<(List<CollectorHealth> Rows, int AgeSeconds)> GetCollectionHealthMemoizedAsync(
        NpgsqlDataSource postgres,
        int serverId,
        DateTime windowStartUtc,
        DateTime nowUtc,
        CancellationToken cancellationToken = default) =>
        await CollectionHealthMemoFor(postgres).GetAsync(
            serverId,
            windowStartUtc,
            nowUtc,
            (scanServerId, scanWindowStart, scanToken) =>
                GetCollectionHealthAsync(postgres, scanServerId, scanWindowStart, scanToken),
            cancellationToken);

    /// <summary>
    /// #6254: the newest Query Store run's <c>read_source</c> on this server in the window, shown beside that collector. The
    /// newest run, not the newest that had one, so a server whose setting was turned off stops showing a source at once.
    /// </summary>
    internal const string CollectionHealthReadSourceSql = @"
SELECT read_source
FROM v_collection_log
WHERE server_id = $1
AND   collector_name = $3
AND   collection_time >= $2
ORDER BY collection_time DESC, log_id DESC
LIMIT 1";

    /// <summary>
    /// #11334: the newest Query Store run's plan fetch pending figures in the window. The same keyed walk as
    /// <see cref="CollectionHealthReadSourceSql"/>, which stops at the first row.
    /// </summary>
    internal const string CollectionHealthPlanFetchPendingSql = @"
SELECT plan_fetch_pending, plan_fetch_pending_oldest_s, plan_fetch_left_out
FROM v_collection_log
WHERE server_id = $1
AND   collector_name = $3
AND   collection_time >= $2
ORDER BY collection_time DESC, log_id DESC
LIMIT 1";

    /// <summary>
    /// #11334: the newest Query Store run's plan fetch pending set in the window, shown on that collector's row. Null when the window
    /// holds no run or the read failed (a warning). A run that recorded nothing gives null figures, never zeros. A cancellation is not swallowed.
    /// </summary>
    internal static async Task<PlanFetchPendingFigures?> ReadCollectionHealthPlanFetchPendingAsync(
        NpgsqlDataSource postgres, int serverId, DateTime windowStartUtc, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand(CollectionHealthPlanFetchPendingSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            AddInt(command, serverId);
            AddTimestamp(command, windowStartUtc);
            command.Parameters.Add(new NpgsqlParameter { Value = QueryStoreWideReadGuard.QueryStoreRawCollector });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            return new PlanFetchPendingFigures(
                reader.IsDBNull(0) ? null : reader.GetInt32(0),
                reader.IsDBNull(1) ? null : reader.GetInt32(1),
                reader.IsDBNull(2) ? null : reader.GetInt32(2));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ReadScope.Warn($"Collection health could not read the Query Store plan fetch pending set for server {serverId}, so it is shown without it. The cause is logged with this entry.", ex);
            return null;
        }
    }

    /// <summary>
    /// #11334: adds the plan fetch's pending set to the <c>query_store</c> row of a <c>get_collection_health</c> reply. A null <paramref name="figures"/> (no run in the window, or a failed
    /// read) leaves the reply as it is. Figures that are themselves null (a newest run written before the columns existed) are written as JSON null, never as 0.
    /// </summary>
    internal static string WithPlanFetchPending(string json, PlanFetchPendingFigures? figures)
    {
        if (figures is null)
        {
            return json;
        }

        var root = System.Text.Json.Nodes.JsonNode.Parse(json)!;
        if (root["collectors"] is not System.Text.Json.Nodes.JsonArray collectors)
        {
            return json;
        }

        foreach (var node in collectors)
        {
            if (node is System.Text.Json.Nodes.JsonObject row
                && row["collector"] is System.Text.Json.Nodes.JsonValue name
                && name.TryGetValue<string>(out var collector)
                && string.Equals(collector, QueryStoreWideReadGuard.QueryStoreRawCollector, StringComparison.Ordinal))
            {
                row["plan_fetch_pending"] = figures.Pending;
                row["plan_fetch_pending_oldest_s"] = figures.OldestSeconds;
                row["plan_fetch_left_out"] = figures.LeftOut;
            }
        }

        return root.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// #6254: collector name to <c>read_source</c> for the collectors whose newest run has one. Empty when none does, or
    /// when the read failed (a warning). A cancellation is not swallowed.
    /// </summary>
    internal static async Task<Dictionary<string, string>> ReadCollectionHealthReadSourcesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime windowStartUtc, CancellationToken cancellationToken)
    {
        var sources = new Dictionary<string, string>(StringComparer.Ordinal);
        try
        {
            await using var command = postgres.CreateCommand(CollectionHealthReadSourceSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            AddInt(command, serverId);
            AddTimestamp(command, windowStartUtc);
            command.Parameters.Add(new NpgsqlParameter { Value = QueryStoreWideReadGuard.QueryStoreRawCollector });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0))
            {
                var source = reader.GetString(0);
                if (source.Length > 0)
                {
                    sources[QueryStoreWideReadGuard.QueryStoreRawCollector] = source;
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ReadScope.Warn($"Collection health could not read the Query Store read source for server {serverId}, so it is shown without one. The cause is logged with this entry.", ex);
            return new Dictionary<string, string>(StringComparer.Ordinal);
        }

        return sources;
    }

    public static async Task<List<CollectorHealth>> GetCollectionHealthAsync(
        NpgsqlDataSource postgres, int serverId, DateTime windowStartUtc, CancellationToken cancellationToken = default)
    {
        var rows = new List<CollectorHealth>();
        /* #4999: the schedule read finishes before the health statement's reader opens, so one call never holds two. */
        var scheduleOverrides = await ReadScheduleOverridesAsync(postgres, serverId, cancellationToken);
        /* #5810: the rollup-backed statement; it reads every hour the rollup does not hold from the raw log. */
        await using var command = postgres.CreateCommand(CollectionHealthComposedSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, windowStartUtc);
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new CollectorHealth
            {
                CollectorName = reader.GetString(0),
                TotalRuns = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
                SuccessCount = reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
                ErrorCount = reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3)),
                AvgDurationMs = reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4)),
                MaxDurationMs = reader.IsDBNull(5) ? 0 : Convert.ToDouble(reader.GetValue(5)),
                P95DurationMs = reader.IsDBNull(6) ? 0 : Convert.ToDouble(reader.GetValue(6)),
                /* #5810 review: CollectionHealthComposedSql's p95 is always the upper bound of a duration bucket. */
                P95Bucketed = true,
                LastSuccessTime = reader.IsDBNull(7) ? null : reader.GetDateTime(7),
                LastRunTime = reader.IsDBNull(8) ? null : reader.GetDateTime(8),
                LastError = reader.IsDBNull(9) ? null : reader.GetString(9),
                LastErrorTime = reader.IsDBNull(10) ? null : reader.GetDateTime(10),
                PermissionDeniedCount = reader.IsDBNull(11) ? 0 : Convert.ToInt64(reader.GetValue(11)),
                YieldCount = reader.IsDBNull(12) ? 0 : Convert.ToInt64(reader.GetValue(12)),
                LastNote = reader.IsDBNull(13) ? null : reader.GetString(13),
                NoteCount = reader.IsDBNull(14) ? 0 : Convert.ToInt64(reader.GetValue(14)),
                TargetHasUserDatabases = !reader.IsDBNull(15) && Convert.ToInt64(reader.GetValue(15)) != 0,
                /* Ordinals are positional and these four were APPENDED (#2472) — never inserted. */
                FanoutItems = reader.IsDBNull(16) ? null : Convert.ToInt32(reader.GetValue(16)),
                SlowestItem = reader.IsDBNull(17) ? null : reader.GetString(17),
                SlowestItemMs = reader.IsDBNull(18) ? null : Convert.ToInt32(reader.GetValue(18)),
                SlowestRunDurationMs = reader.IsDBNull(19) ? null : Convert.ToInt32(reader.GetValue(19)),
                /* Appended (#2804), for the same reason the four above were. */
                AbandonedCount = reader.IsDBNull(20) ? 0 : Convert.ToInt64(reader.GetValue(20)),
                /* Appended (#3010), for the same reason every column before it was. */
                LastDeniedTime = reader.IsDBNull(21) ? null : reader.GetDateTime(21),
                /* Appended (#3017), for the same reason every column before it was. */
                RowsStored = reader.IsDBNull(22) ? 0 : Convert.ToInt64(reader.GetValue(22)),
                RunsWithRows = reader.IsDBNull(23) ? 0 : Convert.ToInt64(reader.GetValue(23)),
                /* Appended (#3240), for the same reason every column before it was. */
                ExtensionMissingCount = reader.IsDBNull(24) ? 0 : Convert.ToInt64(reader.GetValue(24)),
                /* Appended (#3754), for the same reason every column before it was. */
                SessionMissingCount = reader.IsDBNull(25) ? 0 : Convert.ToInt64(reader.GetValue(25)),
                /* Appended (#3819), for the same reason every column before it was. */
                CurrentStatus = reader.IsDBNull(26) ? null : reader.GetString(26),
                LastNonSkipTime = reader.IsDBNull(27) ? null : reader.GetDateTime(27),
                LastProductiveTime = reader.IsDBNull(28) ? null : reader.GetDateTime(28),
                /* Appended (#3885), for the same reason every column before it was. The EXACT trailing
                   width, off the subquery's existing recency_rank -- the fleet twin estimates the same
                   quantity from two instants and the cadence because it has no ranked subquery to read
                   and will not grow one (see FleetCollectionHealthSql). */
                TrailingZeroRowSuccessRuns = reader.IsDBNull(29) ? 0 : Convert.ToInt64(reader.GetValue(29)),
                /* #4748: the newest run's note, the band's text input. */
                LatestRunNote = reader.IsDBNull(30) ? null : reader.GetString(30),
                /* #5646: the newest runs' success streak, the band's recovery input. */
                TrailingSuccessRuns = reader.IsDBNull(31) ? 0 : Convert.ToInt64(reader.GetValue(31)),
            });
        }

        ApplyScheduledFrequencies(rows, serverId, scheduleOverrides);

        /* #7242: the activity quiet bar is observed time, which the ranked subquery's run count cannot give: the gaps between the
           streak's runs, read for just the rows the bar decides, after the health reader has closed (one connection at a time). */
        await DarlingFleetReader.ApplyObservedQuietRunsAsync(
            postgres, rows.Select(r => (serverId, r)).ToList(), windowStartUtc, DateTime.UtcNow, cancellationToken);
        return rows;
    }

    /// <summary>
    /// #4999: this server's collector schedule overrides, its own rows and the fleet-wide ones. Usually empty, since an absent row is
    /// the default. Retention, enabled and databases ride along because <see cref="ScheduleOverride"/> carries them (#8798).
    /// </summary>
    internal const string ScheduleOverridesSql = @"
SELECT server_id, collector_name, frequency_minutes, retention_days, enabled, databases
FROM config.config_collector_schedules
WHERE server_id = $1
OR    server_id IS NULL";

    /// <summary>
    /// #4999: every collector schedule override row, for the fleet roll-up (<see cref="DarlingFleetReader"/>), which bands
    /// every server's collectors in one read. Same columns as <see cref="ScheduleOverridesSql"/>.
    /// </summary>
    internal const string AllScheduleOverridesSql = @"
SELECT server_id, collector_name, frequency_minutes, retention_days, enabled, databases
FROM config.config_collector_schedules";

    /// <summary>
    /// #4999: reads <see cref="ScheduleOverridesSql"/> for one server, or <see cref="AllScheduleOverridesSql"/> when
    /// <paramref name="serverId"/> is null. A failed read warns (through <see cref="ReadScope"/>) and returns no overrides, so rows keep
    /// their shipped cadence, unless <paramref name="throwOnFailure"/> (#8798) is set. A cancellation is not swallowed. The collector
    /// run times (#11009) come from a second command layered on by <see cref="StoreConfigProvider.MergeRunTimes"/>, which fails the
    /// same way.
    /// </summary>
    internal static async Task<IReadOnlyList<ScheduleOverride>> ReadScheduleOverridesAsync(
        NpgsqlDataSource postgres, int? serverId, CancellationToken cancellationToken, bool throwOnFailure = false)
    {
        var overrides = new List<ScheduleOverride>();
        try
        {
            await using (var command = postgres.CreateCommand(serverId is null ? AllScheduleOverridesSql : ScheduleOverridesSql))
            {
                command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                if (serverId is int scopedServerId)
                {
                    AddInt(command, scopedServerId);
                }

                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    overrides.Add(new ScheduleOverride(
                        reader.IsDBNull(0) ? null : reader.GetInt32(0),
                        reader.GetString(1),
                        reader.IsDBNull(2) ? null : reader.GetInt32(2),
                        reader.IsDBNull(3) ? null : reader.GetInt32(3),
                        reader.IsDBNull(4) ? null : reader.GetBoolean(4),
                        reader.IsDBNull(5) ? null : reader.GetFieldValue<string[]>(5)));
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !throwOnFailure)
        {
            ReadScope.Warn($"Collection health could not read the collector schedule overrides for server {serverId}, so its collectors are judged by their shipped cadences. The cause is logged with this entry.", ex);
            return Array.Empty<ScheduleOverride>();
        }

        /* #11009: a run time lives in its own table, and a schedule row with a run time and no frequency resolves to a daily
           run (CollectorScheduleDefaults.ResolveScheduledFrequencyMinutes reads RunAtMinute off the rows). The scheduler is
           handed the run times by StoreConfigProvider.MergeRunTimes, so every read of these rows layers them the same way,
           or a run-time-only server_config row would read here as hourly and be called late for most of the day. A store
           below V160 has no table and a role that may not read it gets one warning: both mean no run times, and the reader
           answers that itself. Any other failure (a timeout, say) is its own try, so it costs the run times and never the
           schedule rows already read: a collector with a frequency override keeps judging by it. */
        try
        {
            var runTimes = await DarlingCollectorRunTimeReader.ReadRunTimesAsync(
                postgres, serverId, logger: null, cancellationToken);
            return StoreConfigProvider.MergeRunTimes(overrides, runTimes);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !throwOnFailure)
        {
            ReadScope.Warn($"Collection health could not read the collector run times for server {serverId}, so a collector that runs at a time of day is judged by its schedule row's frequency or its shipped cadence. The cause is logged with this entry.", ex);
            return overrides;
        }
    }

    /// <summary>
    /// #4999: stamps each catalog collector's row with the interval the worker schedules it at on <paramref name="serverId"/>, through
    /// <see cref="StoreConfigProvider.ResolveSchedule"/> and <see cref="CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes"/>
    /// as the dispatch does. A name the catalog does not know is left unstamped, because <c>ResolveSchedule</c> would throw. Pure.
    /// </summary>
    internal static void ApplyScheduledFrequencies(
        IEnumerable<CollectorHealth> rows, int serverId, IReadOnlyList<ScheduleOverride> overrides)
    {
        foreach (var row in rows)
        {
            ApplyScheduledFrequency(row, serverId, overrides);
        }
    }

    /// <summary>
    /// #4999: <see cref="ApplyScheduledFrequencies"/> for one row, shared with the fleet roll-up
    /// (<see cref="DarlingFleetReader"/>) so both bands come from one resolution.
    /// </summary>
    internal static void ApplyScheduledFrequency(
        CollectorHealth row, int serverId, IReadOnlyList<ScheduleOverride> overrides)
    {
        if (ResolveScheduledFrequency(row.CollectorName, serverId, overrides) is { } minutes)
        {
            row.EffectiveFrequencyMinutes = minutes;
        }
    }

    /// <summary>
    /// The interval <see cref="ApplyScheduledFrequency"/> stamps, or null for a name the catalog does not know. The fleet liveness form
    /// (#11926) passes it to <see cref="CollectorFleetLiveness"/> too, so its stale cutoff is the one-server rows' and not the shipped cadence's.
    /// </summary>
    internal static int? ResolveScheduledFrequency(string collectorName, int serverId, IReadOnlyList<ScheduleOverride> overrides) =>
        CollectorScheduleDefaults.All.ContainsKey(collectorName)
            ? CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
                StoreConfigProvider.ResolveSchedule(collectorName, serverId, overrides).FrequencyMinutes)
            : null;

    /// <summary>One completed per-server collection-health read (#3856): the rows <see cref="GetCollectionHealthAsync"/> produced
    /// and the <c>nowUtc</c> its window was cut from, which <c>collection_health_age_seconds</c> is measured from. Every caller
    /// of the next minute shares the list, so the payload projection only enumerates it.</summary>
    internal sealed record PerServerCollectionHealthScan(List<CollectorHealth> Rows, DateTime ReadAtUtc);

    /// <summary>
    /// Single-flight plus a one-minute memo over the per-server 7-day collection-health read (#3856), keyed per (server, window
    /// length). It has <see cref="DarlingFleetReader.CollectionHealthMemo"/>'s behaviour: concurrent callers of one key share one
    /// in-flight statement, a scan younger than <see cref="CollectionHealthMemoLifetime"/> is served from memory, the scan runs on
    /// <see cref="CancellationToken.None"/> so one caller's token releases only that caller, a failed scan is never memoized, and the
    /// last good reading survives a failed re-read. It exists because <see cref="CollectionHealthSql"/> hit the <c>mcp</c> role's 15 s
    /// <c>statement_timeout</c> (SQLSTATE 57014) during a store-busy write burst (#3738).
    /// </summary>
    internal sealed class PerServerCollectionHealthMemo
    {
        /// <summary>The scan's outcome as a VALUE — exactly one of the two is non-null — so the shared task
        /// completes successfully whether the statement did or not, and a scan every waiter abandoned before it
        /// failed cannot surface on the finalizer thread as an unobserved exception. The dispatch info rather
        /// than the bare exception so a waiter's rethrow keeps the statement's own stack.</summary>
        private sealed record ScanOutcome(PerServerCollectionHealthScan? Scan, ExceptionDispatchInfo? Failure);

        /// <summary>One key's state: the scan its callers share (non-null and incomplete while a statement runs) and the newest
        /// scan that SUCCEEDED. Separate, so one timed-out statement does not evict a good reading inside its minute and turn
        /// into a burst of retries.</summary>
        private sealed class KeyState
        {
            public Task<ScanOutcome>? InFlight;
            public PerServerCollectionHealthScan? Latest;

            /// <summary>When this key was last ASKED for, the axis eviction runs on (#3894). Not the reading's age: an aged
            /// reading is still what a failed re-read must not destroy (<c>AFailedReRead_DoesNotEvictTheLastGoodReading</c>).</summary>
            public DateTime LastTouchedUtc;
        }

        private readonly object _gate = new();

        /// <summary>Per (server, window LENGTH), see <see cref="GetCollectionHealthMemoizedAsync"/> (#3894). Guarded by <c>_gate</c>,
        /// so a plain Dictionary is correct and a concurrent one would not make the check-and-start below atomic.</summary>
        private readonly Dictionary<(int ServerId, TimeSpan WindowLength), KeyState> _byKey = new();

        private int _scansStarted;

        /// <summary>How many statements this memo has actually started, over its whole life and across every
        /// key — the figure a live test compares against the number of <c>get_collection_health</c> calls it
        /// raced. Diagnostic; nothing reads it in production.</summary>
        internal int ScansStarted
        {
            get
            {
                lock (_gate)
                {
                    return _scansStarted;
                }
            }
        }

        /// <summary>How many keys this memo is currently holding — the figure #3894's eviction pin reads,
        /// because "the dictionary grows forever" is otherwise only observable as host memory. Diagnostic;
        /// nothing reads it in production.</summary>
        internal int TrackedKeys
        {
            get
            {
                lock (_gate)
                {
                    return _byKey.Count;
                }
            }
        }

        /// <summary>
        /// One server's per-collector health rows as of <paramref name="nowUtc"/>: from memory when this key's reading is under a minute
        /// old, from the scan already in flight, else from a scan this call starts through <paramref name="scan"/>. Also returns how many
        /// whole seconds older than <paramref name="nowUtc"/> the reading is.
        /// </summary>
        /// <param name="scan">The statement, as a function of the server, the window start and the token to run under. The memo decides
        /// the token, because a departing caller must not tear down a statement others wait on. Substitutable so a test can count
        /// executions without a store.</param>
        /// <param name="cancellationToken">Releases THIS caller's wait. It does not reach the statement.</param>
        internal async Task<(List<CollectorHealth> Rows, int AgeSeconds)> GetAsync(
            int serverId,
            DateTime windowStartUtc,
            DateTime nowUtc,
            Func<int, DateTime, CancellationToken, Task<List<CollectorHealth>>> scan,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(scan);

            /* #3894: the LENGTH, at the grain callers specify it — never a raw instant.

               A START key misses on every production call: the tool cuts its window from a fresh UtcNow, so
               the start moves by ticks each time, and that is the defect this issue was filed for. But the
               RAW length (nowUtc - windowStartUtc) fails the mirror-image way: a caller that holds its window
               start while its clock advances drifts the length by the elapsed seconds and misses too. Both are
               the same mistake — keying on an instant — applied to the two ends of the window.

               What identifies "the same question" is the span the caller ASKED for, and every caller asks in
               whole hours: the tool for a trailing seven days, the endpoints for an integer hours_back. So the
               length is rounded to the nearest hour, which absorbs any clock-read drift inside the 60 s
               lifetime (worst case well under a minute) while keeping every genuinely different window its own
               key — a one-day window and a seven-day window are 144 hours apart and cannot round together. */
            var key = (serverId, WindowLength: RoundToWholeHours(nowUtc - windowStartUtc));

            Task<ScanOutcome> shared;
            TaskCompletionSource<ScanOutcome>? lead = null;
            lock (_gate)
            {
                PruneUntouched(nowUtc);

                if (!_byKey.TryGetValue(key, out var state))
                {
                    state = new KeyState();
                    _byKey[key] = state;
                }

                state.LastTouchedUtc = nowUtc;

                if (state.Latest is { } latest && nowUtc - latest.ReadAtUtc < CollectionHealthMemoLifetime)
                {
                    return (latest.Rows, AgeSeconds(nowUtc, latest));
                }

                if (state.InFlight is not { IsCompleted: false })
                {
                    /* RunContinuationsAsynchronously: the waiters' continuations — a whole payload projection,
                       the sweep-pressure arithmetic and the JSON write each — must not run inline on whichever
                       thread completes the statement, or the leader's connection callback would carry every
                       joiner's work. */
                    lead = new TaskCompletionSource<ScanOutcome>(TaskCreationOptions.RunContinuationsAsynchronously);
                    state.InFlight = lead.Task;
                    _scansStarted++;
                }

                shared = state.InFlight;
            }

            if (lead is not null)
            {
                /* Started OUTSIDE the lock so the statement's synchronous prefix (command construction) never
                   runs under it, and deliberately not awaited here: this caller is one waiter among any
                   number, and its own cancellation below must not be the scan's. RunScanAsync completes the
                   source in both arms and never throws, so the discarded task cannot fault. */
                _ = RunScanAsync(lead, key, windowStartUtc, nowUtc, scan);
            }

            var outcome = await shared.WaitAsync(cancellationToken);
            outcome.Failure?.Throw();
            var read = outcome.Scan!;
            return (read.Rows, AgeSeconds(nowUtc, read));
        }

        /// <summary>A window length at the grain its callers ask in (#3894). Nearest rather than floor, so a
        /// length that drifted a few seconds either side of a whole hour still lands on that hour instead of
        /// splitting one question across two keys at the boundary.</summary>
        private static TimeSpan RoundToWholeHours(TimeSpan length) =>
            TimeSpan.FromHours(Math.Round(length.TotalHours, MidpointRounding.AwayFromZero));

        /// <summary>How long a key nobody has asked for is kept before it is dropped — ten times the reading
        /// lifetime, so a key in any kind of active use is never yanked out from under a caller and the
        /// dictionary still cannot accumulate history.</summary>
        private static TimeSpan KeyRetention => CollectionHealthMemoLifetime * 10;

        /// <summary>Drops keys nobody asked for inside <see cref="KeyRetention"/> that have no statement in flight (#3894).
        /// Length-keying bounds the key space and this bounds it in time. Eviction is on whether the KEY is in use, never on
        /// whether its reading is servable, since a failed re-read must not lose the last good reading
        /// (<c>AFailedReRead_DoesNotEvictTheLastGoodReading</c>).</summary>
        private void PruneUntouched(DateTime nowUtc)
        {
            if (_byKey.Count == 0)
            {
                return;
            }

            /* Materialized before removing: a Dictionary cannot be mutated while it is being enumerated, and
               the count here is bounded by the live key space rather than by history. */
            var untouched = new List<(int ServerId, TimeSpan WindowLength)>();
            foreach (var (key, state) in _byKey)
            {
                var scanning = state.InFlight is { IsCompleted: false };
                var idleFor = nowUtc - state.LastTouchedUtc;

                if (!scanning && idleFor >= KeyRetention)
                {
                    untouched.Add(key);
                }
            }

            foreach (var key in untouched)
            {
                _byKey.Remove(key);
            }
        }

        private async Task RunScanAsync(
            TaskCompletionSource<ScanOutcome> lead,
            (int ServerId, TimeSpan WindowLength) key,
            DateTime windowStartUtc,
            DateTime nowUtc,
            Func<int, DateTime, CancellationToken, Task<List<CollectorHealth>>> scan)
        {
            try
            {
                /* The window start comes from the caller that LED this scan, not from the key: the key
                   carries the length, and the rows are honestly the leader's span. A joiner a few seconds
                   later is served these rows with collection_health_age_seconds saying how old they are. */
                var rows = await scan(key.ServerId, windowStartUtc, CancellationToken.None);
                var read = new PerServerCollectionHealthScan(rows, nowUtc);
                lock (_gate)
                {
                    /* The key's state, not a fresh one: a scan that outlived every waiter still belongs to the
                       key it was started for, and the entry is always present because GetAsync created it
                       before starting this scan. */
                    if (_byKey.TryGetValue(key, out var state))
                    {
                        state.Latest = read;
                    }
                }

                lead.SetResult(new ScanOutcome(read, null));
            }
            catch (Exception ex)
            {
                lead.SetResult(new ScanOutcome(null, ExceptionDispatchInfo.Capture(ex)));
            }
        }

        /// <summary>Whole seconds from the scan's reference instant to <paramref name="nowUtc"/>, floored at
        /// zero — a caller whose clock reads behind the scan's is not holding a reading from the future, it is
        /// holding the freshest one there is.</summary>
        private static int AgeSeconds(DateTime nowUtc, PerServerCollectionHealthScan read) =>
            (int)Math.Max(0, Math.Floor((nowUtc - read.ReadAtUtc).TotalSeconds));
    }

    /// <summary>
    /// The latest server_properties snapshot, Lite's <c>GetLatestServerPropertiesAsync</c>. Reads the base table, since the store
    /// has no <c>v_server_properties</c> view. $1 server_id.
    /// </summary>
    public const string LatestServerPropertiesSql = """
        SELECT
            collection_time,
            edition,
            product_version,
            product_level,
            product_update_level,
            engine_edition,
            cpu_count,
            hyperthread_ratio,
            physical_memory_mb,
            socket_count,
            cores_per_socket,
            is_hadr_enabled,
            is_clustered,
            enterprise_features,
            service_objective,
            utc_offset_minutes,
            time_zone_id,
            vcore_count,
            sqlserver_start_time
        FROM server_properties
        WHERE server_id = $1
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    public static async Task<ServerPropertiesReadRow?> GetLatestServerPropertiesAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(LatestServerPropertiesSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new ServerPropertiesReadRow(
            reader.GetDateTime(0),
            reader.IsDBNull(1) ? "" : reader.GetString(1),
            reader.IsDBNull(2) ? "" : reader.GetString(2),
            reader.IsDBNull(3) ? "" : reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
            reader.IsDBNull(6) ? 0 : reader.GetInt32(6),
            reader.IsDBNull(7) ? 0 : reader.GetInt32(7),
            reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
            reader.IsDBNull(9) ? 0 : reader.GetInt32(9),
            reader.IsDBNull(10) ? 0 : reader.GetInt32(10),
            !reader.IsDBNull(11) && reader.GetBoolean(11),
            !reader.IsDBNull(12) && reader.GetBoolean(12),
            reader.IsDBNull(13) ? null : reader.GetString(13),
            reader.IsDBNull(14) ? null : reader.GetString(14),
            /* V16 / V134 (#3653 item 13): both nullable in the store and both read null-or-value — a 0 offset
               would claim UTC of a row that never recorded one, and an empty zone would claim a name. */
            reader.IsDBNull(15) ? null : reader.GetInt32(15),
            reader.IsDBNull(16) ? null : reader.GetString(16),
            reader.IsDBNull(17) ? null : reader.GetInt32(17),
            /* #11197: the instance start in the server's LOCAL wall clock; null where the engine did not report it. */
            reader.IsDBNull(18) ? null : reader.GetDateTime(18));
    }

    /// <summary>
    /// The SELECT and window for the raw per-run collection log, shared by both orderings. Not executable alone: the two consts below
    /// close it with an <c>ORDER BY</c> and the cap. Bounded on BOTH sides so a caller can ask about a past incident. Reads
    /// <c>v_collection_log</c>. $1 server_id, $2 window start, $3 window end (naive UTC), $4 row cap, $5 collector name or NULL, $6
    /// duration floor in ms or NULL, $7 run status or NULL.
    /// <para>The status arm (#3869) compares <c>UPPER($7)</c>. The filters are NULL-tolerant predicates on always-bound parameters, so
    /// every parameter keeps a fixed position. The casts are load-bearing: an untyped NULL parameter has no type to compare with.
    /// Filtering before the cap (#3287) keeps <c>truncated</c> meaning that more MATCHING rows exist.</para>
    /// </summary>
    private const string CollectionLogBody = """
        SELECT
            collector_name,
            collection_time,
            duration_ms,
            sql_duration_ms,
            duckdb_duration_ms,
            rows_collected,
            status,
            error_message,
            sql_open_ms,
            sql_drain_ms,
            watermark_ms,
            drain_rows_read,
            drain_bytes_read,
            drain_last_read_ms,
            target_session_id,
            sweep_peer_max_ms,
            plan_fetch_probe_ms,
            plan_fetch_target_ms,
            plan_fetch_write_ms,
            plan_fetch_ids_attempted,
            plan_fetch_probe_ids,
            text_fetch_probe_ms,
            text_fetch_target_ms,
            text_fetch_write_ms,
            text_fetch_ids_attempted,
            text_fetch_probe_ids,
            read_source
        FROM v_collection_log
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($5::text IS NULL OR collector_name = $5::text)
        AND   ($6::double precision IS NULL OR duration_ms >= $6::double precision)
        AND   ($7::text IS NULL OR status = UPPER($7::text))
        """;

    /// <summary>
    /// The DEFAULT ordering: newest first. A whole statement rather than a spliced <c>ORDER BY</c>, so the leading sort key stays a bare
    /// column and TimescaleDB's ordered <c>ChunkAppend</c> can walk chunks newest-first and stop at the cap. <c>duration_ms</c> is a
    /// tiebreak: runs of one sweep share a <c>collection_time</c> to the second.
    /// </summary>
    public const string CollectionLogSql = CollectionLogBody + """

        ORDER BY collection_time DESC, duration_ms DESC NULLS LAST
        LIMIT $4
        """;

    /// <summary>
    /// The ordering a duration floor implies: slowest first (#3287). Under newest-first the cap takes the most RECENT matches and misses
    /// the slow runs. <c>NULLS LAST</c> because Postgres sorts NULLs FIRST under <c>DESC</c>.
    /// </summary>
    public const string CollectionLogSlowestFirstSql = CollectionLogBody + """

        ORDER BY duration_ms DESC NULLS LAST, collection_time DESC
        LIMIT $4
        """;

    /// <summary>
    /// Whether this server has EVER recorded a collector run, ignoring any window. Tells an empty log read apart: a quiet
    /// window (widen it) from a server that never collected (find out why). LIMIT 1 with no ordering stops at the first row.
    /// </summary>
    public const string HasAnyCollectionLogSql = $"""
        SELECT 1
        FROM v_collection_log
        WHERE server_id = $1
        AND   {CollectionCycleRow.NotCycleRowSql}
        LIMIT 1
        """;

    /// <summary>Runs <see cref="HasAnyCollectionLogSql"/>.</summary>
    public static async Task<bool> HasAnyCollectionLogAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(HasAnyCollectionLogSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }

    /// <summary>
    /// #8571: whether one collector has EVER recorded a run for this server, ignoring any window. Tells a collector that never ran
    /// (not_collected) from one that ran and found nothing (empty). LIMIT 1 on <c>idx_collection_log_watermark</c>.
    /// </summary>
    public const string CollectorEverRanSql = """
        SELECT 1
        FROM v_collection_log
        WHERE server_id = $1
        AND   collector_name = $2
        LIMIT 1
        """;

    /// <summary>Runs <see cref="CollectorEverRanSql"/>.</summary>
    public static async Task<bool> CollectorEverRanAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(CollectorEverRanSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddNullableText(command, collectorName);
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }

    /// <summary>
    /// #11044: whether one collector has EVER recorded a <c>SUCCESS</c> run for this server, asked after
    /// <see cref="CollectorEverRanSql"/> found a run, to tell a collector whose every run failed from one that stored nothing. The
    /// inner query holds only the (server_id, collector_name) equality and the ORDER BY, so each chunk is a newest-first index scan of
    /// <c>idx_collection_log_watermark</c>. OFFSET 0 keeps the status test out of it, so no chunk takes
    /// <c>idx_collection_log_status_time</c>, which walks every SUCCESS row of the server's other collectors.
    /// </summary>
    public const string CollectorEverSucceededSql = """
        SELECT 1
        FROM
        (
            SELECT
                cl.status
            FROM v_collection_log AS cl
            WHERE cl.server_id = $1
            AND   cl.collector_name = $2
            ORDER BY
                cl.collection_time DESC
            OFFSET 0
        ) AS runs
        WHERE runs.status = 'SUCCESS'
        LIMIT 1
        """;

    /// <summary>Runs <see cref="CollectorEverSucceededSql"/>.</summary>
    public static async Task<bool> CollectorEverSucceededAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(CollectorEverSucceededSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddNullableText(command, collectorName);
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }

    /// <summary>
    /// #8571: the number of log rows that match <see cref="GetCollectionLogAsync"/>'s filters in the window, uncapped, for the page's
    /// <c>runs_total</c>. Asked only when the over-fetch saw more rows than the limit, so a page that holds everything never pays for it.
    /// </summary>
    public const string CollectionLogCountSql = """
        SELECT COUNT(*)
        FROM v_collection_log
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($4::text IS NULL OR collector_name = $4::text)
        AND   ($5::double precision IS NULL OR duration_ms >= $5::double precision)
        AND   ($6::text IS NULL OR status = UPPER($6::text))
        """;

    /// <summary>Runs <see cref="CollectionLogCountSql"/>.</summary>
    public static async Task<long> CountCollectionLogAsync(
        NpgsqlDataSource postgres, int serverId, DateTime windowStartUtc, DateTime windowEndUtc,
        string? collectorName, double? minDurationMs, string? status, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(CollectionLogCountSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, windowStartUtc);
        AddTimestamp(command, windowEndUtc);
        AddNullableText(command, string.IsNullOrWhiteSpace(collectorName) ? null : collectorName.Trim());
        AddNullableDouble(command, minDurationMs);
        AddNullableText(command, string.IsNullOrWhiteSpace(status) ? null : status.Trim());
        return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Runs <see cref="CollectionLogSql"/>, or <see cref="CollectionLogSlowestFirstSql"/> when <paramref name="minDurationMs"/> is
    /// supplied (see <see cref="CollectionLogBody"/>), so a caller cannot filter without switching the ordering.
    /// <paramref name="collectorName"/> is matched EXACTLY, so an unknown name returns zero rows the row list cannot tell from a quiet
    /// window (the tool's empty branch separates them). <paramref name="status"/> (#3869) is matched exactly and case-insensitively,
    /// and the tool refuses an unknown value by name before calling.
    /// </summary>
    public static async Task<List<CollectionLogEntry>> GetCollectionLogAsync(
        NpgsqlDataSource postgres,
        int serverId,
        DateTime windowStartUtc,
        DateTime windowEndUtc,
        int maxRows,
        string? collectorName = null,
        double? minDurationMs = null,
        string? status = null,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<CollectionLogEntry>();
        await using var command = postgres.CreateCommand(
            minDurationMs is null ? CollectionLogSql : CollectionLogSlowestFirstSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, windowStartUtc);
        AddTimestamp(command, windowEndUtc);
        AddInt(command, maxRows);
        AddNullableText(command, string.IsNullOrWhiteSpace(collectorName) ? null : collectorName.Trim());
        AddNullableDouble(command, minDurationMs);
        AddNullableText(command, string.IsNullOrWhiteSpace(status) ? null : status.Trim());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(MapCollectionLogEntry(reader, 0));
        }

        return rows;
    }

    /// <summary>
    /// Maps one <see cref="CollectionLogBody"/> / <see cref="CollectionLogFleetBody"/> row to a <see cref="CollectionLogEntry"/>
    /// starting at column <paramref name="i"/>: 0 for the per-server SELECT, 1 for the fleet SELECT (#4199), which has
    /// <c>server_name</c> ahead.
    /// </summary>
    private static CollectionLogEntry MapCollectionLogEntry(NpgsqlDataReader reader, int i) =>
        new(
            reader.GetString(i),
            reader.GetDateTime(i + 1),
            reader.IsDBNull(i + 2) ? null : Convert.ToDouble(reader.GetValue(i + 2)),
            reader.IsDBNull(i + 3) ? null : Convert.ToDouble(reader.GetValue(i + 3)),
            reader.IsDBNull(i + 4) ? null : Convert.ToDouble(reader.GetValue(i + 4)),
            reader.IsDBNull(i + 5) ? null : Convert.ToInt64(reader.GetValue(i + 5)),
            reader.IsDBNull(i + 6) ? null : reader.GetString(i + 6),
            reader.IsDBNull(i + 7) ? null : reader.GetString(i + 7),
            /* NULL on every row written before V108, and on every run whose path emits no split -
               both genuinely "not recorded", which is why these stay nullable rather than defaulting
               to zero. A zero here would claim a measured instant open. */
            reader.IsDBNull(i + 8) ? null : Convert.ToDouble(reader.GetValue(i + 8)),
            reader.IsDBNull(i + 9) ? null : Convert.ToDouble(reader.GetValue(i + 9)),
            reader.IsDBNull(i + 10) ? null : Convert.ToDouble(reader.GetValue(i + 10)),
            /* V109 (#2864). NULL means NOT RECORDED and no more: a row written before the rung, a path
               that emits no forensics (every per-database ENUMERATED collector - query_store, the
               Pg*Stats family - never sets the measured flag), or an abandon that fired before the
               counting reader was constructed. Do NOT read a NULL as 'old row'. DrainLastReadMs beside
               a 0 DrainRowsRead does mean nothing arrived; that pairing is the one safe inference. */
            reader.IsDBNull(i + 11) ? null : Convert.ToInt64(reader.GetValue(i + 11)),
            reader.IsDBNull(i + 12) ? null : Convert.ToInt64(reader.GetValue(i + 12)),
            reader.IsDBNull(i + 13) ? null : Convert.ToDouble(reader.GetValue(i + 13)),
            reader.IsDBNull(i + 14) ? null : Convert.ToInt32(reader.GetValue(i + 14)),
            reader.IsDBNull(i + 15) ? null : Convert.ToDouble(reader.GetValue(i + 15)),
            /* V110 (#2860). NULL means the run performed no deferred fetch - which is every collector
               but the plan/text-fetching ones, and ~78% of even those runs, since a fetch only runs when
               the probe finds something missing. Read raw rather than pre-divided into ms-per-id: the
               rate is the interesting number (31.65 ms/id measured on production's cold plans against
               ~1.6 on #2806's hot ones), but there are three useful rates over these five figures and
               blessing one in the record would hide the others. The consumer divides. */
            reader.IsDBNull(i + 16) ? null : Convert.ToDouble(reader.GetValue(i + 16)),
            reader.IsDBNull(i + 17) ? null : Convert.ToDouble(reader.GetValue(i + 17)),
            reader.IsDBNull(i + 18) ? null : Convert.ToDouble(reader.GetValue(i + 18)),
            reader.IsDBNull(i + 19) ? null : Convert.ToInt64(reader.GetValue(i + 19)),
            reader.IsDBNull(i + 20) ? null : Convert.ToInt64(reader.GetValue(i + 20)),
            reader.IsDBNull(i + 21) ? null : Convert.ToDouble(reader.GetValue(i + 21)),
            reader.IsDBNull(i + 22) ? null : Convert.ToDouble(reader.GetValue(i + 22)),
            reader.IsDBNull(i + 23) ? null : Convert.ToDouble(reader.GetValue(i + 23)),
            reader.IsDBNull(i + 24) ? null : Convert.ToInt64(reader.GetValue(i + 24)),
            reader.IsDBNull(i + 25) ? null : Convert.ToInt64(reader.GetValue(i + 25)),
            reader.IsDBNull(i + 26) ? null : reader.GetString(i + 26));

    /// <summary>One <see cref="CollectionLogEntry"/> plus which server it came from — the fleet-wide row shape
    /// (#4199), needed only because <see cref="GetCollectionLogFleetAsync"/> merges runs across every enabled
    /// server into one ranked page and the per-server record carries no server identity of its own.</summary>
    public sealed record FleetCollectionLogEntry(string ServerName, CollectionLogEntry Entry);

    /// <summary>
    /// The fleet-wide form of <see cref="CollectionLogBody"/> (#4199): the same per-run log across every ENABLED server. $1 window
    /// start, $2 window end (naive UTC), $3 row cap, $4 collector name or NULL, $5 duration floor or NULL, $6 status or NULL. Scoped by
    /// joining <c>servers</c> (the population <see cref="DarlingServerResolver"/> resolves names against), which also excludes the
    /// fleet-maintenance sentinel row (<c>server_id = 0</c>). Column-identical to <see cref="CollectionLogBody"/> after its leading
    /// <c>server_name</c>, so <see cref="MapCollectionLogEntry"/> reads both.
    /// </summary>
    private const string CollectionLogFleetBody = """
        SELECT
            cl.server_name,
            cl.collector_name,
            cl.collection_time,
            cl.duration_ms,
            cl.sql_duration_ms,
            cl.duckdb_duration_ms,
            cl.rows_collected,
            cl.status,
            cl.error_message,
            cl.sql_open_ms,
            cl.sql_drain_ms,
            cl.watermark_ms,
            cl.drain_rows_read,
            cl.drain_bytes_read,
            cl.drain_last_read_ms,
            cl.target_session_id,
            cl.sweep_peer_max_ms,
            cl.plan_fetch_probe_ms,
            cl.plan_fetch_target_ms,
            cl.plan_fetch_write_ms,
            cl.plan_fetch_ids_attempted,
            cl.plan_fetch_probe_ids,
            cl.text_fetch_probe_ms,
            cl.text_fetch_target_ms,
            cl.text_fetch_write_ms,
            cl.text_fetch_ids_attempted,
            cl.text_fetch_probe_ids,
            cl.read_source
        FROM v_collection_log cl
        JOIN servers s ON s.server_id = cl.server_id AND s.is_enabled
        WHERE cl.collection_time > $1
        AND   cl.collection_time <= $2
        AND   ($4::text IS NULL OR cl.collector_name = $4::text)
        AND   ($5::double precision IS NULL OR cl.duration_ms >= $5::double precision)
        AND   ($6::text IS NULL OR cl.status = UPPER($6::text))
        """;

    /// <summary>Fleet-wide newest-first — see <see cref="CollectionLogSql"/>, its per-server twin.</summary>
    public const string CollectionLogFleetSql = CollectionLogFleetBody + """

        ORDER BY cl.collection_time DESC, cl.duration_ms DESC NULLS LAST
        LIMIT $3
        """;

    /// <summary>Fleet-wide slowest-first, when a duration floor is supplied — see
    /// <see cref="CollectionLogSlowestFirstSql"/>, its per-server twin.</summary>
    public const string CollectionLogFleetSlowestFirstSql = CollectionLogFleetBody + """

        ORDER BY cl.duration_ms DESC NULLS LAST, cl.collection_time DESC
        LIMIT $3
        """;

    /// <summary>
    /// #8571: the fleet twin of <see cref="CollectionLogCountSql"/>: the uncapped count of rows matching
    /// <see cref="CollectionLogFleetBody"/>'s filters across the same enabled servers, for the fleet page's <c>runs_total</c>. Asked
    /// only when the over-fetch saw more rows than the limit. $1 window start, $2 window end, $3 collector, $4 duration floor, $5 status.
    /// </summary>
    public const string CollectionLogFleetCountSql = """
        SELECT COUNT(*)
        FROM v_collection_log cl
        JOIN servers s ON s.server_id = cl.server_id AND s.is_enabled
        WHERE cl.collection_time > $1
        AND   cl.collection_time <= $2
        AND   ($3::text IS NULL OR cl.collector_name = $3::text)
        AND   ($4::double precision IS NULL OR cl.duration_ms >= $4::double precision)
        AND   ($5::text IS NULL OR cl.status = UPPER($5::text))
        """;

    /// <summary>Runs <see cref="CollectionLogFleetCountSql"/>.</summary>
    public static async Task<long> CountCollectionLogFleetAsync(
        NpgsqlDataSource postgres, DateTime windowStartUtc, DateTime windowEndUtc,
        string? collectorName, double? minDurationMs, string? status, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(CollectionLogFleetCountSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddTimestamp(command, windowStartUtc);
        AddTimestamp(command, windowEndUtc);
        AddNullableText(command, string.IsNullOrWhiteSpace(collectorName) ? null : collectorName.Trim());
        AddNullableDouble(command, minDurationMs);
        AddNullableText(command, string.IsNullOrWhiteSpace(status) ? null : status.Trim());
        return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>Whether ANY enabled server has EVER recorded a collector run: the fleet-wide <see cref="HasAnyCollectionLogSql"/>,
    /// telling a quiet fleet window from a fleet that never collected. #5735: the skipped-slots row is not a collector run,
    /// and <c>NotCycleRowSql</c> starts with the column name, so the <c>cl.</c> in front qualifies it.
    /// </summary>
    public const string HasAnyCollectionLogFleetSql = $"""
        SELECT 1
        FROM v_collection_log cl
        JOIN servers s ON s.server_id = cl.server_id AND s.is_enabled
        WHERE cl.{CollectionCycleRow.NotCycleRowSql}
        LIMIT 1
        """;

    /// <summary>Runs <see cref="HasAnyCollectionLogFleetSql"/>.</summary>
    public static async Task<bool> HasAnyCollectionLogFleetAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(HasAnyCollectionLogFleetSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }

    /// <summary>
    /// Runs <see cref="CollectionLogFleetSql"/>, or <see cref="CollectionLogFleetSlowestFirstSql"/> when
    /// <paramref name="minDurationMs"/> is supplied: the fleet twin of <see cref="GetCollectionLogAsync"/>.
    /// </summary>
    public static async Task<List<FleetCollectionLogEntry>> GetCollectionLogFleetAsync(
        NpgsqlDataSource postgres,
        DateTime windowStartUtc,
        DateTime windowEndUtc,
        int maxRows,
        string? collectorName = null,
        double? minDurationMs = null,
        string? status = null,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<FleetCollectionLogEntry>();
        await using var command = postgres.CreateCommand(
            minDurationMs is null ? CollectionLogFleetSql : CollectionLogFleetSlowestFirstSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddTimestamp(command, windowStartUtc);
        AddTimestamp(command, windowEndUtc);
        AddInt(command, maxRows);
        AddNullableText(command, string.IsNullOrWhiteSpace(collectorName) ? null : collectorName.Trim());
        AddNullableDouble(command, minDurationMs);
        AddNullableText(command, string.IsNullOrWhiteSpace(status) ? null : status.Trim());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverName = reader.GetString(0);
            rows.Add(new FleetCollectionLogEntry(serverName, MapCollectionLogEntry(reader, 1)));
        }

        return rows;
    }
}
