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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The #3893 guard and composer for a 7-day fleet collection-health read (#4226). The service and the WPF viewer read
/// <c>collect.collection_health_hourly</c> through this one implementation so they cannot drift (#2530): the viewer has no route to the
/// service's <c>Mcp/</c> folder and runs its statements in process.
/// <para><c>DarlingFleetReader</c> keeps its member names as thin wrappers over this class.
/// <c>FreshStoreWatermarkTests</c> scans this file for the guard's catch clause.</para>
/// </summary>
public static class CollectionHealthRollupSupport
{
    /// <summary>Does <c>collect.collection_health_hourly</c> EXIST here, in the shape the composer reads? A relation named in a statement is
    /// resolved at parse time, so the composed SQL may only be CHOSEN after this probe (NULL on a plain-PostgreSQL store, never an error).
    /// <para>It also requires the <c>latest_run_note</c> column (#4812). A store whose service has not restarted still holds the earlier view
    /// without it, and composing against that view would raise 42703 and fail the fleet read. The reshape sweep rebuilds the view on the first
    /// start, and until then the read answers exactly from raw, only slower.</para></summary>
    public const string RollupProbeSql =
        "SELECT to_regclass('collect." + TimescaleSupport.CollectionHealthHourlyView + "') IS NOT NULL"
        + " AND EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('collect." + TimescaleSupport.CollectionHealthHourlyView
        + "') AND attname = '" + LatestRunNoteColumn + "' AND NOT attisdropped)";

    /// <summary>The rollup's newest-run-note column (#4812): the newest run's partial-database-failure note per
    /// (server, collector, hour), so the fleet reads can band a collector that lost half its databases the way
    /// its own Collection Health tab does. Its name is the column the reshape sweep and the probe look for.</summary>
    public const string LatestRunNoteColumn = "latest_run_note";

    /// <summary>The runs whose note the fleet reads keep (#4812): a SUCCESS run whose note carries the partial-database-failure sentence. A
    /// cycle that lost databases still records SUCCESS, and the sentence is the only record of the loss (<see cref="PartialDatabaseFailureNote"/>).
    /// The <c>LIKE</c> is built from <see cref="PartialDatabaseFailureNote.Marker"/>. One predicate serves the rollup's CREATE and both raw
    /// fleet reads, so they cannot keep different runs.</summary>
    public const string PartialFailureRunPredicateSql =
        "status = 'SUCCESS' AND " + PartialFailureNoteMatchSql;

    /// <summary>The note half of <see cref="PartialFailureRunPredicateSql"/> (#8570): the <c>LIKE</c> on
    /// <c>error_message</c>, NULL when the message is NULL. The raw fleet read evaluates it once per row, into a
    /// group key, and applies the <c>status = 'SUCCESS'</c> half to the group's status.</summary>
    public const string PartialFailureNoteMatchSql =
        "error_message LIKE '%" + PartialDatabaseFailureNote.Marker + "%'";

    /// <summary>The work memory the fleet collection-health reads run with (#8570), raised to 64 MB with a transaction-local <c>set_config</c> inside
    /// <see cref="OpenWorkMemReadAsync"/>'s transaction. At the 4 MB default the planner over-counts the two-level raw read's groups and picks a sort
    /// over a hash aggregate, two to three times slower. Same value as <c>PgFactCollector.PlanRegressionWorkMemSql</c> (#5812), which lives in an
    /// assembly the service and viewer reach only through this one. Raise-only: a session at 64 MB or more keeps its value, because lowering it could
    /// change the plan (at 128 MB the lab plan lost its parallel arm).</summary>
    public const string FleetReadWorkMemSql =
        "SELECT set_config('work_mem', '64MB', true) WHERE pg_size_bytes(current_setting('work_mem')) < pg_size_bytes('64MB')";

    /// <summary>#10111: the parallel setting the Top Queries hourly reads (the Viewer grid's and the MCP <c>get_top_queries_by_cpu</c>'s) run with,
    /// lowered to 0.01 with a transaction-local <c>set_config</c> inside a <see cref="WorkMemReadScope"/>. On a 30 day window the planner estimates
    /// about 2.7 times the rows the Gather carries and keeps a serial plan over the per-chunk partial aggregates. At 0.01 it picks the parallel plan
    /// with the same rows. Lower-only, the mirror of <see cref="FleetReadWorkMemSql"/>. Not applied to the fleet collection-health reads or the
    /// slicer, which were not measured with it.</summary>
    public const string TopQueriesParallelTupleCostSql =
        "SELECT set_config('parallel_tuple_cost', '0.01', true) WHERE current_setting('parallel_tuple_cost')::float8 > 0.01";

    /// <summary>One short transaction that has run <see cref="FleetReadWorkMemSql"/> (or only <see cref="TopQueriesParallelTupleCostSql"/>,
    /// from <see cref="OpenParallelTupleCostReadAsync"/>), on a connection of its own. Disposing it
    /// rolls the transaction back, which drops the transaction-local values, before the connection goes back to the pool, so a pooled
    /// connection never keeps a changed value.</summary>
    public sealed class WorkMemReadScope : IAsyncDisposable
    {
        private readonly NpgsqlConnection _connection;
        private readonly NpgsqlTransaction _transaction;

        internal WorkMemReadScope(NpgsqlConnection connection, NpgsqlTransaction transaction)
        {
            _connection = connection;
            _transaction = transaction;
        }

        /// <summary>A command on the scope's connection and transaction.</summary>
        public NpgsqlCommand CreateCommand(string sql) => new(sql, _connection, _transaction);

        /// <summary>Runs <see cref="TopQueriesParallelTupleCostSql"/> on the scope's own connection and transaction (#10111).</summary>
        public async Task LowerTopQueriesParallelTupleCostAsync(int commandTimeoutSeconds, CancellationToken cancellationToken)
        {
            await using var command = CreateCommand(TopQueriesParallelTupleCostSql);
            command.CommandTimeout = commandTimeoutSeconds;
            await command.ExecuteNonQueryAsync(cancellationToken);
        }

        /// <summary>#11062: turns plain index scans off for the scope's transaction (<paramref name="allowed"/> false), or runs
        /// <c>RESET enable_indexscan</c> (true), which restores the pre-scope value because the scope's connection is a fresh pooled one nothing
        /// set it on, and the rollback on dispose undoes the RESET too. The Top Procedures ranking pass reads the zero-interval rows of a day by
        /// index, fetching heap pages one at a time, and reads the rollup by index off a row estimate of 2 against the hundred thousand it holds.
        /// Bitmap scans read the same pages in block order with prefetch. The off statement applies only while <c>enable_bitmapscan</c> is on,
        /// because with both off only sequential scans would be left.</summary>
        public async Task AllowIndexScansAsync(bool allowed, int commandTimeoutSeconds, CancellationToken cancellationToken)
        {
            await using var command = CreateCommand(allowed
                ? "RESET enable_indexscan"
                : "SELECT set_config('enable_indexscan', 'off', true) WHERE current_setting('enable_bitmapscan')::boolean");
            command.CommandTimeout = commandTimeoutSeconds;
            await command.ExecuteNonQueryAsync(cancellationToken);
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            await _transaction.DisposeAsync();
            await _connection.DisposeAsync();
        }
    }

    /// <summary>Opens a connection, begins a transaction and runs <see cref="FleetReadWorkMemSql"/> in it, so the fleet
    /// collection-health read the caller runs next gets its own work memory (#8570, as #5812 does for the plan regression
    /// read). The caller disposes the scope after the reader has closed.</summary>
    public static Task<WorkMemReadScope> OpenWorkMemReadAsync(
        NpgsqlDataSource postgres, int commandTimeoutSeconds, CancellationToken cancellationToken) =>
        OpenScopeAsync(postgres, FleetReadWorkMemSql, commandTimeoutSeconds, cancellationToken);

    /// <summary>#10111: the same short transaction on a connection of its own, with <see cref="TopQueriesParallelTupleCostSql"/> run
    /// and work memory left alone, for the MCP Top Queries hourly read (a larger work memory changed its plan with no gain in the lab).
    /// The caller disposes the scope after the reader has closed.</summary>
    public static async Task<WorkMemReadScope> OpenParallelTupleCostReadAsync(
        NpgsqlDataSource postgres, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var scope = await OpenScopeAsync(postgres, null, commandTimeoutSeconds, cancellationToken);
        try
        {
            await scope.LowerTopQueriesParallelTupleCostAsync(commandTimeoutSeconds, cancellationToken);
            return scope;
        }
        catch
        {
            await scope.DisposeAsync();
            throw;
        }
    }

    private static async Task<WorkMemReadScope> OpenScopeAsync(
        NpgsqlDataSource postgres, string? firstStatementSql, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var connection = await postgres.OpenConnectionAsync(cancellationToken);
        try
        {
            var transaction = await connection.BeginTransactionAsync(cancellationToken);
            try
            {
                if (firstStatementSql is not null)
                {
                    await using var statement = new NpgsqlCommand(firstStatementSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
                    await statement.ExecuteNonQueryAsync(cancellationToken);
                }

                return new WorkMemReadScope(connection, transaction);
            }
            catch
            {
                await transaction.DisposeAsync();
                throw;
            }
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    /// <summary>
    /// The fleet collection-health raw read, in two levels (#8570), shared by the service's <c>DarlingFleetReader.FleetCollectionHealthSql</c> and
    /// the viewer's <c>FleetCollectionHealthByServerSql</c>, and the source <see cref="InsertHeadBound"/>, <see cref="InsertHoleBound"/> and
    /// <see cref="ComposeFleetSql(string)"/> derive their slices from. One row per (server, collector) of <c>v_collection_log</c> from <c>$1</c>,
    /// excluding the <c>server_id = 0</c> sentinel and cycle rows (<see cref="CollectionCycleRow.NotCycleRowSql"/>): fourteen columns, <c>server_id</c> first.
    /// <para>Two levels because the one-level form ran about thirteen <c>status</c> text comparisons per row, again for every aggregate. The inner
    /// query groups by what the aggregates test so each per-row test runs once. The outer query runs the same aggregates of
    /// <see cref="TimescaleSupport.CreateCollectionHealthHourlySql"/> over the group rows: COUNT becomes SUM of the counts (cast back to bigint), MAX
    /// stays MAX. Both are lossless.</para>
    /// <para>Aggregate reasons shared with the hourly rollup's CREATE. #2926: SUCCESS excludes a run abandoned before #2803 gave abandonment its own
    /// status, so Success and Abandoned never count one run twice. #2804, #3240, #4812: abandoned_count, extension_missing_count and latest_run_note
    /// let the fleet band through the same classifier as the per-server grid. #3819, #3885: last_non_skip_time, last_productive_time and
    /// last_zero_row_streak_break_time are plain aggregates, with no window function over a week of the log. A NULL status counts as a non-skip.
    /// The note keeps only the newest run's partial-failure note, and only when that run is the newest of any status, with plain aggregates (an
    /// ordered aggregate would replace the hash aggregate with a sort).</para>
    /// <para>The boolean keys <c>rows_collected &gt; 0</c> and <c>rows_collected = 0</c> keep positive, zero, negative and NULL apart. They are
    /// booleans rather than <c>sign()</c> because the planner guesses two hundred values for an expression, and that steered the plan to a serial
    /// sort of the whole window.</para>
    /// <para>Contains <c>WHERE collection_time &gt;= $1</c> exactly once, the anchor the slice composers replace.</para>
    /// </summary>
    public const string FleetCollectionHealthRawSql = $@"
SELECT
    g.server_id,
    g.collector_name,
    SUM(g.runs)::bigint AS total_runs,
    SUM(CASE WHEN g.status = 'SUCCESS'
              AND NOT (g.rows_zero AND g.abandon_note)
             THEN g.runs ELSE 0 END)::bigint AS success_count,
    SUM(CASE WHEN g.status = 'ERROR' THEN g.runs ELSE 0 END)::bigint AS error_count,
    MAX(CASE WHEN g.status IN ('SUCCESS', 'SKIPPED') THEN g.last_time END) AS last_success_time,
    SUM(CASE WHEN g.status = 'PERMISSIONS' THEN g.runs ELSE 0 END)::bigint AS permission_denied_count,
    MAX(g.last_time) AS last_run_time,
    SUM(CASE WHEN (g.status = '{EnumeratedCollectorDriver.AbandonedStatus}' OR (g.rows_zero AND g.abandon_note))
             THEN g.runs ELSE 0 END)::bigint AS abandoned_count,
    SUM(CASE WHEN g.status = 'EXTENSION_MISSING' THEN g.runs ELSE 0 END)::bigint AS extension_missing_count,
    MAX(CASE WHEN g.status IS NULL
              OR g.status NOT IN ({CollectorRuntimePrecondition.NamedSkipStatusSqlList})
             THEN g.last_time END) AS last_non_skip_time,
    MAX(CASE WHEN g.rows_pos THEN g.last_time END) AS last_productive_time,
    MAX(CASE WHEN NOT (g.status = 'SUCCESS'
                       AND COALESCE(g.rows_zero, TRUE)
                       AND NOT (g.rows_zero AND g.abandon_note))
             THEN g.last_time END) AS last_zero_row_streak_break_time,
    CASE WHEN MAX(CASE WHEN g.status = 'SUCCESS' AND g.partial_note THEN g.last_time END) = MAX(g.last_time)
         THEN SUBSTRING(MAX(g.partial_text) FROM 21)
    END AS {LatestRunNoteColumn}
FROM
(
    SELECT
        server_id,
        collector_name,
        status,
        rows_collected > 0 AS rows_pos,
        rows_collected = 0 AS rows_zero,
        {EnumeratedCollectorDriver.AbandonedNoteMatchSql} AS abandon_note,
        {PartialFailureNoteMatchSql} AS partial_note,
        COUNT(*) AS runs,
        MAX(collection_time) AS last_time,
        MAX(CASE WHEN {PartialFailureRunPredicateSql}
                 THEN TO_CHAR(collection_time, 'YYYYMMDDHH24MISSUS') || error_message END) AS partial_text
    FROM v_collection_log
    WHERE collection_time >= $1
    AND   server_id <> 0
    AND   {CollectionCycleRow.NotCycleRowSql}
    GROUP BY server_id, collector_name, status, rows_pos, rows_zero, abandon_note, partial_note
) g
GROUP BY g.server_id, g.collector_name";

    /// <summary>
    /// <see cref="FleetCollectionHealthRawSql"/>'s <c>latest_run_note</c> re-aggregated over the composed parts (#4812): the note of the part with
    /// the greatest <c>last_run_time</c>. The rollup's hour buckets, the raw head slice and any hole hours cover DISJOINT hours, so exactly one
    /// part holds the newest run. The note survives only when the newest part carries one, so a clean newest hour clears an older hour's note.
    /// It is not <c>SUM</c> or <c>MAX</c> because the re-aggregate must pick one row's note by another column.
    /// </summary>
    public const string LatestRunNoteComposedSql = $@"CASE WHEN MAX(CASE WHEN {LatestRunNoteColumn} IS NOT NULL THEN last_run_time END) = MAX(last_run_time)
         THEN SUBSTRING(MAX(CASE WHEN {LatestRunNoteColumn} IS NOT NULL
                            THEN TO_CHAR(last_run_time, 'YYYYMMDDHH24MISSUS') || {LatestRunNoteColumn} END) FROM 21)
    END AS {LatestRunNoteColumn}";

    /// <summary>The earliest watermark that can mean something was materialized (#3973): no Darling store holds
    /// a collection from before 2000, so no real refresh can leave the watermark below it. Anything earlier is
    /// the extension's "nothing materialized" sentinel, whichever one it uses.</summary>
    public static readonly DateTime MaterializedWatermarkFloor = new(2000, 1, 1);

    /// <summary>The aggregate's watermark, the instant below which it serves ONLY materialized buckets. NULL while nothing is materialized. Run
    /// only after <see cref="RollupProbeSql"/> said the aggregate exists. "Nothing materialized" is not <c>-infinity</c> (#3973): the extension's
    /// sentinel is the minimum FINITE timestamp, which <c>isfinite()</c> alone does not catch (see <see cref="MaterializedWatermarkFloor"/>).</summary>
    public const string WatermarkSql = @"
SELECT CASE WHEN isfinite(w) AND w >= '2000-01-01'::timestamp THEN w END
FROM (SELECT _timescaledb_functions.to_timestamp_without_timezone(_timescaledb_functions.cagg_watermark(mat_hypertable_id)) AS w
      FROM _timescaledb_catalog.continuous_agg
      WHERE user_view_schema = 'collect'
      AND   user_view_name = '" + TimescaleSupport.CollectionHealthHourlyView + @"') x";

    /// <summary>THE CONTINUITY GUARD (#3893, #4477): every whole-hour boundary in [$1 head end, $2 watermark) that the aggregate has NO bucket for.
    /// Below the watermark only materialized buckets exist, so a missing hour is a HOLE the aggregate will never serve. It returns the hour
    /// boundaries, not a count (#4477), so the composer reads exactly those hours raw instead of a 7-day raw scan over one missing hour (6.6 s raw
    /// against 184 ms composed on a measured store). It covers what the refresh policy's eight-day window cannot rule out: an interrupted
    /// refresh, a hand-run narrow refresh, an altered policy.</summary>
    public const string MissingHoursSql = @"
SELECT gs
FROM generate_series($1::timestamp, $2::timestamp - INTERVAL '1 hour', INTERVAL '1 hour') AS gs
WHERE NOT EXISTS (SELECT 1 FROM collect." + TimescaleSupport.CollectionHealthHourlyView + @" h WHERE h.bucket = gs)
ORDER BY gs";

    /// <summary>The aggregate's materialization hypertable, schema-qualified and quoted, from the catalog <see cref="WatermarkSql"/> reads (#6969).
    /// NULL (no row) when the aggregate is absent or the current role cannot SELECT from the materialization. A role reads it only through the grant
    /// TimescaleDB copies from the aggregate, which a rebuilt aggregate, an upgraded store or a hand-granted role may lack, and a scan without it
    /// fails with 42501. No row sends the caller to <see cref="MissingHoursSql"/>. The catalog is readable by every role.</summary>
    public const string MaterializationNameSql = @"
SELECT format('%I.%I', h.schema_name, h.table_name)
FROM _timescaledb_catalog.continuous_agg ca
JOIN _timescaledb_catalog.hypertable h ON h.id = ca.mat_hypertable_id
WHERE ca.user_view_schema = 'collect'
AND   ca.user_view_name = '" + TimescaleSupport.CollectionHealthHourlyView + @"'
AND   has_table_privilege(format('%I.%I', h.schema_name, h.table_name), 'SELECT')";

    /// <summary>
    /// <see cref="MissingHoursSql"/> answered from <paramref name="materialization"/> (the name <see cref="MaterializationNameSql"/> returned)
    /// instead of the aggregate (#6969). The aggregate is a <c>UNION ALL</c> of its materialization and a real-time arm over <c>collection_log</c>,
    /// so <c>h.bucket = gs</c> per hour read all of its roughly 68,000 rows into a hash anti join (about 30 ms and 1,400 buffers on a 9-server
    /// store). Every hour asked about is below the watermark, so the materialization holds exactly the buckets the aggregate would answer with. A
    /// distinct over its <c>bucket</c> index is a TimescaleDB SkipScan, one probe per hour (1.2 ms). <c>NOT EXISTS</c> rather than <c>NOT IN</c>
    /// so a NULL bucket could never hide every hole.
    /// </summary>
    public static string MissingHoursFromMaterializationSql(string materialization)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(materialization);

        return @"
SELECT gs
FROM generate_series($1::timestamp, $2::timestamp - INTERVAL '1 hour', INTERVAL '1 hour') AS gs
WHERE NOT EXISTS (SELECT 1
                  FROM (SELECT DISTINCT bucket FROM " + materialization + @"
                        WHERE bucket >= $1::timestamp AND bucket < $2::timestamp) AS present
                  WHERE present.bucket = gs)
ORDER BY gs";
    }

    /// <summary>The most hole hours the composed read will still serve individually (#4477). Above this, the per-hole raw slice (two parameters and
    /// a UNION ALL branch per hole) is larger than reading the whole window raw, which is no slower for a fleet this broken. Tests pin the
    /// too-many-holes fallback to this constant.</summary>
    public const int MaxRepairableHoleHours = 48;

    /// <summary>The continuity guard's verdict: whether the composed read may be used, and which whole hours below the watermark have no bucket
    /// and must be read raw alongside the rollup (#4477). <see cref="Usable"/> converts implicitly to <c>bool</c>.</summary>
    public readonly record struct RollupPlan(bool Usable, IReadOnlyList<DateTime> HoleHours)
    {
        public static implicit operator bool(RollupPlan plan) => plan.Usable;

        /// <summary>The all-clear verdict every non-holed window reaches: usable, no holes to read raw.</summary>
        public static readonly RollupPlan Clean = new(true, Array.Empty<DateTime>());

        /// <summary>The verdict when the composed read must not be used at all — absent, too many holes, or a
        /// failed/unconvertible guard read. The caller falls back to the exact raw scan of the whole window.</summary>
        public static readonly RollupPlan Unusable = new(false, Array.Empty<DateTime>());
    }

    /// <summary>The first hour boundary at or after <paramref name="windowStart"/> — where whole buckets begin.</summary>
    public static DateTime CeilingHour(DateTime windowStart)
    {
        var floor = new DateTime(windowStart.Year, windowStart.Month, windowStart.Day, windowStart.Hour, 0, 0, DateTimeKind.Unspecified);
        return floor == windowStart ? floor : floor.AddHours(1);
    }

    /// <summary><paramref name="rawSql"/> (a <c>collection_time &gt;= $1</c>-bounded statement) with ONE bound inserted so it reads only the partial
    /// head hour [$1, $2). It is derived by <c>Replace</c> so the head slice cannot drift from the raw read's aggregates. Throws if the anchor is not
    /// found exactly once, so a reshaped raw statement fails loudly.</summary>
    public static string InsertHeadBound(string rawSql)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(rawSql);

        var headSlice = rawSql.Replace(
            "WHERE collection_time >= $1",
            "WHERE collection_time >= $1\nAND   collection_time < $2",
            StringComparison.Ordinal);

        if (string.Equals(headSlice, rawSql, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                "CollectionHealthRollupSupport.InsertHeadBound found no 'WHERE collection_time >= $1' to bound — the raw SQL has drifted from the shape this composer requires (#4226).",
                nameof(rawSql));
        }

        return headSlice;
    }

    /// <summary>
    /// Composes <paramref name="rawSql"/> with <c>collect.collection_health_hourly</c>: every WHOLE hour bucket from $2 (the ceiling hour) UNION ALL
    /// the raw head slice [$1, $2) (<see cref="InsertHeadBound"/>), re-aggregated per (server, collector) with COUNT by SUM, SUM by SUM, MAX by MAX
    /// and the newest run's note (#4812) via <see cref="LatestRunNoteComposedSql"/>.
    /// <paramref name="rawSql"/> must select exactly the fourteen columns of <see cref="FleetCollectionHealthRawSql"/> in that order, GROUPed BY
    /// <c>server_id, collector_name</c>. The SUMs cast back to bigint, so a positional reader cannot tell which statement it ran. The aggregate is
    /// <c>materialized_only = false</c>: buckets above its watermark are computed real-time from raw.
    /// </summary>
    public static string ComposeFleetSql(string rawSql) => ComposeFleetSql(rawSql, Array.Empty<DateTime>());

    /// <summary><paramref name="rawSql"/> (a <c>collection_time &gt;= $1</c>-bounded statement) with the SAME
    /// bound replaced with <c>holes.h</c> / <c>holes.h + INTERVAL '1 hour'</c> (#4477) — derived by
    /// <c>Replace</c>, not restated, for the same reason <see cref="InsertHeadBound"/> is: a raw statement
    /// reshaped without this composer noticing fails loudly instead of quietly reading the whole window.</summary>
    public static string InsertHoleBound(string rawSql)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(rawSql);

        var holeSlice = rawSql.Replace(
            "WHERE collection_time >= $1",
            "WHERE collection_time >= holes.h\nAND   collection_time < holes.h + INTERVAL '1 hour'",
            StringComparison.Ordinal);

        if (string.Equals(holeSlice, rawSql, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                "CollectionHealthRollupSupport.InsertHoleBound found no 'WHERE collection_time >= $1' to bound — the raw SQL has drifted from the shape this composer requires (#4477).",
                nameof(rawSql));
        }

        return holeSlice;
    }

    /// <summary>
    /// Composes <paramref name="rawSql"/> as the overload above does, plus, for every hour in <paramref name="holeHours"/> (#4477), that hour's raw
    /// rows (<see cref="InsertHoleBound"/>, driven off a <c>$3</c> array via <c>unnest</c> so the SQL text keeps one shape for one hole or
    /// <see cref="MaxRepairableHoleHours"/>). A hole hour with no raw rows (a real outage) contributes nothing, as the raw arm would.
    /// </summary>
    public static string ComposeFleetSql(string rawSql, IReadOnlyList<DateTime> holeHours)
    {
        var headSlice = InsertHeadBound(rawSql);

        var holesSql = string.Empty;
        if (holeHours.Count > 0)
        {
            var holeSlice = InsertHoleBound(rawSql);
            holesSql = @"
    UNION ALL
    SELECT server_id, collector_name, total_runs, success_count, error_count, last_success_time,
           permission_denied_count, last_run_time, abandoned_count, extension_missing_count,
           last_non_skip_time, last_productive_time, last_zero_row_streak_break_time, latest_run_note
    FROM unnest($3::timestamp[]) AS holes(h)
    CROSS JOIN LATERAL
    (
" + holeSlice + @"
    ) AS hole_rows";
        }

        return @"
WITH parts AS
(
    SELECT server_id, collector_name, total_runs, success_count, error_count, last_success_time,
           permission_denied_count, last_run_time, abandoned_count, extension_missing_count,
           last_non_skip_time, last_productive_time, last_zero_row_streak_break_time, latest_run_note
    FROM collect." + TimescaleSupport.CollectionHealthHourlyView + @"
    WHERE bucket >= $2
    AND   " + CollectionCycleRow.NotCycleRowSql + @"
    UNION ALL
" + headSlice + holesSql + @"
)
SELECT
    server_id,
    collector_name,
    CAST(SUM(total_runs) AS bigint) AS total_runs,
    CAST(SUM(success_count) AS bigint) AS success_count,
    CAST(SUM(error_count) AS bigint) AS error_count,
    MAX(last_success_time) AS last_success_time,
    CAST(SUM(permission_denied_count) AS bigint) AS permission_denied_count,
    MAX(last_run_time) AS last_run_time,
    CAST(SUM(abandoned_count) AS bigint) AS abandoned_count,
    CAST(SUM(extension_missing_count) AS bigint) AS extension_missing_count,
    MAX(last_non_skip_time) AS last_non_skip_time,
    MAX(last_productive_time) AS last_productive_time,
    MAX(last_zero_row_streak_break_time) AS last_zero_row_streak_break_time,
    " + LatestRunNoteComposedSql + @"
FROM parts
GROUP BY server_id, collector_name";
    }

    /// <summary>
    /// Chooses the statement for the seven-day collection-health read: the composed one only when both guards pass, else the exact raw scan.
    /// (a) ABSENT: no aggregate (plain PostgreSQL, or not yet created) means raw. (b) CONTINUITY: the missing hours below the watermark are read
    /// raw alongside the rollup (#4477), unless there are more than <see cref="MaxRepairableHoleHours"/>, which means raw. A guard read that fails
    /// is a failed guard, availability-first: raw is always exact, only slower. That includes a value the client cannot convert (#3973).
    /// </summary>
    public static async Task<RollupPlan> RollupPlanAsync(
        NpgsqlDataSource postgres, DateTime headEnd, CancellationToken cancellationToken)
    {
        try
        {
            await using (var probe = postgres.CreateCommand(RollupProbeSql))
            {
                probe.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
                if (await probe.ExecuteScalarAsync(cancellationToken) is not true)
                {
                    return RollupPlan.Unusable;
                }
            }

            DateTime? watermark;
            await using (var read = postgres.CreateCommand(WatermarkSql))
            {
                read.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
                watermark = await read.ExecuteScalarAsync(cancellationToken) is DateTime w ? w : null;
            }

            if (watermark is not { } mark || mark <= headEnd)
            {
                return RollupPlan.Clean; // nothing whole below the watermark inside the window: all real-time, nothing to hole
            }

            /* #6969: the hour scan reads the materialization's bucket index when the catalog names it and this role may
               read it, the aggregate itself (the old, slower statement) when it does not. */
            string? materialization;
            await using (var find = postgres.CreateCommand(MaterializationNameSql))
            {
                find.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
                materialization = await find.ExecuteScalarAsync(cancellationToken) as string;
            }

            var holes = new List<DateTime>();
            await using (var missing = postgres.CreateCommand(
                materialization is null ? MissingHoursSql : MissingHoursFromMaterializationSql(materialization)))
            {
                missing.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
                AddTimestamp(missing, headEnd);
                AddTimestamp(missing, mark);
                await using var reader = await missing.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    holes.Add(DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Unspecified));
                }
            }

            return holes.Count switch
            {
                0 => RollupPlan.Clean,
                > MaxRepairableHoleHours => RollupPlan.Unusable, // too many holes to patch cheaply: raw is simpler and no slower
                _ => new RollupPlan(true, holes),
            };
        }
        catch (Exception ex) when (ex is PostgresException or InvalidCastException)
        {
            return RollupPlan.Unusable;
        }
    }

    /// <summary>Back-compat shape for callers that only need the usable/not verdict, not the hole hours
    /// (#4477's <see cref="RollupPlan"/> implicitly converts to <c>bool</c> too, but a caller that awaits this
    /// directly needs an explicit <c>Task&lt;bool&gt;</c>).</summary>
    public static async Task<bool> RollupUsableAsync(
        NpgsqlDataSource postgres, DateTime headEnd, CancellationToken cancellationToken) =>
        await RollupPlanAsync(postgres, headEnd, cancellationToken);

    private static void AddTimestamp(NpgsqlCommand command, DateTime value) =>
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(value, DateTimeKind.Unspecified) });
}
