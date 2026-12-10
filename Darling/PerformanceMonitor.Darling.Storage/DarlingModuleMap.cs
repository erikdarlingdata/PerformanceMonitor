/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The retained <c>(server_name, sql_handle) → module</c> attribution table. query_stats' <c>object_name</c> is not
/// a query_stats column — it is stitched from procedure_stats via <c>sql_handle</c> at read time (#1568). That join
/// works against RAW procedure_stats, but raw is dropped at 4 days, so an OLD-window query_stats panel (served by
/// the query_stats CAGG) has no live procedure_stats to join to. This table is that join's retained source: it
/// ACCUMULATES the sql_handle → object_name mapping indefinitely (tiny — one row per distinct handle), upserted from
/// the last couple of days of procedure_stats, so the composer can attribute CAGG rows to their module for any age.
///
/// <para>Idempotent RUNTIME setup (a plain table created in the worker's setup, NOT a versioned migration — the
/// same posture as the CAGGs / <see cref="PgTableTuning"/>, so it never bumps the schema version or gates the
/// viewer). Deliberately NOT a collector table and NOT a hypertable: it is a small mutable dimension, not
/// time-series, and NOT subject to the tiered retention.</para>
/// </summary>
public static class DarlingModuleMap
{
    private const int SetupTimeoutSeconds = 300;

    /// <summary>The attribution table. <c>(server_name, sql_handle)</c> is the identity (a handle reused across
    /// servers attributes per server, matching the #1568 join's partitioning).</summary>
    public const string CreateTableSql = @"CREATE TABLE IF NOT EXISTS collect.module_map (
    server_name text NOT NULL,
    sql_handle text NOT NULL,
    database_name text,
    schema_name text,
    object_name text,
    last_seen timestamp,
    PRIMARY KEY (server_name, sql_handle)
)";

    /// <summary>The refresh watermark: one row (<c>id = 1</c>) holding the largest procedure_stats
    /// <c>collection_time</c> the last refresh read. It is written in the same statement, and so the same snapshot,
    /// as the map upsert, so a reader that trusts the watermark knows the map holds every attribution up to it.
    /// Naive UTC like every timestamp in the store. A runtime table created beside <see cref="CreateTableSql"/>,
    /// not a migration.</summary>
    public const string CreateStateTableSql = @"CREATE TABLE IF NOT EXISTS collect.module_map_state (
    id integer PRIMARY KEY CHECK (id = 1),
    refreshed_through timestamp,
    refreshed_at timestamp
)";

    /// <summary>The late-commit slack the 15-minute recent refresh re-reads behind the watermark: a procedure_stats row
    /// committed up to this long after its <c>collection_time</c> is still picked up by the next refresh. A row
    /// committed later than that waits for the daily refresh, which re-reads
    /// <see cref="DailyRepairSlack"/> behind the watermark.</summary>
    public static readonly TimeSpan WatermarkSlack = TimeSpan.FromMinutes(10);

    /// <summary>
    /// How far behind the watermark the daily refresh re-reads (#5519). It is the repair for what
    /// the 15-minute recent path can miss: a procedure_stats row committed more than <see cref="WatermarkSlack"/> after its
    /// <c>collection_time</c> sits behind the watermark and no recent run looks there. The recent refresh keeps the
    /// watermark near now, so the span must cover the daily's own 24-hour cadence plus a margin for how late a row
    /// commits: 30 hours does, so a row stamped anywhere in the day since the previous daily run is re-read, however
    /// late it committed (up to the margin). The old daily read (<see cref="RefreshSql"/>, a flat two days) cost
    /// 88 to 103 s of store time per call on a 43-server store; 30 hours is 62 percent of that span, and
    /// <see cref="MaxLookback"/> still caps it. The span is fixed rather than a stored "repaired through" point,
    /// which would need a schema column. A purge pass delayed more than 6 hours past its 24-hour cadence, or a
    /// restart gap that long, can still leave a gap. The daily purge's first pass after a restart runs it too (#5578:
    /// the start path itself no longer refreshes the map), so a restart still repairs the same span.
    /// </summary>
    public static readonly TimeSpan DailyRepairSlack = TimeSpan.FromHours(30);

    /// <summary>The farthest back a recent refresh ever reads, inside procedure_stats' 4-day raw retention.
    /// It bounds the first refresh on a store with no watermark, and a refresh after a long stall.</summary>
    public static readonly TimeSpan MaxLookback = TimeSpan.FromDays(2);

    /// <summary>The minutes in <see cref="LastSeenWidth"/>, kept as text so one number is both the SQL interval
    /// (<see cref="LastSeenWidthSql"/>) and the <see cref="TimeSpan"/>.</summary>
    private const string LastSeenWidthMinutesText = "60";

    /// <summary><see cref="LastSeenWidth"/> as the SQL interval literal the refresh and the module CTE share.</summary>
    internal const string LastSeenWidthSql = "interval '" + LastSeenWidthMinutesText + " minutes'";

    /// <summary>
    /// W: how far a stored <c>last_seen</c> may trail the newest <c>procedure_stats</c> time seen for its handle. A refresh
    /// rewrites a handle whose names match the stored row only when the new <c>collection_time</c> is more than W past the stored
    /// <c>last_seen</c>, so a handle that is active in every refresh is stamped once per W (plus one refresh) instead of once per
    /// refresh. Every other change writes at once: a row that is new, a name that differs, or a stored row with no stamp.
    /// W is four refresh widths (the recent refresh runs every 15 minutes), and it is also the margin each reader of
    /// <c>last_seen</c> widens its bound by: the module CTE reads a map row when <c>last_seen &gt;= window start - W</c>, so a
    /// handle seen inside the window never drops out for a stamp that has not caught up. A wider W writes less and widens that
    /// band at the window start, in which a handle last seen before the window reads its module name where the window-wide
    /// ranking reads '(ad hoc)'.
    /// </summary>
    public static readonly TimeSpan LastSeenWidth = TimeSpan.FromMinutes(int.Parse(LastSeenWidthMinutesText, System.Globalization.CultureInfo.InvariantCulture));

    /// <summary>The select list of the <c>src</c> CTE both refreshes read (#5583): the identity and names a handle was
    /// seen under, and the newest time it was seen under exactly those names.</summary>
    private const string SourceColumns = "server_name, sql_handle, database_name, schema_name, object_name, max(collection_time) AS collection_time";

    /// <summary>
    /// The <c>src</c> grouping (#5583). The refresh reads every procedure_stats row in its window (10.6 M rows for the
    /// daily 30-hour repair on one large store) to land on a few thousand handles (21,636). Handing the tail those
    /// raw rows made its <c>DISTINCT ON</c> sort all of them (a 2.19 GB spill, 21.5 s of a 35.5 s statement),
    /// wrote them to disk as the CTE (<c>up</c> and <c>st</c> both read <c>src</c>), and read them a second time for
    /// <c>st</c>'s <c>max()</c>. Grouping first collapses the rows to one per (server, handle, names) before anything
    /// sorts or materializes them. On a copy of that store the same window ran in 8.3 s: a Partial HashAggregate per
    /// chunk, a Finalize HashAggregate, one batch with no spill (16 MB), the tail's sort a 5 MB quicksort, the CTE in
    /// memory, <c>st</c>'s <c>max()</c> 2.6 ms, and the same 21,636 upserts.
    ///
    /// <para>The names are in the key so that the tail's <c>DISTINCT ON ... ORDER BY collection_time DESC</c> still
    /// keeps the newest row's names for a handle: the newest group is the newest row, its names win, and
    /// <c>max(collection_time)</c> is that row's time, so <c>last_seen</c> and the watermark's
    /// <c>max(collection_time)</c> are what they were. NULL name columns group together. Two rows at the same newest
    /// <c>collection_time</c> with different names stay as arbitrary as they were (the sort has no tie-break).</para>
    ///
    /// <para>The planner estimated 1,302,615 groups against the 21,636 real ones (about 60x high), so a store with
    /// other statistics could still plan a Sort + GroupAggregate here. That is no worse than the plan before this
    /// change, and a HashAggregate that outgrows its memory spills in partitions (PostgreSQL 13 and later) rather
    /// than failing.</para>
    /// </summary>
    private const string SourceGroupBy = "GROUP BY server_name, sql_handle, database_name, schema_name, object_name";

    /// <summary>
    /// The statement tail both refreshes share, after their own <c>WITH src AS (...)</c> head: upsert the latest
    /// attribution per handle from <c>src</c>, then advance the watermark in the same statement.
    /// ACCUMULATES: a handle that stops appearing keeps its last-known attribution forever (no delete). DISTINCT ON
    /// keeps the most-recent <c>src</c> row per handle (<c>src</c> is already one row per handle and name set, see
    /// <see cref="SourceGroupBy"/>, so this sorts thousands of rows, not the raw read); the ON CONFLICT only advances a row (never regresses last_seen), so a
    /// stale run can't overwrite a fresher attribution. The watermark only moves forward too (GREATEST), never
    /// runs ahead of the store's clock (LEAST: one row stamped in the future would otherwise pin it there for good,
    /// since GREATEST never lets it back down), and an empty <c>src</c> writes nothing, so a refresh that read no
    /// rows leaves it where it was.
    ///
    /// <para>The <c>ORDER BY</c> its DISTINCT ON requires also happens to be a deterministic ascending order
    /// on the conflict key, so concurrent refreshes take these row locks in the same relative order and the
    /// unordered-batch-upsert deadlock (#1801) cannot form here. Checked, not assumed -- do not drop or
    /// reorder it on the belief that it is only about picking the latest row. The outer <c>ORDER BY</c> on the
    /// same key keeps that order once the stored-row filter wraps the DISTINCT ON.</para>
    ///
    /// <para>A handle is written only when the map needs it (#5824, #10228). Each refresh re-reads a slack behind the
    /// watermark (10 minutes on the 15-minute refresh, <see cref="DailyRepairSlack"/> on the daily), and every handle that
    /// is active in the window has a newer <c>collection_time</c> than the stored <c>last_seen</c> on every refresh. A
    /// handle is written when no row is stored, when the stored row has no <c>last_seen</c>, or when its newest time is not
    /// behind the stored one and either a name differs or it is more than <see cref="LastSeenWidth"/> past the stored
    /// <c>last_seen</c>. A same-name handle inside that width keeps its row untouched (the same ctid and xmin), and a newest
    /// time behind the stored one never writes (a stale run cannot regress a fresher row). The comparison stays
    /// <c>&gt;=</c> for a name change, so one stamped at the same time as the stored row still lands.</para>
    ///
    /// <para>The filter runs before the insert, in the <c>SELECT</c> that feeds it: the stored row is probed per handle
    /// through the primary key, and the <c>OFFSET 0</c> keeps that probe a lateral subquery the planner cannot flatten into a
    /// join it might run as a scan of the whole map. An <c>ON CONFLICT ... WHERE</c> that rejects a row still locks it, and
    /// after a checkpoint each locked page is a full-page image, so the update arm keeps the same two tests only for a row a
    /// concurrent refresh wrote between the filter's read and the insert.</para>
    ///
    /// <para>The statement returns one row: the number of map rows written (inserted, or updated; a handle that was read and
    /// left alone is not counted), the watermark after the statement (null when <c>src</c> was empty), and the number of
    /// distinct handles <c>src</c> held, so a caller can show handles read and rows written apart.</para>
    /// </summary>
    private const string UpsertAndAdvanceTail = @"up AS (
    INSERT INTO collect.module_map (server_name, sql_handle, database_name, schema_name, object_name, last_seen)
    SELECT n.server_name, n.sql_handle, n.database_name, n.schema_name, n.object_name, n.collection_time
    FROM (
        SELECT DISTINCT ON (server_name, sql_handle)
            server_name, sql_handle, database_name, schema_name, object_name, collection_time
        FROM src
        ORDER BY server_name, sql_handle, collection_time DESC
    ) AS n
    LEFT JOIN LATERAL (
        SELECT true AS stored, m.database_name, m.schema_name, m.object_name, m.last_seen
        FROM collect.module_map AS m
        WHERE m.server_name = n.server_name
          AND m.sql_handle = n.sql_handle
        OFFSET 0
    ) AS cur ON true
    WHERE cur.stored IS NULL
       OR cur.last_seen IS NULL
       OR (n.collection_time >= cur.last_seen
           AND ((cur.database_name, cur.schema_name, cur.object_name)
                    IS DISTINCT FROM (n.database_name, n.schema_name, n.object_name)
                OR n.collection_time > cur.last_seen + " + LastSeenWidthSql + @"))
    ORDER BY n.server_name, n.sql_handle
    ON CONFLICT (server_name, sql_handle) DO UPDATE SET
        database_name = EXCLUDED.database_name,
        schema_name = EXCLUDED.schema_name,
        object_name = EXCLUDED.object_name,
        last_seen = EXCLUDED.last_seen
    WHERE (module_map.last_seen IS NULL OR EXCLUDED.last_seen >= module_map.last_seen)
      AND ((module_map.database_name, module_map.schema_name, module_map.object_name)
               IS DISTINCT FROM (EXCLUDED.database_name, EXCLUDED.schema_name, EXCLUDED.object_name)
           OR module_map.last_seen IS NULL
           OR EXCLUDED.last_seen > module_map.last_seen + " + LastSeenWidthSql + @")
    RETURNING 1
),
st AS (
    INSERT INTO collect.module_map_state (id, refreshed_through, refreshed_at)
    SELECT 1, LEAST(max(collection_time), (now() AT TIME ZONE 'UTC')::timestamp), (now() AT TIME ZONE 'UTC')::timestamp
    FROM src
    HAVING max(collection_time) IS NOT NULL
    ON CONFLICT (id) DO UPDATE SET
        refreshed_through = GREATEST(module_map_state.refreshed_through, EXCLUDED.refreshed_through),
        refreshed_at = EXCLUDED.refreshed_at
    RETURNING refreshed_through
)
SELECT (SELECT count(*) FROM up)::integer, (SELECT refreshed_through FROM st),
       (SELECT count(*) FROM (SELECT DISTINCT server_name, sql_handle FROM src) AS handles_read)::integer";

    /// <summary>
    /// The full refresh (#5519: no longer the daily one when a watermark exists; see <see cref="DarlingModuleMap.RefreshAsync"/>),
    /// run for an empty map or one with no watermark: upserts the latest <c>(server_name, sql_handle) → (database_name, schema_name,
    /// object_name)</c> from the last two days of procedure_stats — well inside its 4-day raw retention, so no
    /// handle is missed between runs — and advances the watermark (see <see cref="UpsertAndAdvanceTail"/>).
    ///
    /// <para><c>now()</c> IS LEFT BARE HERE, alone in the store's SQL, and it survives on margin rather than on
    /// being harmless. <c>collection_time</c> is naive UTC and <c>now()</c> is <c>timestamptz</c>, so the store
    /// session's TimeZone shifts this bound like any other: across the real offset range (UTC-12..UTC+14) the
    /// 48-hour window delivers between 34 and 60 hours. Both ends are safe for THIS query and only because of
    /// the two numbers either side of it — 34h still covers the refresh cadence (the purge's first pass after a
    /// restart, then riding the 24h purge) so no handle is missed between runs, and 60h is still inside
    /// <c>TimescaleSupport.RawRetentionInterval</c> (4 days) so the widened end scans nothing that has been
    /// dropped. The map also ACCUMULATES, so a wider window only re-reads rows it already has. Shorten the
    /// cadence past 34h or the raw retention past 60h and this has to become a bound parameter like every other
    /// windowed read; it is not a licence for the next one.</para>
    /// </summary>
    public const string RefreshSql = @"WITH src AS (
    SELECT " + SourceColumns + @"
    FROM collect.procedure_stats
    WHERE collection_time >= now() - interval '2 days'
      AND sql_handle IS NOT NULL
      AND sql_handle <> ''
    " + SourceGroupBy + @"
),
" + UpsertAndAdvanceTail;

    /// <summary>
    /// The recent refresh: the same upsert and watermark advance as <see cref="RefreshSql"/>, over the rows at or
    /// after the bound <c>$1</c> (a naive UTC timestamp, Kind Unspecified). The caller computes it from the
    /// watermark (see <see cref="SinceFor"/>), so each run reads about the last 15 minutes plus the 10-minute slack behind it
    /// instead of two days. No clock inside the statement: the bound is a parameter like every other windowed
    /// read.
    /// </summary>
    public const string RefreshSinceSql = @"WITH src AS (
    SELECT " + SourceColumns + @"
    FROM collect.procedure_stats
    WHERE collection_time >= $1
      AND sql_handle IS NOT NULL
      AND sql_handle <> ''
    " + SourceGroupBy + @"
),
" + UpsertAndAdvanceTail;

    /// <summary>Reads the watermark; no row yet reads NULL.</summary>
    public const string ReadWatermarkSql = "SELECT refreshed_through FROM collect.module_map_state WHERE id = 1";

    private const int WatermarkReadTimeoutSeconds = 30;

    /// <summary>
    /// The lower bound of the recent refresh: the watermark (never later than <paramref name="utcNow"/>) less
    /// <see cref="WatermarkSlack"/>, but never older than <see cref="MaxLookback"/> before <paramref name="utcNow"/>;
    /// with no watermark, exactly that floor. The result is a naive (Kind Unspecified) timestamp ready to bind.
    /// </summary>
    public static DateTime SinceFor(DateTime? watermark, DateTime utcNow) => SinceFor(watermark, utcNow, WatermarkSlack);

    /// <summary><see cref="SinceFor(DateTime?, DateTime)"/> with the slack behind the watermark chosen by the
    /// caller: <see cref="WatermarkSlack"/> for the recent refresh, <see cref="DailyRepairSlack"/>
    /// for the start-up and daily ones.</summary>
    public static DateTime SinceFor(DateTime? watermark, DateTime utcNow, TimeSpan slack)
    {
        var floor = utcNow - MaxLookback;
        var since = watermark is { } w && Min(w, utcNow) - slack > floor ? Min(w, utcNow) - slack : floor;
        return DateTime.SpecifyKind(since, DateTimeKind.Unspecified);
    }

    /// <summary>True when <see cref="SinceFor"/> had to stop at the <see cref="MaxLookback"/> floor although a
    /// watermark exists: the rows between the watermark and that floor are not re-read.</summary>
    public static bool IsCappedByLookback(DateTime? watermark, DateTime utcNow) =>
        IsCappedByLookback(watermark, utcNow, WatermarkSlack);

    /// <summary><see cref="IsCappedByLookback(DateTime?, DateTime)"/> for a caller-chosen slack.</summary>
    public static bool IsCappedByLookback(DateTime? watermark, DateTime utcNow, TimeSpan slack)
    {
        return watermark is { } w && Min(w, utcNow) - slack < utcNow - MaxLookback;
    }

    private static DateTime Min(DateTime a, DateTime b) => a < b ? a : b;

    /// <summary>Creates the map and its watermark table if absent (idempotent). Returns true on success; a failure warns and leaves
    /// object_name-on-query_stats routing to fall back to raw (never kills startup).</summary>
    public static async Task<bool> EnsureTableAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        try
        {
            using var command = new NpgsqlCommand(CreateTableSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            await command.ExecuteNonQueryAsync(cancellationToken);
            using var stateCommand = new NpgsqlCommand(CreateStateTableSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            await stateCommand.ExecuteNonQueryAsync(cancellationToken);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("module_map table setup failed — object_name-on-query_stats routing falls back to raw: {Message}", ex.Message);
            return false;
        }
    }

    /// <summary>The daily refresh (#5519). Once the map has a watermark and rows it re-reads only the span from
    /// <see cref="DailyRepairSlack"/> behind the watermark (capped at <see cref="MaxLookback"/>), which is the
    /// repair for rows the recent path missed by committing late; with no watermark, or an empty map, it reads the
    /// last two days (<see cref="RefreshSql"/>). Returns the number of map rows written (new or changed); a failure warns and the
    /// existing map keeps serving (never throws). Called from the daily purge, which fires fire-and-track from the
    /// sweep loop (its first pass is right after the collectors start, #5578), never from the start path: this
    /// statement can run for a minute on a large store and must not hold a collector back.</summary>
    public static Task<int> RefreshAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default) =>
        RefreshFromWatermarkOrFullAsync(connection, logger, DateTime.UtcNow, DailyRepairSlack, "module_map daily refresh", cancellationToken: cancellationToken);

    /// <summary>#6044: the daily refresh, reporting whether its read failed. A failure is swallowed (the map keeps
    /// serving) and returns 0, which is also what a read that found nothing returns, so the caller that must
    /// not count a failed run as a run reads <paramref name="outcome"/> instead.</summary>
    public static Task<int> RefreshAsync(NpgsqlConnection connection, ILogger? logger, ModuleMapRefreshOutcome outcome, CancellationToken cancellationToken = default) =>
        RefreshFromWatermarkOrFullAsync(connection, logger, DateTime.UtcNow, DailyRepairSlack, "module_map daily refresh", outcome, cancellationToken);



    /// <summary>The map has at least one row. A watermark over an empty map means the map was rebuilt without its
    /// state row; the refresh then reads the full two days instead of trusting the watermark.</summary>
    public const string MapHasRowsSql = "SELECT EXISTS (SELECT 1 FROM collect.module_map)";

    /// <summary>The daily refresh against an explicit clock and slack; the tests pass a fixed clock.
    /// <paramref name="label"/> names the caller in the log lines.</summary>
    public static async Task<int> RefreshFromWatermarkOrFullAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, TimeSpan slack, string label, ModuleMapRefreshOutcome? outcome = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        DateTime? watermark = null;
        var mapHasRows = false;
        try
        {
            watermark = await ReadWatermarkAsync(connection, cancellationToken);
            if (watermark is not null)
            {
                using var existsCommand = new NpgsqlCommand(MapHasRowsSql, connection) { CommandTimeout = WatermarkReadTimeoutSeconds };
                mapHasRows = await existsCommand.ExecuteScalarAsync(cancellationToken) is true;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The map or its state is unreadable: take the full read below, which is the old behavior. */
            logger?.LogWarning("module_map: could not read the watermark or the map, so the full two-day read runs: {Message}", ex.Message);
            watermark = null;
        }

        if (watermark is null || !mapHasRows)
        {
            return await RefreshFullAsync(connection, logger, cancellationToken, outcome);
        }

        return await RefreshSinceWatermarkAsync(connection, logger, watermark, utcNow, slack, label, cancellationToken, outcome);
    }

    private static async Task<int> RefreshFullAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken, ModuleMapRefreshOutcome? outcome = null)
    {
        try
        {
            using var command = new NpgsqlCommand(RefreshSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            var (rows, _, handlesRead) = await ReadRefreshResultAsync(command, cancellationToken);
            logger?.LogInformation("module_map: read {Handles} sql_handle(s) from recent procedure_stats and wrote {Rows} new or changed sql_handle→module attribution(s) (a handle whose names match and whose last_seen is within {Width} is left alone).", handlesRead, rows, LastSeenWidth);
            return rows;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("module_map refresh failed — the existing map keeps serving: {Message}", ex.Message);
            if (outcome is not null) { outcome.Failed = true; }
            return 0;
        }
    }

    /// <summary>
    /// The recent incremental refresh (every 15 minutes since #9960, hourly before): upserts the map from procedure_stats at or after <see cref="SinceFor"/>
    /// and advances the watermark, in one statement. Returns the number of map rows written (new or changed; see
    /// <see cref="UpsertAndAdvanceTail"/>); a failure warns and the
    /// existing map keeps serving (never throws), and the next refresh reads from the same watermark, so nothing is
    /// skipped.
    /// </summary>
    public static Task<int> RefreshRecentAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default) =>
        RefreshRecentAsync(connection, logger, DateTime.UtcNow, cancellationToken);

    /// <summary>The recent refresh against an explicit clock, which only the lookback floor reads; the tests pass
    /// a fixed one.</summary>
    public static async Task<int> RefreshRecentAsync(NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        var watermarkBefore = await ReadWatermarkAsync(connection, cancellationToken);
        return await RefreshSinceWatermarkAsync(connection, logger, watermarkBefore, utcNow, WatermarkSlack, "module_map recent refresh", cancellationToken);
    }

    /// <summary>The one watermark-bounded read the recent and daily refreshes share: reads from
    /// <see cref="SinceFor(DateTime?, DateTime, TimeSpan)"/> over <see cref="RefreshSinceSql"/>.
    /// <paramref name="label"/> names the caller in the log lines.</summary>
    private static async Task<int> RefreshSinceWatermarkAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime? watermarkBefore, DateTime utcNow, TimeSpan slack, string label, CancellationToken cancellationToken, ModuleMapRefreshOutcome? outcome = null)
    {
        try
        {
            var since = SinceFor(watermarkBefore, utcNow, slack);
            if (IsCappedByLookback(watermarkBefore, utcNow, slack) && watermarkBefore is { } cappedWatermark)
            {
                /* The map shares this property with the rollup route and the daily refresh: a stall longer than the
                   lookback leaves the span between the old watermark and the floor unread, and the map keeps the
                   names it already had for it. Say so once per run instead of hiding it -- but only when that span
                   holds procedure_stats rows (#5729). On a quiet fleet it holds none, nothing was missed, and the
                   watermark (which only a read of rows advances) would otherwise repeat the warning every run. */
                if (await SkippedSpanHasRowsAsync(connection, logger, cappedWatermark, since, cancellationToken))
                {
                    logger?.LogWarning(
                        "{Label}: the watermark {Watermark:yyyy-MM-dd HH:mm:ss} is older than the {Days}-day lookback, so procedure_stats rows between it and {Since:yyyy-MM-dd HH:mm:ss} were not re-read; module names for that span come from the map as it was.",
                        label, cappedWatermark, MaxLookback.TotalDays, since);
                }
                else
                {
                    logger?.LogDebug(
                        "{Label}: the watermark {Watermark:yyyy-MM-dd HH:mm:ss} is older than the {Days}-day lookback, but procedure_stats holds no rows between it and {Since:yyyy-MM-dd HH:mm:ss}, so nothing was missed; moving the watermark to that floor.",
                        label, cappedWatermark, MaxLookback.TotalDays, since);
                    await AdvanceWatermarkToFloorAsync(connection, logger, since, label, cancellationToken);
                }
            }

            using var command = new NpgsqlCommand(RefreshSinceSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = since });
            var (rows, watermark, handlesRead) = await ReadRefreshResultAsync(command, cancellationToken);
            logger?.LogInformation(
                "{Label}: read {Handles} sql_handle(s) from procedure_stats since {Since:yyyy-MM-dd HH:mm:ss} and wrote {Rows} new or changed sql_handle→module attribution(s) (a handle whose names match and whose last_seen is within {Width} is left alone); watermark now {Watermark}.",
                label, handlesRead, since, rows, LastSeenWidth, watermark?.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) ?? "unchanged (nothing read)");
            return rows;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("{Label} failed — the existing map keeps serving and the next run reads from the same watermark: {Message}", label, ex.Message);
            if (outcome is not null) { outcome.Failed = true; }
            return 0;
        }
    }

    /// <summary>Any procedure_stats row with <c>collection_time</c> in <c>[$1, $2)</c>: the span a capped refresh
    /// skips (#5729). Bounded on the time column, so the hypertable excludes every chunk outside the span.</summary>
    public const string SkippedSpanHasRowsSql =
        "SELECT EXISTS (SELECT 1 FROM collect.procedure_stats WHERE collection_time >= $1 AND collection_time < $2)";

    /// <summary>Moves the watermark up to <c>$1</c>, never back (GREATEST, as <see cref="UpsertAndAdvanceTail"/>
    /// does). <c>refreshed_at</c> stays: it stamps the last refresh that read rows. No clock inside the statement.</summary>
    public const string AdvanceWatermarkToFloorSql =
        "UPDATE collect.module_map_state SET refreshed_through = GREATEST(refreshed_through, $1) WHERE id = 1";

    /// <summary>True when procedure_stats has a row in <c>[watermark, floor)</c>, the span a capped refresh does not
    /// re-read. A failed check answers true: the caller then warns, as it did before this check existed (#5729).</summary>
    private static async Task<bool> SkippedSpanHasRowsAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime watermark, DateTime floor, CancellationToken cancellationToken)
    {
        if (watermark >= floor)
        {
            return false;
        }

        try
        {
            using var command = new NpgsqlCommand(SkippedSpanHasRowsSql, connection) { CommandTimeout = WatermarkReadTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(watermark, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(floor, DateTimeKind.Unspecified) });
            return await command.ExecuteScalarAsync(cancellationToken) is not false;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("module_map: could not check the skipped span for procedure_stats rows, so the lookback warning stands: {Message}", ex.Message);
            return true;
        }
    }

    private static async Task AdvanceWatermarkToFloorAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime floor, string label, CancellationToken cancellationToken)
    {
        try
        {
            using var command = new NpgsqlCommand(AdvanceWatermarkToFloorSql, connection) { CommandTimeout = WatermarkReadTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(floor, DateTimeKind.Unspecified) });
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("{Label}: could not move the watermark to the lookback floor; the next run checks the span again: {Message}", label, ex.Message);
        }
    }

    /// <summary>The watermark: the largest procedure_stats <c>collection_time</c> the last refresh read, or null
    /// when there is none yet or the read fails for any reason (the table missing, a dropped connection). Callers
    /// treat null as "no watermark" and fall back.</summary>
    public static async Task<DateTime?> ReadWatermarkAsync(NpgsqlConnection connection, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        try
        {
            using var command = new NpgsqlCommand(ReadWatermarkSql, connection) { CommandTimeout = WatermarkReadTimeoutSeconds };
            var value = await command.ExecuteScalarAsync(cancellationToken);
            return value is DateTime watermark ? DateTime.SpecifyKind(watermark, DateTimeKind.Unspecified) : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>The refresh statement's one row: the map rows written, the watermark after it, and the distinct handles it read.</summary>
    private static async Task<(int Rows, DateTime? Watermark, int HandlesRead)> ReadRefreshResultAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (0, null, 0);
        }

        return (reader.GetInt32(0), reader.IsDBNull(1) ? null : reader.GetDateTime(1), reader.GetInt32(2));
    }
}

/// <summary>#6044: set when a module map refresh's read failed and was swallowed (the map keeps serving), so a
/// caller that must not count a failed run as a run can tell it from a read that found nothing.</summary>
public sealed class ModuleMapRefreshOutcome
{
    public bool Failed { get; internal set; }
}
