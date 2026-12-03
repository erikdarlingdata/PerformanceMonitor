/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// One retained job-history row (a step, or the step_id 0 job outcome) as the store holds it, with its times as
/// naive UTC: <c>run_datetime</c> is the monitored server's local wall clock, so the reader converts it with the
/// server's <see cref="ServerClock"/> (#4766). The WPF viewer and the MCP tool both map from this record.
/// </summary>
public sealed record DarlingJobHistoryRow(
    int ServerId,
    string ServerName,
    long InstanceId,
    string JobId,
    string JobName,
    bool JobEnabled,
    string? CategoryName,
    int StepId,
    string? StepName,
    int RunStatus,
    string? RunStatusDesc,
    DateTime? RunDateTimeUtc,
    long RunDurationSeconds,
    int RetriesAttempted,
    string? Message,
    DateTime? LastSuccessfulRunUtc,
    bool IsLongRunning);

/// <summary>
/// Optional filters on the job-history read, applied inside the per-server top-N so the row limit counts only
/// matching rows. The MCP tool passes what the caller asked for, and the viewer's Job History tab passes its Status and Category
/// choices (#5703), so a filter is applied before the row cap rather than to the rows the cap kept.
/// Job name and category match exactly, ignoring case. <paramref name="UntilUtc"/> (naive UTC) is an optional end
/// instant: the SQL bounds the newest runs by it (widened by an hour, like the start) and the job stats exactly,
/// and <see cref="DarlingJobHistoryReader.GetAsync"/> then cuts the runs exactly in C#.
/// </summary>
public sealed record JobHistoryFilter(string? JobName = null, int? RunStatus = null, string? Category = null, DateTime? UntilUtc = null, int? MinDurationSeconds = null, bool ShareCapPerServer = false)
{
    /// <summary>Optional mandatory server IDs applied before selecting the page.</summary>
    public IReadOnlyList<int>? AllowedServerIds { get; init; }

    private int UntilParam(int firstParam) => firstParam + (JobName is null ? 0 : 1) + (RunStatus is null ? 0 : 1) + (Category is null ? 0 : 1) + (MinDurationSeconds is null ? 0 : 1);

    /// <summary>
    /// #8133: the fleet-wide cut. With <see cref="ShareCapPerServer"/> each server's runs are numbered newest-first and the cut takes
    /// every server's first share (the cap divided by the servers with rows in the window, rounded up) before the newest runs of the
    /// rest, so a fleet that fits under the cap comes back whole and one busy server cannot fill the page alone. Without it the cut is
    /// the newest runs of the whole fleet, and the statement text is unchanged.
    /// </summary>
    internal string BaseCutSql(string limitParam, string source = "top_by_server") => ShareCapPerServer
        ? $@"    SELECT ranked.*
    FROM (
        SELECT
            t.*,
            row_number() OVER (PARTITION BY t.server_id ORDER BY t.run_datetime_local DESC, t.instance_id DESC) AS server_rank
        FROM {source} AS t
    ) AS ranked
    ORDER BY ranked.server_rank > CEIL({limitParam}::numeric / (SELECT count(DISTINCT server_id) FROM {source})), ranked.approx_run_utc DESC, ranked.instance_id DESC
    LIMIT {limitParam}"
        : $@"    SELECT *
    FROM {source}
    ORDER BY approx_run_utc DESC, instance_id DESC
    LIMIT {limitParam}";

    /// <summary>The <c>AND</c> clauses for the set filters, numbering their parameters from <paramref name="firstParam"/>.</summary>
    public string Clauses(int firstParam)
    {
        var next = firstParam;
        var sql = string.Empty;
        if (JobName is not null)
        {
            sql += $"\n        AND   lower(jh.job_name) = lower(${next++})";
        }

        if (RunStatus is not null)
        {
            sql += $"\n        AND   jh.run_status = ${next++}";
        }

        if (Category is not null)
        {
            sql += $"\n        AND   lower(jh.category_name) = lower(${next++})";
        }

        if (MinDurationSeconds is not null)
        {
            sql += $"\n        AND   jh.run_duration_seconds >= ${next++}";
        }

        if (UntilUtc is not null)
        {
            sql += $"\n        AND   jh.run_datetime <= ${next} + make_interval(mins => so.offset_minutes)";
        }

        return sql;
    }

    /// <summary>
    /// The job-stats clause for the end instant, the same exact bound as <see cref="Clauses"/>, so a stat never names a run after it
    /// and a run exactly at the end instant is both shown and counted. Both convert with the stored server offset, so across a DST
    /// change they can be off by up to an hour; the exact C# cut in <see cref="ApplyWindow"/> settles the rows shown.
    /// </summary>
    internal string StatsClause(int firstParam) =>
        UntilUtc is null ? string.Empty : $"\n        AND   jh.run_datetime <= ${UntilParam(firstParam)} + make_interval(mins => so.offset_minutes)";

    /// <summary>The parameter number of the end instant (#9110), or null when there is none.</summary>
    internal int? StatsUntilParam(int firstParam) => UntilUtc is null ? null : UntilParam(firstParam);

    internal IEnumerable<NpgsqlParameter> Parameters()
    {
        if (JobName is not null)
        {
            yield return new NpgsqlParameter<string> { TypedValue = JobName };
        }

        if (RunStatus is not null)
        {
            yield return new NpgsqlParameter<int> { TypedValue = RunStatus.Value };
        }

        if (Category is not null)
        {
            yield return new NpgsqlParameter<string> { TypedValue = Category };
        }

        if (MinDurationSeconds is not null)
        {
            yield return new NpgsqlParameter<int> { TypedValue = MinDurationSeconds.Value };
        }

        if (UntilUtc is not null)
        {
            yield return new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(UntilUtc.Value, DateTimeKind.Unspecified) };
        }
    }
}

/// <summary>
/// The store-side job-history read shared by the WPF Job History tab and the <c>get_job_history</c> tool: the SQL,
/// the per-row server-clock conversion and the exact window cut. See <see cref="BuildJobHistorySql"/> for the
/// statement and <see cref="ApplyWindow"/> for the cut.
/// </summary>
public static class DarlingJobHistoryReader
{
    /// <summary>The job-history statement's text: <see cref="BuildJobHistorySql"/> with no filter, fleet-wide.</summary>
    public static readonly string FleetSql = BuildJobHistorySql(scopedToServer: false);

    /// <summary>The job-history statement's text scoped to one server.</summary>
    public static readonly string ServerSql = BuildJobHistorySql(scopedToServer: true);

    /// <summary>
    /// The longest window (#10112) whose <c>job_stats</c> probes each (server, job) of the page on its own: the age at which
    /// <c>job_history</c> compresses a chunk (<see cref="TimescaleSupport.CompressAfterFor"/>, 31 hours). The read's collection floor is a day
    /// before the window, so even the default 24 hours reaches the newest compressed chunks. There the window starts after those chunks end, and a
    /// run is never later than its collection, so a probe's index scan on a compressed chunk drops every batch on its <c>run_datetime</c> maximum
    /// and its <c>job_id</c> bloom filter before decompressing one, and returns no rows cheaply. A window that starts earlier needs rows from
    /// the compressed chunks, and a probe per job decompresses a server's batches once per job there (on a store whose recent chunks are
    /// vacuumed the probes read more buffers than the aggregate at 5 days, and about three times more at the 30-day read in
    /// <see cref="BuildJobHistorySql"/>), so it keeps one aggregate per server.
    /// </summary>
    public static readonly TimeSpan PairProbesMaxWindow =
        TimeSpan.FromDays(TimescaleSupport.CompressAfterDays) + TimeSpan.FromHours(TimescaleSupport.HeavyOffsetHoursFor("job_history"));

    /// <summary>How far back from the store's clock the narrow-first read looks (#8549).</summary>
    public static readonly TimeSpan NarrowReadSpan = TimeSpan.FromDays(2);

    /// <summary>The shortest window (<paramref name="sinceUtc"/> to now) that gets the narrow-first read (#8549). A seeded store with
    /// compressed chunks measured it slower than the single read for a window under about ten days, where the single read decompresses
    /// at most a day or two of chunks, and faster from ten days on, where it decompresses a chunk per server per day.</summary>
    public static readonly TimeSpan NarrowReadMinWindow = TimeSpan.FromDays(10);

    /// <summary>
    /// Whether a read of the window starting at <paramref name="sinceUtc"/> takes <see cref="BuildJobHistorySql"/>'s narrow-first
    /// shape (#8549): a window of at least <see cref="NarrowReadMinWindow"/> that has no end instant (a range that ended in the past
    /// finds nothing in the recent days the narrow read looks at). Either shape returns the same rows; this only picks the faster one.
    /// </summary>
    public static bool UsesNarrowFirstRead(DateTime sinceUtc, JobHistoryFilter? filter) =>
        filter?.UntilUtc is null && DateTime.UtcNow - sinceUtc >= NarrowReadMinWindow;

    /// <summary>
    /// Whether a read of the window starting at <paramref name="sinceUtc"/> takes <see cref="BuildJobHistorySql"/>'s pair-probe
    /// shape for <c>job_stats</c> (#10112): a window shorter than <see cref="PairProbesMaxWindow"/>. Either shape returns the same rows,
    /// this only picks the cheaper one.
    /// </summary>
    public static bool UsesPairProbes(DateTime sinceUtc) => DateTime.UtcNow - sinceUtc < PairProbesMaxWindow;

    /// <summary>
    /// Reads the newest <paramref name="limit"/> runs after <paramref name="sinceUtc"/> (naive UTC), for one
    /// server or, with no <paramref name="serverId"/>, all of them, newest first. The window is exact after the
    /// server-local to UTC conversion; the SQL pre-filters widened by an hour.
    /// </summary>
    public static async Task<List<DarlingJobHistoryRow>> GetAsync(
        NpgsqlDataSource dataSource, DateTime sinceUtc, int? serverId, int limit, int commandTimeoutSeconds,
        JobHistoryFilter? filter = null, CancellationToken cancellationToken = default)
    {
        var rollup = UsesSummary(sinceUtc) && await RollupTablesExistAsync(dataSource, commandTimeoutSeconds, cancellationToken);
        return await ReadAsync(dataSource, sinceUtc, serverId, limit, commandTimeoutSeconds, filter, rollup, cancellationToken);
    }

    /// <summary>
    /// The shortest window, measured back from now, whose <c>job_stats</c> reads the daily summary (#9110). A shorter window starts in
    /// <c>job_history</c>'s uncompressed chunks, where the plain read is cheap and an edge day read from a chunk that has just been compressed
    /// costs more than it saves (on a seeded store, 7 days read about 4,000 buffers plain and about 14,700 with the summary, and 9 days about
    /// 14,900 and 14,000); from 10 days the summary reads fewer buffers and runs faster (10 days about 9,000 against 6,700, 30 days about 44,700
    /// against 13,200).
    /// </summary>
    public static readonly TimeSpan SummaryMinWindow = TimeSpan.FromDays(10);

    /// <summary>Whether a window that starts at <paramref name="sinceUtc"/> (naive UTC) reads <c>job_stats</c> from the daily summary (#9110), where the store has it.</summary>
    public static bool UsesSummary(DateTime sinceUtc) => DateTime.UtcNow - sinceUtc >= SummaryMinWindow;

    /// <summary>The read of <see cref="GetAsync"/> that always reads the daily summary (#9110), for a test to compare with the plain read.</summary>
    internal static Task<List<DarlingJobHistoryRow>> GetWithSummaryAsync(
        NpgsqlDataSource dataSource, DateTime sinceUtc, int? serverId, int limit, int commandTimeoutSeconds,
        JobHistoryFilter? filter = null, CancellationToken cancellationToken = default) =>
        ReadAsync(dataSource, sinceUtc, serverId, limit, commandTimeoutSeconds, filter, rollup: true, cancellationToken);

    /// <summary>The read of <see cref="GetAsync"/> with the daily summary left out (#9110): the statement that reads <c>job_history</c> alone, so a test can compare the two.</summary>
    internal static Task<List<DarlingJobHistoryRow>> GetWithoutSummaryAsync(
        NpgsqlDataSource dataSource, DateTime sinceUtc, int? serverId, int limit, int commandTimeoutSeconds,
        JobHistoryFilter? filter = null, CancellationToken cancellationToken = default) =>
        ReadAsync(dataSource, sinceUtc, serverId, limit, commandTimeoutSeconds, filter, rollup: false, cancellationToken);

    private static async Task<List<DarlingJobHistoryRow>> ReadAsync(
        NpgsqlDataSource dataSource, DateTime sinceUtc, int? serverId, int limit, int commandTimeoutSeconds,
        JobHistoryFilter? filter, bool rollup, CancellationToken cancellationToken)
    {
        var sql = BuildJobHistorySql(serverId.HasValue, filter, narrowFirst: UsesNarrowFirstRead(sinceUtc, filter), rollup: rollup,
            pairProbes: UsesPairProbes(sinceUtc));
        var clocks = await DarlingServerClocksReader.GetAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken);

        var rows = new List<DarlingJobHistoryRow>();

        await using var command = CreateReadCommand(dataSource, sql, sinceUtc, serverId, limit, commandTimeoutSeconds, filter);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(ReadRow(reader, clocks));
        }

        return ApplyWindow(rows, sinceUtc, limit, filter?.UntilUtc);
    }

    private static NpgsqlCommand CreateReadCommand(
        NpgsqlDataSource dataSource, string sql, DateTime sinceUtc, int? serverId, int limit, int commandTimeoutSeconds, JobHistoryFilter? filter)
    {
        var command = dataSource.CreateCommand(sql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(sinceUtc, DateTimeKind.Unspecified) });
        if (serverId.HasValue)
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId.Value });
        }
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(sinceUtc) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });
        if (filter?.AllowedServerIds is { } allowedIds)
        {
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer, allowedIds.ToArray());
        }

        if (filter is not null)
        {
            foreach (var p in filter.Parameters())
            {
                command.Parameters.Add(p);
            }
        }

        return command;
    }

    /// <summary>The <c>job_stats</c> output of the read (#9110), per server and job: the average successful duration as the text Postgres prints and the
    /// last success in the server's clock. With <paramref name="rollup"/> it is the summary's statement, without it the statement over <c>job_history</c>
    /// alone, so a test can compare the two digit for digit; the row type of the read carries neither value.</summary>
    internal static async Task<List<(int ServerId, string JobId, string? AvgSuccessDuration, DateTime? LastSuccessRunLocal)>> GetJobStatsAsync(
        NpgsqlDataSource dataSource, DateTime sinceUtc, int? serverId, int limit, int commandTimeoutSeconds,
        bool rollup, JobHistoryFilter? filter = null, CancellationToken cancellationToken = default)
    {
        var sql = BuildJobHistorySql(serverId.HasValue, filter, narrowFirst: UsesNarrowFirstRead(sinceUtc, filter), rollup: rollup, jobStatsOnly: true);
        var stats = new List<(int, string, string?, DateTime?)>();
        await using var command = CreateReadCommand(dataSource, sql, sinceUtc, serverId, limit, commandTimeoutSeconds, filter);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            stats.Add((reader.GetInt32(0), reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2), reader.IsDBNull(3) ? null : reader.GetDateTime(3)));
        }

        return stats;
    }

    /// <summary>
    /// Every distinct job category with a run in the window (#5703): the Job History tab's Category drop-down choices. A read of its
    /// own, with no row cap and no Status or Category filter, because the grid's read keeps the newest runs of the whole fleet and a
    /// busy server fills that cap, so the categories of a quieter server would otherwise reach the drop-down only after a Status
    /// filter surfaced them. The window is the grid's, widened by the hour the grid's pre-filter widens by (<see cref="BuildCategoriesSql"/>);
    /// a category whose only run sits in that margin can be offered, which costs an empty grid and never a missing choice. With
    /// <paramref name="serverId"/> the read is that server's, so the drop-down is not offered a category only another server has (a pick
    /// that would give an empty grid); without it the read is fleet-wide.
    /// <para>#8549: where the hourly category summary (<see cref="JobHistoryCategoryHourly"/>) holds the window, the answer comes from it and from the raw rows collected since; elsewhere (a store the pass has not reached, a window older than its coverage, a store below V265) it is <see cref="BuildCategoriesSql"/>'s read as it always was. The categories are the same either way.</para>
    /// </summary>
    /// <param name="dataSource">The store.</param>
    /// <param name="sinceUtc">The window's start (naive UTC), the grid's.</param>
    /// <param name="untilUtc">The window's end (naive UTC) for a range that ended in the past, else null.</param>
    /// <param name="commandTimeoutSeconds">The read's deadline.</param>
    /// <param name="serverId">The one server to read, or null for every server.</param>
    /// <param name="cancellationToken">Cancels the read.</param>
    public static async Task<List<string>> GetCategoriesAsync(
        NpgsqlDataSource dataSource, DateTime sinceUtc, DateTime? untilUtc, int commandTimeoutSeconds, int? serverId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dataSource);

        var categories = new List<string>();
        var floor = EventWindowFloor.For(sinceUtc);
        var since = DateTime.SpecifyKind(sinceUtc, DateTimeKind.Unspecified);
        var until = untilUtc is { } u ? DateTime.SpecifyKind(u, DateTimeKind.Unspecified) : (DateTime?)null;

        /* #8549: the hourly summary answers the read where its coverage holds the window; the raw statement is the answer everywhere else
           (a store a pass has not reached, one that is still backfilling, a window older than the coverage), and gives the same categories. */
        var coverage = await ReadCategoryCoverageAsync(dataSource, commandTimeoutSeconds, cancellationToken);
        var useSummary = coverage is { } held && JobHistoryCategoryHourly.Covers(held, floor, since, until);
        var tailFloor = useSummary && coverage!.Value.To > floor ? coverage.Value.To : floor;

        await using var command = dataSource.CreateCommand(
            useSummary
                ? JobHistoryCategoryHourly.BuildRolledCategoriesSql(untilUtc.HasValue, serverId.HasValue)
                : BuildCategoriesSql(untilUtc.HasValue, serverId.HasValue));
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = since });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = useSummary ? tailFloor : floor });
        if (until is { } end)
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = end });
        }

        if (serverId is { } server)
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = server });
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            categories.Add(reader.GetString(0));
        }

        return categories;
    }

    /// <summary>
    /// The category summary's coverage (<see cref="JobHistoryCategoryHourly"/>), or null when the store has none to offer: no pass has run
    /// yet (no coverage row) or the store is below the V265 rung (no table, SQLSTATE 42P01). Any other failure is the read's failure, as it
    /// is for the statement that follows.
    /// </summary>
    internal static async Task<JobHistoryCategoryHourly.Coverage?> ReadCategoryCoverageAsync(
        NpgsqlDataSource dataSource, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = dataSource.CreateCommand(JobHistoryCategoryHourly.CoverageReadSql);
            command.CommandTimeout = commandTimeoutSeconds;
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            return await reader.ReadAsync(cancellationToken)
                ? new JobHistoryCategoryHourly.Coverage(reader.GetDateTime(0), reader.GetDateTime(1))
                : null;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            return null;
        }
    }

    /// <summary>
    /// One server's latest collected UTC offset (#8549): the newest <c>server_properties</c> row with a non-NULL offset, at any age, or no
    /// row when the server has none. Read as a descent of <c>idx_server_properties_time (server_id, collection_time)</c> that stops at the
    /// first hit. The statement this replaced, <c>SELECT DISTINCT ON (server_id) ... ORDER BY server_id, collection_time DESC</c> over the
    /// whole table, walked every chunk of the hypertable (a skip scan in each, hundreds of them on a large store) on every read, to answer for
    /// servers the read may not even touch. Same answer: the latest non-NULL row per server, so a server whose offset changed takes the
    /// newer one and a server whose newest rows are NULL falls back to its last known value.
    /// </summary>
    internal static string LatestOffsetSql(string serverIdExpression) => $@"SELECT sp.utc_offset_minutes
    FROM server_properties AS sp
    WHERE sp.server_id = {serverIdExpression}
    AND   sp.utc_offset_minutes IS NOT NULL
    ORDER BY sp.collection_time DESC
    LIMIT 1";

    /// <summary>
    /// The servers <see cref="LatestOffsetsSql"/> descends for (#8549): every server that has an offset row, read from <c>server_properties</c>
    /// itself (a segmentby column on its compressed chunks, so no payload is read). Exactly the servers that can take an offset, so a
    /// server with runs in the read's window always gets its latest one, and one with none costs a single descent. Taking the list from
    /// <c>job_history</c> instead (the servers with rows in the window) read that table a second time, the whole window of it, and on the
    /// hourly path the summary as well. <paramref name="serverFilter"/> is an <c>AND server_id = $n</c> tail or empty.
    /// </summary>
    internal static string ServersWithOffsetSql(string serverFilter) =>
        "SELECT DISTINCT server_id FROM server_properties WHERE utc_offset_minutes IS NOT NULL" + serverFilter;

    /// <summary>
    /// <see cref="LatestOffsetSql"/> for each server of <paramref name="serversSql"/> (a query that returns a <c>server_id</c> column), as
    /// the <c>svr</c> CTE body of the Category reads: (server_id, utc_offset_minutes), one row per server that has an offset and none for a
    /// server that has not, so its runs take offset 0, as they did. The servers are the ones <see cref="ServersWithOffsetSql"/> lists: a server with runs and no offset row is absent, as before.
    /// </summary>
    internal static string LatestOffsetsSql(string serversSql) =>
        "    SELECT s.server_id, o.utc_offset_minutes\n    FROM (" + serversSql + ") AS s\n    CROSS JOIN LATERAL ("
        + LatestOffsetSql("s.server_id") + ") AS o";

    /// <summary>
    /// <see cref="GetCategoriesAsync"/>'s SQL text. $1 is the window start (naive UTC) and $2 the <see cref="EventWindowFloor"/> for it
    /// (<c>job_history</c> is partitioned on <c>collection_time</c>, so the floor lets the planner exclude chunks, as in
    /// <see cref="BuildJobHistorySql"/>); with <paramref name="bounded"/>, $3 is the window end. <c>run_datetime</c> is the server's
    /// wall clock, so each server's latest collected UTC offset (0 when none) moves the bound onto it, widened by an hour as the grid's
    /// pre-filter is. With <paramref name="forServer"/>, the next parameter after those (the window end when bounded, else $3) is the
    /// server's id.
    /// </summary>
    public static string BuildCategoriesSql(bool bounded, bool forServer = false)
    {
        var serverSql = forServer ? $"\nAND   jh.server_id = ${(bounded ? 4 : 3)}" : string.Empty;

        var untilSql = bounded
            ? "\nAND   jh.run_datetime <= $3 + make_interval(mins => COALESCE(svr.utc_offset_minutes, 0)) + interval '1 hour'"
            : string.Empty;

        var serversSql = ServersWithOffsetSql(forServer ? $" AND server_id = ${(bounded ? 4 : 3)}" : string.Empty);

        return $@"
WITH svr AS (
{LatestOffsetsSql(serversSql)}
)
SELECT DISTINCT jh.category_name
FROM job_history AS jh
LEFT JOIN svr ON svr.server_id = jh.server_id
WHERE jh.collection_time >= $2
AND   jh.run_datetime >= $1 + make_interval(mins => COALESCE(svr.utc_offset_minutes, 0)) - interval '1 hour'{untilSql}{serverSql}
AND   jh.category_name IS NOT NULL
AND   jh.category_name <> ''
ORDER BY jh.category_name";
    }

    /// <summary>
    /// The exact window, after the server-local to UTC conversion: keeps the runs at or after
    /// <paramref name="sinceUtc"/> (the SQL pre-filter is widened by an hour) and, when given, at or before
    /// <paramref name="untilUtc"/>, orders them newest first by their real
    /// UTC time, and keeps the newest <paramref name="limit"/> (#4766).
    /// </summary>
    public static List<DarlingJobHistoryRow> ApplyWindow(List<DarlingJobHistoryRow> rows, DateTime sinceUtc, int limit, DateTime? untilUtc = null)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var since = DateTime.SpecifyKind(sinceUtc, DateTimeKind.Unspecified);
        var until = untilUtc is { } u ? DateTime.SpecifyKind(u, DateTimeKind.Unspecified) : (DateTime?)null;
        var kept = new List<DarlingJobHistoryRow>(rows.Count);
        foreach (var row in rows)
        {
            if (row.RunDateTimeUtc is { } runUtc && runUtc > since && (until is null || runUtc <= until))
            {
                kept.Add(row);
            }
        }

        kept.Sort(static (a, b) =>
        {
            var byTime = Nullable.Compare(b.RunDateTimeUtc, a.RunDateTimeUtc);
            return byTime != 0 ? byTime : b.InstanceId.CompareTo(a.InstanceId);
        });

        if (limit >= 0 && kept.Count > limit)
        {
            kept.RemoveRange(limit, kept.Count - limit);
        }

        return kept;
    }

    /// <summary>
    /// Builds <see cref="GetAsync"/>'s SQL text, split out so Darling.Tests can pin both parameter
    /// shapes (fleet-wide and single-server) without a live Postgres. $1 window start (naive UTC); when
    /// <paramref name="scopedToServer"/>, $2 server_id and the floor moves to $3, the limit to $4 — otherwise
    /// the floor is $2 and the limit $3. The floor is the <see cref="EventWindowFloor"/> for $1:
    /// <c>job_history</c> is a hypertable partitioned on <c>collection_time</c>, which the de-skewed
    /// <c>run_datetime</c> window alone gives the planner nothing to exclude a chunk on (#4229). The
    /// de-skewed run time is always ≤ <c>collection_time</c> (store UTC at collection, and a job's history row
    /// is collected after the run it reports), so the floor cannot drop a qualifying row.
    /// <para>
    /// <b>Per-server top-N over V150's index (#4477), replacing a fleet-wide scan.</b> The old text scanned
    /// every <c>job_history</c> row in the two-day window across the whole fleet, sorted the lot by
    /// <c>run_datetime_utc DESC, instance_id DESC</c>, and took the top <c>limit</c> — a full scan of every
    /// server's history to find the newest rows, with no index able to serve <c>run_datetime_utc</c> because
    /// it is computed (<c>run_datetime</c> minus a per-server offset), not a stored column. Each monitored
    /// server's UTC offset is constant for the life of the read (one <c>server_properties</c> lookup), so
    /// "newest <c>limit</c> rows fleet-wide by <c>run_datetime_utc DESC, instance_id DESC</c>" is exactly a
    /// merge of each server's own newest <c>limit</c> rows by RAW <c>run_datetime DESC, instance_id DESC</c> —
    /// an order <see cref="PgMigrations"/>' V150 index <c>idx_job_history_server_run (server_id, run_datetime
    /// DESC, instance_id DESC)</c> serves directly, with no sort. <c>server_offsets</c> enumerates every
    /// registered server (mirroring the old <c>reg</c> LEFT JOIN, but now the LATERAL's driving table) with
    /// its offset (0 when none collected yet, exactly like the old COALESCE); <c>top_by_server</c> is one
    /// <c>CROSS JOIN LATERAL</c> per server, each an index-only top-<c>limit</c> descent; <c>base</c> merges
    /// those (at most <c>servers × limit</c>, never more) and re-applies the SAME final ORDER BY/LIMIT to pick
    /// the fleet-wide top <c>limit</c> — identical rows, identical order, identical tie-break to the old text.
    /// <c>active_servers</c> drives off <c>job_history</c> itself (<c>DISTINCT server_id</c> for rows with
    /// <c>collection_time &gt;= {floorParam}</c>, the same superset floor the per-server LATERAL already
    /// filters on) rather than the <c>servers</c> registry — an earlier draft drove off <c>servers</c>
    /// directly, which would have silently dropped every row for a <c>server_id</c> the registry no longer
    /// carries (a decommissioned server whose retained history the old <c>LEFT JOIN reg</c> still showed,
    /// under the raw collected name). <c>server_offsets</c> LEFT JOINs <c>servers</c> onto that driving set for
    /// the display-name fallback (NULL when unregistered, exactly like the old COALESCE), so a
    /// <c>job_history</c> row survives regardless of whether its server is still registered.
    /// </para>
    /// <para>
    /// <b>job_stats stays a bounded per-server window, not a second fleet-wide scan.</b> The average/max a row
    /// needs only ever depends on its OWN job's step_id-0 SUCCESS rows on its OWN server, so <c>job_stats</c>
    /// is a <c>CROSS JOIN LATERAL</c> per server actually present in <c>base</c> (not all registered servers —
    /// a server with no rows in the final top-<c>limit</c> needs no stats at all), using the same index's
    /// <c>server_id</c>/<c>run_datetime</c> range to bound the scan to that one server's window, filtered to
    /// <c>step_id = 0 AND run_status = 1</c> and to just the job_ids <c>base</c> actually kept for that server
    /// (a job never shown needs no average computed for it), <c>GROUP BY job_id</c>. Values are identical to
    /// the old text's: same 24-hour-window predicate, same step_id/run_status filter, same GROUP BY grain —
    /// only the scan is now bounded to one server's rows via the index instead of every server's success rows
    /// combined. <c>job_stats</c> LEFT JOINs onto <c>base</c> so a job with no successful step-0 row in the
    /// window still surfaces its other rows with a NULL avg/last-success, exactly as before.
    /// </para>
    /// <para>
    /// <b>The listed jobs are a seek key on V220's partial index (#6798).</b> <c>job_stats</c> still runs one aggregate per listed
    /// server, but it hands that server's listed jobs in as one array, <c>jh.job_id = ANY (b.job_ids)</c>, so the job is an index
    /// condition the planner seeks on. V220's <c>idx_job_history_job_success (server_id, job_id, run_datetime DESC) INCLUDE
    /// (run_duration_seconds, collection_time) WHERE step_id = 0 AND run_status = 1</c> serves that seek index-only: it holds only the
    /// successful job outcomes, and the INCLUDE columns cover the average and the <c>collection_time</c> floor, so a cold read of the
    /// uncompressed chunks no longer visits the heap. Before, the aggregate read the server's whole run-time range through
    /// <c>idx_job_history_server_run</c> and dropped the step rows, the failures and the other jobs after reading them from scattered
    /// heap pages. The old <c>job_id IN (SELECT job_id FROM base WHERE ...)</c> asked the same question, but as a subquery the planner
    /// ran it as a filter or a join, not as an index condition.
    /// </para>
    /// <para>
    /// <b>Why one aggregate per server and not one per (server, job).</b> A compressed chunk (<c>job_history</c> compresses chunks after
    /// 31 hours) keeps no rows in V220's index, and its batches are segmented by <c>server_id</c> only. A per-job aggregate
    /// decompresses that server's batches on every compressed chunk once per job, so a window of <see cref="PairProbesMaxWindow"/> or longer,
    /// which needs rows from compressed chunks, keeps one aggregate per server. Under it the window starts after the compressed chunks end, and the
    /// probes measured ahead of the aggregate (see <see cref="PairProbesMaxWindow"/>). On a 30-day read of a seeded
    /// 40-server store the per-job aggregate read 783,418 buffers and took 1.25 s, against 141,064 and 0.78 s for the old shape. One aggregate per
    /// server decompresses each server's batches once, as before (145,573 buffers, 0.80 s). The GROUP BY keeps the old CTE's row set,
    /// one row per (server, job) with at least one successful outcome in the window, so the one LEFT JOIN onto <c>base</c> fans out
    /// no row and a job with no success lands on a NULL last success and a false long-running flag, as before. The values, the window
    /// predicates, the end-instant clause and the LEFT JOIN are unchanged, so the rows are identical.
    /// </para>
    /// <para>
    /// <b>The narrow-first shape (#8549).</b> With <paramref name="narrowFirst"/> the per-server newest-<c>limit</c> read first looks
    /// only at the last <see cref="NarrowReadSpan"/> of collections and keeps that answer for a server only when it is provably the
    /// whole-window answer, so a long window no longer decompresses every compressed chunk once per server. See
    /// <see cref="BuildNarrowFirstTopByServerSql"/>. The rows are identical either way; <see cref="GetAsync"/> picks the shape by
    /// the window's length (<see cref="UsesNarrowFirstRead"/>), and the default shape's text is unchanged.
    /// </para>
    /// <para>
    /// <b>The fleet's cut runs on keys, the page's rows are read after it (#10112).</b> <c>top_by_server</c> can hold <c>servers × limit</c> rows and the
    /// share cut sorts all of them to keep <c>limit</c>, so the fleet's per-server read and its cut carry <see cref="PageKeyColumns"/> only. <c>page_keys</c>
    /// is the cut, and <c>base</c> reads the names, the status text and the message for those rows alone, one index lookup per row. The rows
    /// and their order are the same: the cut sorts on the same columns, and the lookup finds the very run the key row came from. One
    /// server's newest runs are the page already, so the one-server read carries every column and has no lookup.
    /// </para>
    /// </summary>
    public static string BuildJobHistorySql(bool scopedToServer, JobHistoryFilter? filter = null, bool narrowFirst = false, bool rollup = false, bool jobStatsOnly = false, bool pairProbes = true)
    {
        var serverFilter = scopedToServer ? "AND   jh.server_id = $2" : string.Empty;
        var floorParam = scopedToServer ? "$3" : "$2";
        var limitParam = scopedToServer ? "$4" : "$3";
        var firstFilterParam = scopedToServer ? 5 : 4;
        var allowedServerSql = string.Empty;
        if (filter?.AllowedServerIds is not null)
        {
            // Reserve the grant's slot before the optional job filters.
            allowedServerSql = $"AND   jh.server_id = ANY(${firstFilterParam++})";
        }

        var filterSql = filter?.Clauses(firstFilterParam) ?? string.Empty;
        var statsUntilSql = filter?.StatsClause(firstFilterParam) ?? string.Empty;
        var baseCutSql = filter is null ? new JobHistoryFilter().BaseCutSql(limitParam) : filter.BaseCutSql(limitParam);
        /* #9110: where the narrow read is proven to hold the whole window's cut, that cut IS the answer, so base takes it as it stands
           and the cut over top_by_server (a second sort of the same rows) is never run. */
        if (narrowFirst)
        {
            baseCutSql = $@"    SELECT * FROM narrow_cut WHERE (SELECT ok FROM narrow_proof)
    UNION ALL
    SELECT * FROM (
{baseCutSql}
    ) AS full_cut WHERE NOT (SELECT ok FROM narrow_proof)";
        }

        var latestOffsetSql = LatestOffsetSql("a.server_id");
        var offsetKnownSql = narrowFirst ? ", svr.utc_offset_minutes IS NOT NULL AS offset_known" : string.Empty;
        /* One server's newest runs are the page as they stand (the cut keeps every one of them), so the one-server read takes every
           column in its per-server read. The fleet's per-server read holds servers × limit rows for a page of limit, so it takes the keys
           and the page's rows are read after the cut (#10112). */
        var keysFirst = !scopedToServer;
        var topByServerSql = narrowFirst ? BuildNarrowFirstTopByServerSql(floorParam, limitParam, filterSql, filter ?? new JobHistoryFilter(), keysFirst) : $@"top_by_server AS (
    SELECT{PerServerSelectList("so", "top", keysFirst)}
    FROM server_offsets AS so
    CROSS JOIN LATERAL (
        SELECT{(keysFirst ? PageKeyColumns : PageRowColumns)}
        FROM job_history AS jh
        WHERE jh.server_id = so.server_id
        AND   jh.collection_time >= {floorParam}
        AND   jh.run_datetime >= $1 + make_interval(mins => so.offset_minutes) - interval '1 hour'{filterSql}
        ORDER BY jh.run_datetime DESC, jh.instance_id DESC
        LIMIT {limitParam}
    ) AS top
),";

        /* The page's rows, read after the cut. page_keys holds one narrow row per run of the page: the columns the cut sorts on and the ones
           that find the run again. Each is looked up through idx_job_history_server_run, with its collection_time so the planner reads one
           chunk, and under the read's own filters, so the lookup can return only a run the per-server read could have taken. Key rows that share
           every key column are numbered (copy_number) and each takes the run at its own position among the matching runs, in one fixed
           order, so each takes a different one and a duplicate never multiplies the page. The lookup is one row per key row by its text
           (LIMIT 1, and a LEFT JOIN to the single offsets row a server has), so the planner's row count for base is the cut's and the join
           to job_stats keeps the plan it has for the cut. */
        var pageRowsSql = $@"base AS (
    SELECT
        k.server_id,
        COALESCE(so.display_name, w.server_name) AS server_name,
        w.instance_id,
        w.job_id,
        w.job_name,
        w.job_enabled,
        w.category_name,
        w.step_id,
        w.step_name,
        w.run_status,
        w.run_status_desc,
        k.run_datetime_local,
        k.approx_run_utc,
        w.run_duration_seconds,
        w.retries_attempted,
        w.message
    FROM (
        SELECT
            c.*,
            row_number() OVER (PARTITION BY c.server_id, c.collection_time, c.run_datetime_local, c.instance_id, c.job_history_id) AS copy_number
        FROM page_keys AS c
    ) AS k
    LEFT JOIN server_offsets AS so ON so.server_id = k.server_id
    CROSS JOIN LATERAL (
        SELECT
            jh.server_name,
            jh.instance_id,
            jh.job_id,
            jh.job_name,
            jh.job_enabled,
            jh.category_name,
            jh.step_id,
            jh.step_name,
            jh.run_status,
            jh.run_status_desc,
            jh.run_duration_seconds,
            jh.retries_attempted,
            jh.message
        FROM job_history AS jh
        WHERE jh.server_id = k.server_id
        AND   jh.collection_time = k.collection_time
        AND   jh.collection_time >= {floorParam}
        AND   jh.run_datetime = k.run_datetime_local
        AND   jh.instance_id IS NOT DISTINCT FROM k.instance_id
        AND   jh.job_history_id = k.job_history_id{filterSql}
        ORDER BY jh.job_id, jh.step_id, jh.run_status, jh.run_duration_seconds, jh.retries_attempted, jh.job_enabled,
                 jh.job_name, jh.category_name, jh.step_name, jh.run_status_desc, jh.server_name, jh.message
        OFFSET k.copy_number - 1
        LIMIT 1
    ) AS w
),";

        var baseSql = keysFirst
            ? $@"page_keys AS (
{baseCutSql}
),
{pageRowsSql}"
            : $@"base AS (
{baseCutSql}
),";

        /* #9110: with the summary, job_stats reads whole days from it and only the rest from job_history.
           #10112: the average is read only for a job the page can flag. The flag needs it for a step-0 row over 60 seconds and nowhere else
           (the statement returns the last success and the flag, never the average), so a job with no such row on the page takes its newest
           success alone (LIMIT 1 on the same index) and not every success of the window. On recent chunks whose visibility map is not set
           each success read is a heap fetch, and the busiest jobs are the short ones. A job with no success in the window has no row, as
           before (HAVING). The job_stats-only read keeps every average, so the tests can compare it with the summary's. */
        var jobStatsSql = rollup
            ? BuildRollupJobStatsSql(floorParam, statsUntilSql, filter?.StatsUntilParam(firstFilterParam))
            : !pairProbes
            ? $@"job_stats AS (
    SELECT
        so.server_id,
        js.job_id,
        js.avg_success_duration,
        js.last_success_run_local
    FROM (SELECT server_id, array_agg(DISTINCT job_id) AS job_ids FROM base GROUP BY server_id) AS b
    JOIN server_offsets AS so ON so.server_id = b.server_id
    CROSS JOIN LATERAL (
        SELECT
            jh.job_id,
            AVG(jh.run_duration_seconds) AS avg_success_duration,
            MAX(jh.run_datetime) AS last_success_run_local
        FROM job_history AS jh
        WHERE jh.server_id = b.server_id
        AND   jh.job_id = ANY (b.job_ids)
        AND   jh.step_id = 0
        AND   jh.run_status = 1
        AND   jh.collection_time >= {floorParam}
        AND   jh.run_datetime > $1 + make_interval(mins => so.offset_minutes){statsUntilSql}
        GROUP BY jh.job_id
    ) AS js
)"
            : $@"job_stats AS (
    SELECT
        b.server_id,
        b.job_id,
        js.avg_success_duration,
        js.last_success_run_local
    FROM (
        SELECT server_id, job_id, {(jobStatsOnly ? "true" : "bool_or(step_id = 0 AND run_duration_seconds > 60)")} AS can_flag
        FROM base
        GROUP BY server_id, job_id
    ) AS b
    JOIN server_offsets AS so ON so.server_id = b.server_id
    CROSS JOIN LATERAL (
        SELECT
            AVG(w.run_duration_seconds) FILTER (WHERE b.can_flag) AS avg_success_duration,
            MAX(w.run_datetime) AS last_success_run_local
        FROM (
            SELECT jh.run_datetime, jh.run_duration_seconds
            FROM job_history AS jh
            WHERE jh.server_id = b.server_id
            AND   jh.job_id = b.job_id
            AND   jh.step_id = 0
            AND   jh.run_status = 1
            AND   jh.collection_time >= {floorParam}
            AND   jh.run_datetime > $1 + make_interval(mins => so.offset_minutes){statsUntilSql}
            ORDER BY jh.run_datetime DESC
            LIMIT CASE WHEN b.can_flag THEN NULL ELSE 1 END
        ) AS w
        HAVING count(*) > 0
    ) AS js
)";


        var withSql = $@"
WITH active_servers AS (
    SELECT DISTINCT jh.server_id
    FROM job_history AS jh
    WHERE jh.collection_time >= {floorParam}
    {serverFilter}
    {allowedServerSql}
),
server_offsets AS (
    SELECT
        a.server_id,
        reg.display_name,
        COALESCE(svr.utc_offset_minutes, 0) AS offset_minutes{offsetKnownSql}
    FROM active_servers AS a
    LEFT JOIN LATERAL ({latestOffsetSql}) AS svr ON true
    LEFT JOIN servers AS reg ON reg.server_id = a.server_id
),
{topByServerSql}
{baseSql}
{jobStatsSql}
";

        /* #9110: a test reads the CTE's own output, to compare the average and the last success of the two statements digit for digit
           (the row type carries no average). Same statement and parameters; only the final SELECT differs. */
        if (jobStatsOnly)
        {
            return withSql + "SELECT server_id, job_id, avg_success_duration::text, last_success_run_local FROM job_stats ORDER BY server_id, job_id";
        }

        return withSql + @"SELECT
    base.server_id,
    base.server_name,
    base.instance_id,
    base.job_id,
    base.job_name,
    base.job_enabled,
    base.category_name,
    base.step_id,
    base.step_name,
    base.run_status,
    base.run_status_desc,
    base.run_datetime_local,
    base.run_duration_seconds,
    base.retries_attempted,
    base.message,
    job_stats.last_success_run_local,
    CASE
        WHEN base.step_id = 0
        AND  job_stats.avg_success_duration IS NOT NULL
        AND  job_stats.avg_success_duration > 0
        AND  base.run_duration_seconds > job_stats.avg_success_duration * 2
        AND  base.run_duration_seconds > 60
        THEN true
        ELSE false
    END AS is_long_running
FROM base
LEFT JOIN job_stats
    ON  job_stats.server_id = base.server_id
    AND job_stats.job_id = base.job_id
ORDER BY base.approx_run_utc DESC, base.instance_id DESC";
    }

    /// <summary>
    /// The columns each per-server newest-runs read takes (#10112): the two the cut sorts on (<c>run_datetime</c>, <c>instance_id</c>) and the
    /// two that find the run again for the page (<c>collection_time</c>, <c>job_history_id</c>). The wide columns, the message among them,
    /// are read for the page's rows only.
    /// </summary>
    internal const string PageKeyColumns = @"
            jh.instance_id,
            jh.run_datetime,
            jh.collection_time,
            jh.job_history_id";

    /// <summary>
    /// Every column of a run the page shows (#10112): the one-server read takes them in its per-server read, the fleet's read takes them
    /// for the page's rows.
    /// </summary>
    internal const string PageRowColumns = @"
            jh.server_name,
            jh.instance_id,
            jh.job_id,
            jh.job_name,
            jh.job_enabled,
            jh.category_name,
            jh.step_id,
            jh.step_name,
            jh.run_status,
            jh.run_status_desc,
            jh.run_datetime,
            jh.run_duration_seconds,
            jh.retries_attempted,
            jh.message";

    /// <summary>
    /// The select list of a per-server newest-runs read over <paramref name="offsets"/> (the alias of the server's offset row) and
    /// <paramref name="run"/> (the alias of its run row): the key columns alone, or every column the page shows with the server's name.
    /// </summary>
    private static string PerServerSelectList(string offsets, string run, bool keysOnly) => keysOnly
        ? $@"
        {offsets}.server_id,
        {run}.instance_id,
        {run}.run_datetime AS run_datetime_local,
        {run}.run_datetime - make_interval(mins => {offsets}.offset_minutes) AS approx_run_utc,
        {run}.collection_time,
        {run}.job_history_id"
        : $@"
        {offsets}.server_id,
        COALESCE({offsets}.display_name, {run}.server_name) AS server_name,
        {run}.instance_id,
        {run}.job_id,
        {run}.job_name,
        {run}.job_enabled,
        {run}.category_name,
        {run}.step_id,
        {run}.step_name,
        {run}.run_status,
        {run}.run_status_desc,
        {run}.run_datetime AS run_datetime_local,
        {run}.run_datetime - make_interval(mins => {offsets}.offset_minutes) AS approx_run_utc,
        {run}.run_duration_seconds,
        {run}.retries_attempted,
        {run}.message";

    /// <summary>The daily summary tables (#9110): per day and job, the days' newest collection, and each server's watermark.</summary>
    internal const string RollupDailyTable = JobOutcomeDaily.Table;
    internal const string RollupDaysTable = JobOutcomeDaily.DaysTable;
    internal const string RollupWatermarkTable = JobOutcomeDaily.WatermarkTable;

    /// <summary>The widest a server's real clock can run from UTC (840 minutes) plus the hour a daylight-saving change adds (#9110): how far before a
    /// server-local time its rows can have been collected, whatever offset is stored for the server (none, or one that has since changed). The
    /// summary read bounds its raw ranges and its full days by this, never by the stored offset.</summary>
    internal const string RollupWidestOffsetMargin = "interval '900 minutes'";

    /// <summary>How far before the store's retention horizon a window may start and still read the summary (#9110): the gap between the app's
    /// clock, when it made the window start, and the store's now. Under the slack, a row the purge could have dropped but the rollup still
    /// counts has to be collected inside the minute before the horizon and the purge has to have run in the minute before the read.</summary>
    internal const string RollupRetentionSlack = "interval '1 minute'";

    /// <summary>
    /// The watermark the summary read of one server uses (#9110), NULL when that server reads <c>job_history</c> alone (the <c>bd.w IS NULL</c>
    /// arm). The summary answers only when all three hold:
    /// <list type="bullet">
    /// <item>the server has a watermark row;</item>
    /// <item><c>gc_before</c> is NULL or not past the window's first server-local day: retention deletes the rollup's days by run day, and a day
    /// before <c>gc_before</c> may be gone (retention was raised after it ran, say);</item>
    /// <item>the window starts no earlier than the oldest <c>collection_time</c> that <c>job_history</c>'s retention is sure to keep: the
    /// store's clock minus the retention days, the fleet row's override or the default (the one rule the purge applies, whether it drops a
    /// chunk or deletes by time; the purge never reads a per-server row). A row collected before that may be gone from <c>job_history</c>
    /// while the rollup still counts it, or the other way round. <see cref="RollupRetentionSlack"/> covers the few milliseconds between the
    /// app's clock and the store's, so Past 30 days at the default retention stays on the summary.</item>
    /// </list>
    /// </summary>
    /// <param name="sinceParam">The window start parameter, naive UTC.</param>
    internal static string RollupWatermarkSql(string sinceParam) => $@"CASE
                WHEN wm.collected_through IS NOT NULL
                 AND (wm.gc_before IS NULL OR ({sinceParam} + make_interval(mins => so.offset_minutes))::date >= wm.gc_before)
                 AND {sinceParam} + {RollupRetentionSlack} >= (now() AT TIME ZONE 'UTC') - make_interval(days => {DarlingRetentionHorizons.FleetRetentionDaysSql("job_history")})
                THEN wm.collected_through AT TIME ZONE 'UTC'
            END";

    /// <summary>
    /// #9110: <c>job_stats</c> from the daily summary (the daily summary tables). Per listed server, with <c>W</c> the server's
    /// <c>collected_through</c>: the summary counts every qualifying row with <c>collection_time &lt;= W</c> exactly once and no row above it,
    /// so the average successful duration and the last success of each listed job are the sum of four parts that never overlap:
    /// <list type="bullet">
    /// <item>the summary rows of the full days (wholly inside the window on that server's clock, and wholly at or after the
    /// <c>collection_time</c> floor);</item>
    /// <item>the raw rows of those full days with <c>collection_time &gt; W</c>, a range on <c>collection_time</c> that reaches only recent
    /// chunks once the summary has caught up;</item>
    /// <item>the raw rows of each edge day (the window's partial first day, the partial last day when the window has an end, and the days
    /// the floor cuts) collected up to the newest <c>collection_time</c> the summary holds for that day, from the day's UTC start (less an
    /// hour for a daylight-saving change). That range is bounded on <c>collection_time</c> too, so it reads about a day of chunks, plus
    /// up to the day's newest late row;</item>
    /// <item>the raw rows of each edge day with <c>collection_time &gt; W</c>.</item>
    /// </list>
    /// A server with no watermark row, or one whose retention does not match the window (<see cref="RollupWatermarkSql"/>), reads <c>job_history</c> for the whole window, as the statement without the summary does. The average is
    /// the summed durations over the summed counts as a numeric, so it matches <c>AVG(bigint)</c> digit for digit, and a job with only NULL
    /// durations has a NULL average and still has its last success. The summary counts only non-NULL durations, so the raw count does the same.
    /// </summary>
    internal static string BuildRollupJobStatsSql(string floorParam, string statsUntilSql, int? untilParam)
    {
        var untilLocalSql = untilParam is { } n ? $"${n} + make_interval(mins => so.offset_minutes)" : "NULL::timestamp";
        var fullHiSql = untilParam is null ? "'infinity'::date" : "date_trunc('day', s.until_local)::date";

        return $@"job_stats AS (
    SELECT
        so.server_id,
        js.job_id,
        js.avg_success_duration,
        js.last_success_run_local
    FROM (SELECT server_id, array_agg(DISTINCT job_id) AS job_ids FROM base GROUP BY server_id) AS b
    JOIN server_offsets AS so ON so.server_id = b.server_id
    LEFT JOIN {RollupWatermarkTable} AS wm ON wm.server_id = b.server_id
    CROSS JOIN LATERAL (
        SELECT
            s.since_local,
            s.until_local,
            s.w,
            (date_trunc('day', GREATEST(s.since_local, GREATEST({floorParam}, (now() AT TIME ZONE 'UTC') - make_interval(days => {DarlingRetentionHorizons.FleetRetentionDaysSql("job_history")})) + {RollupWidestOffsetMargin}) - interval '1 microsecond') + interval '1 day')::date AS full_lo,
            {fullHiSql} AS full_hi
        FROM (SELECT $1 + make_interval(mins => so.offset_minutes) AS since_local, {untilLocalSql} AS until_local, {RollupWatermarkSql("$1")} AS w) AS s
    ) AS bd
    CROSS JOIN LATERAL (
        SELECT
            p.job_id,
            SUM(p.duration_sum)::numeric / NULLIF(SUM(p.duration_count), 0) AS avg_success_duration,
            MAX(p.last_run) AS last_success_run_local
        FROM (
            SELECT jh.job_id, COALESCE(SUM(jh.run_duration_seconds), 0) AS duration_sum, COUNT(jh.run_duration_seconds) AS duration_count, MAX(jh.run_datetime) AS last_run
            FROM job_history AS jh
            WHERE bd.w IS NULL
            AND   jh.server_id = b.server_id
            AND   jh.job_id = ANY (b.job_ids)
            AND   jh.step_id = 0
            AND   jh.run_status = 1
            AND   jh.collection_time >= {floorParam}
            AND   jh.run_datetime > bd.since_local{statsUntilSql}
            GROUP BY jh.job_id
            UNION ALL
            SELECT d.job_id, d.success_duration_sum, d.success_count, d.last_success_run_local
            FROM {RollupDailyTable} AS d
            WHERE bd.w IS NOT NULL
            AND   d.server_id = b.server_id
            AND   d.job_id = ANY (b.job_ids)
            AND   d.run_day >= bd.full_lo
            AND   d.run_day < bd.full_hi
            UNION ALL
            SELECT jh.job_id, COALESCE(SUM(jh.run_duration_seconds), 0), COUNT(jh.run_duration_seconds), MAX(jh.run_datetime)
            FROM job_history AS jh
            WHERE bd.w IS NOT NULL
            AND   jh.server_id = b.server_id
            AND   jh.job_id = ANY (b.job_ids)
            AND   jh.step_id = 0
            AND   jh.run_status = 1
            AND   jh.collection_time > bd.w
            AND   jh.collection_time >= {floorParam}
            AND   jh.run_datetime >= bd.full_lo
            AND   jh.run_datetime < bd.full_hi
            GROUP BY jh.job_id
            UNION ALL
            SELECT ed.job_id, ed.duration_sum, ed.duration_count, ed.last_run
            FROM generate_series(bd.since_local::date::timestamp, COALESCE(bd.until_local::date, bd.full_lo - 1)::timestamp, interval '1 day') AS e(day)
            LEFT JOIN {RollupDaysTable} AS dd ON dd.server_id = b.server_id AND dd.run_day = e.day::date
            CROSS JOIN LATERAL (
                SELECT jh.job_id, COALESCE(SUM(jh.run_duration_seconds), 0) AS duration_sum, COUNT(jh.run_duration_seconds) AS duration_count, MAX(jh.run_datetime) AS last_run
                FROM job_history AS jh
                WHERE jh.server_id = b.server_id
                AND   jh.job_id = ANY (b.job_ids)
                AND   jh.step_id = 0
                AND   jh.run_status = 1
                AND   jh.collection_time >= e.day - {RollupWidestOffsetMargin}
                AND   jh.collection_time <= dd.max_collection_time AT TIME ZONE 'UTC'
                AND   jh.collection_time >= {floorParam}
                AND   jh.run_datetime >= e.day
                AND   jh.run_datetime < e.day + interval '1 day'
                AND   jh.run_datetime > bd.since_local{statsUntilSql}
                GROUP BY jh.job_id
            ) AS ed
            WHERE bd.w IS NOT NULL
            AND   NOT (e.day::date >= bd.full_lo AND e.day::date < bd.full_hi)
            UNION ALL
            SELECT ed.job_id, ed.duration_sum, ed.duration_count, ed.last_run
            FROM generate_series(bd.since_local::date::timestamp, COALESCE(bd.until_local::date, bd.full_lo - 1)::timestamp, interval '1 day') AS e(day)
            CROSS JOIN LATERAL (
                SELECT jh.job_id, COALESCE(SUM(jh.run_duration_seconds), 0) AS duration_sum, COUNT(jh.run_duration_seconds) AS duration_count, MAX(jh.run_datetime) AS last_run
                FROM job_history AS jh
                WHERE jh.server_id = b.server_id
                AND   jh.job_id = ANY (b.job_ids)
                AND   jh.step_id = 0
                AND   jh.run_status = 1
                AND   jh.collection_time > bd.w
                AND   jh.collection_time >= {floorParam}
                AND   jh.run_datetime >= e.day
                AND   jh.run_datetime < e.day + interval '1 day'
                AND   jh.run_datetime > bd.since_local{statsUntilSql}
                GROUP BY jh.job_id
            ) AS ed
            WHERE bd.w IS NOT NULL
            AND   NOT (e.day::date >= bd.full_lo AND e.day::date < bd.full_hi)
        ) AS p
        GROUP BY p.job_id
    ) AS js
)";
    }

    /// <summary>
    /// #9110: whether the store holds the daily summary tables (the daily summary tables), so the read can use
    /// <see cref="BuildRollupJobStatsSql"/>. A store below the rung that adds them has none, and the read keeps the statement that reads
    /// <c>job_history</c> alone.
    /// </summary>
    internal static async Task<bool> RollupTablesExistAsync(NpgsqlDataSource dataSource, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(
            $"SELECT to_regclass('{RollupDailyTable}') IS NOT NULL AND to_regclass('{RollupDaysTable}') IS NOT NULL AND to_regclass('{RollupWatermarkTable}') IS NOT NULL");
        command.CommandTimeout = commandTimeoutSeconds;
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// #9110: the narrow-first statement cut short to one value, <c>ok</c>: whether the narrow read is proven to hold the whole window's cut,
    /// so the statement reads nothing older than <see cref="NarrowReadSpan"/> for the page. The same parameters as
    /// <see cref="BuildJobHistorySql"/>. For the live tests, which assert both the case where the proof holds and where it does not.
    /// </summary>
    internal static string BuildNarrowProofSql(bool scopedToServer, JobHistoryFilter? filter = null)
    {
        var sql = BuildJobHistorySql(scopedToServer, filter, narrowFirst: true);
        var statsStart = sql.IndexOf("\njob_stats AS (", StringComparison.Ordinal);
        return sql[..statsStart].TrimEnd().TrimEnd(',') + "\nSELECT ok FROM narrow_proof";
    }

    /// <summary>
    /// The <c>bounds</c>, <c>narrow</c>, <c>narrow_state</c> and <c>top_by_server</c> CTEs of <see cref="BuildJobHistorySql"/>'s
    /// narrow-first shape (#8549). It returns the same <c>top_by_server</c> rows as the single read, so the rest of the statement is
    /// unchanged.
    /// <para>
    /// <b>Why.</b> The single read takes each server's newest <c>limit</c> rows over the whole window. Past the compression boundary a
    /// chunk is compressed (segmented by <c>server_id</c>, ordered by time, not by <c>run_datetime</c>), so that read decompresses and
    /// sorts every compressed chunk of the window once per server. On a field store at a 30-day window that was about 263 ms per server
    /// (13.6 s for the fleet); on a 42-server store of about 5 million rows it was 3.1 s against 0.4 s here.
    /// </para>
    /// <para>
    /// <b>What it does.</b> <c>narrow</c> reads each server's newest <c>limit</c> rows from the last <see cref="NarrowReadSpan"/>
    /// of <c>collection_time</c> only (the store's clock, so the planner excludes the older chunks). <c>narrow_state</c> keeps that
    /// answer only when it is provably the same as the full read: the server filled its <c>limit</c> there, and the oldest of those
    /// rows ran later than any row collected before the narrow window could have. A row collected before <c>narrow_start</c>
    /// ran before it was collected, in the server's own clock, so its <c>run_datetime</c> is below <c>narrow_start</c> plus the
    /// server's UTC offset (14 hours when none is stored yet, the largest offset there is) plus the hour the other reads here widen by for a
    /// DST change. A late collection that holds old runs fails that test for its server, as does a quiet server, and each takes the
    /// full read instead. The full read is driven from the servers that need it, so a server that filled its limit costs nothing there.
    /// The bound is strict, so the tie-break never has to be compared across the two reads.
    /// </para>
    /// <para>
    /// <b>The fleet-wide proof (#9110).</b> A fleet whose newest <c>limit</c> runs all sit in the narrow window needs no server to fill a
    /// limit of its own. <c>narrow_cut</c> is the fleet's cut (<see cref="JobHistoryFilter.BaseCutSql"/>) over the narrow rows alone, and
    /// <c>narrow_proof</c> holds when that cut has <c>limit</c> rows and its oldest row is later than anything a server can have collected
    /// before the narrow window (the narrow start plus the hour of daylight-saving slack, or plus the 14 hours of a server with no stored
    /// offset). Any run outside the narrow read ran earlier than that, so it cannot be in the cut. With the per-server share the proof
    /// also needs every server with rows in the window to have its share-th newest run in the narrow read, past the same bound, because the
    /// share guarantees each server its newest runs ahead of the fleet's. Where it holds, <c>base</c> is <c>narrow_cut</c> and no server
    /// takes the full read; where it does not, each server is judged as before.
    /// </para>
    /// </summary>
    internal static string BuildNarrowFirstTopByServerSql(string floorParam, string limitParam, string filterSql, JobHistoryFilter cutFilter, bool keysOnly)
    {
        var columns = keysOnly ? PageKeyColumns : PageRowColumns;
        var displayNameSql = keysOnly ? string.Empty : " so.display_name,";
        var narrowStartSql = $"now() AT TIME ZONE 'UTC' - interval '{(int)NarrowReadSpan.TotalHours} hours'";

        /* #9110: with the per-server share the fleet cut also guarantees every server its first share of rows (CEIL(limit / servers)), so the
           proof adds: every server with rows in the window has a row in the narrow read (the server count, and so the share, is the
           same), and each server's share-th newest narrow row is later than anything it collected before the narrow window. */
        var shareProofSql = cutFilter.ShareCapPerServer
            ? $@"
        AND (SELECT count(*) FROM server_offsets) = (SELECT count(DISTINCT server_id) FROM narrow_top)
        AND NOT EXISTS (
            SELECT 1
            FROM server_offsets AS so2
            LEFT JOIN (
                SELECT r.server_id, r.approx_run_utc
                FROM (
                    SELECT t.server_id, t.approx_run_utc, row_number() OVER (PARTITION BY t.server_id ORDER BY t.run_datetime_local DESC, t.instance_id DESC) AS rk
                    FROM narrow_top AS t
                ) AS r
                WHERE r.rk = CEIL({limitParam}::numeric / (SELECT count(DISTINCT server_id) FROM narrow_top))
            ) AS sth ON sth.server_id = so2.server_id
            WHERE sth.approx_run_utc IS NULL
            OR    sth.approx_run_utc < b.narrow_start + make_interval(mins => CASE WHEN so2.offset_known THEN 60 ELSE 840 + 60 END)
        )"
            : string.Empty;

        return $@"bounds AS (
    SELECT GREATEST({floorParam}::timestamp, {narrowStartSql}) AS narrow_start
),
narrow AS MATERIALIZED (
    SELECT
        so.server_id,{displayNameSql}
        so.offset_minutes,
        top.*
    FROM server_offsets AS so
    CROSS JOIN LATERAL (
        SELECT{columns}
        FROM job_history AS jh
        WHERE jh.server_id = so.server_id
        AND   jh.collection_time >= {floorParam}
        AND   jh.collection_time >= {narrowStartSql}
        AND   jh.run_datetime >= $1 + make_interval(mins => so.offset_minutes) - interval '1 hour'{filterSql}
        ORDER BY jh.run_datetime DESC, jh.instance_id DESC
        LIMIT {limitParam}
    ) AS top
),
narrow_top AS (
    SELECT{PerServerSelectList("n", "n", keysOnly)}
    FROM narrow AS n
),
narrow_cut AS (
{cutFilter.BaseCutSql(limitParam, "narrow_top")}
),
narrow_proof AS (
    SELECT COALESCE(
        b.narrow_start > {floorParam}::timestamp
        AND (SELECT count(*) FROM narrow_cut) = {limitParam}
        AND (SELECT min(approx_run_utc) FROM narrow_cut) >= b.narrow_start + make_interval(mins => sl.max_slack){shareProofSql},
        false) AS ok
    FROM bounds AS b
    CROSS JOIN (
        SELECT COALESCE(max(CASE WHEN offset_known THEN 60 ELSE 840 + 60 END), 0) AS max_slack
        FROM server_offsets
    ) AS sl
),
narrow_state AS (
    SELECT
        so.server_id,{displayNameSql}
        so.offset_minutes,
        (
            NOT (SELECT ok FROM narrow_proof)
            AND b.narrow_start > {floorParam}::timestamp
            AND NOT COALESCE(
                c.row_count >= {limitParam}
                AND c.oldest_run >= b.narrow_start + make_interval(mins => CASE WHEN so.offset_known THEN so.offset_minutes ELSE 840 END + 60),
                false)
        ) AS needs_full
    FROM server_offsets AS so
    CROSS JOIN bounds AS b
    LEFT JOIN (
        SELECT n.server_id, count(*) AS row_count, min(n.run_datetime) AS oldest_run
        FROM narrow AS n
        GROUP BY n.server_id
    ) AS c ON c.server_id = so.server_id
),
top_by_server AS (
    SELECT{PerServerSelectList("n", "n", keysOnly)}
    FROM narrow AS n
    JOIN narrow_state AS s ON s.server_id = n.server_id AND NOT s.needs_full
    UNION ALL
    SELECT{PerServerSelectList("so", "top", keysOnly)}
    FROM narrow_state AS so
    CROSS JOIN LATERAL (
        SELECT{columns}
        FROM job_history AS jh
        WHERE jh.server_id = so.server_id
        AND   jh.collection_time >= {floorParam}
        AND   jh.run_datetime >= $1 + make_interval(mins => so.offset_minutes) - interval '1 hour'{filterSql}
        ORDER BY jh.run_datetime DESC, jh.instance_id DESC
        LIMIT {limitParam}
    ) AS top
    WHERE so.needs_full
),";
    }

    /// <summary>Maps one row of <see cref="BuildJobHistorySql"/>'s result set. The run time and the last
    /// successful run arrive as the server's own wall clock; they leave as naive UTC, converted with that
    /// server's clock from <paramref name="clocks"/> (UTC when it has none).</summary>
    public static DarlingJobHistoryRow ReadRow(DbDataReader reader, IReadOnlyDictionary<int, ServerClock> clocks)
    {
        ArgumentNullException.ThrowIfNull(reader);
        var serverId = reader.IsDBNull(0) ? 0 : reader.GetInt32(0);
        var clock = DarlingServerClocksReader.ClockFor(clocks, serverId);

        return new DarlingJobHistoryRow(
            serverId,
            reader.IsDBNull(1) ? "" : reader.GetString(1),
            reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
            reader.IsDBNull(3) ? "" : reader.GetString(3),
            reader.IsDBNull(4) ? "" : reader.GetString(4),
            !reader.IsDBNull(5) && reader.GetBoolean(5),
            reader.IsDBNull(6) ? null : reader.GetString(6),
            reader.IsDBNull(7) ? 0 : reader.GetInt32(7),
            reader.IsDBNull(8) ? null : reader.GetString(8),
            reader.IsDBNull(9) ? 0 : reader.GetInt32(9),
            reader.IsDBNull(10) ? null : reader.GetString(10),
            reader.IsDBNull(11) ? null : clock.ToUtc(reader.GetDateTime(11)),
            reader.IsDBNull(12) ? 0 : reader.GetInt64(12),
            reader.IsDBNull(13) ? 0 : reader.GetInt32(13),
            reader.IsDBNull(14) ? null : reader.GetString(14),
            reader.IsDBNull(15) ? null : clock.ToUtc(reader.GetDateTime(15)),
            !reader.IsDBNull(16) && reader.GetBoolean(16));
    }
}
