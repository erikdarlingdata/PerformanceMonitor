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
/// One retained job-history row (a step, or the step_id 0 job outcome) with its times as naive UTC: <c>run_datetime</c> is the monitored
/// server's local wall clock, so the reader converts it with the server's <see cref="ServerClock"/> (#4766).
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
/// Optional filters on the job-history read, applied inside the per-server top-N so the row limit counts only matching rows (#5703).
/// Job name and category match exactly, ignoring case. <paramref name="UntilUtc"/> (naive UTC) is an optional end instant: the SQL bounds
/// the newest runs by it (widened by an hour, like the start) and the job stats exactly, and <see cref="DarlingJobHistoryReader.GetAsync"/>
/// then cuts the runs exactly in C#.
/// </summary>
public sealed record JobHistoryFilter(string? JobName = null, int? RunStatus = null, string? Category = null, DateTime? UntilUtc = null, int? MinDurationSeconds = null, bool ShareCapPerServer = false)
{
    /// <summary>Optional mandatory server IDs applied before selecting the page.</summary>
    public IReadOnlyList<int>? AllowedServerIds { get; init; }

    private int UntilParam(int firstParam) => firstParam + (JobName is null ? 0 : 1) + (RunStatus is null ? 0 : 1) + (Category is null ? 0 : 1) + (MinDurationSeconds is null ? 0 : 1);

    /// <summary>
    /// #8133: the fleet-wide cut. With <see cref="ShareCapPerServer"/> each server's runs are numbered newest-first and the cut takes
    /// every server's first share (the cap divided by the servers with rows in the window, rounded up) before the newest runs of the
    /// rest, so a fleet under the cap comes back whole and one busy server cannot fill the page. Without it the cut is the newest runs of
    /// the whole fleet.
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
    /// The job-stats clause for the end instant, the same exact bound as <see cref="Clauses"/>, so a stat never names a run after it.
    /// Both convert with the stored server offset, so across a DST change they can be off by up to an hour, and the exact C# cut in
    /// <see cref="ApplyWindow"/> settles the rows shown.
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
/// The store-side job-history read shared by the WPF Job History tab and the <c>get_job_history</c> tool: the SQL
/// (<see cref="BuildJobHistorySql"/>), the per-row server-clock conversion and the exact window cut (<see cref="ApplyWindow"/>).
/// </summary>
public static class DarlingJobHistoryReader
{
    /// <summary>The job-history statement's text: <see cref="BuildJobHistorySql"/> with no filter, fleet-wide.</summary>
    public static readonly string FleetSql = BuildJobHistorySql(scopedToServer: false);

    /// <summary>The job-history statement's text scoped to one server.</summary>
    public static readonly string ServerSql = BuildJobHistorySql(scopedToServer: true);

    /// <summary>
    /// The longest window (#10112) whose <c>job_stats</c> probes each (server, job) on its own: the compress age of
    /// <c>job_history</c>. An earlier window start reads compressed chunks, where a probe per job would decompress a
    /// server's batches once per job.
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
    /// Whether a read of the window starting at <paramref name="sinceUtc"/> takes <see cref="BuildJobHistorySql"/>'s narrow-first shape
    /// (#8549): a window of at least <see cref="NarrowReadMinWindow"/> with no end instant (a range that ended in the past finds nothing
    /// in the recent days the narrow read looks at). Either shape returns the same rows.
    /// </summary>
    public static bool UsesNarrowFirstRead(DateTime sinceUtc, JobHistoryFilter? filter) =>
        filter?.UntilUtc is null && DateTime.UtcNow - sinceUtc >= NarrowReadMinWindow;

    /// <summary>
    /// Whether a read of the window starting at <paramref name="sinceUtc"/> takes <see cref="BuildJobHistorySql"/>'s pair-probe shape for
    /// <c>job_stats</c> (#10112): a window shorter than <see cref="PairProbesMaxWindow"/>. Either shape returns the same rows.
    /// </summary>
    public static bool UsesPairProbes(DateTime sinceUtc) => DateTime.UtcNow - sinceUtc < PairProbesMaxWindow;

    /// <summary>
    /// Reads the newest <paramref name="limit"/> runs after <paramref name="sinceUtc"/> (naive UTC), for one server or, with no
    /// <paramref name="serverId"/>, all of them, newest first. The window is exact after the server-local to UTC conversion, and the SQL
    /// pre-filters widened by an hour.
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
    /// <c>job_history</c>'s uncompressed chunks, where the plain read is cheap and an edge day read from a freshly compressed chunk costs
    /// more than it saves. From 10 days the summary reads fewer buffers and runs faster.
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

        /* #12927: the SQL bounds the end an hour wide, so runs after it take places under the SQL cap. A full SQL page that the
           exact cut leaves short is read again with a larger cap, so a paged read at a fixed end does not lose its oldest runs. */
        for (var sqlLimit = limit; ; sqlLimit *= 2)
        {
            var rows = new List<DarlingJobHistoryRow>();
            await using var command = CreateReadCommand(dataSource, sql, sinceUtc, serverId, sqlLimit, commandTimeoutSeconds, filter);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                rows.Add(ReadRow(reader, clocks));
            }

            var kept = ApplyWindow(rows, sinceUtc, limit, filter?.UntilUtc);
            if (kept.Count >= limit || rows.Count < sqlLimit || filter?.UntilUtc is null || sqlLimit > int.MaxValue / 2)
            {
                return kept;
            }
        }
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
    /// The Job History tab's Category choices (#5703). No row cap or filter, so a busy server cannot crowd out a
    /// category. The window is widened like the grid's pre-filter. Reads <see cref="JobHistoryCategoryHourly"/> where
    /// it holds the window (#8549), else <see cref="BuildCategoriesSql"/>, with the same categories either way.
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
    /// yet or the store is below the V265 rung (no table, SQLSTATE 42P01). Any other failure is the read's failure.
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
    /// first hit. A <c>SELECT DISTINCT ON (server_id)</c> over the whole table walked every chunk of the hypertable on every read.
    /// </summary>
    internal static string LatestOffsetSql(string serverIdExpression) => $@"SELECT sp.utc_offset_minutes
    FROM server_properties AS sp
    WHERE sp.server_id = {serverIdExpression}
    AND   sp.utc_offset_minutes IS NOT NULL
    ORDER BY sp.collection_time DESC
    LIMIT 1";

    /// <summary>
    /// The servers <see cref="LatestOffsetsSql"/> descends for (#8549): every server that has an offset row, read from <c>server_properties</c>
    /// itself (a segmentby column on its compressed chunks, so no payload is read). Taking the list from <c>job_history</c> instead would
    /// read that table a second time over the whole window. <paramref name="serverFilter"/> is an <c>AND server_id = $n</c> tail or empty.
    /// </summary>
    internal static string ServersWithOffsetSql(string serverFilter) =>
        "SELECT DISTINCT server_id FROM server_properties WHERE utc_offset_minutes IS NOT NULL" + serverFilter;

    /// <summary>
    /// <see cref="LatestOffsetSql"/> for each server of <paramref name="serversSql"/> (a query that returns a <c>server_id</c> column), as
    /// the <c>svr</c> CTE body of the Category reads: (server_id, utc_offset_minutes), one row per server that has an offset. A server with
    /// runs and no offset row is absent, so its runs take offset 0. The servers are the ones <see cref="ServersWithOffsetSql"/> lists.
    /// </summary>
    internal static string LatestOffsetsSql(string serversSql) =>
        "    SELECT s.server_id, o.utc_offset_minutes\n    FROM (" + serversSql + ") AS s\n    CROSS JOIN LATERAL ("
        + LatestOffsetSql("s.server_id") + ") AS o";

    /// <summary>
    /// <see cref="GetCategoriesAsync"/>'s SQL: $1 window start, $2 <see cref="EventWindowFloor"/> (chunk exclusion),
    /// $3 window end when <paramref name="bounded"/>, then the server id when <paramref name="forServer"/>.
    /// <c>run_datetime</c> is the server's wall clock, so the bound moves by its UTC offset plus an hour.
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
    /// The exact window, after the server-local to UTC conversion: keeps the runs at or after <paramref name="sinceUtc"/> (the SQL
    /// pre-filter is widened by an hour) and, when given, at or before <paramref name="untilUtc"/>, orders them newest first by real UTC
    /// time, and keeps the newest <paramref name="limit"/> (#4766).
    /// </summary>
    public static List<DarlingJobHistoryRow> ApplyWindow(List<DarlingJobHistoryRow> rows, DateTime sinceUtc, int limit, DateTime? untilUtc)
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
    /// <see cref="GetAsync"/>'s SQL text. The <see cref="EventWindowFloor"/> parameter lets the planner exclude
    /// <c>job_history</c> chunks and cannot drop a row, since the de-skewed run time is at or before
    /// <c>collection_time</c> (#4229).
    /// <para>Top-N is per server over V150's index, then merged (#4477). <c>active_servers</c> comes from
    /// <c>job_history</c>, not <c>servers</c>, so a decommissioned server's history still shows.</para>
    /// <para><c>job_stats</c> passes each server's job ids as one array so V220's partial index can seek on them
    /// (#6798). From <see cref="PairProbesMaxWindow"/> up it keeps one aggregate per server.</para>
    /// <para>With <paramref name="narrowFirst"/> the rows are identical (#8549, see
    /// <see cref="BuildNarrowFirstTopByServerSql"/>). The fleet cut carries <see cref="PageKeyColumns"/> only, and the
    /// page's other columns are read after it (#10112).</para>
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
    /// The columns each per-server newest-runs read takes (#10112): the two the cut sorts on (<c>run_datetime</c>, <c>instance_id</c>) and
    /// the two that find the run again for the page (<c>collection_time</c>, <c>job_history_id</c>). The wide columns are read for the
    /// page's rows only.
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
    /// The watermark for one server's summary read (#9110), NULL when it reads <c>job_history</c> alone. It needs a
    /// watermark, <c>gc_before</c> not past the window's first server-local day, and a window inside the fleet
    /// retention, so the rollup and <c>job_history</c> hold the same rows.
    /// </summary>
    /// <param name="sinceParam">The window start parameter, naive UTC.</param>
    internal static string RollupWatermarkSql(string sinceParam) => $@"CASE
                WHEN wm.collected_through IS NOT NULL
                 AND (wm.gc_before IS NULL OR ({sinceParam} + make_interval(mins => so.offset_minutes))::date >= wm.gc_before)
                 AND {sinceParam} + {RollupRetentionSlack} >= (now() AT TIME ZONE 'UTC') - make_interval(days => {DarlingRetentionHorizons.FleetRetentionDaysSql("job_history")})
                THEN wm.collected_through AT TIME ZONE 'UTC'
            END";

    /// <summary>
    /// <c>job_stats</c> from the daily summaries (#9110). The summary counts each row with <c>collection_time &lt;= W</c>
    /// (the server's watermark) exactly once, so four parts that never overlap are summed: full-day summary rows, raw
    /// full-day rows above <c>W</c>, raw edge-day rows the summary holds, and raw edge-day rows above <c>W</c>.
    /// The average is sum over count of non-NULL durations, as numeric, to match <c>AVG(bigint)</c>.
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
    /// #9110: whether the store holds the daily summary tables, so the read can use <see cref="BuildRollupJobStatsSql"/>. A store below the
    /// rung that adds them has none, and the read keeps the statement that reads <c>job_history</c> alone.
    /// </summary>
    internal static async Task<bool> RollupTablesExistAsync(NpgsqlDataSource dataSource, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(
            $"SELECT to_regclass('{RollupDailyTable}') IS NOT NULL AND to_regclass('{RollupDaysTable}') IS NOT NULL AND to_regclass('{RollupWatermarkTable}') IS NOT NULL");
        command.CommandTimeout = commandTimeoutSeconds;
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// #9110: the narrow-first statement cut short to one value, <c>ok</c>: whether the narrow read is proven to hold the whole window's cut.
    /// The same parameters as <see cref="BuildJobHistorySql"/>. For the live tests, which assert both the case where the proof holds and
    /// where it does not.
    /// </summary>
    internal static string BuildNarrowProofSql(bool scopedToServer, JobHistoryFilter? filter = null)
    {
        var sql = BuildJobHistorySql(scopedToServer, filter, narrowFirst: true);
        var statsStart = sql.IndexOf("\njob_stats AS (", StringComparison.Ordinal);
        return sql[..statsStart].TrimEnd().TrimEnd(',') + "\nSELECT ok FROM narrow_proof";
    }

    /// <summary>
    /// The narrow-first <c>top_by_server</c> (#8549), with the same rows as the single read, which decompresses every
    /// compressed chunk once per server. A server keeps the narrow answer only if it fills its <c>limit</c> with rows
    /// strictly newer than any run collected earlier can be (narrow start plus UTC offset, or 14 hours, plus DST hour).
    /// <para><c>narrow_proof</c> applies the same bound to the whole fleet cut, and to each server's share (#9110).</para>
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
