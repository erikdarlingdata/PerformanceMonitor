/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The running-jobs MCP read (<see cref="DarlingMcpJobTools"/>), Lite's <c>get_running_jobs</c> data from <c>v_running_jobs</c>, kept
/// out of the viewer project. SQL strings are public consts so Darling.Tests can pin them.
/// <para><c>running_jobs.start_time</c> is the msdb Agent's local wall clock (duration is computed against <c>GETDATE()</c>).
/// <see cref="MapRunningJobRow"/> converts it to naive UTC with the server's <see cref="ServerClock"/> (time zone, else newest
/// <c>utc_offset_minutes</c>, else UTC, #4793), because <c>collection_time</c> in the same payload is UTC.</para>
/// </summary>
internal static class DarlingJobReader
{
    /// <summary>One currently-running SQL Agent job with its historical duration comparison. The start time is
    /// naive UTC: the read converts the stored msdb-local value, so it shares the frame of
    /// <c>CollectionTime</c> on the same row.</summary>
    public sealed record RunningJobRow(
        DateTime CollectionTime, string JobName, string JobId, bool JobEnabled, DateTime StartTimeUtc,
        long CurrentDurationSeconds, long AvgDurationSeconds, long P95DurationSeconds, long SuccessfulRunCount,
        bool IsRunningLong, decimal? PercentOfAverage);

    /// <summary>
    /// The latest running-jobs snapshot for one server, longest-running first (twins: Lite's <c>ReadRunningJobsAsync</c>, the viewer's
    /// <c>RunningJobsSql</c>). Columns match <c>DarlingAlertReadAdapter.AnomalousJobsSql</c> plus display fields. $1 server_id.
    /// <para>No row is written when no job runs, so the newest row can be weeks old. The latest SUCCESSFUL <c>running_jobs</c> run in
    /// <c>collection_log</c> decides: rows stored means the newest snapshot is that run's, none stored means nothing is running unless a
    /// snapshot is newer than that log row (stamped when the run ends). No such log row keeps the newest snapshot.</para>
    /// <para><c>collection_time &gt;= $2</c> (<see cref="PerformanceMonitor.Alerting.RunningJobsCurrency.Cutoff"/>, #1812) keeps an
    /// offline server or lost msdb login from leaving a job running for days. $2 is naive UTC.</para>
    /// </summary>
    public const string RunningJobsSql = """
        SELECT
            collection_time,
            job_name,
            job_id,
            job_enabled,
            start_time,
            current_duration_seconds,
            avg_duration_seconds,
            p95_duration_seconds,
            successful_run_count,
            is_running_long,
            percent_of_average
        FROM v_running_jobs
        WHERE server_id = $1
        AND   collection_time = (
            SELECT MAX(collection_time)
            FROM v_running_jobs
            WHERE server_id = $1
        )
        AND   collection_time >= $2
        AND   (
            NOT EXISTS
            (
                SELECT 1
                FROM collection_log
                WHERE server_id = $1
                AND   collector_name = 'running_jobs'
                AND   status = 'SUCCESS'
            )
            OR EXISTS
            (
                SELECT 1
                FROM
                (
                    SELECT collection_time, rows_collected
                    FROM collection_log
                    WHERE server_id = $1
                    AND   collector_name = 'running_jobs'
                    AND   status = 'SUCCESS'
                    ORDER BY collection_time DESC
                    LIMIT 1
                ) AS last_run
                WHERE last_run.rows_collected IS NULL
                OR    last_run.rows_collected > 0
                OR    v_running_jobs.collection_time > last_run.collection_time
            )
        )
        ORDER BY current_duration_seconds DESC
        """;

    /// <summary>The newest collection time for the running_jobs collector: its latest SUCCESS run (a run that found nothing logs
    /// SUCCESS with zero rows) or its newest snapshot, whichever is later. The same text as the viewer's
    /// <c>ViewerDataService.RunningJobsLastGoodCollectionSql</c>. $1 server_id.</summary>
    public const string RunningJobsLastGoodCollectionSql = """
        SELECT MAX(t)
        FROM
        (
            SELECT MAX(collection_time) AS t
            FROM collection_log
            WHERE server_id = $1
            AND   collector_name = 'running_jobs'
            AND   status = 'SUCCESS'
            UNION ALL
            SELECT MAX(collection_time)
            FROM v_running_jobs
            WHERE server_id = $1
        ) AS x
        """;

    /// <summary>The newest running-jobs snapshot at or before $3 (#13582), unless a later run up to $3 found no job. $1 server_id,
    /// $2 the oldest snapshot that still counts at $3, $3 the time.</summary>
    public const string RunningJobsAsOfSql = """
        SELECT
            j.collection_time,
            j.job_name,
            j.job_id,
            j.job_enabled,
            j.start_time,
            j.current_duration_seconds,
            j.avg_duration_seconds,
            j.p95_duration_seconds,
            j.successful_run_count,
            j.is_running_long,
            j.percent_of_average
        FROM v_running_jobs AS j
        WHERE j.server_id = $1
        AND   j.collection_time >= $2
        AND   j.collection_time <= $3
        AND   j.collection_time = (
            SELECT MAX(collection_time)
            FROM v_running_jobs
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
        )
        AND   NOT EXISTS
        (
            SELECT 1
            FROM collection_log AS r
            WHERE r.server_id = $1
            AND   r.collector_name = 'running_jobs'
            AND   r.status = 'SUCCESS'
            AND   r.rows_collected = 0
            AND   r.collection_time >= j.collection_time
            AND   r.collection_time >= $2
            AND   r.collection_time <= $3
        )
        ORDER BY j.current_duration_seconds DESC
        """;

    /// <summary>The newest good run in the range when it found no job: only that proves nothing was running (#13582). NULL when it found
    /// jobs, whose rows retention can have removed: the log is kept longer than the snapshots.</summary>
    public const string RunningJobsNoneFoundAsOfSql = """
        SELECT CASE WHEN MAX(CASE WHEN rows_collected = 0 THEN collection_time END) = MAX(collection_time) THEN MAX(collection_time) END
        FROM collection_log
        WHERE server_id = $1
        AND   collector_name = 'running_jobs'
        AND   status = 'SUCCESS'
        AND   collection_time >= $2
        AND   collection_time <= $3
        """;

    /// <summary>The jobs at a past time. With none, <see cref="NoneFoundAt"/> is the run that found none, or null when no run
    /// in the <see cref="Lookback"/> before that time proves it.</summary>
    public sealed record RunningJobsAsOfRead(List<RunningJobRow> Jobs, DateTime? NoneFoundAt, TimeSpan Lookback);

    /// <summary>The running jobs at <paramref name="asOfUtc"/>, within the #1812 bound of that time at the server's cadence.</summary>
    public static async Task<RunningJobsAsOfRead> ReadRunningJobsAsOfAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, CancellationToken cancellationToken = default)
    {
        var overrides = await DarlingDataReader.ReadScheduleOverridesAsync(postgres, serverId, cancellationToken);
        var cadence = PerformanceMonitor.Collectors.CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes("running_jobs", serverId, overrides) ?? 5;
        var lookback = asOfUtc - PerformanceMonitor.Alerting.RunningJobsCurrency.Cutoff(asOfUtc, cadence);
        var clock = await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken);

        var rows = new List<RunningJobRow>();
        await using (var command = postgres.CreateCommand(RunningJobsAsOfSql))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            DarlingMcpReadParameters.AddTimestamp(command, asOfUtc - lookback);
            DarlingMcpReadParameters.AddTimestamp(command, asOfUtc);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                rows.Add(MapRunningJobRow(reader, clock));
            }
        }

        var noneFoundAt = rows.Count > 0
            ? null
            : await DarlingObjectStatsReader.ProbeSnapshotTimeAsOfAsync(
                postgres, RunningJobsNoneFoundAsOfSql, serverId, asOfUtc, lookback, cancellationToken);
        return new RunningJobsAsOfRead(rows, noneFoundAt, lookback);
    }

    /// <summary>The running jobs, and the last good collection's time when no job is listed because it is older than the freshness bound.</summary>
    public sealed record RunningJobsRead(List<RunningJobRow> Jobs, DateTime? LastGoodCollection);

    public static async Task<List<RunningJobRow>> GetRunningJobsAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
        => (await ReadRunningJobsAsync(postgres, serverId, cancellationToken)).Jobs;

    /// <summary>
    /// The running jobs while the snapshot is current: the #1812 bound at this server's effective running_jobs cadence.
    /// When nothing is listed and the last good collection is older than that bound, <see cref="RunningJobsRead.LastGoodCollection"/> carries its time.
    /// </summary>
    public static async Task<RunningJobsRead> ReadRunningJobsAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        var overrides = await DarlingDataReader.ReadScheduleOverridesAsync(postgres, serverId, cancellationToken);
        var cadence = PerformanceMonitor.Collectors.CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes("running_jobs", serverId, overrides) ?? 5;
        var cutoff = PerformanceMonitor.Alerting.RunningJobsCurrency.Cutoff(DateTime.UtcNow, cadence);
        var clock = await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken);

        var rows = new List<RunningJobRow>();
        await using (var command = postgres.CreateCommand(RunningJobsSql))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            DarlingMcpReadParameters.AddTimestamp(command, cutoff);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                rows.Add(MapRunningJobRow(reader, clock));
            }
        }

        if (rows.Count > 0)
        {
            return new RunningJobsRead(rows, null);
        }

        /* Nothing listed: it reads as "not current" only when the last good collection is older than the bound (a healthy collector
           that found no job logs a recent SUCCESS). The rows read above released its connection first. */
        await using var lastGood = postgres.CreateCommand(RunningJobsLastGoodCollectionSql);
        lastGood.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(lastGood, serverId);
        var last = await lastGood.ExecuteScalarAsync(cancellationToken);
        DateTime? lastGoodTime = last is DateTime t ? DateTime.SpecifyKind(t, DateTimeKind.Utc) : null;
        return new RunningJobsRead(rows, PerformanceMonitor.Alerting.RunningJobsCurrency.NotCurrentSince(lastGoodTime, cutoff));
    }

    /// <summary>Maps one row of <see cref="RunningJobsSql"/> (11 columns, in the SELECT's order).</summary>
    internal static RunningJobRow MapRunningJobRow(DbDataReader reader, ServerClock clock) =>
        new(
            reader.GetDateTime(0),
            reader.IsDBNull(1) ? "" : reader.GetString(1),
            reader.IsDBNull(2) ? "" : reader.GetString(2),
            !reader.IsDBNull(3) && reader.GetBoolean(3),
            clock.ToUtc(reader.GetDateTime(4)),
            reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
            reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
            reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
            reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
            !reader.IsDBNull(9) && reader.GetBoolean(9),
            reader.IsDBNull(10) ? null : reader.GetDecimal(10));

    /// <summary>
    /// The newest <c>agent_status</c> row at or before the anchor ($2, naive UTC) of every enabled server that has one, or of
    /// the one server asked for ($1; NULL for every server). A per-server <c>LATERAL</c> costs one index probe per server instead
    /// of a walk of retained history. A server with no row by the anchor is absent. <c>next_scheduled_run</c> is the server's
    /// own wall clock, and <see cref="ReadLatestAgentStatesAsync"/> converts it to UTC.
    /// </summary>
    public const string LatestAgentStatusSql = """
        SELECT
            s.server_id,
            COALESCE(s.display_name, s.server_name),
            a.agent_running,
            a.agent_status_desc,
            a.next_scheduled_run,
            a.collection_time
        FROM servers AS s
        CROSS JOIN LATERAL
        (
            SELECT x.agent_running, x.agent_status_desc, x.next_scheduled_run, x.collection_time
            FROM agent_status AS x
            WHERE x.server_id = s.server_id
            AND   x.collection_time <= $2
            ORDER BY x.collection_time DESC
            LIMIT 1
        ) AS a
        WHERE s.is_enabled
        AND   ($1::int IS NULL OR s.server_id = $1)
        ORDER BY COALESCE(s.display_name, s.server_name), s.server_id
        """;

    /// <summary>The description served for an Agent whose newest snapshot is older than the staleness window.</summary>
    public const string AgentUnknownDescription = "unknown (no recent status)";

    /// <summary>The description served for a server whose newest snapshot found no SQL Agent service at all (the
    /// collector stores <c>agent_running = false</c> with NULL descriptions then: Express, an Agent-off container). That
    /// is not a stopped Agent, and the page draws it as a neutral line, so the page quotes this text.</summary>
    public const string NoAgentServiceDescription = "no SQL Agent service found";

    /// <summary>The live staleness window of the Agent Not Running self-alert: the <c>collection_stale_minutes</c> setting
    /// the alert engine reads (<c>update_alert_settings</c> / <c>get_alert_settings</c> report the same column), so the
    /// page and the alert judge a snapshot's age by one number.</summary>
    public const string CollectionStaleMinutesSql = "SELECT collection_stale_minutes FROM config_alert_settings WHERE id = 1";

    /// <summary>The setting's bounds, as <c>DarlingAlertSettings.CollectionStaleMinutes</c> clamps it.</summary>
    internal const int StaleMinutesMin = 5;
    internal const int StaleMinutesMax = 1440;

    /// <summary>The window for a stored setting: the clamp the engine applies, or the shipped default when the store holds none.</summary>
    internal static TimeSpan StaleWindowFor(int? storedMinutes)
    {
        if (storedMinutes is null) return DarlingSelfAlertEvaluator.StaleWindow;
        return TimeSpan.FromMinutes(Math.Clamp(storedMinutes.Value, StaleMinutesMin, StaleMinutesMax));
    }

    /// <summary>The window the Agent Not Running alert judges a snapshot against right now. A store that has not seeded the
    /// settings row (or predates the column) answers with the shipped default, which is what the engine runs on then too.</summary>
    public static async Task<TimeSpan> ReadStaleWindowAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken = default)
    {
        try
        {
            await using var command = postgres.CreateCommand(CollectionStaleMinutesSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            var value = await command.ExecuteScalarAsync(cancellationToken);
            return StaleWindowFor(value is null or DBNull ? null : Convert.ToInt32(value, System.Globalization.CultureInfo.InvariantCulture));
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedColumn or PostgresErrorCodes.UndefinedTable)
        {
            return DarlingSelfAlertEvaluator.StaleWindow;
        }
    }

    /// <summary>One server's SQL Agent state as <c>get_job_history</c> reports it. <paramref name="AgentRunning"/> is null
    /// when the state is not known: no recent snapshot, no Agent service, or a snapshot that did not say.
    /// <paramref name="ServerId"/> is the registry id the row came from (0 when a caller builds a state by hand), so a caller
    /// can name the server by the answer-name rule instead of this reader's SQL label (#6860).</summary>
    public sealed record AgentState(
        string Server, bool? AgentRunning, string? AgentStatusDesc, DateTime? NextRunUtc, DateTime CapturedAtUtc, int ServerId = 0);

    /// <summary>
    /// A stored snapshot is judged only while fresher than the alert's live window (<paramref name="staleWindow"/>, from
    /// <see cref="ReadStaleWindowAsync"/>) at <paramref name="anchorUtc"/> (window end or <c>as_of</c>). An older one reads as unknown
    /// with no next run. A fresh <c>agent_running = false</c> with no description is the collector's "no Agent service row" answer
    /// (<see cref="NoAgentServiceDescription"/>, no running flag): that server has no Agent to stop and the alert stays silent for it.
    /// </summary>
    internal static AgentState ResolveAgentState(
        string server, bool? running, string? statusDesc, DateTime? nextRunUtc, DateTime capturedAtUtc, DateTime anchorUtc, TimeSpan staleWindow)
    {
        if (anchorUtc - capturedAtUtc >= staleWindow)
            return new AgentState(server, null, AgentUnknownDescription, null, capturedAtUtc);
        if (running == false && statusDesc is null)
            return new AgentState(server, null, NoAgentServiceDescription, null, capturedAtUtc);
        return new AgentState(server, running, statusDesc, nextRunUtc, capturedAtUtc);
    }

    /// <summary>A fault a test arms for the current async flow, thrown ahead of the Agent read to prove the runs survive it.</summary>
    internal static readonly System.Threading.AsyncLocal<Exception?> AgentReadFaultForTests = new();

    /// <summary>The Agent state of one server (<paramref name="serverId"/>) or of every enabled server that has a snapshot,
    /// ordered by name, as of <paramref name="anchorUtc"/> (UTC): each server's newest snapshot at or before that instant,
    /// judged against it, so a snapshot collected after the anchor is never read. A server with no snapshot at or before the
    /// anchor is absent.</summary>
    public static async Task<List<AgentState>> ReadLatestAgentStatesAsync(
        NpgsqlDataSource postgres, int? serverId, DateTime anchorUtc, CancellationToken cancellationToken = default)
    {
        if (AgentReadFaultForTests.Value is { } fault) throw fault;
        var staleWindow = await ReadStaleWindowAsync(postgres, cancellationToken);
        var clocks = await DarlingServerClocksReader.GetAsync(postgres, serverId, McpCommandDeadlines.ReadSeconds, cancellationToken);
        var states = new List<AgentState>();
        await using var command = postgres.CreateCommand(LatestAgentStatusSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = (object?)serverId ?? DBNull.Value });
        /* collection_time is naive UTC (timestamp, no zone), so the anchor is bound as a naive instant: a Kind=Utc DateTime bound
           to a timestamp parameter would be shifted by the server's zone, silently. */
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(anchorUtc, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var id = reader.GetInt32(0);
            states.Add(ResolveAgentState(
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetBoolean(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : DarlingServerClocksReader.ClockFor(clocks, id).ToUtc(reader.GetDateTime(4)),
                DateTime.SpecifyKind(reader.GetDateTime(5), DateTimeKind.Utc),
                anchorUtc,
                staleWindow) with { ServerId = id });
        }

        return states;
    }

    /// <summary>Lite/Dashboard's job-duration display formatting (Xs / Xm Ys / Xh Ym).</summary>
    public static string FormatDuration(long seconds)
    {
        if (seconds < 60) return $"{seconds}s";
        if (seconds < 3600) return $"{seconds / 60}m {seconds % 60}s";
        return $"{seconds / 3600}h {(seconds % 3600) / 60}m";
    }
}
