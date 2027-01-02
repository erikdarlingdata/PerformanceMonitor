/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// How much of a range one collector watched, from <c>collection_log</c> (#12948). The MCP tools, the web endpoints and the Viewer
/// call <see cref="JudgeAsync"/>, each on its own data source. The rule and the sentences are in <see cref="WatchedRange"/>.
/// Lite's twin is <c>LocalDataService.JudgeWatchedRangeAsync</c>.
/// </summary>
public static class CollectorWatchReader
{
    /// <summary>$1 server_id, $2 collector, $3 start, $4 end, $5 gap in minutes. A hole is cut to the part inside the range.
    /// <c>CardWatchReader</c> repeats the reach of one gap on each side as outer bounds, so change both together.</summary>
    public const string WatchSql = WatchRunsSql + WatchSumsSql;

    private const string WatchRunsSql = $$"""
        WITH ok AS (
            SELECT collection_time AS t, status AS s, rows_collected AS n, {{CollectorWatchRules.GoodRunPredicateSql}} AS ok,
                   {{CollectorWatchRules.LostRunPredicateSql}} AS lost,
                   {{CollectorWatchRules.RestartedRunPredicateSql}} AS fresh,
                   collection_time > $3 AND collection_time <= $4 AS i
            FROM collect.collection_log
            WHERE server_id = $1
            AND   collector_name = $2
            AND   collection_time > $3 - make_interval(mins => $5)
            AND   collection_time <= $4 + make_interval(mins => $5)

        """;

    /// <summary>The second part of <see cref="WatchSql"/>, over the runs <c>ok</c> holds. <c>CardWatchReader</c> also puts it over the runs of many
    /// ranges at once, so change both together (#14243).</summary>
    internal const string WatchSumsSql = """
        ), r AS (
            SELECT ok.*, MAX(t) FILTER (WHERE ok) OVER (ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS p
            FROM ok
        ), g AS (
            SELECT r.*, GREATEST(p, $3) AS c,
                   MAX(t) FILTER (WHERE ok AND t <= $3) OVER () AS before,
                   MIN(t) FILTER (WHERE ok AND t > $4) OVER () AS after
            FROM r
        )
        SELECT COUNT(*) FILTER (WHERE ok AND i),
               COUNT(*) FILTER (WHERE NOT ok AND i),
               COUNT(*) FILTER (WHERE lost AND t > COALESCE(before, $3) AND (i OR t <= $3 OR t < after)),
               MIN(t) FILTER (WHERE ok AND t <= $4),
               MAX(t) FILTER (WHERE ok AND t <= $4),
               MIN(t) FILTER (WHERE ok AND t > $4),
               CAST(SUM(n) FILTER (WHERE ok AND i) AS bigint),
               COUNT(*) FILTER (WHERE ok AND i AND p IS NOT NULL AND t - c > make_interval(mins => $5)),
               (ARRAY_AGG(c ORDER BY t - c DESC, t) FILTER (WHERE ok AND i AND p IS NOT NULL))[1],
               (ARRAY_AGG(t ORDER BY t - c DESC, t) FILTER (WHERE ok AND i AND p IS NOT NULL))[1],
               CAST(EXTRACT(EPOCH FROM PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY t - p) FILTER (WHERE ok AND p IS NOT NULL)) / 60 AS double precision),
               (ARRAY_AGG(s ORDER BY t DESC) FILTER (WHERE NOT ok AND i))[1],
               MAX(t) FILTER (WHERE NOT ok AND i),
               COALESCE(MIN(t) FILTER (WHERE ok AND fresh AND t <= $4) = MIN(t) FILTER (WHERE ok AND t <= $4), false),
               COALESCE(MIN(t) FILTER (WHERE ok AND fresh AND t > $4) = MIN(t) FILTER (WHERE ok AND t > $4), false),
               COUNT(*) FILTER (WHERE ok AND fresh AND i AND p IS NOT NULL AND t - c > make_interval(mins => $5)),
               (ARRAY_AGG(c ORDER BY t - c DESC, t) FILTER (WHERE ok AND fresh AND i AND p IS NOT NULL))[1],
               (ARRAY_AGG(t ORDER BY t - c DESC, t) FILTER (WHERE ok AND fresh AND i AND p IS NOT NULL))[1],
               COALESCE(CAST(SUM(n) FILTER (WHERE s = 'PERMISSIONS' AND i) AS bigint), 0),
               COALESCE(SUM(t - c) FILTER (WHERE ok AND i AND p IS NOT NULL AND t - c > make_interval(mins => $5)), INTERVAL '0'),
               COALESCE(SUM(t - c) FILTER (WHERE ok AND fresh AND i AND p IS NOT NULL AND t - c > make_interval(mins => $5)), INTERVAL '0')
        FROM g
        """;

    /// <summary>The last good run at most a day before the start, and whether a lost run follows it: $1 server_id, $2 collector,
    /// $3 start, $4 the run that can have caught up. Asked only for <see cref="WatchedRange.NeedsPriorRun"/> (#12948).
    /// <c>CardWatchReader</c> repeats the reach of one day as an outer bound, so change both together.</summary>
    public const string PriorRunSql = $$"""
        SELECT prior.t,
               EXISTS (
                   SELECT 1
                   FROM collect.collection_log
                   WHERE server_id = $1
                   AND   collector_name = $2
                   AND   collection_time > prior.t
                   AND   collection_time < $4
                   AND   {{CollectorWatchRules.LostRunPredicateSql}}
               )
        FROM (
            SELECT collection_time AS t
            FROM collect.collection_log
            WHERE server_id = $1
            AND   collector_name = $2
            AND   collection_time >= $3 - INTERVAL '1 day'
            AND   collection_time <= $3
            AND   {{CollectorWatchRules.GoodRunPredicateSql}}
            ORDER BY collection_time DESC
            LIMIT 1
        ) AS prior
        """;

    /// <summary>The first good run after the end, whether it is fresh, and whether a lost run comes before it: $1 server_id, $2 collector,
    /// $3 end, $4 <see cref="WatchedRange.LaterRunUntil"/>, which decides whether it is asked (#13645).</summary>
    public const string LaterRunSql = $$"""
        SELECT later.t,
               later.fresh,
               EXISTS (
                   SELECT 1
                   FROM collect.collection_log
                   WHERE server_id = $1
                   AND   collector_name = $2
                   AND   collection_time > $3
                   AND   collection_time < later.t
                   AND   {{CollectorWatchRules.LostRunPredicateSql}}
               )
        FROM (
            SELECT collection_time AS t, {{CollectorWatchRules.RestartedRunPredicateSql}} AS fresh
            FROM collect.collection_log
            WHERE server_id = $1
            AND   collector_name = $2
            AND   collection_time > $3
            AND   collection_time <= $4
            AND   {{CollectorWatchRules.GoodRunPredicateSql}}
            ORDER BY collection_time
            LIMIT 1
        ) AS later
        """;

    /// <summary>Whether a run that started after $3 succeeded by $4: $1 server_id, $2 collector. A run's rows carry its start time and its log
    /// row its end time, so the first good run after a stored reading can be the one that stored it. The second one looked again (#13785).
    /// For Deadlocks $3 is the time of the newest deadlock, which can lie before the run that found it.</summary>
    public const string LookedAgainSql = $$"""
        SELECT EXISTS (
            SELECT 1
            FROM collect.collection_log
            WHERE server_id = $1
            AND   collector_name = $2
            AND   collection_time > $3
            AND   collection_time <= $4
            AND   {{CollectorWatchRules.GoodRunPredicateSql}}
            ORDER BY collection_time DESC
            OFFSET 1
            LIMIT 1
        )
        """;

    /// <summary>Whether the collector looked again after the reading of <paramref name="readingUtc"/> (<see cref="LookedAgainSql"/>). A failed read throws.</summary>
    public static async Task<bool> LookedAgainAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime readingUtc, DateTime nowUtc, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = Command(postgres, LookedAgainSql);
        AddServerAndCollector(command, serverId, collectorName);
        AddTimestamp(command, readingUtc);
        AddTimestamp(command, nowUtc);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    private const string ServerSql = """
        SELECT server_id, server_name, created_date, sql_engine_edition
        FROM collect.servers
        WHERE ($1::integer IS NOT NULL AND server_id = $1)
        OR    ($1::integer IS NULL AND server_name = $2)
        """;

    private const string ScheduleSql = """
        SELECT server_id, frequency_minutes
        FROM config.config_collector_schedules
        WHERE LOWER(collector_name) = LOWER($2)
        AND   (server_id = $1 OR server_id IS NULL)
        """;

    private const string EnabledSql = """
        SELECT enabled
        FROM config.config_collector_schedules
        WHERE LOWER(collector_name) = LOWER($2)
        AND   (server_id = $1 OR server_id IS NULL)
        AND   enabled IS NOT NULL
        ORDER BY server_id NULLS LAST
        LIMIT 1
        """;

    private const string RunTimeSql = """
        SELECT server_id, run_at_minute
        FROM config.config_collector_run_times
        WHERE LOWER(collector_name) = LOWER($2)
        AND   (server_id = $1 OR server_id IS NULL)
        """;

    /// <summary>The frequency rows of the collector $2 for the servers $1, and the fleet's.</summary>
    private const string FleetScheduleSql = """
        SELECT server_id, frequency_minutes
        FROM config.config_collector_schedules
        WHERE LOWER(collector_name) = LOWER($2)
        AND   (server_id = ANY($1) OR server_id IS NULL)
        """;

    /// <summary>The run-time rows of the collector $2 for the servers $1, and the fleet's.</summary>
    private const string FleetRunTimeSql = """
        SELECT server_id, run_at_minute
        FROM config.config_collector_run_times
        WHERE LOWER(collector_name) = LOWER($2)
        AND   (server_id = ANY($1) OR server_id IS NULL)
        """;

    /// <summary>The newest partly read run of $1 server_id, $2 collector in the range $3 to $4, or in the first good run after it, which
    /// read the range's last minutes. $5 is how far back that run reads at most.</summary>
    private const string PartReadSql = $$"""
        SELECT MAX(collection_time)
        FROM collect.collection_log
        WHERE server_id = $1
        AND   collector_name = $2
        AND   collection_time > $3
        AND   collection_time <= COALESCE((
            SELECT later.collection_time
            FROM (
                SELECT collection_time
                FROM collect.collection_log
                WHERE server_id = $1
                AND   collector_name = $2
                AND   collection_time > $4
                AND   collection_time <= $4 + $5
                AND   {{CollectorWatchRules.GoodRunPredicateSql}}
                ORDER BY collection_time
                LIMIT 1
            ) AS later), $4)
        AND   {{CollectorWatchRules.PartReadRunPredicateSql}}
        """;

    /// <summary>The newest run of $1 server_id, $2 collector that left events unread, null when a good run after it, or after the end $4, has
    /// read them (#14164). It looks back a day before the start $3, as <see cref="PriorRunSql"/> does.</summary>
    private const string BehindSql = $$"""
        SELECT MAX(behind.collection_time)
        FROM collect.collection_log AS behind
        WHERE behind.server_id = $1
        AND   behind.collector_name = $2
        AND   behind.collection_time > $3 - INTERVAL '1 day'
        AND   {{CollectorWatchRules.BehindRunPredicateSql}}
        AND   NOT EXISTS (
            SELECT 1
            FROM collect.collection_log
            WHERE server_id = $1
            AND   collector_name = $2
            AND   collection_time > $3 - INTERVAL '1 day'
            AND   collection_time >= LEAST(behind.collection_time, $4)
            AND   {{CollectorWatchRules.GoodRunPredicateSql}}
            AND   NOT {{CollectorWatchRules.BehindRunPredicateSql}}
        )
        """;

    /// <summary>The gaps between good runs that are longer than $5, how far back a run reads, and whose unread part touches the range $3 to $4 (#13524):
    /// $1 server_id, $2 collector. No start means that the log, which is kept from $6 on, has no good run for longer than $5, while an event is stored from before it.</summary>
    private static string LostSql(string eventsTable) => $$"""
        WITH good AS (
            (SELECT collection_time AS t
             FROM collect.collection_log
             WHERE server_id = $1
             AND   collector_name = $2
             AND   collection_time <= $3
             AND   {{CollectorWatchRules.GoodRunPredicateSql}}
             ORDER BY collection_time DESC
             LIMIT 1)
            UNION ALL
            SELECT collection_time
            FROM collect.collection_log
            WHERE server_id = $1
            AND   collector_name = $2
            AND   collection_time > $3
            AND   collection_time <= $4
            AND   {{CollectorWatchRules.GoodRunPredicateSql}}
            UNION ALL
            (SELECT collection_time
             FROM collect.collection_log
             WHERE server_id = $1
             AND   collector_name = $2
             AND   collection_time > $4
             AND   {{CollectorWatchRules.GoodRunPredicateSql}}
             ORDER BY collection_time
             LIMIT 1)
        ), gaps AS (
            SELECT LAG(t) OVER (ORDER BY t) AS p, t
            FROM good
        )
        SELECT p, t - $5
        FROM gaps
        WHERE t - $5 > $3
        AND   ((p < $4 AND t - p > $5)
            OR (p IS NULL AND t - $5 > $6
                AND EXISTS (SELECT 1 FROM collect.{{eventsTable}} AS e WHERE e.server_id = $1 AND e.collection_time < $6)))
        ORDER BY t
        """;

    private sealed record Layer(int? ServerId, string CollectorName, int? FrequencyMinutes, int? RunAtMinute) : IScheduleFrequencyOverride;

    /// <summary>
    /// The verdict for one collector, or a failed read's <see cref="WatchVerdict.Unknown"/>: this never throws except on the
    /// caller's cancel. For two collectors combine two calls with <see cref="WatchVerdict.Either"/> or <see cref="WatchVerdict.Both"/>.
    /// </summary>
    /// <param name="serverId">The server, or null to find it by <paramref name="serverName"/>.</param>
    /// <param name="formatTime">Writes a UTC instant in the screen's display time zone. Null: UTC, as the MCP texts do.</param>
    /// <param name="overRows">True for a banner above rows, which must not say nothing was found.</param>
    /// <param name="onFailure">Told of a failed read, for the caller's log.</param>
    /// <param name="heldElsewhere">True when a rollup, which keeps rows the raw table lost, was read: the runs alone decide.</param>
    /// <param name="spokenName">The collector's name in the sentences (#13313). Null: <paramref name="collectorName"/>.</param>
    public static async Task<WatchVerdict> JudgeAsync(
        NpgsqlDataSource postgres, int? serverId, string? serverName, string collectorName, DateTime startUtc, DateTime endUtc,
        Func<DateTime, string>? formatTime = null, bool overRows = false, Action<Exception>? onFailure = null,
        bool heldElsewhere = false, string? spokenName = null, CancellationToken cancellationToken = default)
    {
        try
        {
            var range = await ReadAsync(postgres, serverId, serverName, collectorName, startUtc, endUtc, cancellationToken);
            if (spokenName is not null && range is not null)
            {
                range = range with { CollectorName = spokenName };
            }

            if (heldElsewhere && range is not null)
            {
                range = range with { HeldFromUtc = range.StartUtc };
            }

            return range?.Judge(formatTime, overRows) ?? WatchVerdict.Unknown;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            onFailure?.Invoke(ex);
            return WatchVerdict.Unknown;
        }
    }

    /// <summary>What rows of a cloud events collector do not show: the times of the range that no run can read any more (#13524), then a run that covers the range
    /// and left a part unread (#13386). Null when neither is so.
    /// A failed read is null too: the rows stand. An empty answer has it in its <see cref="JudgeAsync"/> verdict.</summary>
    public static async Task<string?> PartReadNoteAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime startUtc, DateTime endUtc,
        Func<DateTime, string>? formatTime = null, Action<Exception>? onFailure = null, CancellationToken cancellationToken = default)
    {
        try
        {
            var time = formatTime ?? WatchedRange.DefaultTime;
            var lost = WatchedRange.LostSentence(await LostAsync(postgres, serverId, collectorName, startUtc, endUtc, cancellationToken), time);
            var part = await PartReadAtAsync(postgres, serverId, collectorName, startUtc, endUtc, cancellationToken) is { } at
                ? WatchedRange.PartReadSentence(time(at))
                : null;
            return lost is null ? part : part is null ? lost : $"{lost} {part}";
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            onFailure?.Invoke(ex);
            return null;
        }
    }

    /// <summary>The newest run of a collector in a range that did not read well. <see cref="AnyGood"/> is about the range, <see cref="GoodAfter"/> about any
    /// time after this run.</summary>
    public sealed record FailedRun(string Status, string? StoredMessage, DateTime AtUtc, bool AnyGood, bool GoodAfter)
    {
        /// <summary>Why a run that did not look read nothing, else null.</summary>
        public string? NotLooked => CollectorHealthClassifier.DidNotLookReason(StoredMessage);

        /// <summary>The stored sentence that says what to grant or set, or null for an error, whose text is not shown.</summary>
        public string? Reason => NotLooked
            ?? (Status == CollectorRuntimePrecondition.DegradedStatus && !string.IsNullOrWhiteSpace(StoredMessage) ? StoredMessage : null);

        /// <summary>Whether later reads cover the whole range, so the failure left nothing out.</summary>
        public bool MadeUpFor(WatchVerdict verdict) => verdict.IsAllClear && GoodAfter;
    }

    private const string NewestFailedRunSql = $$"""
        SELECT status, error_message, collection_time, any_good,
               EXISTS (
                   SELECT 1
                   FROM collect.collection_log
                   WHERE server_id = $1 AND collector_name = $2 AND collection_time > runs.collection_time AND {{CollectorWatchRules.GoodRunPredicateSql}}
               )
        FROM (
            SELECT status, error_message, collection_time, log_id, {{CollectorWatchRules.GoodRunPredicateSql}} AS good,
                   bool_or({{CollectorWatchRules.GoodRunPredicateSql}}) OVER () AS any_good
            FROM collect.collection_log
            WHERE server_id = $1 AND collector_name = $2 AND collection_time > $3 AND collection_time <= $4
        ) AS runs
        WHERE NOT good
        ORDER BY collection_time DESC, log_id DESC
        LIMIT 1
        """;

    /// <summary>The newest failed run in the range, or null when none failed.</summary>
    public static async Task<FailedRun?> NewestFailedRunAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = Command(postgres, NewestFailedRunSql);
        AddServerAndCollector(command, serverId, collectorName);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? new FailedRun(
                reader.IsDBNull(0) ? string.Empty : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1),
                DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc), !reader.IsDBNull(3) && reader.GetBoolean(3), reader.GetBoolean(4))
            : null;
    }

    /// <summary>A run that is over: how it ended and when it started.</summary>
    public sealed record NewestRun(string Status, string? StoredMessage, DateTime StartedUtc);

    /// <summary>$1 server_id, $2 collector, $3 start, $4 end. A log row carries the time its run ended.</summary>
    private const string NewestRunSql = """
        SELECT status, error_message, collection_time - COALESCE(duration_ms, 0) * INTERVAL '1 millisecond'
        FROM collect.collection_log
        WHERE server_id = $1 AND collector_name = $2 AND collection_time > $3 AND collection_time <= $4
        ORDER BY collection_time DESC, log_id DESC
        LIMIT 1
        """;

    /// <summary>The newest run in the range, whatever its status, or null when there is none.</summary>
    public static async Task<NewestRun?> NewestRunAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = Command(postgres, NewestRunSql);
        AddServerAndCollector(command, serverId, collectorName);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? new NewestRun(
                reader.IsDBNull(0) ? string.Empty : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1),
                DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc))
            : null;
    }

    /// <summary>$1 server_id, $2 collectors. The newest good run of each. One descent of <c>idx_collection_log_watermark</c> for each collector.</summary>
    private const string CompleteToSql = $$"""
        SELECT c.name, newest.collection_time
        FROM unnest($2::text[]) AS c(name)
        CROSS JOIN LATERAL (
            SELECT collection_time
            FROM collect.collection_log
            WHERE server_id = $1
            AND   collector_name = c.name
            AND   {{CollectorWatchRules.GoodRunPredicateSql}}
            ORDER BY collection_time DESC
            LIMIT 1
        ) AS newest
        """;

    /// <summary>
    /// The time up to which an answer from <paramref name="collectorNames"/> is complete (#14517), by
    /// <see cref="CollectorWatchRules.CompleteTo"/>. Null when no collector has a good run in the log.
    /// </summary>
    public static async Task<DateTime?> CompleteToAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<string> collectorNames, DateTime? windowStartUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(collectorNames);
        await using var command = Command(postgres, CompleteToSql);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = System.Linq.Enumerable.ToArray(collectorNames) });
        var runs = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            runs[reader.GetString(0)] = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
        }

        return CollectorWatchRules.CompleteTo(runs, windowStartUtc);
    }

    private static async Task<DateTime?> PartReadAtAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        var isAgentActivity = string.Equals(collectorName, AgentActivityCollector.Instance.Name, StringComparison.OrdinalIgnoreCase);
        TimeSpan? reach = CloudEventsFirstLook.Serves(collectorName) ? CollectorWatchRules.MaxCatchup(collectorName, azureSqlDatabase: false) : null;
        if (!isAgentActivity && reach is null)
        {
            return null;
        }

        await using var command = Command(postgres, isAgentActivity ? BehindSql : PartReadSql);
        AddServerAndCollector(command, serverId, collectorName);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        if (reach is { } back)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = back });
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? Utc(reader, 0) : null;
    }

    private static async Task<IReadOnlyList<LostSpan>?> LostAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        var now = DateTime.UtcNow;
        /* A run up to now reaches back over a range that starts within its look back, so nothing in it can be lost. */
        if (!CloudEventsFirstLook.Serves(collectorName) || CollectorWatchRules.MaxCatchup(collectorName, azureSqlDatabase: false) is not { } reach
            || startUtc + reach >= now || CollectorCatalog.Find(collectorName) is not { } schema)
        {
            return null;
        }

        await using var command = Command(postgres, LostSql(schema.TargetTable));
        AddServerAndCollector(command, serverId, collectorName);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = reach });
        AddTimestamp(command, now.AddDays(-DarlingRetentionHorizons.CollectionLogRetentionDays));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var lost = new List<LostSpan>();
        while (await reader.ReadAsync(cancellationToken))
        {
            lost.Add(new(Utc(reader, 0), Utc(reader, 1)!.Value));
        }

        return lost;
    }

    /// <summary>The facts behind <see cref="JudgeAsync"/>. Null for a server or a collector nobody knows.</summary>
    public static async Task<WatchedRange?> ReadAsync(
        NpgsqlDataSource postgres, int? serverId, string? serverName, string collectorName, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentException.ThrowIfNullOrEmpty(collectorName);

        var now = DateTime.UtcNow;
        var start = DateTime.SpecifyKind(startUtc, DateTimeKind.Utc);
        var end = WatchedRange.ClipEnd(DateTime.SpecifyKind(endUtc, DateTimeKind.Utc), now);

        int id;
        string name;
        DateTime? added;
        bool azureSqlDatabase;
        await using (var command = Command(postgres, ServerSql))
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)serverId ?? DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)serverName ?? DBNull.Value });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            (id, name, added) = (reader.GetInt32(0), reader.GetString(1), Utc(reader, 2));
            azureSqlDatabase = !reader.IsDBNull(3) && reader.GetInt32(3) == CollectorEngineCapability.AzureSqlDatabaseEngineEdition;
        }

        if (await EffectiveIntervalMinutesAsync(postgres, id, collectorName, cancellationToken) is not int interval)
        {
            return null;
        }

        var gap = WatchedRange.Gap(start, end, interval);
        var range = new WatchedRange(
            collectorName, start, end, interval, CollectorWatchRules.CatchesUp(collectorName),
            LogFromUtc: now.AddDays(-DarlingRetentionHorizons.CollectionLogRetentionDays), ServerAddedUtc: added,
            MaxCatchup: CollectorWatchRules.MaxCatchup(collectorName, azureSqlDatabase));

        await using (var command = Command(postgres, WatchSql))
        {
            AddServerAndCollector(command, id, collectorName);
            AddTimestamp(command, start);
            AddTimestamp(command, end);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (int)gap.TotalMinutes });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            range = range with
            {
                OkRuns = reader.GetInt64(0),
                OtherRuns = reader.GetInt64(1),
                LostRuns = reader.GetInt64(2),
                FirstOkUtc = Utc(reader, 3),
                LastOkUtc = Utc(reader, 4),
                NextOkUtc = Utc(reader, 5),
                RowsStored = reader.IsDBNull(6) ? null : reader.GetInt64(6),
                HoleCount = reader.GetInt64(7),
                HoleFromUtc = Utc(reader, 8),
                HoleToUtc = Utc(reader, 9),
                TypicalMinutes = reader.IsDBNull(10) ? null : reader.GetDouble(10),
                LastOtherStatus = reader.IsDBNull(11) ? null : reader.GetString(11),
                LastOtherUtc = Utc(reader, 12),
                FirstOkFresh = reader.GetBoolean(13),
                NextOkFresh = reader.GetBoolean(14),
                FreshHoleCount = reader.GetInt64(15),
                FreshHoleFromUtc = Utc(reader, 16),
                FreshHoleToUtc = Utc(reader, 17),
                RefusedRowsStored = reader.GetInt64(18),
                HoleTotal = reader.GetTimeSpan(19),
                FreshHoleTotal = reader.GetTimeSpan(20),
            };
        }

        if (range.LaterRunUntil(now) is { } until)
        {
            await using var command = Command(postgres, LaterRunSql);
            AddServerAndCollector(command, id, collectorName);
            AddTimestamp(command, end);
            AddTimestamp(command, until);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken) && !reader.GetBoolean(2))
            {
                range = range with { NextOkUtc = Utc(reader, 0), NextOkFresh = reader.GetBoolean(1) };
            }
        }

        if (range.NeedsPriorRun)
        {
            await using var command = Command(postgres, PriorRunSql);
            AddServerAndCollector(command, id, collectorName);
            AddTimestamp(command, start);
            AddTimestamp(command, range.FirstCatchUpUtc!.Value);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken) && !reader.GetBoolean(1))
            {
                range = range with { PriorOkUtc = Utc(reader, 0) };
            }
        }

        /* The first good run of a cloud events collector asked its provider for a time before itself (#13314). A first run at the log's own
           edge need not be the first one there was, so it says nothing. */
        DateTime? firstRun = null;
        if (range.CanBeBeforeFirstRun && CloudEventsFirstLook.Serves(collectorName)
            && await CloudEventsFirstLook.ReadAsync(postgres, id, collectorName, isAws: null, StorageCommandDeadlines.McpReadSeconds, cancellationToken) is { } look
            && look.AtUtc > start && look.ReachedUtc < end
            && (look.AtUtc > range.LogFromUtc + gap || added > range.LogFromUtc - gap))
        {
            firstRun = look.AtUtc;
            range = range with { FirstLookUtc = look.ReachedUtc };
        }

        /* Runs that stored nothing have no rows to lose, so the floor is asked only when it can change the verdict. */
        if (range.CanHaveLostRows || (firstRun is not null && range.OkRuns == 0))
        {
            /* A run that caught up on the start covers it from the run before, and with no run in the range it lies after the end (#12948). */
            var heldTo = firstRun > end ? firstRun.Value + gap : range.LastOkUtc is null && range.NextOkUtc is { } next ? next : end;
            var heldFrom = range.PriorOkUtc is { } prior && prior < start - gap ? prior : start - gap;
            range = range with { HeldFromUtc = await HeldFromAsync(postgres, id, name, collectorName, heldFrom, start, heldTo, range.RowsStored > 0 || range.RefusedRowsStored > 0, cancellationToken) };

            /* What that run read is stored at its own time. While that is held, so is all it reached. */
            if (range.HeldFromUtc <= firstRun + gap)
            {
                range = range with { HeldFromUtc = start };
            }
        }

        return range with
        {
            PartReadUtc = await PartReadAtAsync(postgres, id, collectorName, start, end, cancellationToken),
            Lost = await LostAsync(postgres, id, collectorName, start, end, cancellationToken),
        };
    }

    /// <summary>Where the collector's rows start, asked from <paramref name="from"/>, before the range, so a daily collector's last rows count. A table
    /// the floor cannot probe answers the start: nothing shows its rows are gone. A table with no purge schedule has only its oldest row
    /// for an edge, so when <paramref name="runsStoredRows"/> and no row is left in the range, the rows are gone (null).</summary>
    private static async Task<DateTime?> HeldFromAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string collectorName, DateTime from, DateTime start, DateTime end, bool runsStoredRows,
        CancellationToken cancellationToken)
    {
        if (CollectorCatalog.Find(collectorName) is not { } schema
            || !DataWindowFloor.Source.TryForCollectorTable(schema.TargetTable, out var source))
        {
            return start;
        }

        if (runsStoredRows && source.RetentionDefaultDays is null)
        {
            await using var command = Command(postgres,
                $"SELECT EXISTS (SELECT 1 FROM {PgSchemaGenerator.CollectSchema}.{source.Relation} AS f WHERE f.server_id = $1 AND f.{source.TimeColumn} >= $2 AND f.{source.TimeColumn} <= $3)");
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            AddTimestamp(command, from);
            AddTimestamp(command, end);
            if (await command.ExecuteScalarAsync(cancellationToken) is false)
            {
                return null;
            }
        }

        var held = await DataWindowFloor.GetAsync(
            postgres, [source], [serverName], from, end, StorageCommandDeadlines.McpReadSeconds, cancellationToken);
        return held is { } at ? DateTime.SpecifyKind(at, DateTimeKind.Utc) : null;
    }

    /// <summary>Whether the schedule has the collector on for this server: its own row, the fleet's, then the default (#13245).</summary>
    public static async Task<bool> IsSwitchedOnAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = Command(postgres, EnabledSql);
        AddServerAndCollector(command, serverId, collectorName);
        return await command.ExecuteScalarAsync(cancellationToken) as bool?
            ?? (!CollectorScheduleDefaults.All.TryGetValue(collectorName, out var schedule) || schedule.DefaultEnabled);
    }

    /// <summary>The minutes between two runs on this server: its own row, the fleet's, then the default. Null for a collector nobody knows.</summary>
    internal static async Task<int?> EffectiveIntervalMinutesAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, CancellationToken cancellationToken) =>
        CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes(
            collectorName, serverId, await ReadLayersAsync(postgres, serverId, collectorName, cancellationToken));

    /// <summary>
    /// The minutes between two runs of one collector on each of <paramref name="serverIds"/>, from one read of each schedule table for all of
    /// them (#13441): the server's own row, the fleet's, then the default.
    /// </summary>
    internal static async Task<Dictionary<int, int?>> EffectiveIntervalMinutesByServerAsync(
        NpgsqlConnection connection, IReadOnlyCollection<int> serverIds, string collectorName, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        async Task<List<(int? ServerId, int? Value)>> ReadAsync(string sql)
        {
            await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = commandTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = new List<int>(serverIds) });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = collectorName });
            return await ReadPairsAsync(command, cancellationToken);
        }

        var frequencies = await ReadAsync(FleetScheduleSql);
        List<(int? ServerId, int? Value)> runTimes;
        try
        {
            runTimes = await ReadAsync(FleetRunTimeSql);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InsufficientPrivilege)
        {
            /* A store the service has not migrated yet has no run times. */
            runTimes = [];
        }

        var intervals = new Dictionary<int, int?>();
        foreach (var serverId in serverIds)
        {
            intervals[serverId] = CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes(
                collectorName, serverId, LayersOf(serverId, collectorName, frequencies, runTimes));
        }

        return intervals;
    }

    private static async Task<List<Layer>> ReadLayersAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, CancellationToken cancellationToken)
    {
        var frequencies = await ReadPairsAsync(postgres, ScheduleSql, serverId, collectorName, cancellationToken);
        List<(int? ServerId, int? Value)> runTimes;
        try
        {
            runTimes = await ReadPairsAsync(postgres, RunTimeSql, serverId, collectorName, cancellationToken);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InsufficientPrivilege)
        {
            /* A store the service has not migrated yet has no run times. */
            runTimes = [];
        }

        return LayersOf(serverId, collectorName, frequencies, runTimes);
    }

    private static List<Layer> LayersOf(
        int serverId, string collectorName, List<(int? ServerId, int? Value)> frequencies, List<(int? ServerId, int? Value)> runTimes)
    {
        var layers = new List<Layer>();
        foreach (var scope in new int?[] { null, serverId })
        {
            layers.Add(new Layer(
                scope, collectorName,
                frequencies.Find(f => f.ServerId == scope).Value,
                runTimes.Find(r => r.ServerId == scope).Value));
        }

        return layers;
    }

    private static async Task<List<(int? ServerId, int? Value)>> ReadPairsAsync(
        NpgsqlDataSource postgres, string sql, int serverId, string collectorName, CancellationToken cancellationToken)
    {
        await using var command = Command(postgres, sql);
        AddServerAndCollector(command, serverId, collectorName);
        return await ReadPairsAsync(command, cancellationToken);
    }

    private static async Task<List<(int? ServerId, int? Value)>> ReadPairsAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var rows = new List<(int?, int?)>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add((
                reader.IsDBNull(0) ? null : Convert.ToInt32(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture),
                reader.IsDBNull(1) ? null : Convert.ToInt32(reader.GetValue(1), System.Globalization.CultureInfo.InvariantCulture)));
        }

        return rows;
    }

    private static NpgsqlCommand Command(NpgsqlDataSource postgres, string sql)
    {
        var command = postgres.CreateCommand(sql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        return command;
    }

    private static void AddServerAndCollector(NpgsqlCommand command, int serverId, string collectorName)
    {
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = collectorName });
    }

    private static void AddTimestamp(NpgsqlCommand command, DateTime utc) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(utc, DateTimeKind.Unspecified) });

    private static DateTime? Utc(NpgsqlDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : DateTime.SpecifyKind(reader.GetDateTime(ordinal), DateTimeKind.Utc);
}
