/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #4938: what a collector with a run time shows. <see cref="RunAt"/> is 24-hour <c>HH:MM</c> on the monitored server's clock.
/// <see cref="NextRunUtc"/> is null when the collector is disabled. <see cref="SkippedDayNote"/> is set only when a day was
/// skipped (see <see cref="CollectorRunTimeReads.SkippedDayNoteFor"/>).
/// </summary>
public sealed record CollectorRunTimeReading(string RunAt, DateTime? NextRunUtc, string? SkippedDayNote = null)
{
    /// <summary>The next due time as the round-trip text every other stamp on the health payload uses, or null.</summary>
    public string? NextRunUtcText => NextRunUtc is DateTime next
        ? DateTime.SpecifyKind(next, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture)
        : null;
}

/// <summary>The three values of a collection-health row the run-time reading needs. <see cref="LastRunTime"/> is naive UTC.</summary>
public sealed record CollectorLastRunRow(string CollectorName, DateTime? LastRunTime, int FrequencyMinutes);

/// <summary>
/// #4938, #12805: which collectors on one server have a run time and when each is next due, resolved as the service does
/// (<see cref="CollectorScheduleResolver.ResolveSchedule"/>, <see cref="CollectorRunTime.NextDue"/>). The MCP tool, the web
/// page and the viewer all read through here.
/// <para>Nothing is memoized, so a just-set run time shows at once.</para>
/// </summary>
public static class CollectorRunTimeReads
{
    /// <summary>The shortest look back for a last run, the one the service's connect-time read applies to every collector.</summary>
    public static readonly TimeSpan LastRunLookback = TimeSpan.FromDays(2);

    /// <summary>A last run older than this counts as never run (#13428): the interval plus a day, as in Lite's <c>ScheduleManager.LastRunFloor</c>.</summary>
    public static TimeSpan LastRunLookbackFor(int intervalMinutes)
    {
        var lookback = TimeSpan.FromMinutes(intervalMinutes) + TimeSpan.FromDays(1);
        return lookback > LastRunLookback ? lookback : LastRunLookback;
    }

    /// <summary>
    /// The time of the newest row <paramref name="collectorName"/> stored for the server, within <paramref name="lookback"/> of
    /// <paramref name="untilUtc"/> (#13428). Asked only when the look back is longer than <c>collection_log</c> is kept, else null: a
    /// collector's own rows can be kept longer than the log. A run that stored no row leaves nothing here.
    /// </summary>
    public static async Task<DateTime?> ReadNewestCollectedRowAsync(
        NpgsqlConnection connection, int serverId, string collectorName, TimeSpan lookback, DateTime untilUtc, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        if (lookback <= TimeSpan.FromDays(DarlingRetentionHorizons.CollectionLogRetentionDays)
            || CollectorCatalog.Find(collectorName) is not { } definition)
        {
            return null;
        }

        /* The table and column names are the catalog's own, never input. */
        var time = definition.PrefixTimeColumnName;
        await using var command = new NpgsqlCommand(
            $"SELECT t.{time} FROM collect.{definition.TargetTable} AS t WHERE t.server_id = $1 AND t.{time} >= $2 AND t.{time} < $3 ORDER BY t.{time} DESC LIMIT 1",
            connection);
        command.CommandTimeout = commandTimeoutSeconds;
        AddServerId(command, serverId);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(untilUtc - lookback, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(untilUtc, DateTimeKind.Unspecified) });
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime newest ? DateTime.SpecifyKind(newest, DateTimeKind.Utc) : null;
    }

    /// <summary>The fleet row and this server's row, the only two layers <see cref="CollectorScheduleResolver.ResolveSchedule"/>
    /// reads for one server. $1 server_id. The table is small (one row per override), so this is one cheap read.</summary>
    public const string ScheduleSql = """
        SELECT server_id, collector_name, frequency_minutes, retention_days, enabled
        FROM config.config_collector_schedules
        WHERE server_id = $1 OR server_id IS NULL
        """;

    /// <summary>The same two layers of the run times, from their own table (<c>config.config_collector_run_times</c>), which the
    /// service reads the same way (StoreConfigProvider.RunTimesSelectSql): a run time is not a column of the
    /// schedule rows, because the viewer's schedule Save deletes and re-inserts those. $1 server_id. Schema-qualified, so a 42P01
    /// from it can only mean this table is missing.</summary>
    public const string RunTimeSql = """
        SELECT server_id, collector_name, run_at_minute
        FROM config.config_collector_run_times
        WHERE server_id = $1 OR server_id IS NULL
        """;

    /// <summary>Every run time, fleet-wide and every server's, for a schedule read that is not scoped to one server (#11009).</summary>
    public const string AllRunTimeSql = """
        SELECT server_id, collector_name, run_at_minute
        FROM config.config_collector_run_times
        """;

    private static readonly IReadOnlyDictionary<string, CollectorRunTimeReading> s_none =
        new Dictionary<string, CollectorRunTimeReading>(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// The run time and next due time of every collector in <paramref name="rows"/> that has a run time on this server.
    /// The clock is read only when a run time exists. A store below V160 has no run-time table, so 42P01 answers none.
    /// <paramref name="onRunTimesDenied"/> is called when the role may not read that table (42501).
    /// </summary>
    public static async Task<IReadOnlyDictionary<string, CollectorRunTimeReading>> ReadAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<CollectorLastRunRow> rows, DateTime nowUtc,
        int commandTimeoutSeconds,
        Func<CancellationToken, Task<Func<DateTime, DateTime>>> readLocalToUtc, Action onRunTimesDenied,
        CancellationToken cancellationToken = default)
    {
        var overrides = new List<ScheduleOverride>();
        await using (var command = postgres.CreateCommand(ScheduleSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            AddServerId(command, serverId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                overrides.Add(new ScheduleOverride(
                    reader.IsDBNull(0) ? null : reader.GetInt32(0),
                    reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetInt32(2),
                    reader.IsDBNull(3) ? null : reader.GetInt32(3),
                    reader.IsDBNull(4) ? null : reader.GetBoolean(4)));
            }
        }

        var runTimes = await ReadRunTimesAsync(postgres, serverId, commandTimeoutSeconds, onRunTimesDenied, cancellationToken);
        var layered = CollectorScheduleResolver.MergeRunTimes(overrides, runTimes);

        if (!layered.Any(o => o.RunAtMinute is >= 0))
        {
            return s_none;
        }

        var localToUtc = await readLocalToUtc(cancellationToken);
        return Compute(serverId, layered, rows, localToUtc, nowUtc);
    }

    /// <summary>The fleet's and this server's run-time rows, or every server's when <paramref name="serverId"/> is null.</summary>
    public static Task<IReadOnlyList<RunTimeOverride>> ReadRunTimesAsync(
        NpgsqlDataSource postgres, int? serverId, int commandTimeoutSeconds, Action onDenied, CancellationToken cancellationToken) =>
        ReadRunTimesAsync(
            async () =>
            {
                var runTimes = new List<RunTimeOverride>();
                await using var command = postgres.CreateCommand(serverId is null ? AllRunTimeSql : RunTimeSql);
                command.CommandTimeout = commandTimeoutSeconds;
                if (serverId is int scopedServerId)
                {
                    AddServerId(command, scopedServerId);
                }

                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    runTimes.Add(new RunTimeOverride(
                        reader.IsDBNull(0) ? null : reader.GetInt32(0),
                        reader.GetString(1),
                        reader.GetInt16(2)));
                }

                return runTimes;
            },
            onDenied);

    /// <summary>A store below V160 (42P01) or a role that may not read the table (42501, <paramref name="onDenied"/>) answers
    /// an empty list. Any other failure propagates. Matches the state code, not the message text: lc_messages is not always
    /// English.</summary>
    public static async Task<IReadOnlyList<RunTimeOverride>> ReadRunTimesAsync(
        Func<Task<List<RunTimeOverride>>> read, Action onDenied)
    {
        try
        {
            return await read();
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            return Array.Empty<RunTimeOverride>();
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.InsufficientPrivilege)
        {
            onDenied();
            return Array.Empty<RunTimeOverride>();
        }
    }

    private static void AddServerId(NpgsqlCommand command, int serverId) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });

    /// <summary>
    /// Pure: the readings for the collectors that have a run time. <paramref name="localToUtc"/> is the server clock's conversion,
    /// or <see cref="CollectorRunTime.LocalIsUtc"/> while no clock is known.
    /// </summary>
    public static IReadOnlyDictionary<string, CollectorRunTimeReading> Compute(
        int serverId, IReadOnlyList<ScheduleOverride> overrides, IEnumerable<CollectorLastRunRow> rows,
        Func<DateTime, DateTime> localToUtc, DateTime nowUtc)
    {
        var result = new Dictionary<string, CollectorRunTimeReading>(StringComparer.OrdinalIgnoreCase);
        foreach (var row in rows)
        {
            var collector = row.CollectorName;
            if (!CollectorScheduleDefaults.All.ContainsKey(collector))
            {
                continue;
            }

            var schedule = CollectorScheduleResolver.ResolveSchedule(collector, serverId, overrides);
            if (schedule.RunAtMinute is not int minute)
            {
                continue;
            }

            DateTime? next = null;
            string? note = null;
            if (schedule.Enabled)
            {
                var interval = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(schedule.FrequencyMinutes);

                /* The service's floor: a last run older than it counts as never run. The health row's stamp is naive UTC. */
                DateTime? last = row.LastRunTime is DateTime stamp && stamp >= nowUtc - LastRunLookbackFor(interval)
                    ? DateTime.SpecifyKind(stamp, DateTimeKind.Utc)
                    : null;
                next = CollectorRunTime.NextDue(nowUtc, last, minute, interval, serverId, localToUtc);
                note = SkippedDayNoteFor(row, interval, next.Value, nowUtc);
            }

            result[collector] = new CollectorRunTimeReading(CollectorRunTime.Format(minute), next, note);
        }

        return result;
    }

    /// <summary>
    /// #4938: a run time skips a day that could not start inside its 60-minute grace and never replays it, so the collector
    /// can cross its stale line before the next slot. The note says why and when the next run is.
    /// <para>Needs a last run (any status) older than the stale line and than one interval plus grace plus an hour (DST),
    /// and a next run ahead. Never a band input.</para>
    /// </summary>
    public static string? SkippedDayNoteFor(CollectorLastRunRow row, int intervalMinutes, DateTime nextRunUtc, DateTime nowUtc)
    {
        if (row.LastRunTime is not DateTime lastRun || nextRunUtc <= nowUtc)
        {
            return null;
        }

        var hoursSinceLastRun = (nowUtc - DateTime.SpecifyKind(lastRun, DateTimeKind.Utc)).TotalHours;
        var staleLineHours = CollectorHealthClassifier.StaleThresholdHours(row.FrequencyMinutes);
        var longestOnTimeGapHours = (intervalMinutes + CollectorRunTime.GraceMinutes + 60) / 60.0;
        if (hoursSinceLastRun <= staleLineHours || hoursSinceLastRun <= longestOnTimeGapHours)
        {
            return null;
        }

        return string.Create(CultureInfo.InvariantCulture,
            $"Skipped day: no run for {hoursSinceLastRun:0.#} hours, past this collector's {staleLineHours:0.#}-hour stale line, and its next run is not due until {nextRunUtc:u}. With a run time, a day that could not start within {CollectorRunTime.GraceMinutes} minutes of its slot is skipped, not replayed.");
    }
}
