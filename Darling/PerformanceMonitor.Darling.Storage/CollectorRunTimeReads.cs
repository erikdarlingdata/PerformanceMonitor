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
/// #13585: an enabled collector with a run time and no run in the health window. Times are naive UTC and null when the log holds
/// none. It is no health row: a surface lists it and counts it nowhere.
/// </summary>
public sealed record CollectorNoRunRow(
    string CollectorName, int IntervalMinutes, DateTime? LastRunTime, DateTime? LastSuccessTime, CollectorRunTimeReading RunTime)
{
    /// <summary>The status word, the one Lite shows.</summary>
    public string Status => CollectorDetailNote.NoRunStatus(LastRunTime.HasValue);

    /// <summary>The sentence, the one Lite shows.</summary>
    public string Message => CollectorDetailNote.NoRunMessage(LastRunTime.HasValue);
}

/// <summary>
/// #4938, #12805: which collectors on one server have a run time and when each is next due, resolved as the service does
/// (<see cref="CollectorScheduleResolver.ResolveSchedule"/>, <see cref="CollectorRunTime.NextDue"/>). The MCP tool, the web
/// page and the viewer all read through here.
/// <para>Nothing is memoized, so a just-set run time shows at once.</para>
/// </summary>
public static class CollectorRunTimeReads
{
    /// <summary>A last run older than this counts as never run, the floor the service's connect-time read applies.</summary>
    public static readonly TimeSpan LastRunLookback = TimeSpan.FromDays(2);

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

    /// <summary>
    /// #13585: the newest run (any status) and the newest success of each named collector, however old. $1 server_id,
    /// $2 collector names. Per name a descent of <c>idx_collection_log_watermark</c>, so only names without a health row are asked.
    /// </summary>
    public const string LastRunSql = """
        SELECT c.name,
               (SELECT l.collection_time
                FROM collection_log AS l
                WHERE l.server_id = $1
                AND   l.collector_name = c.name
                ORDER BY l.collection_time DESC
                LIMIT 1) AS last_run,
               (SELECT l.collection_time
                FROM collection_log AS l
                WHERE l.server_id = $1
                AND   l.collector_name = c.name
                AND   l.status IN ('SUCCESS', 'SKIPPED')
                ORDER BY l.collection_time DESC
                LIMIT 1) AS last_success
        FROM unnest($2::text[]) AS c(name)
        """;

    /// <summary>#13585: the newest start of the service, when it last read the last runs its schedule goes by.</summary>
    public const string ServiceStartSql = "SELECT max(process_started_at) FROM collect.service_starts";

    /// <summary>#13585: whether the server is collected, then the engine facts of <see cref="FleetEngineGatedCollectors.Sql"/>. $1 server_id.</summary>
    public const string NoRunServerSql = $"""
        SELECT s.is_enabled, s.sql_engine_edition, s.engine_kind, s.is_aws_rds, s.is_aws_rds_web_or_express, s.sql_major_version, s.postgres_major_version, s.is_in_recovery,
               {CollectorAddresses.Columns}
        FROM servers AS s
        LEFT JOIN config_monitored_servers AS m ON m.server_id = s.server_id
        WHERE s.server_id = $1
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
        TimeSpan lastRunLookback, int commandTimeoutSeconds,
        Func<CancellationToken, Task<Func<DateTime, DateTime>>> readLocalToUtc, Action onRunTimesDenied,
        CancellationToken cancellationToken = default) =>
        (await ReadWithNoRunAsync(
            postgres, serverId, rows, nowUtc, lastRunLookback, commandTimeoutSeconds, readLocalToUtc, onRunTimesDenied,
            listNoRun: false, cancellationToken)).Readings;

    /// <summary>
    /// #13585: <see cref="ReadAsync"/>, plus a row for each enabled collector with a run time that <paramref name="rows"/> does not
    /// hold, by name. A disabled server lists none, and a collector the server's engine does not run is left out.
    /// </summary>
    public static Task<(IReadOnlyDictionary<string, CollectorRunTimeReading> Readings, IReadOnlyList<CollectorNoRunRow> NoRun)> ReadWithNoRunAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<CollectorLastRunRow> rows, DateTime nowUtc,
        TimeSpan lastRunLookback, int commandTimeoutSeconds,
        Func<CancellationToken, Task<Func<DateTime, DateTime>>> readLocalToUtc, Action onRunTimesDenied,
        CancellationToken cancellationToken = default) =>
        ReadWithNoRunAsync(
            postgres, serverId, rows, nowUtc, lastRunLookback, commandTimeoutSeconds, readLocalToUtc, onRunTimesDenied,
            listNoRun: true, cancellationToken);

    private static async Task<(IReadOnlyDictionary<string, CollectorRunTimeReading> Readings, IReadOnlyList<CollectorNoRunRow> NoRun)> ReadWithNoRunAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<CollectorLastRunRow> rows, DateTime nowUtc,
        TimeSpan lastRunLookback, int commandTimeoutSeconds,
        Func<CancellationToken, Task<Func<DateTime, DateTime>>> readLocalToUtc, Action onRunTimesDenied,
        bool listNoRun, CancellationToken cancellationToken)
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
            return (s_none, []);
        }

        var timed = CollectorScheduleDefaults.All.Keys
            .Select(name => (Name: name, Schedule: CollectorScheduleResolver.ResolveSchedule(name, serverId, layered)))
            .Where(c => c.Schedule.Enabled && c.Schedule.RunAtMinute is not null)
            .ToDictionary(
                c => c.Name, c => CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(c.Schedule.FrequencyMinutes),
                StringComparer.OrdinalIgnoreCase);

        var listed = rows.Select(r => r.CollectorName).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var missing = listNoRun ? timed.Keys.Where(n => !listed.Contains(n)).Order(StringComparer.Ordinal).ToList() : [];
        var lastRuns = missing.Count == 0
            ? []
            : await ReadLastRunsAsync(
                postgres, serverId, await WithoutGatedAsync(postgres, serverId, missing, commandTimeoutSeconds, cancellationToken),
                commandTimeoutSeconds, cancellationToken);

        /* A run newer than the health rows is inside the window: the next read of those rows lists it. */
        var windowStart = nowUtc.AddDays(-CollectionHealthWindow.Days);
        lastRuns.RemoveAll(r => r.LastRun >= windowStart);

        /* A daily collector's last run is inside the lookback or overdue, so only a longer interval needs the start. */
        var asked = rows.Concat(lastRuns.Select(r => new CollectorLastRunRow(r.Name, r.LastRun, timed[r.Name]))).ToList();
        var serviceStart = asked.Any(r => timed.TryGetValue(r.CollectorName, out var minutes) && TimeSpan.FromMinutes(minutes) > lastRunLookback)
            ? await ReadServiceStartAsync(postgres, commandTimeoutSeconds, cancellationToken)
            : null;

        var localToUtc = await readLocalToUtc(cancellationToken);
        var readings = Compute(serverId, layered, asked, localToUtc, nowUtc, lastRunLookback, serviceStart);
        return (readings, lastRuns
            .Select(r => new CollectorNoRunRow(r.Name, timed[r.Name], r.LastRun, r.LastSuccess, readings[r.Name]))
            .ToList());
    }

    /// <summary>The names this server collects: none on a disabled server or one never connected to, else those its engine, addresses, extensions and Always On state do not shut out.</summary>
    private static async Task<List<string>> WithoutGatedAsync(
        NpgsqlDataSource postgres, int serverId, List<string> names, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        int edition, major, postgresMajor;
        string? kind;
        AwsRdsKind rds;
        bool? inRecovery;
        CollectorAddresses addresses;
        await using (var command = postgres.CreateCommand(NoRunServerSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            AddServerId(command, serverId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken) || !reader.GetBoolean(0))
            {
                return [];
            }

            edition = reader.IsDBNull(1) ? CollectorEngineCapability.UnknownEngineEdition : reader.GetInt32(1);
            kind = reader.IsDBNull(2) ? null : reader.GetString(2);
            rds = CollectorEngineCapability.AwsRdsKindOf(!reader.IsDBNull(3) && reader.GetBoolean(3), !reader.IsDBNull(4) && reader.GetBoolean(4));
            major = reader.IsDBNull(5) ? 0 : reader.GetInt32(5);
            postgresMajor = reader.IsDBNull(6) ? 0 : reader.GetInt32(6);
            inRecovery = reader.IsDBNull(7) ? null : reader.GetBoolean(7);
            addresses = CollectorAddresses.Read(reader, 8);
        }

        /* No connect has said which engine this is, so no collector can be called due here. */
        if (MonitoredEngineKind.EngineOf(kind) is null)
        {
            return [];
        }

        var notOffered = MonitoredEngineKind.IsAurora(kind)
            ? (await ExtensionsNotOffered.ReadAsync(postgres, serverId, commandTimeoutSeconds, cancellationToken)).GetValueOrDefault(serverId)
            : null;
        var gated = FleetEngineGatedCollectors.For(edition, kind, rds, notOffered, major, postgresMajor, inRecovery, addresses);
        var running = names
            .Where(n => !gated.Contains(n)
                && GooglePostgresCloudGap.Message(string.Empty, kind, n) is null
                && CollectorEngineCapability.RdsEndpointGapMessage(string.Empty, kind, n, ranRecently: false) is null)
            .ToList();

        if (running.Any(CollectorHealthClassifier.IsAlwaysOnCollector)
            && (await FleetAlwaysOnOff.ReadAsync(postgres, commandTimeoutSeconds, cancellationToken)).Contains(serverId))
        {
            running.RemoveAll(CollectorHealthClassifier.IsAlwaysOnCollector);
        }

        return running;
    }

    private static async Task<List<(string Name, DateTime? LastRun, DateTime? LastSuccess)>> ReadLastRunsAsync(
        NpgsqlDataSource postgres, int serverId, List<string> names, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var lastRuns = new List<(string, DateTime?, DateTime?)>();
        if (names.Count == 0)
        {
            return lastRuns;
        }

        await using var command = postgres.CreateCommand(LastRunSql);
        command.CommandTimeout = commandTimeoutSeconds;
        AddServerId(command, serverId);
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = names.ToArray() });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            lastRuns.Add((reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetDateTime(1), reader.IsDBNull(2) ? null : reader.GetDateTime(2)));
        }

        return lastRuns;
    }

    /// <summary>The newest service start, naive UTC. Null when none is recorded, the table is missing (42P01) or the role may not read it (42501).</summary>
    private static async Task<DateTime?> ReadServiceStartAsync(NpgsqlDataSource postgres, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand(ServiceStartSql);
            command.CommandTimeout = commandTimeoutSeconds;
            return await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InsufficientPrivilege)
        {
            return null;
        }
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
    /// or <see cref="CollectorRunTime.LocalIsUtc"/> while no clock is known. <paramref name="serviceStartUtc"/> is the service's
    /// newest start, or null when it is not known.
    /// </summary>
    public static IReadOnlyDictionary<string, CollectorRunTimeReading> Compute(
        int serverId, IReadOnlyList<ScheduleOverride> overrides, IEnumerable<CollectorLastRunRow> rows,
        Func<DateTime, DateTime> localToUtc, DateTime nowUtc, TimeSpan lastRunLookback, DateTime? serviceStartUtc = null)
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

                /* The service applies the floor when it starts and then holds the run, so an interval that is still running
                   counts from a run the newest start could see. Past the interval the slot was missed. The stamp is naive UTC. */
                DateTime? last = row.LastRunTime is DateTime stamp
                    && (stamp >= nowUtc - lastRunLookback
                        || (serviceStartUtc is DateTime start && stamp >= start - lastRunLookback && nowUtc <= stamp.AddMinutes(interval)))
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
