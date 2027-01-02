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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Reports;

/// <summary>
/// Builds the Daily Health Report (#7041) for the 24 hours ending at an instant, from stored rows only. Nothing connects to a
/// monitored server. Title, time zone and low-disk bars come from the alert settings row on every build, so the scheduler and
/// <c>get_daily_health_report</c> agree.
/// <para><b>Point-in-time read.</b> Fleet cards read collection and protection state as of the build, so for an earlier day the
/// band, alert, job and disk sections are that day's and the collection and protection sections are today's.</para>
/// </summary>
internal sealed class DailyHealthReportBuilder : IDailyHealthReportSource
{
    /// <summary>The metric name the report's own delivery is logged under, kept out of the count of alerts fired.</summary>
    internal const string DeliveryMetricName = "Daily Health Report";

    private readonly NpgsqlDataSource _postgres;
    private readonly Func<CancellationToken, Task<List<int>>> _readEnabledServerIds;
    private readonly ILogger? _logger;

    public DailyHealthReportBuilder(NpgsqlDataSource postgres, ILogger? logger = null)
        : this(postgres, enabledServerIds: null, logger)
    {
    }

    /// <summary>A test passes its own enabled-server-ids read to stand for a server enabled after that read; null reads the registry.</summary>
    internal DailyHealthReportBuilder(NpgsqlDataSource postgres, Func<CancellationToken, Task<List<int>>>? enabledServerIds, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _readEnabledServerIds = enabledServerIds ?? ReadEnabledServerIdsAsync;
        _logger = logger;
    }

    public async Task<DailyHealthReportRendered> BuildAsync(DateTime periodEndUtc, CancellationToken ct)
    {
        var data = await BuildDataAsync(periodEndUtc, ct).ConfigureAwait(false);
        return Render(data);
    }

    internal static DailyHealthReportRendered Render(DailyHealthReportData data) =>
        new(DailyHealthReportRenderer.Subject(data), DailyHealthReportRenderer.Text(data), DailyHealthReportRenderer.Html(data), data.Servers.Count);

    public async Task<DailyHealthReportData> BuildDataAsync(DateTime periodEndUtc, CancellationToken ct)
    {
        var end = DateTime.SpecifyKind(periodEndUtc, DateTimeKind.Utc);
        var start = end.AddHours(-24);

        var config = await DarlingAlertReader.GetAlertConfigurationAsync(_postgres, ct).ConfigureAwait(false);
        var settings = config.Settings;
        var title = DailyHealthReportSettings.ResolveTitle(settings?.DailyReportTitle);
        var zone = DailyHealthReportSettings.ResolveZone(settings?.DailyReportTimeZone);
        var lowDiskPercent = settings?.LowDiskThresholdPercent ?? 10;
        var lowDiskGb = settings?.LowDiskThresholdGb ?? 5;

        /* #8570: the fleet cards, the alert counts, the failed jobs, the disk snapshot and the fixed drives are independent reads, so they run together,
           each its own command on its own pooled connection, and the build waits on the slowest rather than their sum. The failed-jobs
           read takes the enabled servers' ids from the registry rather than from the cards, so it need not wait for the fleet read; the
           cards are built for the same enabled servers, read a moment later, and each card looks up only its own server's jobs. All
           are awaited before any is used, so a failed read never leaves another running past the build. */
        var serverIds = await _readEnabledServerIds(ct).ConfigureAwait(false);
        var fleetRead = DarlingFleetReader.GetFleetOverviewAsync(
            _postgres, start, end, DateTime.UtcNow, worstCount: int.MaxValue, cancellationToken: ct);
        var alertsRead = ReadAlertCountsAsync(start, end, ct);
        var jobsRead = ReadFailedJobsAsync(start, end, serverIds, ct);
        var disksRead = ReadVolumesAsync(start, end, ct);
        var drivesRead = ReadFixedDrivesAsync(start, end, ct);
        await Task.WhenAll(fleetRead, alertsRead, jobsRead, disksRead, drivesRead).ConfigureAwait(false);
        var fleet = await fleetRead.ConfigureAwait(false);
        var alertsByServer = await alertsRead.ConfigureAwait(false);
        var jobsByServer = await jobsRead.ConfigureAwait(false);
        var disks = await disksRead.ConfigureAwait(false);
        AddFixedDrives(disks, await drivesRead.ConfigureAwait(false));

        /* A server enabled between the id read and the fleet read has a card that the jobs read did not include. Its jobs are read
           here, so every card's job section comes from a read that asked for its server. */
        var unreadServerIds = fleet.Cards.Select(c => c.ServerId).Except(serverIds).ToList();
        if (unreadServerIds.Count > 0)
        {
            foreach (var (serverId, jobs) in await ReadFailedJobsAsync(start, end, unreadServerIds, ct).ConfigureAwait(false))
            {
                jobsByServer[serverId] = jobs;
            }
        }

        /* #12056: the control-plane events are read for the PostgreSQL cards only, so they wait for the fleet read that says which those
           are. Stock PostgreSQL has no rows in the table, so its read is empty and its section is left out. */
        var instanceEvents = await ReadInstanceEventsAsync(
            fleet.Cards.Where(c => c.IsPostgres).Select(c => c.ServerId).ToList(), start, end, ct).ConfigureAwait(false);

        var localDate = DateOnly.FromDateTime(TimeZoneInfo.ConvertTimeFromUtc(end, zone));
        var capacity = await ReadCapacityAsync(fleet.Cards.Where(c => c.IsPostgres).Select(c => c.ServerId).ToList(), end, localDate, ct).ConfigureAwait(false);

        var servers = new List<DailyHealthServerReport>(fleet.Cards.Count);
        foreach (var card in fleet.Cards)
        {
            alertsByServer.TryGetValue(card.ServerId, out var alerts);
            jobsByServer.TryGetValue(card.ServerId, out var jobs);
            disks.TryGetValue(card.ServerId, out var volumes);
            var server = AssembleServer(card, alerts, jobs, volumes, lowDiskPercent, lowDiskGb);
            if (instanceEvents.TryGetValue(card.ServerId, out var events))
            {
                server = server with { InstanceEvents = events.Events, InstanceEventTotal = events.Total };
            }

            if (capacity.TryGetValue(card.ServerId, out var dated))
            {
                server = server with { Capacity = dated };
            }

            servers.Add(server);
        }

        servers = servers
            .OrderBy(s => s.BandRank)
            .ThenByDescending(s => s.AlertTotal)
            .ThenBy(s => s.Name, StringComparer.OrdinalIgnoreCase)
            .ToList();

        return new DailyHealthReportData(title, start, end, localDate, zone.Id, servers);
    }

    /// <summary>
    /// One server's section from what was read for it. The rules live here so a test can drive them without a store: a PostgreSQL
    /// target never gets the Agent job, database protection or disk sections (it has no such sources), and a server with nothing in
    /// any section is the one-line server.
    /// </summary>
    internal static DailyHealthServerReport AssembleServer(
        FleetServerCard card,
        IReadOnlyList<DailyHealthAlertCount>? alerts,
        IReadOnlyList<DailyHealthFailedJob>? failedJobs,
        List<VolumeFreeSpaceInfo>? volumes,
        double lowDiskPercent,
        double lowDiskGb)
    {
        ArgumentNullException.ThrowIfNull(card);

        var reasons = new List<string>();
        if (card.Band is not (FleetHealthBand.Healthy or FleetHealthBand.Offline))
        {
            /* #7561: the ranking's own reason, without its Protection clause: this report lists the overdue items in its Protection section below. */
            reasons.Add(DarlingFleetReader.BuildReason(card, includeProtection: false));
        }

        var problems = new List<string>();
        if (card.Band == FleetHealthBand.Offline || card.IsOnline == false)
        {
            problems.Add(card.LastCollectionTime is { } last
                ? "Offline, last collection " + last.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture) + " UTC"
                : "Offline, no collection recorded");
        }
        else if (card.CollectionStale)
        {
            problems.Add("Collection is stale");
        }

        if (card.FailedCollectorCount > 0)
        {
            problems.Add(card.FailedCollectorCount.ToString(CultureInfo.InvariantCulture)
                + (card.FailedCollectorCount == 1 ? " collector failing" : " collectors failing"));
        }

        if (card.RegressedCollectorCount > 0)
        {
            problems.Add(card.RegressedCollectorCount.ToString(CultureInfo.InvariantCulture)
                + (card.RegressedCollectorCount == 1 ? " collector regressed" : " collectors regressed"));
        }

        IReadOnlyList<DailyHealthFailedJob> jobs = Array.Empty<DailyHealthFailedJob>();
        IReadOnlyList<DailyHealthProtectionItem> protection = Array.Empty<DailyHealthProtectionItem>();
        IReadOnlyList<DailyHealthLowDisk> lowDisk = Array.Empty<DailyHealthLowDisk>();
        if (!card.IsPostgres)
        {
            if (failedJobs is not null) jobs = failedJobs;

            if (card.DatabaseProtectionOverdue is { Count: > 0 } overdue)
            {
                protection = overdue
                    .OrderBy(o => o.Kind, StringComparer.Ordinal).ThenBy(o => o.Database, StringComparer.OrdinalIgnoreCase)
                    .Select(o => new DailyHealthProtectionItem(o.Kind, o.Database, o.Text))
                    .ToList();
            }

            if (volumes is not null)
            {
                lowDisk = AlertContextBuilders.GetBreachedVolumes(volumes, lowDiskPercent, lowDiskGb)
                    .Select(v => v.SizeUnknown
                        ? new DailyHealthLowDisk(v.MountPoint, v.FreeGb, TotalGb: null, FreePercent: null)
                        : new DailyHealthLowDisk(v.MountPoint, v.FreeGb, v.TotalMb / 1024.0, v.FreePercent))
                    .ToList();
            }
        }

        return new DailyHealthServerReport(
            card.ServerId,
            string.IsNullOrWhiteSpace(card.DisplayName) ? card.ServerName : card.DisplayName,
            card.IsPostgres,
            card.Band.ToString(),
            reasons,
            alerts ?? Array.Empty<DailyHealthAlertCount>(),
            jobs,
            protection,
            lowDisk,
            problems);
    }

    /// <summary>
    /// Each server's volumes at its newest disk snapshot inside the period (the per-mount-point shape the Low Disk Space alert
    /// reads), so a day with no snapshot reports no disk section. The outer read repeats the period bounds (#8570): no row changes,
    /// but the planner can leave out every chunk wholly outside the period instead of hashing them all.
    /// </summary>
    internal const string PeriodVolumesSql = @"
WITH newest AS (
    SELECT server_id, MAX(collection_time) AS collection_time
    FROM database_size_stats
    WHERE collection_time >= $1
    AND   collection_time <= $2
    GROUP BY server_id
)
SELECT
    d.server_id,
    " + VolumeKey.Sql + @" AS volume_mount_point,
    MAX(d.volume_total_mb) AS volume_total_mb,
    MIN(d.volume_free_mb) AS volume_free_mb,
    MAX(d.collection_time) AS newest_collection_time
FROM database_size_stats AS d
JOIN newest AS n ON n.server_id = d.server_id AND n.collection_time = d.collection_time
WHERE d.collection_time >= $1
AND   d.collection_time <= $2
AND   " + VolumeKey.Sql + @" IS NOT NULL
AND   d.volume_total_mb > 0
GROUP BY d.server_id, " + VolumeKey.Sql + @"";

    /// <summary>Each server's fixed drives, with or without database files, at its newest run inside the period (#13309).</summary>
    internal const string PeriodFixedDrivesSql = @"
WITH newest AS (
    SELECT server_id, MAX(collection_time) AS collection_time
    FROM fixed_drive_stats
    WHERE collection_time >= $1
    AND   collection_time <= $2
    GROUP BY server_id
)
SELECT
    d.server_id,
    d.drive_path,
    d.free_mb,
    d.collection_time
FROM fixed_drive_stats AS d
JOIN newest AS n ON n.server_id = d.server_id AND n.collection_time = d.collection_time
WHERE d.free_mb IS NOT NULL
ORDER BY d.server_id, d.free_mb, d.drive_path";

    /// <summary>
    /// The period's alert counts per (server, metric): $1 window start, $2 window end (naive UTC), $3 the report's own delivery row,
    /// which is left out. An aggregate over the whole window with no page, so a busy fleet is counted in full. Dismissed rows count.
    /// Resolution rows are dropped in code by name. <c>held</c> is the part of <c>fired</c> held back from paging (the Daily Digest
    /// carries it, #7086).
    /// </summary>
    internal const string PeriodAlertCountsSql = @"
SELECT a.server_id, a.metric_name, COUNT(*) AS fired,
       COUNT(*) FILTER (WHERE a.notification_type = 'digest') AS held
FROM config_alert_log AS a
WHERE a.alert_time >= $1
AND   a.alert_time <= $2
AND   lower(a.metric_name) <> lower($3)
GROUP BY a.server_id, a.metric_name";

    /// <summary>The enabled servers' ids: the servers the fleet overview builds its cards for, read on their own so the failed-jobs read
    /// can start alongside the fleet read. $ none.</summary>
    internal const string EnabledServerIdsSql = @"
SELECT s.server_id
FROM servers AS s
WHERE s.is_enabled";

    private async Task<List<int>> ReadEnabledServerIdsAsync(CancellationToken ct)
    {
        var ids = new List<int>();
        await using var command = _postgres.CreateCommand(EnabledServerIdsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            ids.Add(reader.GetInt32(0));
        }

        return ids;
    }

    private async Task<Dictionary<int, IReadOnlyList<DailyHealthAlertCount>>> ReadAlertCountsAsync(DateTime start, DateTime end, CancellationToken ct)
    {
        var rows = new List<(int ServerId, string Metric, long Count, long Held)>();
        await using (var command = _postgres.CreateCommand(PeriodAlertCountsSql))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddTimestamp(command, start);
            DarlingMcpReadParameters.AddTimestamp(command, end);
            DarlingMcpReadParameters.AddText(command, DeliveryMetricName);
            await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                rows.Add((reader.IsDBNull(0) ? 0 : reader.GetInt32(0), reader.IsDBNull(1) ? "" : reader.GetString(1), reader.GetInt64(2), reader.GetInt64(3)));
            }
        }

        IReadOnlyDictionary<string, string>? ruleNames = null;
        var nameClock = Stopwatch.StartNew();
        try
        {
            ruleNames = await CustomAlertRuleNames.ReadAsync(
                _postgres, rows.Select(r => r.Metric), McpCommandDeadlines.ReadSeconds, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The report is still built, with the rule ids in place of the names. */
            _logger?.LogWarning(ex, "Daily Health Report could not read the custom rule names after {ElapsedMs} ms", nameClock.ElapsedMilliseconds);
        }

        return CountAlerts(rows, ruleNames);
    }

    /// <summary>Folds (server, metric, count) rows into each server's counts: resolutions dropped, metric names that differ only by
    /// case summed under the first spelling, a custom rule's name beside its metric, most frequent first.</summary>
    internal static Dictionary<int, IReadOnlyList<DailyHealthAlertCount>> CountAlerts(
        IEnumerable<(int ServerId, string Metric, long Count, long Held)> rows, IReadOnlyDictionary<string, string>? ruleNames = null) =>
        rows
            .Where(a => !AlertMetricClassifier.IsResolution(a.Metric)
                        && !string.Equals(a.Metric, DeliveryMetricName, StringComparison.OrdinalIgnoreCase))
            .GroupBy(a => a.ServerId)
            .ToDictionary(
                g => g.Key,
                g => (IReadOnlyList<DailyHealthAlertCount>)g
                    .GroupBy(a => a.Metric, StringComparer.OrdinalIgnoreCase)
                    .Select(m => new DailyHealthAlertCount(
                        m.First().Metric, (int)Math.Min(int.MaxValue, m.Sum(r => r.Count)), (int)Math.Min(int.MaxValue, m.Sum(r => r.Held)),
                        CustomAlertRuleNames.NameOf(m.First().Metric, ruleNames)))
                    .OrderByDescending(m => m.Count).ThenBy(m => m.Name, StringComparer.OrdinalIgnoreCase)
                    .ToList());

    /// <summary>
    /// The period's failed Agent job outcomes per (server, job): $1 server ids, $2 and $3 each server's window start and end as its
    /// own wall clock (<c>run_datetime</c> is local time, converted in code so a DST zone is exact), $4 the <c>collection_time</c>
    /// floor that lets the planner skip chunks. Only step 0 (the job's own outcome) with <c>run_status = 0</c> counts. The count is a
    /// window over every matching row, taken before DISTINCT ON keeps the newest one for its time and message.
    /// </summary>
    internal const string PeriodFailedJobsSql = @"
SELECT DISTINCT ON (jh.server_id, lower(jh.job_name))
    jh.server_id,
    jh.job_name,
    COUNT(*) OVER (PARTITION BY jh.server_id, lower(jh.job_name)) AS failures,
    jh.run_datetime,
    jh.message
FROM unnest($1::int[], $2::timestamp[], $3::timestamp[]) AS w(server_id, window_start, window_end)
JOIN job_history AS jh ON jh.server_id = w.server_id
WHERE jh.collection_time >= $4
AND   jh.step_id = 0
AND   jh.run_status = 0
AND   jh.run_datetime >= w.window_start
AND   jh.run_datetime <= w.window_end
ORDER BY jh.server_id, lower(jh.job_name), jh.run_datetime DESC, jh.instance_id DESC";

    private async Task<Dictionary<int, IReadOnlyList<DailyHealthFailedJob>>> ReadFailedJobsAsync(
        DateTime start, DateTime end, List<int> serverIds, CancellationToken ct)
    {
        var result = new Dictionary<int, IReadOnlyList<DailyHealthFailedJob>>();
        if (serverIds.Count == 0)
        {
            return result;
        }

        var clocks = await DarlingServerClocksReader.GetAsync(_postgres, serverId: null, McpCommandDeadlines.ReadSeconds, ct).ConfigureAwait(false);
        var starts = new DateTime[serverIds.Count];
        var ends = new DateTime[serverIds.Count];
        for (var i = 0; i < serverIds.Count; i++)
        {
            var clock = DarlingServerClocksReader.ClockFor(clocks, serverIds[i]);
            starts[i] = DateTime.SpecifyKind(clock.ToServerLocal(start), DateTimeKind.Unspecified);
            ends[i] = DateTime.SpecifyKind(clock.ToServerLocal(end), DateTimeKind.Unspecified);
        }

        var rows = new List<DailyHealthFailedJobRow>();
        await using (var command = _postgres.CreateCommand(PeriodFailedJobsSql))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = serverIds.ToArray() });
            command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = starts });
            command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = ends });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(start) });
            await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                var serverId = reader.GetInt32(0);
                var clock = DarlingServerClocksReader.ClockFor(clocks, serverId);
                rows.Add(new DailyHealthFailedJobRow(
                    serverId,
                    reader.IsDBNull(1) ? "" : reader.GetString(1),
                    reader.GetInt64(2),
                    clock.ToUtc(reader.GetDateTime(3)),
                    reader.IsDBNull(4) ? null : reader.GetString(4)));
            }
        }

        foreach (var group in rows.GroupBy(r => r.ServerId))
        {
            result[group.Key] = group
                .Select(r => new DailyHealthFailedJob(r.JobName, (int)Math.Min(int.MaxValue, r.Failures), r.LastRunUtc, r.Message))
                .OrderByDescending(j => j.Failures).ThenBy(j => j.JobName, StringComparer.OrdinalIgnoreCase)
                .ToList();
        }

        return result;
    }

    /// <summary>The newest events one server's section lists. Older ones of the same period are counted ("and N more"), not listed.</summary>
    internal const int InstanceEventLimit = 20;

    /// <summary>
    /// The period's Aurora, RDS and Azure control-plane events per server (#12056), through <see cref="DarlingPgInstanceEventsReader"/>, the
    /// read <c>get_pg_instance_events</c> serves, so the report and the tool agree. Each list is oldest first, and a server with no
    /// event has no entry. Events of kind <c>other</c> are left out, since RDS emits routine ones daily (the automated backup) and
    /// would make every RDS server with backups non-quiet. The tool keeps them, labelled. An <c>other</c> event that this read returns is a
    /// configuration change that names no parameter (#13242).
    /// </summary>
    internal async Task<Dictionary<int, (IReadOnlyList<DailyHealthInstanceEvent> Events, int Total)>> ReadInstanceEventsAsync(
        IReadOnlyList<int> postgresServerIds, DateTime start, DateTime end, CancellationToken ct)
    {
        var result = new Dictionary<int, (IReadOnlyList<DailyHealthInstanceEvent>, int)>();
        foreach (var serverId in postgresServerIds)
        {
            var page = await DarlingPgInstanceEventsReader
                .GetEventsAsync(_postgres, serverId, start, end, eventKind: null, InstanceEventLimit, excludeOther: true, cancellationToken: ct).ConfigureAwait(false);
            if (page.Rows.Count == 0)
            {
                continue;
            }

            result[serverId] = (
                page.Rows
                    .OrderBy(r => r.EventTimeUtc).ThenBy(r => r.SourceId, StringComparer.Ordinal)
                    .Select(r => new DailyHealthInstanceEvent(r.EventTimeUtc, r.EventKind == "other" ? "configuration_change" : r.EventKind, r.SourceId, r.Message))
                    .ToList(),
                page.WindowTotal);
        }

        return result;
    }

    /// <summary>The longest look ahead the report lists a capacity date for.</summary>
    private const int CapacityDays = 90;

    /// <summary>
    /// The stored capacity forecast per server (#12770). Rows are read as of a day after the period's end, because the pass for a closed
    /// day runs just after it. The store keeps only the newest forecast, so the day before the latest report can show it too, and older days show none.
    /// </summary>
    internal async Task<Dictionary<int, IReadOnlyList<DailyHealthCapacityItem>>> ReadCapacityAsync(
        IReadOnlyList<int> postgresServerIds, DateTime end, DateOnly reportDay, CancellationToken ct)
    {
        if (postgresServerIds.Count == 0)
        {
            return new();
        }

        var rows = await PgCapacityForecastStore.ReadFleetAsync(_postgres, end.AddDays(1), ct).ConfigureAwait(false);
        return rows
            .Where(r => r.DateUtc is not null && postgresServerIds.Contains(r.ServerId))
            .Select(r => (r.ServerId, Item: new DailyHealthCapacityItem(
                CapacityLabel(r.Resource, r.Name), r.DateUtc!.Value,
                Math.Max(0, DateOnly.FromDateTime(r.DateUtc.Value).DayNumber - reportDay.DayNumber))))
            .Where(r => r.Item.DaysLeft <= CapacityDays)
            .GroupBy(r => r.ServerId)
            .ToDictionary(
                g => g.Key,
                g => (IReadOnlyList<DailyHealthCapacityItem>)g.Select(r => r.Item).OrderBy(i => i.DateUtc).ThenBy(i => i.What, StringComparer.Ordinal).ToList());
    }

    private static string CapacityLabel(string resource, string? name) => resource switch
    {
        "disk" => "Disk " + name,
        "transaction_ids" => "Transaction IDs (" + name + ")",
        "multixacts" => "MultiXact IDs (" + name + ")",
        "sequences" => "Sequence " + name,
        "connections" => "Connections",
        _ => resource,
    };

    private readonly record struct DailyHealthFailedJobRow(int ServerId, string JobName, long Failures, DateTime LastRunUtc, string? Message);

    private async Task<Dictionary<int, List<VolumeFreeSpaceInfo>>> ReadVolumesAsync(DateTime start, DateTime end, CancellationToken ct)
    {
        var result = new Dictionary<int, List<VolumeFreeSpaceInfo>>();
        await using var command = _postgres.CreateCommand(PeriodVolumesSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddTimestamp(command, start);
        DarlingMcpReadParameters.AddTimestamp(command, end);
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            var serverId = reader.GetInt32(0);
            if (!result.TryGetValue(serverId, out var list)) result[serverId] = list = new List<VolumeFreeSpaceInfo>();
            list.Add(new VolumeFreeSpaceInfo
            {
                MountPoint = reader.IsDBNull(1) ? "" : reader.GetString(1),
                TotalMb = reader.IsDBNull(2) ? 0 : Convert.ToDouble(reader.GetValue(2), CultureInfo.InvariantCulture),
                FreeMb = reader.IsDBNull(3) ? 0 : Convert.ToDouble(reader.GetValue(3), CultureInfo.InvariantCulture),
                NewestSampleUtc = reader.IsDBNull(4) ? null : DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc),
            });
        }

        return result;
    }

    private async Task<List<(int ServerId, VolumeFreeSpaceInfo Drive)>> ReadFixedDrivesAsync(DateTime start, DateTime end, CancellationToken ct)
    {
        var result = new List<(int, VolumeFreeSpaceInfo)>();
        await using var command = _postgres.CreateCommand(PeriodFixedDrivesSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddTimestamp(command, start);
        DarlingMcpReadParameters.AddTimestamp(command, end);
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            result.Add((reader.GetInt32(0), new VolumeFreeSpaceInfo
            {
                MountPoint = reader.GetString(1),
                FreeMb = (double)reader.GetDecimal(2),
                SizeUnknown = true,
                NewestSampleUtc = DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc),
            }));
        }

        return result;
    }

    /// <summary>
    /// Adds each drive that holds no database files to its server's volumes, by the Volume Free Space alert's rules (#13309): a server
    /// with no volume gets no drive, because nothing then says which drives hold files.
    /// </summary>
    private static void AddFixedDrives(
        Dictionary<int, List<VolumeFreeSpaceInfo>> volumesByServer, List<(int ServerId, VolumeFreeSpaceInfo Drive)> drives)
    {
        foreach (var server in drives.GroupBy(d => d.ServerId, d => d.Drive))
        {
            if (volumesByServer.TryGetValue(server.Key, out var volumes))
            {
                var volumePaths = volumes.ConvertAll(v => v.MountPoint);
                volumes.AddRange(server.Where(d => !VolumeExclusions.IsExcluded(d.MountPoint, volumePaths)));
            }
        }
    }
}
