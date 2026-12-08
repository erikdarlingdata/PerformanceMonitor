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
using PerformanceMonitor.Analysis.PerfCast;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>One Resource Governor workload group's CPU per UTC hour of the read's window (#10539), one entry per hour of
/// <see cref="PerfCastWorkloadGroupRead.HoursUtc"/>: the counted <c>delta_cpu_usage_ms</c> in milliseconds. Null where the hour holds no
/// counted row for the group, never 0. <paramref name="Requests"/> is the counted <c>delta_request_count</c> per hour, context only:
/// requests are not the load. <paramref name="MeanRequestsPerHour"/> is the requests summed over the hours that hold counted requests,
/// divided by the part of those hours inside the window in hours, the span the CPU side divides by (#10893): an edge hour's trimmed
/// requests are over its covered part, not a whole hour. A row stamped exactly on an hour is in the hour before (#11004,
/// <see cref="PerfCastRawCpu.IntervalHour"/>), so the requests stamped at an as_of on the hour are over the hour before (#10975) and an
/// hour with no time inside the window holds none. Null with no counted requests. A group dropped and re-created
/// under a new id is the same unit by name.</summary>
public sealed record PerfCastWorkloadGroupCpu(string GroupName, IReadOnlyList<double?> CpuMs, IReadOnlyList<double?> Requests, double? MeanRequestsPerHour);

/// <summary>
/// The workload group read for one server (#10539): every UTC hour the window (as_of minus lookback, as_of] touches, oldest first, each
/// workload group's CPU per hour, and what the resource_governor_stats collection left out. <see cref="CpuSource"/> names the relation read.
/// </summary>
public sealed record PerfCastWorkloadGroupRead(
    IReadOnlyList<DateTime> HoursUtc,
    IReadOnlyList<PerfCastWorkloadGroupCpu> Groups,
    PerfCastTenantCollectorFacts Collector,
    string CpuSource)
{
    /// <summary>The resource_governor_stats collector's runs logged in the window, any status.</summary>
    public long RunsInWindow { get; init; }

    /// <summary>The runs among <see cref="RunsInWindow"/> logged with status PERMISSIONS: the collector's login could not read the
    /// workload group stats.</summary>
    public long PermissionRuns { get; init; }

    /// <summary>#10975: the runs among <see cref="RunsInWindow"/> logged with a failure: any status other than SUCCESS and SKIPPED,
    /// PERMISSIONS included, each status with its run count, most runs first.</summary>
    public IReadOnlyList<(string Status, long Runs)> FailedStatuses { get; init; } = [];

    /// <summary>True when the window holds runs, every one a permission failure, and no group row: the read is missing a grant, not
    /// a collector that has not run.</summary>
    public bool OnlyPermissionFailures => Groups.Count == 0 && RunsInWindow > 0 && PermissionRuns == RunsInWindow;

    /// <summary>#10975: true when the window holds runs, every one failed, and no group row: the collector ran and failed, so it has
    /// run. A mix of permission and other failures is failed runs, not a missing grant.</summary>
    public bool OnlyFailedRuns => Groups.Count == 0 && RunsInWindow > 0 && FailedStatuses.Sum(s => s.Runs) == RunsInWindow;

    /// <summary>The engine's inputs: one unit per group, its CPU hours on the read's hour axis. A workload group holds no storage, so no
    /// size or growth. <c>internal</c>, and <c>default</c> unless <paramref name="defaultIsTenant"/>, count toward the CPU tied to workload
    /// groups and are never a tenant.</summary>
    public List<TenantDatabaseInput> ToEngineInputs(bool defaultIsTenant) =>
        Groups.Select(g => new TenantDatabaseInput(
                g.GroupName,
                g.GroupName.Length == 0
                    || string.Equals(g.GroupName, DarlingPerfCastWorkloadGroupReader.InternalGroup, StringComparison.OrdinalIgnoreCase)
                    || (!defaultIsTenant && string.Equals(g.GroupName, DarlingPerfCastWorkloadGroupReader.DefaultGroup, StringComparison.OrdinalIgnoreCase)),
                HoursUtc.Select((h, i) => new TenantDatabaseCpuHour(h, g.CpuMs[i])).ToList(),
                null,
                null,
                false))
            .ToList();
}

/// <summary>
/// The store read behind PerfCast's tenants-as-workload-groups growth unit (#10539). A group's CPU is the Resource Governor counter
/// <c>total_cpu_usage_ms</c> differenced by the collector into <c>collect.resource_governor_stats.delta_cpu_usage_ms</c>. Rows count when
/// <c>sample_interval_seconds</c> is above 0 (0 is a baseline: a first sighting, a new statistics_start_time after a reset or a restart,
/// or a gap over an hour. A NULL interval measured no interval and never counts) and the delta is 0 or more, and an edge hour is trimmed
/// by <see cref="PerfCastRawCpu.Part"/>. The table is plain and keeps the collector's retention, so the whole window is read raw, with no
/// rollup. The clock reading is the caller's.
/// </summary>
public static class DarlingPerfCastWorkloadGroupReader
{
    /// <summary>The group SQL Server's own work runs in: counted toward the CPU tied to workload groups, never a tenant.</summary>
    public const string InternalGroup = "internal";

    /// <summary>The group every session the classifier does not route runs in: a tenant only when tenant_include names it.</summary>
    public const string DefaultGroup = "default";

    /// <summary>The relation the read takes.</summary>
    public const string Source = "resource_governor_stats";

    /// <summary>The resource_governor_stats collector reads every group a run and has no candidate cap, so no run is at one.</summary>
    public const int CandidateCap = int.MaxValue;

    /// <summary>#11004: the hour a row lands in. The table has no rollup tier, so a row stamped exactly on an hour is in the hour before,
    /// where its interval lies, at every as_of, and the edge trim takes that hour.</summary>
    private static readonly string Hour = PerfCastRawCpu.IntervalHour("");

    private static readonly string Counted =
        $"sample_interval_seconds > 0 AND delta_cpu_usage_ms >= 0 AND {PerfCastRawCpu.Counts("", Hour)}";

    /// <summary>$1 server_id, $2/$3 the window: per (group name, hour), the counted CPU in ms and requests, edge hours trimmed, and the
    /// baseline rows, negative delta rows and the longest counted interval.</summary>
    public static readonly string CpuSql = $@"
SELECT coalesce(group_name, '') AS group_name, {Hour} AS hour_utc,
       sum(delta_cpu_usage_ms * {PerfCastRawCpu.Part("", Hour)}) FILTER (WHERE {Counted})::double precision AS cpu_ms,
       sum(delta_request_count * {PerfCastRawCpu.Part("", Hour)}) FILTER (WHERE {Counted} AND delta_request_count >= 0)::double precision AS requests,
       count(*) FILTER (WHERE sample_interval_seconds = 0) AS baseline_rows,
       count(*) FILTER (WHERE sample_interval_seconds > 0 AND delta_cpu_usage_ms < 0) AS negative_rows,
       max(sample_interval_seconds) FILTER (WHERE {Counted}) AS max_interval_seconds
FROM collect.resource_governor_stats
WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
GROUP BY 1, 2
ORDER BY 1, 2";

    /// <summary>The resource_governor_stats collector's runs, from <see cref="DarlingPerfCastTenantReader.CollectorFactsSql"/>.</summary>
    public static readonly string CollectorFactsSql = DarlingPerfCastTenantReader.CollectorFactsSql.Replace(
        "l.collector_name = 'query_stats'", "l.collector_name = 'resource_governor_stats'", StringComparison.Ordinal);

    /// <summary>$1 server_id, $2/$3 the window: the resource_governor_stats runs logged in ($2, $3] per status, a NULL status read
    /// as an empty one.</summary>
    public const string RunStatusSql = @"
SELECT coalesce(l.status, '') AS status, count(*) AS runs
FROM collect.collection_log AS l
WHERE l.server_id = $1
AND   l.collector_name = 'resource_governor_stats'
AND   l.collection_time > $2
AND   l.collection_time <= $3
GROUP BY 1";

    /// <summary>One (group, hour) row of the read.</summary>
    internal sealed record GroupCpuRow(string GroupName, DateTime HourUtc, double? CpuMs, double? Requests, long BaselineRows, long NegativeRows, int? MaxIntervalSeconds);

    /// <summary>Reads one server's workload group CPU over (<paramref name="asOfUtc"/> minus <paramref name="lookback"/>,
    /// <paramref name="asOfUtc"/>]. The whole read stops at <paramref name="deadline"/> and throws <see cref="TimeoutException"/> naming it.</summary>
    public static async Task<PerfCastWorkloadGroupRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, TimeSpan lookback, DateTime asOfUtc, TimeSpan deadline, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        if (lookback <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(lookback), "The lookback must be longer than zero.");
        }

        /* #11004: PostgreSQL reads $2 and $3 at microsecond precision, so as_of and the start are cut to the microsecond here, before the
           hours and each hour's covered part are worked out from them: an as_of under 1 us past an hour is on the hour to both. #11016:
           each end is cut on its own, the start from as_of minus the lookback, so a lookback with sub-microsecond ticks cannot move the
           start a microsecond earlier than that instant cut. */
        var asOf = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified);
        var end = ToMicrosecond(asOf);
        var start = ToMicrosecond(asOf - lookback);
        var timeoutSeconds = Math.Max(1, (int)Math.Ceiling(deadline.TotalSeconds));
        using var deadlineSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadlineSource.CancelAfter(deadline);
        var ct = deadlineSource.Token;
        try
        {
            // Three reads, each on its own pooled connection: the group CPU, the collector's run facts and its run statuses.
            var cpuRead = ReadRowsAsync(postgres, serverId, start, end, timeoutSeconds, ct);
            var runsRead = DarlingPerfCastTenantReader.ReadRunsAsync(postgres, CollectorFactsSql, CandidateCap, serverId, start, end, timeoutSeconds, ct);
            var statusRead = ReadRunStatusAsync(postgres, serverId, start, end, timeoutSeconds, ct);
            await Task.WhenAll(cpuRead, runsRead, statusRead);
            var statuses = await statusRead;
            return Assemble(start, end, await cpuRead, await runsRead) with
            {
                RunsInWindow = statuses.Sum(s => s.Runs),
                PermissionRuns = statuses.Where(s => s.Status == PermissionsStatus).Sum(s => s.Runs),
                FailedStatuses = FailedOf(statuses),
            };
        }
        catch (OperationCanceledException) when (deadlineSource.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"The PerfCast workload group read ran past its {deadline.TotalSeconds:0.#} s deadline.");
        }
        catch (NpgsqlException ex) when (ex.InnerException is TimeoutException && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"The PerfCast workload group read ran past its {deadline.TotalSeconds:0.#} s deadline.", ex);
        }
    }

    /// <summary>The instant <paramref name="value"/> cut to the microsecond, the precision PostgreSQL keeps.</summary>
    private static DateTime ToMicrosecond(DateTime value) =>
        new(value.Ticks - (value.Ticks % TimeSpan.TicksPerMicrosecond), value.Kind);

    /// <summary>The status a run denied its grant logs.</summary>
    public const string PermissionsStatus = "PERMISSIONS";

    /// <summary>#10975: the statuses that are failures (every one but SUCCESS and SKIPPED), most runs first, ties by status.</summary>
    internal static List<(string Status, long Runs)> FailedOf(IEnumerable<(string Status, long Runs)> statuses) => statuses
        .Where(s => s.Status is not ("SUCCESS" or "SKIPPED"))
        .OrderByDescending(s => s.Runs)
        .ThenBy(s => s.Status, StringComparer.Ordinal)
        .ToList();

    private static async Task<List<(string Status, long Runs)>> ReadRunStatusAsync(NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int timeoutSeconds, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(RunStatusSql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(end);
        var statuses = new List<(string Status, long Runs)>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            statuses.Add((reader.GetString(0), reader.GetInt64(1)));
        }

        return statuses;
    }

    private static async Task<List<GroupCpuRow>> ReadRowsAsync(NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int timeoutSeconds, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(CpuSql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(end);
        var rows = new List<GroupCpuRow>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new GroupCpuRow(
                reader.GetString(0),
                DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc),
                reader.IsDBNull(2) ? null : reader.GetDouble(2),
                reader.IsDBNull(3) ? null : reader.GetDouble(3),
                reader.GetInt64(4),
                reader.GetInt64(5),
                reader.IsDBNull(6) ? null : reader.GetInt32(6)));
        }

        return rows;
    }

    internal static PerfCastWorkloadGroupRead Assemble(DateTime start, DateTime end, IReadOnlyList<GroupCpuRow> rows, DarlingPerfCastTenantReader.RunFacts runs)
    {
        var hours = DarlingPerfCastTenantReader.HoursOf(start, end);
        var index = new Dictionary<DateTime, int>(hours.Count);
        for (var i = 0; i < hours.Count; i++)
        {
            index[hours[i]] = i;
        }

        var names = rows.Select(r => r.GroupName).Distinct(StringComparer.Ordinal).OrderBy(n => n, StringComparer.Ordinal).ToList();
        var cpu = names.ToDictionary(n => n, _ => new double?[hours.Count], StringComparer.Ordinal);
        var requests = names.ToDictionary(n => n, _ => new double?[hours.Count], StringComparer.Ordinal);
        foreach (var row in rows)
        {
            if (!index.TryGetValue(row.HourUtc, out var i))
            {
                continue;
            }

            if (row.CpuMs is double ms)
            {
                cpu[row.GroupName][i] = ms;
            }

            if (row.Requests is double n)
            {
                requests[row.GroupName][i] = n;
            }
        }

        // The collector reads every group whatever the server's excluded databases are, so no excluded database is named.
        var facts = new PerfCastTenantCollectorFacts(
            rows.Sum(r => r.BaselineRows),
            rows.Sum(r => r.NegativeRows),
            rows.Where(r => r.MaxIntervalSeconds > DarlingPerfCastTenantReader.GapIntervalSeconds).Select(r => r.HourUtc).Distinct().OrderBy(h => h).ToList(),
            0,
            hours.Count,
            0,
            null,
            runs.RunsCut,
            runs.RowsCut,
            runs.RunsAtCap,
            runs.RunsWithoutDrain,
            []);

        /* The part of each hour inside (start, end], in hours. An hour with no time inside the window is as_of's own hour with as_of on
           the hour, and it holds no row: the rows stamped exactly at as_of are in the hour before (#11004, Hour). */
        var covered = hours.Select(h =>
        {
            var from = start > h ? start : h;
            var to = end < h.AddHours(1) ? end : h.AddHours(1);
            double part = (to - from).TotalHours;
            return part > 0 ? part : 0.0;
        }).ToList();

        /* Each hour's requests are over that hour's covered part (#10893), the part the edge trim kept them to. */
        double? MeanRequests(double?[] perHour)
        {
            double sum = 0, span = 0;
            for (var i = 0; i < perHour.Length; i++)
            {
                if (perHour[i] is double n)
                {
                    sum += n;
                    span += covered[i];
                }
            }

            return span > 0 ? sum / span : null;
        }

        return new PerfCastWorkloadGroupRead(
            hours,
            names.Select(n => new PerfCastWorkloadGroupCpu(n, cpu[n], requests[n], MeanRequests(requests[n]))).ToList(),
            facts,
            Source);
    }
}
