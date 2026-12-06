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

/// <summary>One server's tagged job runs with the data size at each, and whether it runs any Agent backup job (#10527).
/// <see cref="UtcOffsetMinutes"/> is the server's latest collected offset, 0 when none is collected.</summary>
public sealed record PerfCastMaintenanceRead(
    int UtcOffsetMinutes, IReadOnlyList<MaintenanceJobHistory> Jobs, bool HasAgentBackupJob);

/// <summary>
/// The store reads behind PerfCast's maintenance windows (#10527). It reads the job outcome rows of <c>job_history</c>
/// (<c>step_id</c> 0, the rows <c>get_job_history</c> shows as "(Job outcome)") for the tagged jobs, and the server's
/// total used data file size from <c>v_database_size_stats</c>, and hands them to the pure
/// <see cref="MaintenanceWindowProjection"/> engine. The clock reading is the caller's.
///
/// <para><c>run_datetime</c> is the monitored server's local wall clock and <c>collection_time</c> is naive UTC, so a
/// run's start is moved to UTC with the server's latest <c>server_properties</c> offset before it is paired with the
/// newest size total at or before it. A run's own <c>collection_time</c> is not its start: the first collection after
/// a server is added stores weeks of runs at one time.</para>
/// </summary>
public static class DarlingPerfCastMaintenanceReader
{
    /// <summary>The longest lookback the reads take.</summary>
    public const int MaxLookbackDays = 90;

    /// <summary>The server's latest collected UTC offset, or no row. $1 server_id.</summary>
    public static readonly string OffsetSql = DarlingJobHistoryReader.LatestOffsetSql("$1");

    /// <summary>
    /// The job outcome rows of the named jobs. $1 server_id, $2 the lowercased job names, $3 the window start and $4 the
    /// window end, both on the server's local clock (start exclusive, end inclusive). A row stored twice (the same
    /// instance id, job and start) comes back once.
    /// </summary>
    public const string RunsSql = @"
SELECT DISTINCT ON (jh.job_id, jh.instance_id, jh.run_datetime)
    jh.job_name,
    jh.run_datetime,
    jh.run_duration_seconds,
    jh.run_status
FROM job_history AS jh
WHERE jh.server_id = $1
AND   jh.step_id = 0
AND   lower(jh.job_name) = ANY($2)
AND   jh.run_datetime > $3
AND   jh.run_datetime <= $4
AND   jh.run_status BETWEEN 0 AND 3
AND   jh.run_duration_seconds IS NOT NULL
ORDER BY jh.job_id, jh.instance_id, jh.run_datetime";

    /// <summary>
    /// The server's total used data file size at each size collection. $1 server_id, $2 the window start (exclusive) and
    /// $3 the as-of instant (inclusive), naive UTC. Only data files count, and tempdb does not, because its size follows
    /// workload. A collection in which any data file's used-space probe failed is left out, because its total would read
    /// low. The whole-database row an Azure SQL Database sibling had (no file id) is not a file.
    /// </summary>
    public const string SizeTotalsSql = @"
SELECT
    s.collection_time,
    sum(s.used_size_mb) AS used_mb
FROM v_database_size_stats AS s
WHERE s.server_id = $1
AND   s.collection_time > $2
AND   s.collection_time <= $3
AND   s.file_id IS NOT NULL
AND   s.file_type_desc = 'ROWS'
AND   s.database_name <> 'tempdb'
GROUP BY s.collection_time
HAVING count(*) FILTER (WHERE s.used_size_mb IS NULL) = 0
ORDER BY s.collection_time";

    /// <summary>
    /// Whether the server ran any Agent job that looks like a backup in the window: a job, step or category name with
    /// "backup" in it, case-insensitive. $1 server_id, $2 and $3 the window on the server's local clock.
    /// </summary>
    public const string HasBackupJobSql = @"
SELECT EXISTS (
    SELECT 1
    FROM job_history AS jh
    WHERE jh.server_id = $1
    AND   jh.run_datetime > $2
    AND   jh.run_datetime <= $3
    AND   (jh.job_name ILIKE '%backup%' OR jh.step_name ILIKE '%backup%' OR jh.category_name ILIKE '%backup%')
)";

    /// <summary>Reads the tagged jobs' runs over the <paramref name="lookbackDays"/> days up to
    /// <paramref name="asOfUtc"/>, each with the server's total data size at its start, and whether the server runs any
    /// Agent backup job.</summary>
    public static async Task<PerfCastMaintenanceRead> ReadAsync(
        NpgsqlDataSource dataSource, int serverId, IReadOnlyCollection<string> jobNames, DateTime asOfUtc, int lookbackDays,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(jobNames);
        if (lookbackDays < 1 || lookbackDays > MaxLookbackDays)
        {
            throw new ArgumentOutOfRangeException(nameof(lookbackDays), lookbackDays, $"The lookback runs from 1 to {MaxLookbackDays} days.");
        }

        var asOf = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified);
        var offsetMinutes = await ReadOffsetAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken);
        var offset = TimeSpan.FromMinutes(offsetMinutes);
        var localEnd = asOf + offset;
        var localStart = localEnd.AddDays(-lookbackDays);

        var runsByJob = new Dictionary<string, (string Name, List<(DateTime StartLocal, long Seconds, MaintenanceRunOutcome Outcome)> Runs)>(StringComparer.OrdinalIgnoreCase);
        var names = jobNames.Where(n => !string.IsNullOrWhiteSpace(n)).Select(n => n.Trim().ToLowerInvariant()).Distinct().ToArray();
        if (names.Length > 0)
        {
            await using var command = dataSource.CreateCommand(RunsSql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = names });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = localStart });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = localEnd });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var name = reader.GetString(0);
                if (!runsByJob.TryGetValue(name, out var job))
                {
                    job = (name, new List<(DateTime, long, MaintenanceRunOutcome)>());
                    runsByJob[name] = job;
                }
                job.Runs.Add((
                    DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Unspecified),
                    Convert.ToInt64(reader.GetValue(2), System.Globalization.CultureInfo.InvariantCulture),
                    (MaintenanceRunOutcome)Convert.ToInt32(reader.GetValue(3), System.Globalization.CultureInfo.InvariantCulture)));
            }
        }

        /* Sizes from a day before the first run, so the first run in the lookback has a total at or before its start. */
        var sizes = runsByJob.Count == 0
            ? new List<(DateTime At, decimal Mb)>()
            : await ReadSizeTotalsAsync(dataSource, serverId, localStart - offset - TimeSpan.FromDays(1), asOf, commandTimeoutSeconds, cancellationToken);
        var sizeTimes = sizes.Select(s => s.At).ToArray();

        var jobs = runsByJob.Values
            .OrderBy(j => j.Name, StringComparer.OrdinalIgnoreCase)
            .Select(j => new MaintenanceJobHistory(j.Name, j.Runs
                .OrderBy(r => r.StartLocal)
                .Select(r => new MaintenanceWindowRun(r.StartLocal, r.Seconds, r.Outcome, SizeAt(sizes, sizeTimes, r.StartLocal - offset)))
                .ToList()))
            .ToList();

        var hasBackup = await HasAgentBackupJobAsync(dataSource, serverId, localStart, localEnd, commandTimeoutSeconds, cancellationToken);
        return new PerfCastMaintenanceRead(offsetMinutes, jobs, hasBackup);
    }

    /// <summary>Reads and projects: the maintenance windows for one server's tagged jobs.</summary>
    public static async Task<MaintenanceWindowResult> ProjectAsync(
        NpgsqlDataSource dataSource, int serverId, IReadOnlyList<MaintenanceJobTag> tags, DateTime asOfUtc, int lookbackDays,
        decimal dataMultiplier, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(tags);
        var read = await ReadAsync(dataSource, serverId, tags.Select(t => t.JobName).ToList(), asOfUtc, lookbackDays, commandTimeoutSeconds, cancellationToken);
        return MaintenanceWindowProjection.Project(tags, read.Jobs, read.HasAgentBackupJob, DateTime.SpecifyKind(asOfUtc, DateTimeKind.Utc), dataMultiplier);
    }

    private static async Task<int> ReadOffsetAsync(NpgsqlDataSource dataSource, int serverId, int timeout, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(OffsetSql);
        command.CommandTimeout = timeout;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        var value = await command.ExecuteScalarAsync(ct);
        return value is null or DBNull ? 0 : Convert.ToInt32(value, System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async Task<List<(DateTime At, decimal Mb)>> ReadSizeTotalsAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime fromUtc, DateTime asOfUtc, int timeout, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(SizeTotalsSql);
        command.CommandTimeout = timeout;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(fromUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified) });
        var totals = new List<(DateTime, decimal)>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            if (reader.IsDBNull(1)) continue;
            totals.Add((DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Unspecified),
                Convert.ToDecimal(reader.GetValue(1), System.Globalization.CultureInfo.InvariantCulture)));
        }
        return totals;
    }

    private static async Task<bool> HasAgentBackupJobAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime localStart, DateTime localEnd, int timeout, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(HasBackupJobSql);
        command.CommandTimeout = timeout;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = localStart });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = localEnd });
        return await command.ExecuteScalarAsync(ct) is true;
    }

    /// <summary>The newest total at or before <paramref name="atUtc"/>, or null when none is that old.</summary>
    private static decimal? SizeAt(List<(DateTime At, decimal Mb)> sizes, DateTime[] times, DateTime atUtc)
    {
        var i = Array.BinarySearch(times, atUtc);
        if (i < 0) i = ~i - 1;
        return i >= 0 ? sizes[i].Mb : null;
    }
}
