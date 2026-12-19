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
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #12116: the pg_cron collector stores the whole job list as one snapshot, and only when it differs from the newest stored snapshot (a job added, dropped
/// or changed) or that snapshot is <see cref="PgCronJobRunsCollector.JobHeartbeat"/> old or more, the way <see cref="ServerConfigChangeGate"/> does for
/// server_config (#11009). A job definition changes rarely, and a row per job on every five-minute run was most of the table. Run rows (<c>run_id</c> set)
/// always pass: the end-time high-water mark owns them.
///
/// <para>The job list is stored whole, never per job, so the newest snapshot is the complete list at that time: a read takes the newest snapshot at or
/// before a moment, whatever the collector's frequency and whether or not collections were failing in between.</para>
///
/// <para>Every stored snapshot carries one marker row, <c>job_id</c> and <c>run_id</c> both NULL, which says "a job list was taken at this time". The
/// collector has no row for "no jobs", so without the marker a list that became empty (every job unscheduled) would store nothing and the read would keep
/// showing the last jobs as listed. With it, an empty list stores the marker alone and the read finds a snapshot with no job in it. The gate adds the marker
/// itself, and no read returns it as a job or a run.</para>
///
/// <para>The comparison reads the store, never memory, so a restart compares against what was stored. The compared columns are the ones the job read
/// shows: database, name, schedule, the database and role the job runs in and as, and active. The job's command is never collected (#12103), so a change
/// to the command alone is not a stored difference. A store written before the marker has job rows and no marker: the first collection after the upgrade
/// finds no marker inside the heartbeat and stores a snapshot with one.</para>
/// </summary>
internal static class PgCronJobChangeGate
{
    /// <summary>
    /// The newest marker of one server inside the heartbeat, with the job rows stored at its time. One row with a NULL time when there is no marker inside the
    /// heartbeat (the list is then stored whatever it holds, so the read looks no further back), and one row with a NULL job id when the snapshot is empty. The
    /// bound on <c>collection_time</c> keeps it an index range on (server_id, collection_time).
    /// </summary>
    internal const string NewestSnapshotSql =
        "WITH newest AS MATERIALIZED (" +
        "SELECT max(collection_time) AS captured_at FROM pg_cron_job_runs " +
        "WHERE server_id = $1 AND run_id IS NULL AND job_id IS NULL AND collection_time > $2) " +
        "SELECT n.captured_at, c.job_id, c.database_name, c.job_name, c.schedule, c.job_database, c.job_username, c.active " +
        "FROM newest AS n " +
        "LEFT JOIN pg_cron_job_runs AS c " +
        "ON c.server_id = $1 AND c.collection_time = n.captured_at AND c.run_id IS NULL AND c.job_id IS NOT NULL";

    internal readonly record struct StoredJob(
        string? DatabaseName, string? JobName, string? Schedule, string? JobDatabase, string? JobUsername, bool? Active);

    /// <summary>The newest stored snapshot inside the heartbeat: its time (null when there is none) and its job rows by job id (none for an empty list).</summary>
    internal readonly record struct StoredSnapshot(DateTime? CapturedAt, IReadOnlyDictionary<long, StoredJob> Jobs);

    internal static StoredSnapshot NoSnapshot { get; } = new(null, new Dictionary<long, StoredJob>());

    private static bool Same(StoredJob before, PgCronJobRunsCollector.Row row) =>
        string.Equals(before.DatabaseName, row.DatabaseName, StringComparison.Ordinal)
        && string.Equals(before.JobName, row.JobName, StringComparison.Ordinal)
        && string.Equals(before.Schedule, row.Schedule, StringComparison.Ordinal)
        && string.Equals(before.JobDatabase, row.JobDatabase, StringComparison.Ordinal)
        && string.Equals(before.JobUsername, row.JobUsername, StringComparison.Ordinal)
        && before.Active == row.Active;

    /// <summary>
    /// Pure: the rows to store. Every run row, and either the job list with its marker or neither. The current set is the job rows (a job id, no run id). It is
    /// stored when there is no stored snapshot inside the heartbeat, when its age is the heartbeat or more, or when the current set differs from it (a different
    /// count, a job id the snapshot lacks, a different definition). An empty current set stores the marker alone. <paramref name="databaseName"/> is the marker's
    /// database, taken from the rows when null.
    /// </summary>
    internal static List<PgCronJobRunsCollector.Row> Select(
        IReadOnlyList<PgCronJobRunsCollector.Row> rows, StoredSnapshot stored, DateTime nowUtc, string? databaseName = null)
    {
        var jobRows = new List<PgCronJobRunsCollector.Row>();
        var runRows = new List<PgCronJobRunsCollector.Row>();
        foreach (var row in rows)
        {
            if (row.RunId is not null)
            {
                runRows.Add(row);
            }
            else if (row.JobId is not null)
            {
                jobRows.Add(row);
            }

            databaseName ??= row.DatabaseName;
        }

        var unchanged = stored.CapturedAt is { } capturedAt
            && nowUtc - capturedAt < PgCronJobRunsCollector.JobHeartbeat
            && jobRows.Count == stored.Jobs.Count;
        if (unchanged)
        {
            foreach (var row in jobRows)
            {
                if (row.JobId is not { } jobId || !stored.Jobs.TryGetValue(jobId, out var before) || !Same(before, row))
                {
                    unchanged = false;
                    break;
                }
            }
        }

        if (unchanged)
        {
            return runRows;
        }

        /* The marker: the collector's database and NULL everywhere else. It takes the collection time every row of the batch takes. */
        var marker = new PgCronJobRunsCollector.Row(databaseName, null, null, null, null, null, null, null, null, null, null, null);
        var kept = new List<PgCronJobRunsCollector.Row>(jobRows.Count + 1 + runRows.Count);
        kept.AddRange(jobRows);
        kept.Add(marker);
        kept.AddRange(runRows);
        return kept;
    }

    /// <summary>The newest stored snapshot of the server inside the heartbeat. <see cref="NoSnapshot"/> when there is none.</summary>
    internal static async Task<StoredSnapshot> ReadNewestSnapshotAsync(
        NpgsqlConnection connection, int serverId, DateTime nowUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(NewestSnapshotSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind, as every read of a naive timestamp column here does: a Utc kind infers timestamptz and slides the bound east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - PgCronJobRunsCollector.JobHeartbeat, DateTimeKind.Unspecified));

        DateTime? capturedAt = null;
        var jobs = new Dictionary<long, StoredJob>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.IsDBNull(0))
            {
                continue;
            }

            capturedAt = reader.GetDateTime(0);
            if (reader.IsDBNull(1))
            {
                continue;
            }

            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            jobs[reader.GetInt64(1)] = new StoredJob(S(2), S(3), S(4), S(5), S(6), reader.IsDBNull(7) ? null : reader.GetBoolean(7));
        }

        return capturedAt is null ? NoSnapshot : new StoredSnapshot(capturedAt, jobs);
    }

    /// <summary>The rows a collection stores: <paramref name="rows"/> less the job list, when it repeats the newest stored snapshot, and with the marker when it does not.</summary>
    internal static async Task<List<PgCronJobRunsCollector.Row>> FilterAsync(
        NpgsqlConnection connection, int serverId, List<PgCronJobRunsCollector.Row> rows, DateTime nowUtc, string? databaseName, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        var stored = await ReadNewestSnapshotAsync(connection, serverId, nowUtc, commandTimeoutSeconds, cancellationToken);
        return Select(rows, stored, nowUtc, databaseName);
    }
}
