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
/// <para>The comparison reads the store, never memory, so a restart compares against what was stored. The compared columns are the ones the job read
/// shows: database, name, schedule, the database and role the job runs in and as, and active. The job's command is never collected (#12103), so a change
/// to the command alone is not a stored difference. The collector has no row for "no jobs", so a list that became empty stores nothing and the read keeps
/// showing the last stored list.</para>
/// </summary>
internal static class PgCronJobChangeGate
{
    /// <summary>
    /// The job rows of the newest stored job snapshot of one server inside the heartbeat. With no snapshot inside it the list is stored whatever it holds, so
    /// the read looks no further back, and the bound on <c>collection_time</c> keeps it an index range on (server_id, collection_time).
    /// </summary>
    internal const string NewestSnapshotSql =
        "WITH newest AS MATERIALIZED (" +
        "SELECT max(collection_time) AS captured_at FROM pg_cron_job_runs " +
        "WHERE server_id = $1 AND run_id IS NULL AND collection_time > $2) " +
        "SELECT c.job_id, c.collection_time, c.database_name, c.job_name, c.schedule, c.job_database, c.job_username, c.active " +
        "FROM pg_cron_job_runs AS c " +
        "JOIN newest AS n ON n.captured_at = c.collection_time " +
        "WHERE c.server_id = $1 AND c.run_id IS NULL";

    internal readonly record struct StoredJob(
        DateTime CollectionTime, string? DatabaseName, string? JobName, string? Schedule, string? JobDatabase, string? JobUsername, bool? Active);

    private static bool Same(StoredJob before, PgCronJobRunsCollector.Row row) =>
        string.Equals(before.DatabaseName, row.DatabaseName, StringComparison.Ordinal)
        && string.Equals(before.JobName, row.JobName, StringComparison.Ordinal)
        && string.Equals(before.Schedule, row.Schedule, StringComparison.Ordinal)
        && string.Equals(before.JobDatabase, row.JobDatabase, StringComparison.Ordinal)
        && string.Equals(before.JobUsername, row.JobUsername, StringComparison.Ordinal)
        && before.Active == row.Active;

    /// <summary>
    /// Pure: the rows to store. Every run row, and either every job row or none. All of them when there is no stored snapshot inside the heartbeat, when its
    /// age is the heartbeat or more, or when the current set differs from it (a different count, a job id the snapshot lacks, a different definition). A job row
    /// without a job id is kept with the rest (nothing to compare it with).
    /// </summary>
    internal static List<PgCronJobRunsCollector.Row> Select(
        IReadOnlyList<PgCronJobRunsCollector.Row> rows, IReadOnlyDictionary<long, StoredJob> stored, DateTime nowUtc)
    {
        var jobRows = new List<PgCronJobRunsCollector.Row>();
        foreach (var row in rows)
        {
            if (row.RunId is null)
            {
                jobRows.Add(row);
            }
        }

        var unchanged = jobRows.Count > 0 && jobRows.Count == stored.Count;
        if (unchanged)
        {
            foreach (var row in jobRows)
            {
                if (row.JobId is not { } jobId
                    || !stored.TryGetValue(jobId, out var before)
                    || nowUtc - before.CollectionTime >= PgCronJobRunsCollector.JobHeartbeat
                    || !Same(before, row))
                {
                    unchanged = false;
                    break;
                }
            }
        }

        if (!unchanged)
        {
            return rows.ToList();
        }

        var runsOnly = new List<PgCronJobRunsCollector.Row>(rows.Count - jobRows.Count);
        foreach (var row in rows)
        {
            if (row.RunId is not null)
            {
                runsOnly.Add(row);
            }
        }

        return runsOnly;
    }

    /// <summary>The job rows of the newest stored snapshot of the server inside the heartbeat, keyed by job id. Empty when there is none.</summary>
    internal static async Task<Dictionary<long, StoredJob>> ReadNewestSnapshotAsync(
        NpgsqlConnection connection, int serverId, DateTime nowUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(NewestSnapshotSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind, as every read of a naive timestamp column here does: a Utc kind infers timestamptz and slides the bound east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - PgCronJobRunsCollector.JobHeartbeat, DateTimeKind.Unspecified));

        var stored = new Dictionary<long, StoredJob>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            stored[reader.GetInt64(0)] = new StoredJob(
                reader.GetDateTime(1), S(2), S(3), S(4), S(5), S(6), reader.IsDBNull(7) ? null : reader.GetBoolean(7));
        }

        return stored;
    }

    /// <summary>The rows a collection stores: <paramref name="rows"/> less the job rows, when the job list repeats the newest stored snapshot.</summary>
    internal static async Task<List<PgCronJobRunsCollector.Row>> FilterAsync(
        NpgsqlConnection connection, int serverId, List<PgCronJobRunsCollector.Row> rows, DateTime nowUtc, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        /* A batch with no job row (a run-only batch) needs no read. */
        if (!rows.Exists(row => row.RunId is null))
        {
            return rows;
        }

        var stored = await ReadNewestSnapshotAsync(connection, serverId, nowUtc, commandTimeoutSeconds, cancellationToken);
        return Select(rows, stored, nowUtc);
    }
}
