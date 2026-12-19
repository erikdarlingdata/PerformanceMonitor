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
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #12116: the pg_cron collector stores a job's row only when its definition differs from the newest stored row of that job, or that row is
/// <see cref="PgCronJobRunsCollector.JobHeartbeat"/> old or more, the way <see cref="ServerConfigChangeGate"/> does for server_config (#11009). A job
/// definition changes rarely, and a row per job on every five-minute run was most of the table. Run rows (<c>run_id</c> set) always pass: the
/// end-time high-water mark owns them.
///
/// <para>The comparison reads the store, never memory, so a restart compares against what was stored. The compared columns are the ones the job read
/// shows: database, name, schedule, the database and role the job runs in and as, and active. The job's command is never collected (#12103), so a change
/// to the command alone is not a stored difference.</para>
/// </summary>
internal static class PgCronJobChangeGate
{
    /// <summary>
    /// The newest stored job row of each job of one server inside the heartbeat. A job with no row inside it is stored whatever it holds, so the read
    /// looks no further back, and the bound on <c>collection_time</c> keeps it an index range on (server_id, collection_time).
    /// </summary>
    internal const string NewestJobRowsSql =
        "SELECT DISTINCT ON (job_id) job_id, collection_time, database_name, job_name, schedule, job_database, job_username, active " +
        "FROM pg_cron_job_runs " +
        "WHERE server_id = $1 " +
        "AND run_id IS NULL " +
        "AND collection_time > $2 " +
        "ORDER BY job_id, collection_time DESC";

    internal readonly record struct StoredJob(
        DateTime CollectionTime, string? DatabaseName, string? JobName, string? Schedule, string? JobDatabase, string? JobUsername, bool? Active);

    /// <summary>
    /// Pure: the rows to store. Every run row, and a job row whose job has no stored row inside the heartbeat, or whose stored row holds a different
    /// definition. A job row without a job id is kept (nothing to compare it with).
    /// </summary>
    internal static List<PgCronJobRunsCollector.Row> Select(
        IReadOnlyList<PgCronJobRunsCollector.Row> rows, IReadOnlyDictionary<long, StoredJob> stored, DateTime nowUtc)
    {
        var keep = new List<PgCronJobRunsCollector.Row>(rows.Count);
        foreach (var row in rows)
        {
            if (row.RunId is not null || row.JobId is not { } jobId)
            {
                keep.Add(row);
                continue;
            }

            if (stored.TryGetValue(jobId, out var before)
                && nowUtc - before.CollectionTime < PgCronJobRunsCollector.JobHeartbeat
                && string.Equals(before.DatabaseName, row.DatabaseName, StringComparison.Ordinal)
                && string.Equals(before.JobName, row.JobName, StringComparison.Ordinal)
                && string.Equals(before.Schedule, row.Schedule, StringComparison.Ordinal)
                && string.Equals(before.JobDatabase, row.JobDatabase, StringComparison.Ordinal)
                && string.Equals(before.JobUsername, row.JobUsername, StringComparison.Ordinal)
                && before.Active == row.Active)
            {
                continue;
            }

            keep.Add(row);
        }

        return keep;
    }

    /// <summary>The newest stored job row of each job of the server inside the heartbeat, keyed by job id.</summary>
    internal static async Task<Dictionary<long, StoredJob>> ReadNewestJobRowsAsync(
        NpgsqlConnection connection, int serverId, DateTime nowUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(NewestJobRowsSql, connection) { CommandTimeout = commandTimeoutSeconds };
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

    /// <summary>The rows a collection stores: <paramref name="rows"/> less the job rows that repeat the newest stored row of their job.</summary>
    internal static async Task<List<PgCronJobRunsCollector.Row>> FilterAsync(
        NpgsqlConnection connection, int serverId, List<PgCronJobRunsCollector.Row> rows, DateTime nowUtc, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        /* A batch with no job row (a run-only batch) needs no read. */
        if (!rows.Exists(row => row.RunId is null))
        {
            return rows;
        }

        var stored = await ReadNewestJobRowsAsync(connection, serverId, nowUtc, commandTimeoutSeconds, cancellationToken);
        return Select(rows, stored, nowUtc);
    }
}
