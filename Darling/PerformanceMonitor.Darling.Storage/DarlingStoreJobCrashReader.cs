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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The TimescaleDB background jobs' crash counters, read live (#8787). A crash (the process died or was killed) is counted
/// apart from a failure and backs off further each time, so a job can sit hours from its next start while
/// <c>total_failures</c> reads zero. A role or version that cannot read gives <see cref="StoreJobCrashRead.Available"/>
/// false, never an exception. A store without the extension is available with no rows.
/// </summary>
public static class DarlingStoreJobCrashReader
{
    /// <summary>
    /// The <c>application_name</c> TimescaleDB's per-database job scheduler carries in <c>pg_stat_activity</c> (#10333).
    /// </summary>
    public const string SchedulerApplicationName = "TimescaleDB Background Worker Scheduler";

    /// <summary>
    /// One row per job TimescaleDB has run at least once.
    ///
    /// <para><c>running</c> is a backend in this database with the job's <c>application_name</c> (#9391), not
    /// <c>job_stats</c>: that view matches on <c>state</c>, which PostgreSQL hides from the <c>mcp</c> and <c>viewer</c>
    /// roles.</para>
    ///
    /// <para>A run in its start window is running too (#10333): the scheduler commits a provisional crash (<c>next_start</c>
    /// <c>-infinity</c>, counts up one) before the worker sets its name. It is told from a crash in backoff by the
    /// <c>LAST_CRASH_REPORTED</c> bit in <c>flags</c> (value 1), which a run's start clears and a scheduler sets on finding a
    /// crash. With no <see cref="SchedulerApplicationName"/> backend alive, the run died with its scheduler and reads as a
    /// crash. This arm holds only while <c>last_start</c> is within a minute of the database clock either way, which bounds how
    /// long an unreported crash, or a stamp left in the future by a clock step, reads as running.</para>
    /// </summary>
    public const string Sql = $@"
SELECT s.job_id, j.proc_name, j.hypertable_name, s.consecutive_crashes, s.total_crashes, s.consecutive_failures,
       CASE WHEN pg_catalog.isfinite(s.next_start) THEN s.next_start END AS next_start,
       (s.next_start = '-infinity' AND s.consecutive_crashes > 0) AS crash_backoff,
       (EXISTS (SELECT 1
                FROM pg_catalog.pg_stat_activity AS a
                WHERE a.datid = (SELECT d.oid FROM pg_catalog.pg_database AS d WHERE d.datname = pg_catalog.current_database())
                AND   a.application_name = j.application_name)
        OR (s.next_start = '-infinity' AND s.consecutive_crashes > 0
            AND (s.flags & 1) = 0
            AND s.last_start > pg_catalog.now() - interval '1 minute'
            AND s.last_start <= pg_catalog.now() + interval '1 minute'
            AND EXISTS (SELECT 1
                        FROM pg_catalog.pg_stat_activity AS a
                        WHERE a.datid = (SELECT d.oid FROM pg_catalog.pg_database AS d WHERE d.datname = pg_catalog.current_database())
                        AND   a.application_name = '{SchedulerApplicationName}'))) AS running
FROM _timescaledb_internal.bgw_job_stat AS s
JOIN timescaledb_information.jobs AS j USING (job_id)";

    /// <summary>One job's crash counters (<see cref="Sql"/>).</summary>
    /// <param name="JobId">TimescaleDB's job id.</param>
    /// <param name="ProcName">The job's procedure, for example <c>policy_compression</c>.</param>
    /// <param name="HypertableName">The hypertable or continuous aggregate the job serves, or null.</param>
    /// <param name="ConsecutiveCrashes">Crashes since the job last finished a run, not counting a running job's provisional one
    /// (#9391). Above zero it is backing off.</param>
    /// <param name="TotalCrashes">Lifetime crashes, not counting the provisional one.</param>
    /// <param name="ConsecutiveFailures">Error returns since the job last succeeded.</param>
    /// <param name="NextStart">Next start (UTC). Null when none is scheduled, and for an infinite value, which Npgsql would turn
    /// into the year 0001.</param>
    /// <param name="CrashBackoff">True when <c>next_start</c> is <c>-infinity</c> after a crash: the scheduler sets the next start
    /// itself, so the job is not lost. False while the job runs.</param>
    /// <param name="Running">True with a live backend (#9391), or for a started run not yet named under a live scheduler
    /// (#10333). The stored counters are then one too high, which <see cref="Adjust"/> takes out.</param>
    public sealed record StoreJobCrash(
        int JobId, string ProcName, string? HypertableName, int ConsecutiveCrashes, long TotalCrashes, int ConsecutiveFailures, DateTime? NextStart, bool CrashBackoff,
        bool Running = false);

    /// <summary>
    /// Turns TimescaleDB's stored crash counters into real ones (#9391): a running job's counts include the provisional crash
    /// its start added, so they read one lower (never below zero) and it is not in backoff. A job that died mid-run reads as
    /// not running and keeps its crash.
    /// </summary>
    public static StoreJobCrash Adjust(StoreJobCrash stored, bool running)
        => running
            ? stored with
            {
                ConsecutiveCrashes = Math.Max(0, stored.ConsecutiveCrashes - 1),
                TotalCrashes = Math.Max(0L, stored.TotalCrashes - 1),
                CrashBackoff = false,
                Running = true,
            }
            : stored with { Running = false };

    /// <summary>The result of <see cref="ReadAsync"/>.</summary>
    /// <param name="Available">True when the counters were read (a store without TimescaleDB reads as available with no jobs).</param>
    /// <param name="UnavailableReason">Why they could not be read, one sentence with the SQLSTATE, null when <paramref name="Available"/>.</param>
    /// <param name="Jobs">One row per job, most crashes first. Empty when not available.</param>
    public sealed record StoreJobCrashRead(bool Available, string? UnavailableReason, IReadOnlyList<StoreJobCrash> Jobs)
    {
        /// <summary>The jobs whose consecutive crash count is above zero.</summary>
        public IEnumerable<StoreJobCrash> Crashing
        {
            get
            {
                foreach (var job in Jobs)
                {
                    if (job.ConsecutiveCrashes > 0)
                    {
                        yield return job;
                    }
                }
            }
        }
    }

    private static async Task<IReadOnlyList<StoreJobCrash>> ReadJobsAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var jobs = new List<StoreJobCrash>();
        await using var command = postgres.CreateCommand(Sql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            jobs.Add(Adjust(
                new StoreJobCrash(
                    JobId: reader.GetInt32(0),
                    ProcName: reader.GetString(1),
                    HypertableName: reader.IsDBNull(2) ? null : reader.GetString(2),
                    ConsecutiveCrashes: reader.GetInt32(3),
                    TotalCrashes: reader.GetInt64(4),
                    ConsecutiveFailures: reader.GetInt32(5),
                    NextStart: reader.IsDBNull(6) ? null : DateTime.SpecifyKind(reader.GetDateTime(6), DateTimeKind.Utc),
                    CrashBackoff: reader.GetBoolean(7)),
                running: reader.GetBoolean(8)));
        }

        /* Most crashes first, by the real counts. */
        jobs.Sort(static (x, y) =>
        {
            var byConsecutive = y.ConsecutiveCrashes.CompareTo(x.ConsecutiveCrashes);
            if (byConsecutive != 0)
            {
                return byConsecutive;
            }

            var byTotal = y.TotalCrashes.CompareTo(x.TotalCrashes);
            return byTotal != 0 ? byTotal : x.JobId.CompareTo(y.JobId);
        });
        return jobs;
    }

    /// <summary>Reads the counters. Never throws for a missing view, a missing column or a refused role: it says why in the result.</summary>
    public static async Task<StoreJobCrashRead> ReadAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        try
        {
            await using (var probe = postgres.CreateCommand(DarlingStoreTableHealthReader.TimescaleProbeSql))
            {
                probe.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
                if (!(bool)(await probe.ExecuteScalarAsync(cancellationToken))!)
                {
                    return new StoreJobCrashRead(true, null, Array.Empty<StoreJobCrash>());
                }
            }

            return new StoreJobCrashRead(true, null, await ReadJobsAsync(postgres, cancellationToken));
        }
        catch (PostgresException ex) when (ex.SqlState is "42P01" or "42703" or "42501" or "3F000" or "42883")
        {
            return new StoreJobCrashRead(
                false,
                string.Create(CultureInfo.InvariantCulture,
                    $"not available: this TimescaleDB version or this store role does not expose the job crash counters (SQLSTATE {ex.SqlState})"),
                Array.Empty<StoreJobCrash>());
        }
    }
}
