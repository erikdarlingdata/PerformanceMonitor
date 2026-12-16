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
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Analysis.PerfCast;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>One server's tagged job runs with the data size at each, and what the server's job history says (#10527).
/// <see cref="UtcOffsetMinutes"/> and <see cref="TimeZoneId"/> are the newest collected clock, 0 and null when none is
/// collected. <see cref="JobHistoryCollected"/> is false when the server has no job history row collected since the
/// <c>collection_time</c> floor, a day below the lookback start (a PostgreSQL target, an Azure SQL Database or a stopped
/// Agent). <see cref="CurrentDataSizeMb"/> is the newest collected total when it was collected no more than
/// <see cref="DarlingPerfCastMaintenanceReader.MaxSizeAgeHours"/> hours before the as-of instant, else null. When an older
/// total is the newest, <see cref="StaleDataSizeAtUtc"/> is its collection time. <see cref="UnreadDatabases"/> counts the
/// databases left out of every total because no collection in the size read (the lookback and the day before it) read
/// their used size.
/// <see cref="ClockCollected"/> is false when the server has no collected time zone or offset, so run starts were read as
/// UTC. <see cref="JobHistoryCollectorSucceeded"/> is read only when <see cref="JobHistoryCollected"/> is false: whether
/// the job history collector has a successful run recorded for the server from the floor to the as-of instant (#10632),
/// so a server with no job history is told apart from one the collector has not reached yet. It is false whenever job
/// history was collected.</summary>
public sealed record PerfCastMaintenanceRead(
    int UtcOffsetMinutes,
    string? TimeZoneId,
    IReadOnlyList<MaintenanceJobHistory> Jobs,
    bool JobHistoryCollected,
    bool HasAgentBackupJob,
    decimal? CurrentDataSizeMb,
    int UnreadDatabases,
    bool ClockCollected,
    DateTime? StaleDataSizeAtUtc = null,
    bool JobHistoryCollectorSucceeded = false);

/// <summary>
/// The store reads behind PerfCast's maintenance windows (#10527). It reads the job outcome rows of <c>job_history</c>
/// (<c>step_id</c> 0, the rows <c>get_job_history</c> shows as "(Job outcome)") for the tagged jobs, and the server's
/// total used data file size from <c>v_database_size_stats</c>, and hands them to the pure
/// <see cref="MaintenanceWindowProjection"/> engine. The clock reading is the caller's.
///
/// <para><c>run_datetime</c> is the monitored server's local wall clock and <c>collection_time</c> is naive UTC. A run's
/// start is moved to UTC through the <c>server_properties</c> snapshot in force at that run: its <c>time_zone_id</c> when
/// one is stored, so each run date gets its own offset across a daylight-saving change, else its
/// <c>utc_offset_minutes</c>. A run's own <c>collection_time</c> is not its start: the first collection after a server is
/// added stores weeks of runs at one time.</para>
///
/// <para>A run pairs with the newest size total collected at or before its UTC start and no more than
/// <see cref="MaxSizeAgeHours"/> hours before it. A run with no total that recent has no data size and is counted, not
/// fitted. Today's size is held to the same age against the as-of instant.</para>
///
/// <para>The lookback is (start, as-of] in UTC. <c>run_datetime</c> is wall clock, and in a fall-back hour one wall-clock
/// value names two instants, so the SQL bounds on it are the lookback's local edges widened by
/// <see cref="LocalBoundPadHours"/> hours each side, and each row is kept or dropped in C# by its UTC start through the
/// clock in force at it. A clock change inside the lookback larger than the pad is not covered. Job history records no
/// offset, so a run in the second pass of a fall-back hour reads as the first pass, an hour early. When the lookback start
/// falls inside that hour, a second-pass run after the start can read as before it and is dropped.</para>
///
/// <para>A <see cref="DateTimeKind.Local"/> as-of instant is converted to UTC at entry. A UTC or unspecified one is read as
/// UTC.</para>
///
/// <para>Every <c>job_history</c> read binds a <c>collection_time</c> floor (<see cref="EventWindowFloor.For"/> of the
/// lookback start), because the table is a hypertable on <c>collection_time</c> and a run is never collected before it
/// starts, and stops at rows collected by the as-of instant, so an as-of replay reads only the job history known at as-of.</para>
/// </summary>
public static class DarlingPerfCastMaintenanceReader
{
    /// <summary>The longest lookback the reads take.</summary>
    public const int MaxLookbackDays = 90;

    /// <summary>A run pairs only with a size total collected this many hours before its start, or less, and today's size
    /// is a total collected this many hours before the as-of instant, or less.</summary>
    public const int MaxSizeAgeHours = MaintenanceWindowProjection.MaxDataSizeAgeHours;

    /// <summary>Hours the SQL bounds on <c>run_datetime</c> reach past the lookback's local edges, so a run in either
    /// pass of a fall-back hour comes back and is judged by its UTC start.</summary>
    public const int LocalBoundPadHours = 2;

    /// <summary>
    /// The server's clock snapshots: every <c>server_properties</c> row with an offset from the newest one at or before the
    /// lookback start up to the as-of instant, oldest first. $1 server_id, $2 the lookback start and $3 the as-of instant,
    /// naive UTC.
    /// </summary>
    public const string ClockSnapshotsSql = @"
SELECT
    p.collection_time,
    p.utc_offset_minutes,
    p.time_zone_id
FROM server_properties AS p
WHERE p.server_id = $1
AND   p.utc_offset_minutes IS NOT NULL
AND   p.collection_time <= $3
AND   p.collection_time >= coalesce(
          (SELECT max(b.collection_time)
           FROM server_properties AS b
           WHERE b.server_id = $1
           AND   b.utc_offset_minutes IS NOT NULL
           AND   b.collection_time <= $2),
          '-infinity'::timestamp)
ORDER BY p.collection_time";

    /// <summary>
    /// The job outcome rows of the named jobs. $1 server_id, $2 the trimmed job names, $3 and $4 the lookback's local
    /// edges widened by <see cref="LocalBoundPadHours"/> (start exclusive, end inclusive), $5 the <c>collection_time</c>
    /// floor, $6 the as-of instant: only rows collected by then are read, so an as-of replay sees the runs known at as-of and
    /// never a run collected after it, a run still going at as-of among them. A name matches through the store's own <c>lower()</c> on both sides (#10632), the rule the tag table's unique
    /// index keys on, so a name matches in every store collation: a C collation store folds only ASCII and a Turkish one
    /// folds I to a dotless i, where an invariant lowercase in .NET does neither. Each row comes back with the name it
    /// matched, and the caller keys the run by that name, so no second rule decides which tag a run is for. The caller keeps
    /// the rows whose UTC start is in the lookback. A row stored twice (the same instance id, job and start) comes back once
    /// per name.
    /// </summary>
    public const string RunsSql = @"
SELECT DISTINCT ON (n.name, jh.job_id, jh.instance_id, jh.run_datetime)
    n.name,
    jh.run_datetime,
    jh.run_duration_seconds,
    jh.run_status
FROM job_history AS jh
JOIN unnest($2::text[]) AS n (name)
  ON lower(jh.job_name) = lower(n.name)
WHERE jh.server_id = $1
AND   jh.collection_time >= $5
AND   jh.collection_time <= $6
AND   jh.step_id = 0
AND   jh.run_datetime > $3
AND   jh.run_datetime <= $4
AND   jh.run_status BETWEEN 0 AND 3
AND   jh.run_duration_seconds IS NOT NULL
ORDER BY n.name, jh.job_id, jh.instance_id, jh.run_datetime";

    /* The data files of the size read: $1 server_id, $2 the window start (exclusive) and $3 the as-of instant (inclusive),
       naive UTC. Only data files count, and tempdb does not, because its size follows workload. The whole-database row an
       Azure SQL Database sibling had (no file id) is not a file. A database whose used size is NULL in every collection of
       the window (an availability group secondary that cannot be read stores NULL every cycle) is unread. */
    private const string SizeFilesCte = @"
WITH files AS (
    SELECT
        s.collection_time,
        s.database_name,
        s.used_size_mb
    FROM v_database_size_stats AS s
    WHERE s.server_id = $1
    AND   s.collection_time > $2
    AND   s.collection_time <= $3
    AND   s.file_id IS NOT NULL
    AND   s.file_type_desc = 'ROWS'
    AND   s.database_name <> 'tempdb'
),
unread AS (
    SELECT f.database_name
    FROM files AS f
    GROUP BY f.database_name
    HAVING count(f.used_size_mb) = 0
)";

    /// <summary>
    /// The server's total used data file size at each size collection, over the databases that are not unread. $1
    /// server_id, $2 the window start (exclusive) and $3 the as-of instant (inclusive), naive UTC. An unread database (its
    /// used size NULL in every collection of the window) is left out of every total and counted by
    /// <see cref="UnreadDatabasesSql"/>. A collection in which a database that has a size in other collections reads NULL
    /// is still left out, so a partial total never reads as shrinkage.
    /// </summary>
    public const string SizeTotalsSql = SizeFilesCte + @"
SELECT
    f.collection_time,
    sum(f.used_size_mb) AS used_mb
FROM files AS f
WHERE NOT EXISTS (SELECT 1 FROM unread AS u WHERE u.database_name = f.database_name)
GROUP BY f.collection_time
HAVING count(*) FILTER (WHERE f.used_size_mb IS NULL) = 0
ORDER BY f.collection_time";

    /// <summary>The number of unread databases <see cref="SizeTotalsSql"/> leaves out, with the same parameters.</summary>
    public const string UnreadDatabasesSql = SizeFilesCte + @"
SELECT count(*) FROM unread";

    /// <summary>Whether the server has any job history row collected from the <c>collection_time</c> floor, a day below the
    /// lookback start, to the as-of instant, so an as-of replay is told what job history was known at as-of. $1 server_id,
    /// $2 the floor, $3 the as-of instant, naive UTC.</summary>
    public const string JobHistoryCollectedSql = @"
SELECT EXISTS (
    SELECT 1
    FROM job_history AS c
    WHERE c.server_id = $1
    AND   c.collection_time >= $2
    AND   c.collection_time <= $3
)";

    /// <summary>Whether the job history collector has a successful run recorded in <c>collection_log</c> for the server
    /// (#10632), from the <c>collection_time</c> floor to the as-of instant. A SUCCESS that abandoned its work is not one,
    /// by the shared #2926 predicate the collection health reads use. $1 server_id, $2 the floor, $3 the as-of instant,
    /// naive UTC.</summary>
    public const string JobHistoryCollectorSucceededSql = @"
SELECT EXISTS (
    SELECT 1
    FROM collection_log
    WHERE server_id = $1
    AND   collector_name = 'job_history'
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   status = 'SUCCESS'
    AND   NOT COALESCE(" + global::PerformanceMonitor.Collectors.EnumeratedCollectorDriver.AbandonedByNotePredicateSql + @", false)
)";

    /// <summary>
    /// The Agent backup jobs with a row in the widened window, one row per job. A job is a backup job when a step's
    /// collected text (the step message) holds <c>BACKUP DATABASE</c> or <c>BACKUP LOG</c>, whatever its names. Else its
    /// job name must hold none of the words that start with purg, cleanup, clean up, delet, histor, remov, verif and
    /// restor (purge, deleted, history, removal, verify, verification, restore), and then it is one when a step's name
    /// holds "backup" or "back up" and none of the words, or when its job name or category holds "backup" or "back up" and
    /// no step's name holds "backup" or "back up" beside one of the words. A word counts only with no letter before it, so
    /// <c>DatabaseBackup - OrderHistory - FULL</c> is a backup job and <c>sp_delete_backuphistory</c> and
    /// <c>Backup verification</c> are not. A word joined to a backup by and, then, &amp; or + (<c>Backup and verify</c>,
    /// <c>Backup and verify and cleanup</c>) is the backup job's own later work, so it does not count. The database segment
    /// of a backup wrapper's name (the middle of <c>DatabaseBackup - HistoryArchive - FULL</c>, ending FULL, DIFF or LOG)
    /// names the databases backed up, so it does not count either. So a backup step keeps its job a backup job beside a sibling
    /// retention step, and a job that restores or verifies backups (a job <c>Restore backup to QA</c> with a step
    /// <c>Download latest backup</c>, or a job in category Backups with a step <c>Verify backup files</c>) is not one
    /// unless its step text shows a backup. Agent writes a wrapper message for every step (a sqlcmd step with an output
    /// file, a DTExec maintenance plan step), so most backup jobs never show the BACKUP text and are found by name.
    /// Case-insensitive.
    /// <para>The result only decides whether the server gets the sentence that no Agent backup job was found, so the
    /// names are a heuristic with known misses. A job found only by its job name or category beside a step
    /// <c>Delete expired backup files</c> is not found, and a job that cleans up or checks backups under a word not in the
    /// list is found.</para>
    /// <para>$1 server_id, $2 and $3 the lookback's local edges widened by <see cref="LocalBoundPadHours"/>, $4 the
    /// <c>collection_time</c> floor, $5 and $6 the local edges narrowed by the same pad, $7 the as-of instant, the last
    /// <c>collection_time</c> read. <c>inside</c> is whether the job
    /// has a row between the narrowed edges, which is in the lookback for any clock. <c>edge_runs</c> are its run times
    /// outside them, which the caller judges by their UTC start.</para>
    /// <para>The name and text tests run once per distinct job, step name, category, step flag and backup-text flag
    /// (<c>k</c>), not once per history row, and the jobs they keep (<c>keep</c>) are joined back to the rows for their
    /// run times. A job with no <c>job_id</c> is one job, and the join matches it by the flag <c>no_id</c>.</para>
    /// </summary>
    public const string AgentJobsSql = @"
WITH k AS
(
    SELECT
        jh.job_id,
        jh.job_name,
        jh.category_name,
        jh.step_name,
        (jh.step_id > 0) AS is_step,
        (jh.message ILIKE '%BACKUP DATABASE%' OR jh.message ILIKE '%BACKUP LOG%') AS is_backup_text
    FROM job_history AS jh
    WHERE jh.server_id = $1
    AND   jh.collection_time >= $4
    AND   jh.collection_time <= $7
    AND   jh.run_datetime > $2
    AND   jh.run_datetime <= $3
    GROUP BY jh.job_id, jh.job_name, jh.category_name, jh.step_name, (jh.step_id > 0),
             (jh.message ILIKE '%BACKUP DATABASE%' OR jh.message ILIKE '%BACKUP LOG%')
),
keep AS
(
    SELECT
        jh.job_id,
        (jh.job_id IS NULL) AS no_id
    FROM k AS jh
    GROUP BY jh.job_id
    HAVING bool_or(jh.is_step AND jh.is_backup_text)
    OR     (NOT bool_or(coalesce(" + JobNameHoldsWord + @", false))
            AND (bool_or(jh.is_step
                         AND jh.step_name ILIKE ANY (ARRAY['%backup%', '%back up%'])
                         AND NOT coalesce(" + StepNameHoldsWord + @", false))
                 OR (bool_or(jh.job_name ILIKE ANY (ARRAY['%backup%', '%back up%'])
                             OR jh.category_name ILIKE ANY (ARRAY['%backup%', '%back up%']))
                     AND NOT bool_or(coalesce(jh.is_step
                                              AND jh.step_name ILIKE ANY (ARRAY['%backup%', '%back up%'])
                                              AND " + StepNameHoldsWord + @", false)))))
)
SELECT
    bool_or(jh.run_datetime > $5 AND jh.run_datetime <= $6) AS inside,
    coalesce(array_agg(DISTINCT jh.run_datetime) FILTER (WHERE jh.run_datetime <= $5 OR jh.run_datetime > $6), '{}') AS edge_runs
FROM job_history AS jh
JOIN keep
  ON  keep.no_id = (jh.job_id IS NULL)
  AND coalesce(keep.job_id, '') = coalesce(jh.job_id, '')
WHERE jh.server_id = $1
AND   jh.collection_time >= $4
AND   jh.collection_time <= $7
AND   jh.run_datetime > $2
AND   jh.run_datetime <= $3
GROUP BY jh.job_id";

    /* The stems of the words that make a name not a backup's (#10632): a word counts when it starts with one, with no
       letter before it, so "OrderHistory" holds none, "sp_delete_backuphistory" holds "delete" (an underscore is no
       letter) and "Backup verification" holds "verification". */
    private const string NotBackupStems = "(purg|clean ?up|delet|histor|remov|verif|restor)";

    private const string NotBackupWordPattern = "'(^|[^[:alpha:]])" + NotBackupStems + "'";

    /* A backup joined to one or more of the words by and, then, & or + names a job that backs up and then does those
       words' work (#10632), as "Backup and verify" and "Backup and Verify and Cleanup" do, so the joined phrase is read as
       a backup before the words are looked for. */
    private const string JoinedToBackupPattern =
        "'back ?ups?(([^[:alpha:]]+(and|then)[^[:alpha:]]+|[^[:alpha:]]*[&+][^[:alpha:]]*)" + NotBackupStems + "[[:alpha:]]*)+'";

    /* A backup wrapper's name, DatabaseBackup - <databases> - FULL, DIFF or LOG, carries the databases it backs up in its
       middle segment (#10632), and a database name such as HistoryArchive is no cleanup, so that segment is dropped
       before the words are looked for. Applied with the 'i' flag only: the name is one wrapper at most. */
    private const string WrapperDatabaseSegmentPattern =
        "'^([[:space:]]*databasebackup[[:space:]]+-[[:space:]]).+([[:space:]]-[[:space:]]+(full|diff|log)[[:space:]]*)$'";

    private const string JobNameHoldsWord =
        "regexp_replace(regexp_replace(jh.job_name, " + WrapperDatabaseSegmentPattern + ", '\\1\\2', 'i'), "
        + JoinedToBackupPattern + ", 'backup', 'gi') ~* " + NotBackupWordPattern;

    private const string StepNameHoldsWord =
        "regexp_replace(regexp_replace(jh.step_name, " + WrapperDatabaseSegmentPattern + ", '\\1\\2', 'i'), "
        + JoinedToBackupPattern + ", 'backup', 'gi') ~* " + NotBackupWordPattern;

    /// <summary>Reads the tagged jobs' runs over the <paramref name="lookbackDays"/> days up to
    /// <paramref name="asOfUtc"/>, each with the server's total data size at its start, and what the server's job history
    /// says. Each job comes back under the trimmed name it was asked by, the name its runs matched (#10632).</summary>
    public static async Task<PerfCastMaintenanceRead> ReadAsync(
        NpgsqlDataSource dataSource, int serverId, IReadOnlyCollection<string> jobNames, DateTime asOfUtc, int lookbackDays,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(jobNames);
        var lookback = await ReadLookbackAsync(dataSource, serverId, asOfUtc, lookbackDays, commandTimeoutSeconds, cancellationToken);
        var runsByJob = await ReadRunsAsync(dataSource, serverId, jobNames, lookback, commandTimeoutSeconds, cancellationToken);
        var asOf = lookback.AsOf;

        /* Sizes from a day before the lookback start, so the first run in it can pair with a total up to a day old. */
        var sizeFrom = lookback.StartUtc.AddHours(-MaxSizeAgeHours);
        var sizes = await ReadSizeTotalsAsync(dataSource, serverId, sizeFrom, asOf, commandTimeoutSeconds, cancellationToken);
        var unread = await ReadUnreadDatabasesAsync(dataSource, serverId, sizeFrom, asOf, commandTimeoutSeconds, cancellationToken);
        var sizeTimes = sizes.Select(s => s.At).ToArray();

        var jobs = runsByJob.Values
            .OrderBy(j => j.Name, StringComparer.OrdinalIgnoreCase)
            .Select(j => new MaintenanceJobHistory(j.Name, j.Runs
                .OrderBy(r => r.StartLocal)
                .Select(r => new MaintenanceWindowRun(r.StartLocal, r.Seconds, r.Outcome, SizeAt(sizes, sizeTimes, r.StartUtc)))
                .ToList()))
            .ToList();

        var collected = await ReadJobHistoryCollectedAsync(dataSource, serverId, lookback.Floor, asOf, commandTimeoutSeconds, cancellationToken);
        /* Only a server with no job history needs to know whether the collector has run on it (#10632). */
        var collectorSucceeded = !collected
            && await ReadJobHistoryCollectorSucceededAsync(dataSource, serverId, lookback.Floor, asOf, commandTimeoutSeconds, cancellationToken);
        var backupJobs = await ReadAgentBackupJobsAsync(
            dataSource, serverId, lookback.PadStart, lookback.PadEnd, lookback.Floor, lookback.LocalStart.AddHours(LocalBoundPadHours),
            lookback.LocalEnd.AddHours(-LocalBoundPadHours), asOf, commandTimeoutSeconds, cancellationToken);
        var hasBackup = backupJobs.Any(j => j.Inside || j.EdgeRuns.Any(t => lookback.InLookback(lookback.UtcOf(t))));

        /* Today's size is the newest total only when it is as recent as a run's pairing allows, against the as-of
           instant. An older newest total gives no size, and its collection time goes to the answer. */
        DateTime? staleAt = null;
        decimal? currentMb = null;
        if (sizes.Count > 0)
        {
            if (asOf - sizes[^1].At <= TimeSpan.FromHours(MaxSizeAgeHours)) currentMb = sizes[^1].Mb;
            else staleAt = sizes[^1].At;
        }

        var clocks = lookback.Clocks;
        var newest = clocks.Count == 0 ? null : clocks[^1];
        return new PerfCastMaintenanceRead(
            newest?.OffsetMinutes ?? 0, newest?.TimeZoneId, jobs, collected, hasBackup, currentMb,
            unread, ClockCollected: clocks.Count > 0, StaleDataSizeAtUtc: staleAt, JobHistoryCollectorSucceeded: collectorSucceeded);
    }

    /// <summary>Test seam (#10527): runs before each store command this reader sends, handed the command's SQL, so a test
    /// can count the reads a call makes and fail one. Unset in production.</summary>
    internal static readonly AsyncLocal<Func<string, CancellationToken, Task>?> CommandSeam = new();

    /// <summary>The as-of instant as UTC: a <see cref="DateTimeKind.Local"/> value is converted from
    /// <paramref name="localZone"/> (the host's zone in every caller), and a UTC or unspecified one is read as UTC.</summary>
    internal static DateTime AsOfUtc(DateTime asOf, TimeZoneInfo localZone) =>
        asOf.Kind == DateTimeKind.Local
            ? TimeZoneInfo.ConvertTimeToUtc(DateTime.SpecifyKind(asOf, DateTimeKind.Unspecified), localZone)
            : DateTime.SpecifyKind(asOf, DateTimeKind.Utc);

    /// <summary>The lookback (start, as-of] in naive UTC, the server's clocks over it and its local edges.</summary>
    private sealed record Lookback(DateTime StartUtc, DateTime AsOf, DateTime Floor, List<ClockSnapshot> Clocks, DateTime LocalStart, DateTime LocalEnd)
    {
        /// <summary>The SQL bounds on <c>run_datetime</c>: the local edges widened by <see cref="LocalBoundPadHours"/>.</summary>
        public DateTime PadStart => LocalStart.AddHours(-LocalBoundPadHours);

        public DateTime PadEnd => LocalEnd.AddHours(LocalBoundPadHours);

        /// <summary>A server-local time in UTC through the clock in force at it.</summary>
        public DateTime UtcOf(DateTime local) => ClockForLocal(Clocks, local).ToUtc(local);

        public bool InLookback(DateTime utc) => utc > StartUtc && utc <= AsOf;
    }

    private static async Task<Lookback> ReadLookbackAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime asOfUtc, int lookbackDays, int timeout, CancellationToken ct)
    {
        if (lookbackDays < 1 || lookbackDays > MaxLookbackDays)
        {
            throw new ArgumentOutOfRangeException(nameof(lookbackDays), lookbackDays, $"The lookback runs from 1 to {MaxLookbackDays} days.");
        }

        var asOf = DateTime.SpecifyKind(AsOfUtc(asOfUtc, TimeZoneInfo.Local), DateTimeKind.Unspecified);
        var startUtc = asOf.AddDays(-lookbackDays);
        var clocks = await ReadClocksAsync(dataSource, serverId, startUtc, asOf, timeout, ct);
        return new Lookback(startUtc, asOf, EventWindowFloor.For(startUtc), clocks,
            ClockAtUtc(clocks, startUtc).ToServerLocal(startUtc), ClockAtUtc(clocks, asOf).ToServerLocal(asOf));
    }

    /// <summary>The named jobs' outcome rows whose UTC start is in the lookback, by the trimmed name each matched (#10632).
    /// No name, no read.</summary>
    private static async Task<Dictionary<string, (string Name, List<(DateTime StartLocal, DateTime StartUtc, long Seconds, MaintenanceRunOutcome Outcome)> Runs)>> ReadRunsAsync(
        NpgsqlDataSource dataSource, int serverId, IReadOnlyCollection<string> jobNames, Lookback lookback, int timeout, CancellationToken ct)
    {
        var runsByJob = new Dictionary<string, (string Name, List<(DateTime StartLocal, DateTime StartUtc, long Seconds, MaintenanceRunOutcome Outcome)> Runs)>(StringComparer.Ordinal);
        var names = jobNames.Where(n => !string.IsNullOrWhiteSpace(n)).Select(n => n.Trim()).Distinct(StringComparer.Ordinal).ToArray();
        if (names.Length == 0) return runsByJob;

        await using var command = dataSource.CreateCommand(RunsSql);
        command.CommandTimeout = timeout;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = names });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = lookback.PadStart });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = lookback.PadEnd });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = lookback.Floor });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = lookback.AsOf });
        await BeforeCommandAsync(RunsSql, ct);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var startLocal = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Unspecified);
            var runUtc = lookback.UtcOf(startLocal);
            if (!lookback.InLookback(runUtc)) continue;
            var name = reader.GetString(0);
            if (!runsByJob.TryGetValue(name, out var job))
            {
                job = (name, new List<(DateTime, DateTime, long, MaintenanceRunOutcome)>());
                runsByJob[name] = job;
            }
            job.Runs.Add((
                startLocal,
                runUtc,
                Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture),
                (MaintenanceRunOutcome)Convert.ToInt32(reader.GetValue(3), CultureInfo.InvariantCulture)));
        }
        return runsByJob;
    }

    private static Task BeforeCommandAsync(string sql, CancellationToken ct) =>
        CommandSeam.Value is { } seam ? seam(sql, ct) : Task.CompletedTask;

    /// <summary>Reads and projects: the maintenance windows for one server's tagged jobs.
    /// <paramref name="jobHistoryEngineCapable"/> answers <see cref="MaintenanceServerFacts.JobHistoryEngineCapable"/>, the
    /// caller's reading of the server's engine. It is asked only when the server has no job history (#10632), and with
    /// none given the server's engine counts as having no Agent job history.</summary>
    public static async Task<MaintenanceWindowResult> ProjectAsync(
        NpgsqlDataSource dataSource, int serverId, IReadOnlyList<MaintenanceJobTag> tags, DateTime asOfUtc, int lookbackDays,
        decimal dataMultiplier, int commandTimeoutSeconds, CancellationToken cancellationToken,
        Func<CancellationToken, Task<bool>>? jobHistoryEngineCapable = null)
    {
        ArgumentNullException.ThrowIfNull(tags);
        var read = await ReadAsync(dataSource, serverId, tags.Select(t => t.JobName).ToList(), asOfUtc, lookbackDays, commandTimeoutSeconds, cancellationToken);
        var engineCapable = !read.JobHistoryCollected && jobHistoryEngineCapable is not null && await jobHistoryEngineCapable(cancellationToken);
        var facts = new MaintenanceServerFacts(
            read.JobHistoryCollected, read.HasAgentBackupJob, read.CurrentDataSizeMb, read.UnreadDatabases, read.ClockCollected, read.StaleDataSizeAtUtc,
            engineCapable, read.JobHistoryCollectorSucceeded);
        return MaintenanceWindowProjection.Project(tags, read.Jobs, facts, AsOfUtc(asOfUtc, TimeZoneInfo.Local), dataMultiplier);
    }

    /// <summary>Reads the server's tags from <c>config.perfcast_maintenance_jobs</c> (V339) and projects them: the
    /// maintenance windows for every job tagged on the server, each with the kind and finish time its tag holds. Returns the
    /// tag rows beside the result. A server with no tag gets no job. <paramref name="jobHistoryEngineCapable"/> is
    /// <see cref="ProjectAsync"/>'s, asked only for a tagged server with no job history.</summary>
    public static async Task<(IReadOnlyList<PerfCastMaintenanceJob> Tags, MaintenanceWindowResult Result)> ProjectTaggedAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime asOfUtc, int lookbackDays, decimal dataMultiplier, int commandTimeoutSeconds,
        CancellationToken cancellationToken, Func<CancellationToken, Task<bool>>? jobHistoryEngineCapable = null)
    {
        var rows = await PerfCastMaintenanceJobStore.ReadAsync(dataSource, serverId, commandTimeoutSeconds, cancellationToken);
        if (rows.Count == 0)
        {
            /* No tag, so no job history, data size or clock is read. */
            return (rows, MaintenanceWindowProjection.Project([], [], new MaintenanceServerFacts(), AsOfUtc(asOfUtc, TimeZoneInfo.Local), dataMultiplier));
        }

        var result = await ProjectAsync(
            dataSource, serverId, rows.Select(j => j.ToTag()).ToList(), asOfUtc, lookbackDays, dataMultiplier, commandTimeoutSeconds, cancellationToken,
            jobHistoryEngineCapable);
        return (rows, result);
    }

    /// <summary>Whether the job named <paramref name="jobName"/> (matched without case, trimmed) has a run on the server in
    /// the <paramref name="days"/> days up to <paramref name="asOfUtc"/>, on the server's clock. It reads only the clock
    /// snapshots and the job's runs, the same two reads <see cref="ReadAsync"/> keeps a run by.</summary>
    public static async Task<bool> RanInLastDaysAsync(
        NpgsqlDataSource dataSource, int serverId, string jobName, DateTime asOfUtc, int days, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        var lookback = await ReadLookbackAsync(dataSource, serverId, asOfUtc, days, commandTimeoutSeconds, cancellationToken);
        var runs = await ReadRunsAsync(dataSource, serverId, [jobName], lookback, commandTimeoutSeconds, cancellationToken);
        return runs.Values.Any(j => j.Runs.Count > 0);
    }

    private static async Task<int> ReadUnreadDatabasesAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime fromUtc, DateTime asOfUtc, int timeout, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(UnreadDatabasesSql);
        command.CommandTimeout = timeout;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(fromUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified) });
        await BeforeCommandAsync(UnreadDatabasesSql, ct);
        var value = await command.ExecuteScalarAsync(ct);
        return value is null or DBNull ? 0 : Convert.ToInt32(value, CultureInfo.InvariantCulture);
    }

    /// <summary>One <c>server_properties</c> clock snapshot and the clock it resolves to.</summary>
    private sealed record ClockSnapshot(DateTime CollectionTime, int OffsetMinutes, string? TimeZoneId, ServerClock Clock);

    private static async Task<List<ClockSnapshot>> ReadClocksAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime startUtc, DateTime asOfUtc, int timeout, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(ClockSnapshotsSql);
        command.CommandTimeout = timeout;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = startUtc });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = asOfUtc });
        var clocks = new List<ClockSnapshot>();
        await BeforeCommandAsync(ClockSnapshotsSql, ct);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var offset = Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture);
            var zone = reader.IsDBNull(2) ? null : reader.GetString(2);
            clocks.Add(new ClockSnapshot(DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Unspecified), offset, zone,
                ServerClock.Resolve(zone, offset)));
        }
        return clocks;
    }

    /// <summary>The clock of the newest snapshot at or before <paramref name="utc"/>, else the oldest one, else UTC.</summary>
    private static ServerClock ClockAtUtc(List<ClockSnapshot> clocks, DateTime utc)
    {
        if (clocks.Count == 0) return ServerClock.Utc;
        for (var i = clocks.Count - 1; i >= 0; i--)
        {
            if (clocks[i].CollectionTime <= utc) return clocks[i].Clock;
        }
        return clocks[0].Clock;
    }

    /// <summary>The clock in force at a server-local time: the newest snapshot taken at or before that time read through
    /// the snapshot's own clock, else the oldest one, else UTC. When that reading lands at or after the next snapshot,
    /// the next snapshot's clock is taken (#10632): the next snapshot saw its own offset in force by then, so the older
    /// clock no longer held. With only an offset collected, a run between a spring-forward and the next snapshot reads
    /// through the older offset an hour late, and lands past that snapshot when the snapshot came within the hour.</summary>
    private static ServerClock ClockForLocal(List<ClockSnapshot> clocks, DateTime local)
    {
        if (clocks.Count == 0) return ServerClock.Utc;
        for (var i = clocks.Count - 1; i >= 0; i--)
        {
            var utc = clocks[i].Clock.ToUtc(local);
            if (clocks[i].CollectionTime > utc) continue;
            return i + 1 < clocks.Count && utc >= clocks[i + 1].CollectionTime ? clocks[i + 1].Clock : clocks[i].Clock;
        }
        return clocks[0].Clock;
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
        await BeforeCommandAsync(SizeTotalsSql, ct);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            if (reader.IsDBNull(1)) continue;
            totals.Add((DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Unspecified),
                Convert.ToDecimal(reader.GetValue(1), CultureInfo.InvariantCulture)));
        }
        return totals;
    }

    private static async Task<bool> ReadJobHistoryCollectedAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime floor, DateTime asOfUtc, int timeout, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(JobHistoryCollectedSql);
        command.CommandTimeout = timeout;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = floor });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified) });
        await BeforeCommandAsync(JobHistoryCollectedSql, ct);
        var value = await command.ExecuteScalarAsync(ct);
        return value is true;
    }

    private static async Task<bool> ReadJobHistoryCollectorSucceededAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime floor, DateTime asOfUtc, int timeout, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(JobHistoryCollectorSucceededSql);
        command.CommandTimeout = timeout;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = floor });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified) });
        await BeforeCommandAsync(JobHistoryCollectorSucceededSql, ct);
        var value = await command.ExecuteScalarAsync(ct);
        return value is true;
    }

    private static async Task<List<(bool Inside, DateTime[] EdgeRuns)>> ReadAgentBackupJobsAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime padStart, DateTime padEnd, DateTime floor, DateTime innerStart,
        DateTime innerEnd, DateTime asOfUtc, int timeout, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(AgentJobsSql);
        command.CommandTimeout = timeout;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = padStart });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = padEnd });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = floor });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = innerStart });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = innerEnd });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified) });
        var jobs = new List<(bool, DateTime[])>();
        await BeforeCommandAsync(AgentJobsSql, ct);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var inside = !reader.IsDBNull(0) && reader.GetBoolean(0);
            var edge = reader.IsDBNull(1)
                ? []
                : reader.GetFieldValue<DateTime[]>(1).Select(t => DateTime.SpecifyKind(t, DateTimeKind.Unspecified)).ToArray();
            jobs.Add((inside, edge));
        }
        return jobs;
    }

    /// <summary>The newest total at or before <paramref name="atUtc"/> and at most <see cref="MaxSizeAgeHours"/> hours
    /// older than it, or null when there is none that recent.</summary>
    private static decimal? SizeAt(List<(DateTime At, decimal Mb)> sizes, DateTime[] times, DateTime atUtc)
    {
        var i = Array.BinarySearch(times, atUtc);
        if (i < 0) i = ~i - 1;
        if (i < 0) return null;
        return atUtc - sizes[i].At <= TimeSpan.FromHours(MaxSizeAgeHours) ? sizes[i].Mb : null;
    }
}
