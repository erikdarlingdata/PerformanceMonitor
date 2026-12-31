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

namespace PerformanceMonitor.Darling.Storage;

public static partial class TimescaleSupport
{
    /* ---------------- compression-job self-heal (#1581) ---------------- */

    /// <summary>
    /// Whether <paramref name="timescaleVersion"/> has upstream #9360 (#3591): true from
    /// <see cref="TimescaleNextStartSanitizedFrom"/> up, false below it and for <c>null</c> (unknown means old, see the
    /// constant). Pure, so the arms pin.
    /// </summary>
    public static bool SchedulerRecoversNegativeInfinity(Version? timescaleVersion)
        => timescaleVersion is not null && timescaleVersion >= TimescaleNextStartSanitizedFrom;

    /// <summary>
    /// <c>pg_extension.extversion</c> for timescaledb as a <see cref="Version"/>, or <c>null</c> when it cannot be read
    /// (#3591). It decides a sentence, not whether to page, so a store hiccup falls back to the conservative text instead of
    /// failing the check. Debug on failure.
    /// </summary>
    public static async Task<Version?> ReadTimescaleVersionAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            using var command = new NpgsqlCommand(
                "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'", connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            var raw = await command.ExecuteScalarAsync(cancellationToken) as string;
            var parsed = ParseTimescaleVersion(raw);
            if (parsed is null)
            {
                logger?.LogDebug("TimescaleDB extversion '{Raw}' did not parse as a version — treating the store as pre-2.26.4 for the compression dead-job text (#3591)", raw ?? "(absent)");
            }

            return parsed;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Could not read the TimescaleDB extension version — treating the store as pre-2.26.4 for the compression dead-job text (#3591): {Message}", ex.Message);
            return null;
        }
    }

    /// <summary>
    /// The numeric prefix of an <c>extversion</c> string as a <see cref="Version"/> (#3591). A development suffix
    /// (<c>2.29.0-dev</c>) is dropped because a dev build past 2.26.4 has the fix. Fewer than two dotted numbers
    /// (<c>null</c>, empty, a bare <c>2</c>) gives <c>null</c>, which the caller reads as old. Pure so it pins.
    /// </summary>
    public static Version? ParseTimescaleVersion(string? extversion)
    {
        if (string.IsNullOrWhiteSpace(extversion))
        {
            return null;
        }

        var span = extversion.AsSpan().Trim();
        int end = 0;
        while (end < span.Length && (char.IsAsciiDigit(span[end]) || span[end] == '.'))
        {
            end++;
        }

        var numeric = span[..end].TrimEnd('.');
        return numeric.Contains('.') && Version.TryParse(numeric, out var version) ? version : null;
    }

    /// <summary>
    /// The re-arm statement (#1581). Below TimescaleDB 2.26.4 only: above it, it resets the crash backoff (#3591,
    /// <see cref="StuckPolicyJob.SchedulerRetries"/>). <c>$1::integer</c> because PostgreSQL does not down-cast the bigint
    /// Npgsql sends to <c>alter_job</c>.
    /// </summary>
    public const string RearmJobSql = "SELECT alter_job($1::integer, next_start => now())";

    /// <summary>
    /// The stuck-<c>Running</c> bound: <c>max(2x the schedule interval, a floor)</c>. A run in progress finishes well within
    /// twice its cadence, so crossing it means it hung. A missing or non-positive interval falls back to the floor. Pure so
    /// the predicate pins.
    /// </summary>
    public static TimeSpan StuckRunningBound(TimeSpan? scheduleInterval)
    {
        if (scheduleInterval is TimeSpan interval && interval > TimeSpan.Zero)
        {
            var twice = interval + interval;
            return twice > s_stuckRunningFloor ? twice : s_stuckRunningFloor;
        }

        return s_stuckRunningFloor;
    }

    /// <summary>
    /// Seconds past a minute boundary that the hourly compression-job check is pinned to (#3575). Compression runs start
    /// on whole minutes, so an unanchored check drifts onto a boundary and pages falsely. <c>:30</c> is the point furthest
    /// from every start. The first check after a restart is not phased.
    /// </summary>
    public const int CompressionCheckPhaseSeconds = 30;

    /// <summary>
    /// The next compression-job health check (#3575): one <paramref name="interval"/> on, snapped to
    /// <see cref="CompressionCheckPhaseSeconds"/> past the minute so no sample lands where the policies fire.
    /// </summary>
    public static DateTime NextCompressionCheckUtc(DateTime nowUtc, TimeSpan interval)
    {
        var due = nowUtc + interval;
        var minute = new DateTime(due.Ticks - (due.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Utc);
        return minute.AddSeconds(CompressionCheckPhaseSeconds);
    }

    /// <summary>
    /// The policy-job family of a <see cref="StuckPolicyJobsSql"/> row (#3816), by <c>proc_name</c> only. It must agree
    /// with the statement's WHERE.
    /// </summary>
    public enum StorePolicyJobFamily
    {
        /// <summary><c>policy_compression</c> and the 2.18+ columnstore rebrand, on a raw hypertable or on a
        /// continuous aggregate (#3581). #1581's original and only family: the store's archival tier.</summary>
        Compression,

        /// <summary><c>policy_refresh_continuous_aggregate</c> on a <c>collect</c> aggregate — the job that
        /// materializes a rollup. Dead, the rollup silently stops advancing, every reader of the view gets
        /// stale answers, and #1680/#1877's coverage gate holds that tier's retention because the consumer no
        /// longer covers what raw holds (#3812's measured holds, #3816's cause).</summary>
        Refresh,

        /// <summary><c>policy_retention</c> on a <c>collect</c> hypertable or aggregate — the job that drops
        /// aged chunks. Dead, the tier keeps everything it was told to drop.</summary>
        Retention,

        /// <summary>A proc name this vocabulary does not know. Unreachable from
        /// <see cref="StuckPolicyJobsSql"/> as written; it exists so a widened WHERE, or an upstream proc
        /// rename, lands on a band with neutral text instead of silently wearing another family's
        /// sentence.</summary>
        Other,
    }

    /// <summary>The TimescaleDB policy proc behind a retention job, as <c>timescaledb_information.jobs.proc_name</c> spells it and
    /// <see cref="StuckPolicyJobsSql"/>, <see cref="RetentionHoldReadSql"/> and the converge statements match it. Named (like
    /// <see cref="RefreshPolicyProcName"/>) because <c>LIKE '%retention%'</c> also catches the extension's own
    /// <c>policy_job_stat_history_retention</c>.</summary>
    public const string RetentionPolicyProcName = "policy_retention";

    /// <summary>
    /// Which family a <c>proc_name</c> names (#3816), matching the arms of <see cref="StuckPolicyJobsSql"/>. Every proc
    /// name that statement admits must classify as something other than <see cref="StorePolicyJobFamily.Other"/>.
    /// </summary>
    public static StorePolicyJobFamily ClassifyPolicyJobFamily(string? procName)
    {
        if (string.IsNullOrEmpty(procName))
        {
            return StorePolicyJobFamily.Other;
        }

        if (procName.Equals(RefreshPolicyProcName, StringComparison.Ordinal))
        {
            return StorePolicyJobFamily.Refresh;
        }

        if (procName.Equals(RetentionPolicyProcName, StringComparison.Ordinal))
        {
            return StorePolicyJobFamily.Retention;
        }

        /* The compression arm's own predicate, in C#: the statement matches LIKE '%compression%' OR
           '%columnstore%' and nothing about that is case-sensitive in PostgreSQL's collation for these
           ASCII names, so OrdinalIgnoreCase is the faithful mirror. Written as the same two tests rather
           than as a list of proc names because the second one deliberately matches nothing today (measured
           on 2.28.1: add_columnstore_policy records proc_name = 'policy_compression'). */
        if (procName.Contains("compression", StringComparison.OrdinalIgnoreCase)
            || procName.Contains("columnstore", StringComparison.OrdinalIgnoreCase))
        {
            return StorePolicyJobFamily.Compression;
        }

        return StorePolicyJobFamily.Other;
    }

    /// <summary>
    /// Whether a policy job is held (deliberately unscheduled) rather than dead (#3816). The coverage gate keeps retention
    /// policies paused (#1680/#1877), and re-arming one would drop history that exists nowhere else. The view already hides
    /// held jobs, but this guard stays because a mistake deletes data.
    /// </summary>
    public static bool IsPolicyJobHeld(bool scheduled, string? jobStatus)
        => !scheduled || string.Equals(jobStatus, "Paused", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The stuck-job decision (#1581): <c>next_start</c> is <c>-infinity</c> while the job is not running, or it has been
    /// <c>Running</c> longer than <see cref="StuckRunningBound"/>. <see cref="ClassifyPolicyJob"/> names the arm.
    /// <para>-infinity also marks a run in progress, and can show beside <c>Scheduled</c> at a run's edges: the caller re-reads
    /// (#3575).</para>
    /// <para><see cref="DateTime.MinValue"/> in <paramref name="lastRunStartedAtUtc"/> means never ran (#1760). From TimescaleDB
    /// 2.26.4 the -infinity row is a crash backoff the scheduler clears itself (#3591). This overload takes the version as unknown.</para>
    /// </summary>
    public static bool IsPolicyJobStuck(
        bool nextStartIsNegativeInfinity,
        string? jobStatus,
        DateTime? lastRunStartedAtUtc,
        TimeSpan? scheduleInterval,
        DateTime nowUtc,
        out string reason)
        => ClassifyPolicyJob(nextStartIsNegativeInfinity, jobStatus, lastRunStartedAtUtc, scheduleInterval, nowUtc, timescaleVersion: null, out reason)
            != StuckPolicyJobArm.None;

    /// <summary>
    /// <see cref="IsPolicyJobStuck"/> with the store's TimescaleDB version, so the <c>-infinity</c> arm's
    /// reason tells the truth for that version (#3591). <c>null</c> is "unknown, assume old".
    /// </summary>
    public static bool IsPolicyJobStuck(
        bool nextStartIsNegativeInfinity,
        string? jobStatus,
        DateTime? lastRunStartedAtUtc,
        TimeSpan? scheduleInterval,
        DateTime nowUtc,
        Version? timescaleVersion,
        out string reason)
        => ClassifyPolicyJob(nextStartIsNegativeInfinity, jobStatus, lastRunStartedAtUtc, scheduleInterval, nowUtc, timescaleVersion, out reason)
            != StuckPolicyJobArm.None;

    /// <summary>
    /// <see cref="IsPolicyJobStuck"/> with the arm named (#3575). Only the -infinity arm's inputs race, so only it gets a
    /// confirm-read. The -infinity reason is the pre-2.26.4 text (#3591).
    /// </summary>
    public static StuckPolicyJobArm ClassifyPolicyJob(
        bool nextStartIsNegativeInfinity,
        string? jobStatus,
        DateTime? lastRunStartedAtUtc,
        TimeSpan? scheduleInterval,
        DateTime nowUtc,
        out string reason)
        => ClassifyPolicyJob(nextStartIsNegativeInfinity, jobStatus, lastRunStartedAtUtc, scheduleInterval, nowUtc, timescaleVersion: null, out reason);

    /// <summary>
    /// The <c>-infinity</c> arm's reason on a TimescaleDB below <see cref="TimescaleNextStartSanitizedFrom"/> or of unknown
    /// version: the #1581 sentence, true there because the scheduler returns the sentinel as the due time.
    /// </summary>
    public const string NextStartNegativeInfinityPermanentReason =
        "next_start is -infinity — the scheduler will never run it again";

    /// <summary>
    /// The <c>-infinity</c> arm's reason on a TimescaleDB with upstream #9360 (#3591): a crashed run in the scheduler's crash
    /// backoff, which the scheduler clears without help. It names the fix and the floor so the operator knows the condition.
    /// The backoff length and the re-arm's effect are the evaluator's detail text.
    /// </summary>
    public const string NextStartNegativeInfinityCrashBackoffReason =
        "a crashed run left the job in the scheduler's crash backoff: it is re-run max(5 minutes, retry_period x consecutive_crashes) after the scheduler last reloaded its job list, and every alter_job on the store reloads that list (TimescaleDB 2.26.4+)";

    /// <summary>
    /// <see cref="NextStartNegativeInfinityCrashBackoffReason"/> with the crash count the row carries (#8302), or the
    /// bare sentence when the count is not known (a row built without one).
    /// </summary>
    public static string CrashBackoffReasonFor(long consecutiveCrashes)
        => consecutiveCrashes > 0
            ? string.Format(CultureInfo.InvariantCulture, "{0} ({1} consecutive crash{2})", NextStartNegativeInfinityCrashBackoffReason, consecutiveCrashes, consecutiveCrashes == 1 ? "" : "es")
            : NextStartNegativeInfinityCrashBackoffReason;

    /// <summary>
    /// <c>ClassifyPolicyJob</c> with the TimescaleDB version (#3591). The version changes only <paramref name="reason"/>:
    /// crash backoff when <see cref="SchedulerRecoversNegativeInfinity"/>, permanent otherwise and for <c>null</c>.
    /// </summary>
    public static StuckPolicyJobArm ClassifyPolicyJob(
        bool nextStartIsNegativeInfinity,
        string? jobStatus,
        DateTime? lastRunStartedAtUtc,
        TimeSpan? scheduleInterval,
        DateTime nowUtc,
        Version? timescaleVersion,
        out string reason)
        => ClassifyPolicyJob(nextStartIsNegativeInfinity, consecutiveCrashes: 0, jobStatus, lastRunStartedAtUtc, scheduleInterval, nowUtc, timescaleVersion, out reason);

    /// <summary>
    /// <c>ClassifyPolicyJob</c> with <c>consecutive_crashes</c> (#8302). A standing crash count with a finite
    /// <c>next_start</c> also trips: <c>CALL run_job</c> does not clear the count, and the scheduler still uses it.
    /// </summary>
    public static StuckPolicyJobArm ClassifyPolicyJob(
        bool nextStartIsNegativeInfinity,
        long consecutiveCrashes,
        string? jobStatus,
        DateTime? lastRunStartedAtUtc,
        TimeSpan? scheduleInterval,
        DateTime nowUtc,
        Version? timescaleVersion,
        out string reason)
    {
        var isRunning = string.Equals(jobStatus, "Running", StringComparison.OrdinalIgnoreCase);

        if ((nextStartIsNegativeInfinity || consecutiveCrashes > 0) && !isRunning)
        {
            reason = SchedulerRecoversNegativeInfinity(timescaleVersion)
                ? CrashBackoffReasonFor(consecutiveCrashes)
                : NextStartNegativeInfinityPermanentReason;
            return StuckPolicyJobArm.NextStartNegativeInfinity;
        }

        if (isRunning
            && lastRunStartedAtUtc is DateTime startedUtc
            && startedUtc != DateTime.MinValue)
        {
            var bound = StuckRunningBound(scheduleInterval);
            var elapsed = nowUtc - startedUtc;
            if (elapsed > bound)
            {
                reason = string.Format(
                    CultureInfo.InvariantCulture,
                    "stuck in the Running state for {0:F0} minutes (over the {1:F0}-minute bound) — the run hung and never finished",
                    elapsed.TotalMinutes, bound.TotalMinutes);
                return StuckPolicyJobArm.RunningPastBound;
            }
        }

        reason = "";
        return StuckPolicyJobArm.None;
    }

    /// <summary>
    /// The stuck-job detection query over every policy job this product owns (#3816). Never-ran is -infinity, not NULL, which
    /// Npgsql maps to <see cref="DateTime.MinValue"/>, so both -infinity tests run in SQL (#1760).
    /// <para><c>job_status</c> is live while the stat row is snapshotted, so the -infinity arm is run twice (#3575,
    /// <see cref="ReadStuckPolicyJobsAsync(NpgsqlConnection, DateTime, ILogger, CancellationToken)"/>). What a confirmed row
    /// means depends on the TimescaleDB version (#3591, <see cref="ClassifyStuckPolicyJobs"/>).</para>
    /// <para>The compression arm is unscoped, so compression on a foreign hypertable stays watched (#1581). The other arm is
    /// scoped to <c>collect</c> because its alert advice is wrong for a foreign policy. Scope on <c>j.hypertable_schema</c>:
    /// <c>job_stats</c> names an aggregate's materialization schema. The scope also keeps out <c>policy_telemetry</c>, which can
    /// sit at -infinity forever.</para>
    /// <para>That arm matches proc names exactly: <c>LIKE '%retention%'</c> also matches the extension's
    /// <c>policy_job_stat_history_retention</c>.</para>
    /// </summary>
    public const string StuckPolicyJobsSql = @"
SELECT
    js.job_id,
    (js.next_start = '-infinity'::timestamptz)  AS next_start_neg_infinity,
    js.job_status,
    NULLIF(js.last_run_started_at, '-infinity'::timestamptz) AS last_run_started_at,
    EXTRACT(EPOCH FROM j.schedule_interval)     AS schedule_interval_seconds,
    j.hypertable_name,
    j.proc_name,
    j.scheduled,
    js.last_run_status,
    js.total_failures,
    COALESCE(bs.consecutive_crashes, 0)         AS consecutive_crashes
FROM timescaledb_information.job_stats AS js
JOIN timescaledb_information.jobs      AS j USING (job_id)
LEFT JOIN _timescaledb_internal.bgw_job_stat AS bs ON bs.job_id = js.job_id
WHERE j.proc_name LIKE '%compression%'
   OR j.proc_name LIKE '%columnstore%'
   OR (j.hypertable_schema = 'collect'
       AND j.proc_name IN ('policy_refresh_continuous_aggregate', 'policy_retention'))";

    /// <summary>
    /// Reads every policy job this product owns (#3816, <see cref="StuckPolicyJobsSql"/>) and returns the stuck ones with a
    /// census. A store error or plain PostgreSQL yields <see cref="StorePolicyJobHealth.Unread"/>, never a throw.
    /// <para>Held policies are dropped: re-arming one would drop history the coverage gate protects (#1680/#1877).</para>
    /// <para>An -infinity trip is reported only if a re-read after <see cref="StuckPolicyJobConfirmDelay"/> trips again (#3575).
    /// A failed confirm read drops those trips for the pass with a Warning.</para>
    /// </summary>
    public static async Task<StorePolicyJobHealth> ReadStuckPolicyJobsAsync(
        NpgsqlConnection connection, DateTime nowUtc, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var health = await ReadStuckPolicyJobsAsync(
            ct => ReadPolicyJobStatRowsAsync(connection, ct),
            Task.Delay,
            nowUtc,
            logger,
            cancellationToken,
            ct => ReadTimescaleVersionAsync(connection, logger, ct));

        /* #8302: the stale daily rollups ride the same pass and the same list, under each rollup's refresh job, as their
           own arm: the evaluator keeps them out of the stuck-job machine and gives them their own Warning and resolution.
           A job flagged by a stat-row arm as well keeps BOTH rows, because the two are different conditions with
           different lives: the crash clears when a run finishes, the staleness when the rollup catches up, and dropping
           the stale row while the job is crashed would read as the rollup having caught up. A pass whose stat read
           failed (no census) is left as it is, so "could not read" keeps its shape. */
        if (health.Jobs.Count == 0)
        {
            return health;
        }

        var stale = await TryReadStaleDailyRollupsAsync(connection, nowUtc, logger, cancellationToken);
        if (stale is null)
        {
            return health with { StaleRollupsRead = false };
        }

        return stale.Count == 0 ? health : health with { Stuck = health.Stuck.Concat(stale).ToList() };
    }

    /// <summary>
    /// Every <c>collect</c> refresh job with its aggregate's watermark and job status (#8302). The "nothing materialized"
    /// sentinel is the minimum timestamp, which the <c>2000-01-01</c> floor catches. Paused jobs are left out.
    /// </summary>
    public const string DailyRollupWatermarkSql = @"
SELECT
    j.job_id,
    cagg.user_view_name,
    CASE WHEN isfinite(w.mark) AND w.mark >= '2000-01-01'::timestamp THEN w.mark END AS watermark,
    CASE WHEN isfinite(s.mark) AND s.mark >= '2000-01-01'::timestamp THEN s.mark END AS source_watermark,
    js.job_status
FROM _timescaledb_catalog.continuous_agg AS cagg
JOIN timescaledb_information.continuous_aggregates AS ca
  ON  ca.view_schema = cagg.user_view_schema
  AND ca.view_name = cagg.user_view_name
JOIN timescaledb_information.jobs AS j
  ON  j.proc_name = 'policy_refresh_continuous_aggregate'
  AND ((j.hypertable_schema = ca.view_schema AND j.hypertable_name = ca.view_name)
    OR (j.hypertable_schema = ca.materialization_hypertable_schema AND j.hypertable_name = ca.materialization_hypertable_name))
LEFT JOIN timescaledb_information.job_stats AS js ON js.job_id = j.job_id
CROSS JOIN LATERAL (SELECT _timescaledb_functions.to_timestamp_without_timezone(_timescaledb_functions.cagg_watermark(cagg.mat_hypertable_id)) AS mark) AS w
CROSS JOIN LATERAL (SELECT CASE WHEN cagg.parent_mat_hypertable_id IS NULL THEN NULL
                                ELSE _timescaledb_functions.to_timestamp_without_timezone(_timescaledb_functions.cagg_watermark(cagg.parent_mat_hypertable_id)) END AS mark) AS s
WHERE cagg.user_view_schema = 'collect'
AND   j.scheduled";

    /// <summary>The end-age past which <paramref name="view"/>'s newest materialized bucket reads as stale:
    /// <see cref="DailyRefreshStartSpanFor"/> less <see cref="DailyRollupStaleMarginSpan"/>, so 3.5 days for a daily and
    /// 4.5 for a daily-parented daily (#8302).</summary>
    public static TimeSpan DailyRollupStaleAfterSpanFor(string view)
        => DailyRefreshStartSpanFor(view) - DailyRollupStaleMarginSpan;

    /// <summary>Whether a daily rollup is stale (#8302): its newest bucket is more than
    /// <see cref="DailyRollupStaleAfterSpanFor"/> behind the clock and its source has newer buckets. The age is against the
    /// clock because the policy window moves with it, and a daily-parented daily's source already lags.</summary>
    public static bool IsDailyRollupStale(string view, DateTime newestBucketEndUtc, DateTime sourceNewestBucketEndUtc, DateTime nowUtc)
        => sourceNewestBucketEndUtc > newestBucketEndUtc
            && nowUtc - newestBucketEndUtc > DailyRollupStaleAfterSpanFor(view);

    /// <summary>
    /// Daily rollups stale past <see cref="DailyRollupStaleAfterSpanFor"/>, as <see cref="StuckPolicyJobArm.DailyRollupStale"/>
    /// jobs (#8302). Running jobs and empty rollups are skipped, and hourlies are left to the other arms. A failed read or
    /// plain PostgreSQL yields an empty list.
    /// </summary>
    public static async Task<IReadOnlyList<StuckPolicyJob>> ReadStaleDailyRollupsAsync(
        NpgsqlConnection connection, DateTime nowUtc, ILogger? logger, CancellationToken cancellationToken = default) =>
        await TryReadStaleDailyRollupsAsync(connection, nowUtc, logger, cancellationToken) ?? Array.Empty<StuckPolicyJob>();

    /// <summary><see cref="ReadStaleDailyRollupsAsync"/>, answering null when the read failed (#12628).</summary>
    private static async Task<IReadOnlyList<StuckPolicyJob>?> TryReadStaleDailyRollupsAsync(
        NpgsqlConnection connection, DateTime nowUtc, ILogger? logger, CancellationToken cancellationToken)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var stale = new List<StuckPolicyJob>();
        try
        {
            using var command = new NpgsqlCommand(DailyRollupWatermarkSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var view = reader.GetString(1);
                if (reader.IsDBNull(2) || !DailyAggregates.Any(a => string.Equals(a.View, view, StringComparison.Ordinal)))
                {
                    continue;
                }

                /* No source watermark: the daily is built straight on a raw hypertable (none of this product's dailies
                   is), or its source aggregate has nothing materialized yet. Neither is a lag this arm can measure. */
                if (reader.IsDBNull(3))
                {
                    continue;
                }

                var status = reader.IsDBNull(4) ? null : reader.GetString(4);
                if (string.Equals(status, "Running", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                var watermark = reader.GetDateTime(2);
                var sourceWatermark = reader.GetDateTime(3);
                if (!IsDailyRollupStale(view, watermark, sourceWatermark, nowUtc))
                {
                    continue;
                }

                var age = nowUtc - watermark;
                var jobId = Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture);
                stale.Add(new StuckPolicyJob(
                    jobId,
                    view,
                    string.Format(
                        CultureInfo.InvariantCulture,
                        "newest materialized bucket ended {0:yyyy-MM-dd HH:mm} UTC, {1:F1} days ago, past the {2:F1}-day mark for a {3} refresh window, while its source's newest bucket ended {4:yyyy-MM-dd HH:mm} UTC — refresh the missed days with CALL refresh_continuous_aggregate('collect.{5}', '{0:yyyy-MM-dd HH:mm}', '{4:yyyy-MM-dd HH:mm}'), then check that refresh job {6} runs on schedule",
                        watermark,
                        age.TotalDays,
                        DailyRollupStaleAfterSpanFor(view).TotalDays,
                        DailyRefreshStartOffsetFor(view),
                        sourceWatermark,
                        view,
                        jobId),
                    SchedulerRetries: false,
                    Family: StorePolicyJobFamily.Refresh,
                    Scheduled: true,
                    Arm: StuckPolicyJobArm.DailyRollupStale));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Daily rollup staleness check: could not read the aggregate watermarks: {Message}", ex.Message);
            return null;
        }

        return stale;
    }

    /// <summary>
    /// The test seam of <see cref="ReadStuckPolicyJobsAsync(NpgsqlConnection, DateTime, ILogger, CancellationToken)"/>,
    /// with the read and delay injected. <paramref name="readVersion"/> (#3591) is read only when the -infinity arm trips,
    /// before the delay. If omitted or failing, the pre-2.26.4 wording is used.
    /// </summary>
    internal static async Task<StorePolicyJobHealth> ReadStuckPolicyJobsAsync(
        Func<CancellationToken, Task<IReadOnlyList<PolicyJobStatRow>>> readRows,
        Func<TimeSpan, CancellationToken, Task> delay,
        DateTime nowUtc,
        ILogger? logger,
        CancellationToken cancellationToken,
        Func<CancellationToken, Task<Version?>>? readVersion = null)
    {
        if (readRows is null)
        {
            throw new ArgumentNullException(nameof(readRows));
        }

        if (delay is null)
        {
            throw new ArgumentNullException(nameof(delay));
        }

        try
        {
            var rows = await readRows(cancellationToken);

            /* #3816: the census is the FIRST read's rows, whatever the confirm does with the -infinity arm.
               It is taken here, before any classification, because it is a statement about what the store
               was asked and answered — not about what was wrong. */
            var census = rows.Select(r => r.ToReading()).ToList();

            var first = ClassifyStuckPolicyJobs(rows, nowUtc);
            if (!first.Any(f => f.Arm == StuckPolicyJobArm.NextStartNegativeInfinity))
            {
                /* Nothing on the racing arm: no delay, no second read, no version read. The common hourly
                   pass costs exactly what it did before #3575. */
                return new StorePolicyJobHealth(first.Select(f => f.ToJob()).ToList(), census);
            }

            /* #3591: the sentence the confirmed row will carry depends on whether this store's scheduler
               recovers a -infinity row by itself. ReadTimescaleVersionAsync is failure-isolated to null, and
               a scripted reader that throws is treated the same way here — the version decides words, never
               the verdict, so it must not be able to fail the pass. */
            Version? timescaleVersion = null;
            if (readVersion is not null)
            {
                try
                {
                    timescaleVersion = await readVersion(cancellationToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    logger?.LogDebug("Could not read the TimescaleDB extension version — treating the store as pre-2.26.4 for the compression dead-job text (#3591): {Message}", ex.Message);
                }
            }

            await delay(StuckPolicyJobConfirmDelay, cancellationToken);

            IReadOnlyList<PolicyJobStatRow>? confirm;
            try
            {
                confirm = await readRows(cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* The views were readable seconds ago, so this is a store hiccup on the one read that decides
                   whether to page — say so at Warning, name what is deferred, and judge it next hour. */
                confirm = null;
                logger?.LogWarning(
                    "Compression-job health check: {Count} job(s) read next_start = -infinity while not Running, but the confirm read {Delay:F0} s later failed — not judged this pass, re-checked next hour (#3575): {Message}",
                    first.Count(f => f.Arm == StuckPolicyJobArm.NextStartNegativeInfinity),
                    StuckPolicyJobConfirmDelay.TotalSeconds,
                    ex.Message);
            }

            return new StorePolicyJobHealth(
                ConfirmStuckPolicyJobs(first, confirm, nowUtc, logger, timescaleVersion), census)
            {
                /* #12628: the dropped trips are not judged, so the evaluator must not read them as recovered. */
                Unjudged = confirm is null
                    ? first.Where(f => f.Arm == StuckPolicyJobArm.NextStartNegativeInfinity).Select(f => f.ToJob().JobId).ToList()
                    : Array.Empty<long>(),
            };
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The views are absent (a plain-PG store or the extension was removed) or the store hiccuped —
               no signal this check. The caller already gates on the extension; this is belt-and-suspenders.
               #3816: Unread rather than an empty stuck list, so the summary line says "could not read" by
               having no census rather than claiming a store with no jobs. */
            logger?.LogDebug("Store policy-job health check: could not read job stats: {Message}", ex.Message);
            return StorePolicyJobHealth.Unread;
        }
    }

    /// <summary>
    /// Pure merge of a first pass with its confirm pass (#3575). <see cref="StuckPolicyJobArm.RunningPastBound"/> passes
    /// through. An -infinity trip is reported only if both passes have it, and a null <paramref name="confirm"/> drops
    /// them all. A job only on the confirm pass waits for next hour.
    /// <para><paramref name="timescaleVersion"/> words the confirmed rows' reason (#3591).</para>
    /// </summary>
    internal static IReadOnlyList<StuckPolicyJob> ConfirmStuckPolicyJobs(
        IReadOnlyList<ClassifiedPolicyJob> first,
        IReadOnlyList<PolicyJobStatRow>? confirm,
        DateTime nowUtc,
        ILogger? logger,
        Version? timescaleVersion = null)
    {
        if (first is null)
        {
            throw new ArgumentNullException(nameof(first));
        }

        var result = new List<StuckPolicyJob>(first.Count);
        var confirmed = confirm is null
            ? null
            : ClassifyStuckPolicyJobs(confirm, nowUtc, timescaleVersion)
                .Where(c => c.Arm == StuckPolicyJobArm.NextStartNegativeInfinity)
                .ToDictionary(c => c.Row.JobId);

        foreach (var flagged in first)
        {
            switch (flagged.Arm)
            {
                case StuckPolicyJobArm.RunningPastBound:
                    result.Add(flagged.ToJob());
                    break;

                case StuckPolicyJobArm.NextStartNegativeInfinity:
                    if (confirmed is null)
                    {
                        break;
                    }

                    if (confirmed.TryGetValue(flagged.Row.JobId, out var still))
                    {
                        result.Add(still.ToJob());
                    }
                    else
                    {
                        logger?.LogInformation(
                            "Compression-job health check: job {JobId}{Hypertable} read next_start = -infinity while not Running, and {Delay:F0} s later it was scheduled normally — the run-instant edge of TimescaleDB's job_stats view, not a stuck job; nothing re-armed, nothing alerted (#3575)",
                            flagged.Row.JobId,
                            string.IsNullOrEmpty(flagged.Row.HypertableName) ? "" : " on " + flagged.Row.HypertableName,
                            StuckPolicyJobConfirmDelay.TotalSeconds);
                    }

                    break;
            }
        }

        return result;
    }

    /// <summary>
    /// The pure predicate over a result set. <paramref name="timescaleVersion"/> (#3591) words the -infinity reason.
    /// Held rows are skipped first (<see cref="IsPolicyJobHeld"/>, #3816), one of two gates that keep the self-heal off a
    /// paused retention policy.
    /// </summary>
    internal static List<ClassifiedPolicyJob> ClassifyStuckPolicyJobs(
        IReadOnlyList<PolicyJobStatRow> rows, DateTime nowUtc, Version? timescaleVersion = null)
    {
        if (rows is null)
        {
            throw new ArgumentNullException(nameof(rows));
        }

        var flagged = new List<ClassifiedPolicyJob>();
        foreach (var row in rows)
        {
            if (row.Held)
            {
                continue;
            }

            var arm = ClassifyPolicyJob(
                row.NextStartIsNegativeInfinity, row.ConsecutiveCrashes, row.JobStatus, row.LastRunStartedAtUtc, row.ScheduleInterval, nowUtc, timescaleVersion, out var reason);
            if (arm != StuckPolicyJobArm.None)
            {
                flagged.Add(new ClassifiedPolicyJob(
                    row, arm, reason,
                    SchedulerRetries: arm == StuckPolicyJobArm.NextStartNegativeInfinity && SchedulerRecoversNegativeInfinity(timescaleVersion)));
            }
        }

        return flagged;
    }

    /// <summary>
    /// One execution of <see cref="StuckPolicyJobsSql"/>, mapped row for row and not failure-isolated: the caller tells a failed
    /// first read (Debug) from a failed confirm read (a deferred judgement, Warning). The #1760 sentinel arrives as NULL.
    /// </summary>
    private static async Task<IReadOnlyList<PolicyJobStatRow>> ReadPolicyJobStatRowsAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var rows = new List<PolicyJobStatRow>();
        using var command = new NpgsqlCommand(StuckPolicyJobsSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            long jobId = Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture);
            bool negInfinity = !reader.IsDBNull(1) && reader.GetBoolean(1);
            string? jobStatus = reader.IsDBNull(2) ? null : reader.GetString(2);
            DateTime? lastRunStartedAt = reader.IsDBNull(3)
                ? null
                : DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc);
            TimeSpan? scheduleInterval = reader.IsDBNull(4)
                ? null
                : TimeSpan.FromSeconds(Convert.ToDouble(reader.GetValue(4), CultureInfo.InvariantCulture));
            string? hypertable = reader.IsDBNull(5) ? null : reader.GetString(5);

            /* #3816. proc_name bands the row; j.scheduled is the held-vs-dead discriminator's own input
               rather than an inference from job_status; last_run_status and total_failures feed the failure
               arm. scheduled is NOT NULL in the catalog, so an IsDBNull there would be a view change, and
               the conservative read of "no answer" is the one that cannot cause a re-arm: false = held. */
            string? procName = reader.IsDBNull(6) ? null : reader.GetString(6);
            bool scheduled = !reader.IsDBNull(7) && reader.GetBoolean(7);
            string? lastRunStatus = reader.IsDBNull(8) ? null : reader.GetString(8);
            long totalFailures = reader.IsDBNull(9) ? 0L : Convert.ToInt64(reader.GetValue(9), CultureInfo.InvariantCulture);

            /* #8302: the crash count is the crash arm's own input. A crashed job's persisted next_start can read finite
               (CALL run_job runs it without clearing the count) while the scheduler still computes its start from the
               count on every reload, so the count, not the sentinel, is what says the job is in crash backoff. */
            long consecutiveCrashes = reader.IsDBNull(10) ? 0L : Convert.ToInt64(reader.GetValue(10), CultureInfo.InvariantCulture);

            rows.Add(new PolicyJobStatRow(
                jobId, negInfinity, jobStatus, lastRunStartedAt, scheduleInterval, hypertable,
                procName, scheduled, lastRunStatus, totalFailures, consecutiveCrashes));
        }

        return rows;
    }

    /// <summary>
    /// Every background job's last-run duration against its schedule interval (#2136), the readings the Store Job Over Cadence
    /// self-alert judges. A plain-PostgreSQL store or a hiccup yields no readings. See <see cref="JobCadenceReadSql"/>.
    /// </summary>
    public static async Task<IReadOnlyList<StoreJobCadenceReading>> ReadJobCadenceReadingsAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var readings = new List<StoreJobCadenceReading>();
        try
        {
            using var command = new NpgsqlCommand(JobCadenceReadSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                readings.Add(new StoreJobCadenceReading(
                    Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture),
                    reader.IsDBNull(1) ? "" : reader.GetString(1),
                    reader.IsDBNull(2) ? null : Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture),
                    reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture)));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Store-job cadence check: could not read job stats: {Message}", ex.Message);
        }

        return readings;
    }

    /// <summary>
    /// The number of every background job in the store, paused, failing and never-run ones included, or null when the read
    /// failed (#14333). The readings above leave such jobs out, so only this list shows that a job was dropped.
    /// </summary>
    public static async Task<IReadOnlyCollection<long>?> ReadStoreJobIdsAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var jobIds = new HashSet<long>();
        try
        {
            using var command = new NpgsqlCommand("SELECT job_id FROM timescaledb_information.jobs", connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                jobIds.Add(Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Dropped-job check: could not read the job list: {Message}", ex.Message);
            return null;
        }

        return jobIds;
    }

    /// <summary>
    /// The number of every background job in the store, paused, failing and never-run ones included, or null when the read
    /// failed (#14333). The readings above leave such jobs out, so only this list shows that a job was dropped.
    /// </summary>
    public static async Task<IReadOnlyCollection<long>?> ReadStoreJobIdsAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var jobIds = new HashSet<long>();
        try
        {
            using var command = new NpgsqlCommand("SELECT job_id FROM timescaledb_information.jobs", connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                jobIds.Add(Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Dropped-job check: could not read the job list: {Message}", ex.Message);
            return null;
        }

        return jobIds;
    }

    /// <summary>
    /// The projection, join and filters shared by <see cref="HeaviestRefreshRuntimeSql"/> and
    /// <see cref="OtherHourlyRefreshRuntimesSql"/>. A wrong join reads back empty, not wrong (#3182). It ends inside the
    /// <c>WHERE</c> so a caller appends its own <c>AND</c>.
    /// </summary>
    private const string RefreshPolicyRuntimeProjectionSql = @"
SELECT
    ca.view_name,
    EXTRACT(EPOCH FROM js.last_run_duration)::double precision AS last_run_seconds
FROM timescaledb_information.jobs AS j
JOIN timescaledb_information.continuous_aggregates AS ca
  ON  (ca.view_schema = j.hypertable_schema AND ca.view_name = j.hypertable_name)
  OR  (ca.materialization_hypertable_schema = j.hypertable_schema AND ca.materialization_hypertable_name = j.hypertable_name)
JOIN timescaledb_information.job_stats AS js USING (job_id)
WHERE j.proc_name = 'policy_refresh_continuous_aggregate'
AND   ca.view_schema = 'collect'";

    /// <summary>
    /// The last successful run of <see cref="HeaviestHourlyRefreshView"/>'s refresh policy, in seconds (#3044). Keyed on
    /// the view name, with the OR-join of <see cref="ContinuousAggregateRefreshStateSql"/>.
    /// <para>A sample, not every run: the sweep and the refresh are on independent anchors. <c>job_history</c> holds one
    /// row per run (#3119).</para>
    /// </summary>
    public static string HeaviestRefreshRuntimeSql =>
        $@"{RefreshPolicyRuntimeProjectionSql}
AND   ca.view_name = '{HeaviestHourlyRefreshView}'
AND   js.last_run_status = 'Success'";

    /// <summary>
    /// The runtime read for every other hourly refresh policy, checked against
    /// <see cref="OtherHourlyRefreshObservedCeilingSeconds"/> (#3182). The join is needed because a refresh policy's
    /// <c>hypertable_name</c> is the materialization hypertable. "Hourly" is filtered in C# against
    /// <see cref="HourlyRefreshPhaseOrder"/>, so the registry is not copied into SQL. A failed run's duration is excluded.
    /// </summary>
    public static string OtherHourlyRefreshRuntimesSql =>
        $@"{RefreshPolicyRuntimeProjectionSql}
AND   ca.view_name <> '{HeaviestHourlyRefreshView}'
AND   js.last_run_status = 'Success'";

    /// <summary>
    /// Reads <see cref="HeaviestRefreshRuntimeSql"/>. Returns null when there is no reading (fresh store, plain
    /// PostgreSQL, store hiccup), never a synthesized zero. Failure-isolated to null like
    /// <see cref="ReadCompressionActivityAsync"/>: observability must not break the sweep that carries it.
    /// </summary>
    public static async Task<HeaviestRefreshSlotReading?> ReadHeaviestRefreshRuntimeAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            using var command = new NpgsqlCommand(HeaviestRefreshRuntimeSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0) || reader.IsDBNull(1))
            {
                return null;
            }

            return new HeaviestRefreshSlotReading(
                reader.GetString(0),
                Convert.ToDouble(reader.GetValue(1), CultureInfo.InvariantCulture));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Heaviest-refresh slot headroom: could not read job stats: {Message}", ex.Message);
            return null;
        }
    }

    /// <summary>
    /// Reads <see cref="OtherHourlyRefreshRuntimesSql"/>, keeping views on <see cref="HourlyRefreshPhaseOrder"/> (#3182).
    /// Daily policies share the proc name and are dropped. A failed read returns an empty list, never a synthesized zero.
    /// </summary>
    public static async Task<IReadOnlyList<HourlyRefreshRuntimeReading>> ReadOtherHourlyRefreshRuntimesAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var readings = new List<HourlyRefreshRuntimeReading>();
        var hourly = new HashSet<string>(HourlyRefreshPhaseOrder, StringComparer.Ordinal);

        try
        {
            using var command = new NpgsqlCommand(OtherHourlyRefreshRuntimesSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (reader.IsDBNull(0) || reader.IsDBNull(1))
                {
                    continue;
                }

                var view = reader.GetString(0);
                if (!hourly.Contains(view))
                {
                    continue;
                }

                readings.Add(new HourlyRefreshRuntimeReading(
                    view, Convert.ToDouble(reader.GetValue(1), CultureInfo.InvariantCulture)));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug(
                "Light-refresh ceiling freshness: could not read job stats: {Message}", ex.Message);
        }

        return readings;
    }

    /// <summary>
    /// Logs <see cref="ReadHeaviestRefreshRuntimeAsync"/>'s reading (#3044): Debug when routine, Warning when nearing the
    /// slot, Error past it, because the compression grid's precondition is then false (#3035).
    /// <para>A log line, not a self-alert: health bands are per (server, collector) (#1852), and Store Job Over Cadence
    /// (#2136) has no tie to the slot and the wrong remedy for it. The Warning names the line crossed (#11477).</para>
    /// </summary>
    public static void LogHeaviestRefreshSlotHeadroom(HeaviestRefreshSlotReading? reading, ILogger? logger)
    {
        if (logger is null || reading is null)
        {
            return;
        }

        switch (reading.Headroom)
        {
            case RefreshSlotHeadroom.SlotExceeded:
                logger.LogError(
                    "TimescaleDB: {View}'s hourly refresh last ran {Seconds:F0}s, at or past the {Slot}s window it has to fit inside ({Percent:F1}% of it) — so excluding that window is no longer enough and the compression phase grid's stated precondition is false. That precondition is a UNIVERSAL over runs — every run of this view finishes inside the window the grid excludes for it — and this run is the WITNESS that falsifies it. No recorded ceiling could have established it in the first place, because a ceiling recorded as a PREFIX MAXIMUM is evidence over the runs it was measured on and says nothing about the next one (#3188). The grid has to be RE-DERIVED (#3035), not renumbered: the hour cannot spare a wider window than {Window} minutes while the compression band still spreads every hypertable, so the fix is fewer compression minutes, a longer cadence for this aggregate, or splitting it (#3044/#3174).",
                    reading.View, reading.LastRunSeconds, RefreshPhaseSlotSeconds, reading.PercentOfSlot, HeaviestRefreshWindowMinutes);
                break;

            case RefreshSlotHeadroom.ApproachingSlot:
                if (QueryStatsIoHourlyStartOffsetSeconds <= RefreshSlotWarningSeconds)
                {
                    /* #11477: the io hourly's start is the lower of the two lines, so the run is past the point where that refresh
                       starts beside it, and the line names which refresh it now overlaps. */
                    logger.LogWarning(
                        "TimescaleDB: {View}'s hourly refresh last ran {Seconds:F0}s against the {Slot}s refresh slot it has to fit inside ({Percent:F1}% of it, {Clear:F0}s clear) — it reached {IoStart}s, where {IoView}'s own refresh starts (minute :{IoMinute}), so the two refreshes now overlap. " + ApproachingSlotAdvice,
                        reading.View, reading.LastRunSeconds, RefreshPhaseSlotSeconds, reading.PercentOfSlot,
                        reading.ClearOfSlotSeconds, QueryStatsIoHourlyStartOffsetSeconds, QueryStatsIoHourlyView,
                        QueryStatsIoHourlyRefreshMinute.ToString("00", CultureInfo.InvariantCulture));
                }
                else
                {
                    logger.LogWarning(
                        "TimescaleDB: {View}'s hourly refresh last ran {Seconds:F0}s against the {Slot}s refresh slot it has to fit inside ({Percent:F1}% of it, {Clear:F0}s clear) — past the {Warn}s watch line. " + ApproachingSlotAdvice,
                        reading.View, reading.LastRunSeconds, RefreshPhaseSlotSeconds, reading.PercentOfSlot,
                        reading.ClearOfSlotSeconds, RefreshSlotWarningSeconds);
                }

                break;

            default:
                logger.LogDebug(
                    "TimescaleDB: {View}'s hourly refresh last ran {Seconds:F0}s, {Percent:F1}% of its {Slot}s slot ({Clear:F0}s clear, watch line {Warn}s).",
                    reading.View, reading.LastRunSeconds, reading.PercentOfSlot, RefreshPhaseSlotSeconds,
                    reading.ClearOfSlotSeconds, HeaviestRefreshWatchLineSeconds);
                break;
        }
    }

    /// <summary>What follows the line-specific clause of <see cref="LogHeaviestRefreshSlotHeadroom"/>'s Warning, whichever line the run crossed.</summary>
    private const string ApproachingSlotAdvice = "These runtimes scale with raw data volume, and at the slot width the compression phase grid has to be re-derived rather than renumbered (#3035). Its per-run history is timescaledb_information.job_history, one row per run, but only where timescaledb.enable_job_execution_logging is on — it is off by default, and with it off only FAILED runs are written (a failure is logged regardless of the GUC; a success needs it) — so a store provisioned before that GUC gained its own conf marker shows this job's successes there only once it heals, and a result holding no successful runs is that gap and not a quiet hour (#3175/#3177). The hourly collect.store_metrics series (object_kind = 'background_job') samples one reading an hour and serves a daily point that is the day's LAST, so neither answers a maximum question on its own (#3044, #3119).";

    /// <summary>
    /// The deadline for the hourly job-catalog reads (#2813), far below <see cref="SetupTimeoutSeconds"/> so one stalled
    /// read cannot hold the sweep tick (#2810, #2871).
    /// </summary>
    public const int JobCatalogReadTimeoutSeconds = 30;

    /// <summary>
    /// #2813/#3297 WARNING default: how many times its horizon a held tier must hold to alert. Whole-chunk drops keep a
    /// healthy tier above 1x. Consumers name this constant (#3060).
    /// </summary>
    public const double RetentionHoldWarnRatioDefault = 2.0;

    /// <summary>#2813/#3297 CRITICAL tier, shipped default: double the warning ratio. A tier at four times
    /// its intended depth is no longer drifting, it is the dominant and still-compounding contributor to
    /// store size — the motivating incident (4.5x) reads CRITICAL, which is the point.</summary>
    public const double RetentionHoldCriticalRatioDefault = 4.0;

    /// <summary>
    /// #3297: the floor of both Retention Held ratio knobs, so they can only raise the tiers. A healthy tier can fire at
    /// about 1.5x or below, and one ratio serves tiers with very different chunk-to-horizon ratios.
    /// </summary>
    public const double RetentionHoldRatioFloor = RetentionHoldWarnRatioDefault;

    /// <summary>
    /// #3297: the ceiling both Retention Held ratio knobs clamp to, so a knob stays a threshold and cannot become
    /// an undisclosed off switch (#3314). Past 100x the disk self-alerts already own the condition.
    /// </summary>
    public const double RetentionHoldRatioCeiling = 100.0;

    /// <summary>The retention-hold catalog read (#2813). Scoped to <c>collect</c>, since the coverage-gate advice is wrong
    /// for a foreign policy. A continuous aggregate's chunks are listed under its materialization hypertable (#3581,
    /// #5858).</summary>
    public const string RetentionHoldReadSql = @"
SELECT
    j.job_id,
    coalesce(j.hypertable_name, ''),
    j.scheduled,
    coalesce(j.config->>'drop_after', ''),
    c.chunk_count,
    EXTRACT(EPOCH FROM ((now() AT TIME ZONE 'UTC') - (c.oldest_range_start AT TIME ZONE 'UTC')))::bigint,
    CASE
        WHEN (j.config->>'drop_after') IS NULL THEN NULL
        ELSE EXTRACT(EPOCH FROM (j.config->>'drop_after')::interval)::bigint
    END,
    COALESCE((j.config->>'darling_armed')::boolean, false)
FROM timescaledb_information.jobs AS j
LEFT JOIN timescaledb_information.continuous_aggregates AS ca
  ON  ca.view_schema = j.hypertable_schema
  AND ca.view_name   = j.hypertable_name
LEFT JOIN LATERAL (
    SELECT
        min(ch.range_start) AS oldest_range_start,
        count(*)::bigint AS chunk_count
    FROM timescaledb_information.chunks AS ch
    WHERE ch.hypertable_schema = coalesce(ca.materialization_hypertable_schema, j.hypertable_schema)
      AND ch.hypertable_name   = coalesce(ca.materialization_hypertable_name, j.hypertable_name)
) AS c ON true
WHERE j.proc_name = 'policy_retention'
  AND j.hypertable_schema = 'collect'";

    /// <summary>
    /// Every retention policy's armed state and data span, for the Retention Held self-alert and <c>get_store_metrics</c> (#2813).
    /// Read live: <see cref="StoreSelfMetrics.BackgroundJobInsertSql"/> does not record <c>j.scheduled</c>, so a held policy
    /// looks healthy (#1680, #2809). Held is judged by the span past the horizon, since nothing records when a policy was paused.
    /// The span is from <c>chunks</c>, whose <c>range_start</c> is <c>timestamptz</c> even for a naive-timestamp partition column.
    /// </summary>
    public static async Task<IReadOnlyList<RetentionHoldReading>> ReadRetentionHoldReadingsAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var readings = new List<RetentionHoldReading>();
        try
        {
            using var command = new NpgsqlCommand(RetentionHoldReadSql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var hypertableName = reader.IsDBNull(1) ? "" : reader.GetString(1);
                var scheduled = !reader.IsDBNull(2) && reader.GetBoolean(2);
                var darlingArmed = !reader.IsDBNull(7) && reader.GetBoolean(7);

                /* #4299: a raw relation's permanent scheduled=false is not a hold — its verdict is
                   darling_armed, read through the same expression RawArmedStateSql projects (see the
                   isRawRelation split in EnsureRetentionPoliciesAsync). Every other relation keeps reading
                   j.scheduled unchanged. */
                var armed = RawRelations.Contains(hypertableName) ? darlingArmed : scheduled;

                readings.Add(new RetentionHoldReading(
                    Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture),
                    hypertableName,
                    armed,
                    reader.IsDBNull(3) ? "" : reader.GetString(3),
                    reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4), CultureInfo.InvariantCulture),
                    reader.IsDBNull(5) ? null : Convert.ToInt64(reader.GetValue(5), CultureInfo.InvariantCulture),
                    reader.IsDBNull(6) ? null : Convert.ToInt64(reader.GetValue(6), CultureInfo.InvariantCulture)));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Retention-hold check: could not read retention policy state: {Message}", ex.Message);
        }

        return readings;
    }

    /// <summary>
    /// #4299: pairs each raw relation's over-horizon ratio from <paramref name="holdReadings"/> with its
    /// <see cref="ReadRawLastPurgeOutcomeAsync"/> record. Non-raw relations are filtered out.
    /// </summary>
    public static async Task<IReadOnlyList<RawPurgeOverHorizonReading>> ReadRawPurgeOverHorizonReadingsAsync(
        NpgsqlConnection connection, IReadOnlyList<RetentionHoldReading> holdReadings, ILogger? logger,
        CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var readings = new List<RawPurgeOverHorizonReading>();
        foreach (var hold in holdReadings)
        {
            if (!RawRelations.Contains(hold.HypertableName))
            {
                continue;
            }

            var (state, lastPurge) = await ReadRawLastPurgeStateAsync(connection, hold.HypertableName, logger, cancellationToken);
            readings.Add(new RawPurgeOverHorizonReading(hold.JobId, hold.HypertableName, hold.DropAfter, hold.OverHorizonRatio, lastPurge, state == RawLastPurgeReadState.ReadFailed));
        }

        return readings;
    }

    /* ---------------- compression-run observability (#1778) ---------------- */

    /// <summary>
    /// Per-hypertable compression state, last run duration and eligible uncompressed chunks (#1778). Duration is from
    /// <c>job_stats</c>: job history needs <c>timescaledb.enable_job_execution_logging</c>. The -infinity never-ran sentinel is
    /// <c>NULLIF</c>'d (#1760). A continuous aggregate's backlog is counted on its materialization hypertable (#3581).
    /// </summary>
    public static string CompressionActivitySql =>
        $@"
SELECT
    j.hypertable_name,
    js.job_status,
    NULLIF(js.last_run_started_at, '-infinity'::timestamptz) AS last_run_started_at,
    CASE
        WHEN js.last_successful_finish > NULLIF(js.last_run_started_at, '-infinity'::timestamptz)
        THEN EXTRACT(EPOCH FROM (js.last_successful_finish - NULLIF(js.last_run_started_at, '-infinity'::timestamptz)))
    END AS last_run_seconds,
    ch.eligible_uncompressed,
    EXTRACT(EPOCH FROM (j.config->>'compress_after')::interval)::bigint AS compress_after_seconds,
    ch.oldest_eligible_range_end,
    ch.newest_compressed_range_end,
    CASE WHEN pg_catalog.isfinite(js.last_successful_finish) THEN js.last_successful_finish END AS last_successful_finish,
    CASE WHEN pg_catalog.isfinite(js.next_start) THEN js.next_start END AS next_start,
    js.last_run_status,
    j.job_id,
    (pg_catalog.pg_has_role(current_user, j.owner, 'MEMBER')
     OR pg_catalog.pg_has_role(
            current_user,
            (SELECT d.datdba FROM pg_catalog.pg_database AS d WHERE d.datname = pg_catalog.current_database()),
            'MEMBER')) AS errors_visible,
    CASE
        WHEN js.next_start = 'infinity'::timestamptz THEN 'infinity'
        WHEN js.next_start = '-infinity'::timestamptz THEN '-infinity'
    END AS next_start_sentinel,
    (pg_catalog.to_jsonb(j) ->> 'fixed_schedule')::boolean AS job_fixed_schedule
FROM timescaledb_information.jobs      AS j
JOIN timescaledb_information.job_stats AS js USING (job_id)
LEFT JOIN timescaledb_information.continuous_aggregates AS ca
  ON  ca.view_schema = j.hypertable_schema
  AND ca.view_name = j.hypertable_name
CROSS JOIN LATERAL (
    SELECT
        count(*) FILTER (WHERE NOT c.is_compressed
                         AND   c.range_end < now() - COALESCE((j.config->>'compress_after')::interval, INTERVAL '{CompressAfterDays} days')) AS eligible_uncompressed,
        min(c.range_end) FILTER (WHERE NOT c.is_compressed
                                 AND   c.range_end < now() - COALESCE((j.config->>'compress_after')::interval, INTERVAL '{CompressAfterDays} days')) AS oldest_eligible_range_end,
        max(c.range_end) FILTER (WHERE c.is_compressed) AS newest_compressed_range_end
    FROM timescaledb_information.chunks AS c
    WHERE c.hypertable_schema = COALESCE(ca.materialization_hypertable_schema, j.hypertable_schema)
    AND   c.hypertable_name = COALESCE(ca.materialization_hypertable_name, j.hypertable_name)
) AS ch
WHERE j.proc_name LIKE '%compression%'
   OR j.proc_name LIKE '%columnstore%'";

    /// <summary>
    /// Reads <see cref="CompressionActivitySql"/>. Failure-isolated to an empty list like
    /// <see cref="ReadStuckPolicyJobsAsync"/>, so observability cannot break the sweep.
    /// </summary>
    public static async Task<IReadOnlyList<CompressionActivity>> ReadCompressionActivityAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            return await QueryCompressionActivityAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Warning, not Debug (#9428): this statement is shared with get_store_compression_health, so a TimescaleDB that rejects
               one of its columns or the lateral chunk scan would otherwise end the hourly backlog line with no sign of why. The
               tick still carries on without it. */
            logger?.LogWarning("Compression-run activity: could not read job stats, so the hourly compression backlog line is skipped: {Message}", ex.Message);
            return new List<CompressionActivity>();
        }
    }

    /// <summary>
    /// <see cref="CompressionActivitySql"/> without the failure isolation of
    /// <see cref="ReadCompressionActivityAsync"/> (#9428). <c>get_store_compression_health</c> takes the exception
    /// so an empty answer never means the read failed.
    /// </summary>
    public static async Task<IReadOnlyList<CompressionActivity>> QueryCompressionActivityAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var activity = new List<CompressionActivity>();
        using var command = new NpgsqlCommand(CompressionActivitySql, connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            activity.Add(new CompressionActivity(
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc),
                reader.IsDBNull(3)
                    ? null
                    : TimeSpan.FromSeconds(Convert.ToDouble(reader.GetValue(3), CultureInfo.InvariantCulture)),
                Convert.ToInt64(reader.GetValue(4), CultureInfo.InvariantCulture),
                reader.IsDBNull(5)
                    ? null
                    : TimeSpan.FromSeconds(Convert.ToDouble(reader.GetValue(5), CultureInfo.InvariantCulture)),
                OldestEligibleRangeEndUtc: reader.IsDBNull(6) ? null : DateTime.SpecifyKind(reader.GetDateTime(6), DateTimeKind.Utc),
                NewestCompressedRangeEndUtc: reader.IsDBNull(7) ? null : DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc),
                LastSuccessfulFinishUtc: reader.IsDBNull(8) ? null : DateTime.SpecifyKind(reader.GetDateTime(8), DateTimeKind.Utc),
                NextStartUtc: reader.IsDBNull(9) ? null : DateTime.SpecifyKind(reader.GetDateTime(9), DateTimeKind.Utc),
                LastRunStatus: reader.IsDBNull(10) ? null : reader.GetString(10),
                JobId: reader.IsDBNull(11) ? null : reader.GetInt32(11),
                ErrorsVisible: !reader.IsDBNull(12) && reader.GetBoolean(12),
                NextStartSentinel: reader.IsDBNull(13) ? null : reader.GetString(13),
                JobOnFixedSchedule: reader.IsDBNull(14) ? null : reader.GetBoolean(14)));
        }

        return activity;
    }

    /// <summary>
    /// Logs <see cref="ReadCompressionActivityAsync"/>'s result. Information only for a running compression, a piling
    /// backlog, an off-phase store or a run at its watch line (#3112). The rest is Debug.
    /// <para>An overrun is Warning, not Error, because the compression guard is one-sided by decision
    /// (<see cref="HeaviestRefreshStartMinute"/>).</para>
    /// </summary>
    public static void LogCompressionActivity(
        IReadOnlyList<CompressionActivity> activity, DateTime nowUtc, ILogger? logger)
    {
        if (activity is null)
        {
            throw new ArgumentNullException(nameof(activity));
        }

        if (logger is null || activity.Count == 0)
        {
            return;
        }

        var running = 0;
        var backlog = 0L;

        foreach (var item in activity)
        {
            if (item.IsRunning)
            {
                running++;
                logger.LogInformation(
                    "TimescaleDB: compression of {Hypertable} is RUNNING — {Minutes:F0} minute(s) so far, {Waiting} eligible chunk(s) still uncompressed.",
                    item.HypertableName, item.RunningFor(nowUtc)?.TotalMinutes ?? 0d, item.EligibleUncompressedChunks);
            }
            else if (item.EligibleUncompressedChunks > 0)
            {
                /* The delay and the cadence are the JOB's, not the raw constants: a continuous aggregate's policy
                   (#3581) waits two or four days and wakes once a day, and a line that said "1d" and "1 hour"
                   about it would be the #1958 drift in a new place. The raw constants are what a raw job's
                   config reads back as, so a raw hypertable's line is byte-identical to what it was. */
                logger.LogInformation(
                    "TimescaleDB: {Hypertable} has {Waiting} chunk(s) past the {Days}d compression delay and still uncompressed; its policy wakes every {Interval} (last completed run took {Seconds:F0}s).",
                    item.HypertableName, item.EligibleUncompressedChunks,
                    item.CompressAfter?.TotalDays ?? CompressAfterDays,
                    IsAggregateCompressionTarget(item.HypertableName) ? AggregateCompressionScheduleInterval : CompressScheduleInterval,
                    item.LastRunDuration?.TotalSeconds ?? 0d);
            }

            backlog += item.EligibleUncompressedChunks;
        }

        if (running == 0 && backlog == 0)
        {
            var aggregatePolicies = activity.Count(item => IsAggregateCompressionTarget(item.HypertableName));
            /* #3653 LC: frozen views are not in AggregateCompressionTargets, so subtract them from the
               raw count too — they drain asynchronously and are not at the raw 1-hour cadence. */
            var frozenPolicies = activity.Count(item => IsFrozenRollupAggregate(item.HypertableName));
            logger.LogDebug(
                "TimescaleDB: {Count} compression policies on a {Interval} tick and {AggregateCount} continuous-aggregate policies on a {AggregateInterval} cadence, nothing running, no eligible chunk uncompressed.",
                activity.Count - aggregatePolicies - frozenPolicies, CompressScheduleInterval, aggregatePolicies, AggregateCompressionScheduleInterval);
        }

        LogCompressionClearance(activity, logger);
    }

    /// <summary>
    /// The #3112 half of <see cref="LogCompressionActivity"/>: each completed run against the clearance of the
    /// minute it started on, apart from the #1778 backlog logging.
    /// </summary>
    private static void LogCompressionClearance(IReadOnlyList<CompressionActivity> activity, ILogger logger)
    {
        CompressionActivity? tightest = null;
        CompressionActivity? driftExample = null;
        var offPhase = 0;
        var onTheGrid = 0;

        foreach (var item in activity)
        {
            if (item.ClearanceBand is not CompressionClearanceBand band
                || item.ClearanceMinute is not int minute
                || item.LastRunDuration is not TimeSpan duration)
            {
                continue;
            }

            if (IsTighter(item, tightest))
            {
                tightest = item;
            }

            /* DERIVED FROM THE MINUTE, not defaulted from a nullable. Both are non-null inside this walk -
               the loop guard above has already skipped a reading with no minute or no duration - so taking
               them off the minute removes the `?? 0` rather than hiding one, and a zero clearance below is a
               REAL zero rather than a defaulted null. */
            var clearance = CompressionMinuteClearanceSeconds(minute);
            var clear = clearance - duration.TotalSeconds;

            /* THE SHARE IS PATTERN-MATCHED, NEVER DEFAULTED, and that is the whole of this block's shape.
               PercentOfClearance is null exactly when the clearance is ZERO - the sink case - and defaulting
               it to 0d rendered that case as "0.0%", byte-identical to a near-instant run with the whole band
               to spare. A reading that gets more alarming as it gets worse everywhere else wrapped around to
               look BEST in the one case with no room at all, and 0.0% could not be told from "finished
               instantly" by the operator reading it. So the two measurable bands take the share by pattern
               and the null falls through to its own finding. Raised by review. */
            switch (band)
            {
                case CompressionClearanceBand.RefreshOverrun when item.PercentOfClearance is not null:
                    logger.LogWarning(
                        "TimescaleDB: compression of {Hypertable} last ran {Seconds:F0}s from :{Minute:00}, at or past the {Clearance}s it had before the next hourly refresh started ({Over:F0}s past it) — so it was still holding AccessExclusiveLock when a refresh wanted the table. This is a chunk close: a chunk becomes eligible {Days}d after it closes, and a hypertable still at the 1-day chunk ceiling closes only one a day, at UTC midnight, so one tick a day carries a full day's rewrite while the other twenty-three find nothing; a table the reconcile has narrowed to 12h or 6h chunks (#4211) closes more of them and carries that rewrite at each of its own chunk boundaries instead (#3112). The grid's guard is one-sided by decision, so the tail of the compression band has one refresh step of clearance and this is that residual being spent. Widening it costs minutes the heaviest refresh's window is holding (#3174).",
                        item.HypertableName, duration.TotalSeconds, minute, clearance, -clear, CompressAfterDays);
                    break;

                case CompressionClearanceBand.ApproachingRefresh when item.PercentOfClearance is double percent:
                    logger.LogInformation(
                        "TimescaleDB: compression of {Hypertable} last ran {Seconds:F0}s from :{Minute:00}, {Percent:F1}% of the {Clearance}s it had before the next hourly refresh ({Clear:F0}s clear, watch line {Watch}s).",
                        item.HypertableName, duration.TotalSeconds, minute, percent,
                        clearance, clear, CompressionClearanceWatchSeconds(minute));
                    break;

                /* THE SINK CASE, and it is a DIFFERENT FINDING rather than the same one with an awkward
                   number. An ordinary overrun says the day's rewrite outgrew a tight minute, and its remedy
                   is the band's width. A policy sitting on a refresh's OWN minute says the phase grid was
                   never applied to it, and its remedy is the converge - so the chunk-close reasoning above
                   would point an operator at the wrong lever. Reached from either band, so an
                   ApproachingRefresh with no share - which the arithmetic does not currently allow, since a
                   zero clearance makes both boundaries zero and every non-negative run an overrun - would
                   land here rather than on a milder line. That is the direction to be wrong in. */
                case CompressionClearanceBand.RefreshOverrun:
                case CompressionClearanceBand.ApproachingRefresh:
                    logger.LogWarning(
                        "TimescaleDB: compression of {Hypertable} last ran {Seconds:F0}s from :{Minute:00}, which is a minute an hourly refresh ALSO starts on — so it had NO CLEARANCE whatsoever, not a small amount, and was contending from the moment it began. Its share of clearance is UNDEFINED rather than low. A compression policy on a refresh's own minute means the phase grid was never applied to it, so the remedy is the phase converge and not the band's width (#3035/#3112).",
                        item.HypertableName, duration.TotalSeconds, minute);
                    break;

                default:
                    break;
            }

            if (item.OffAssignedPhase)
            {
                offPhase++;
                driftExample ??= item;
            }

            onTheGrid++;
        }

        /* ONE line for the whole store, not one per hypertable, and this is the branch where that matters
           most rather than least. The condition is a property of the STORE - a job catalog too old to expose
           fixed_schedule/initial_start fails the phased read on every start, which
           ConvergeCompressionScheduleAsync documents - so it is true of every policy at once and it does not
           heal. Per-hypertable, it would be seventy Information lines an hour forever on exactly the store
           where the least can be done about it, which is the burial this method's own discipline forbids and
           which the first version of this branch did. Raised by review. */
        if (offPhase > 0 && driftExample is not null)
        {
            logger.LogInformation(
                "TimescaleDB: {OffPhase} of {OnGrid} compression policies last started on a minute other than the one the phase grid assigns them (e.g. {Hypertable} on :{Observed:00} rather than :{Assigned:00}) — so every clearance figure in this block is measured from where those policies actually ran, not from where this product placed them. A policy that drifts by its own runtime each cycle is the finish-to-start scheduling #3035's fixed schedule replaces, which the converge cannot apply on a job catalog too old to expose initial_start.",
                offPhase, onTheGrid, driftExample.HypertableName,
                driftExample.ObservedStartMinute ?? 0, driftExample.AssignedPhaseMinute ?? 0);
        }

        /* The summary splits the same way and for the same reason: the policy SELECTED because it has no
           clearance must not be REPORTED as a low share of it. Everything here is derived from the tightest
           reading's own minute, so no rendered quantity is a defaulted null. */
        if (tightest is not null && tightest.ClearanceMinute is int tightestMinute)
        {
            var widest = CompressionMinuteClearanceSeconds(CompressionPhaseMinutes[0]);
            var narrowest = CompressionMinuteClearanceSeconds(CompressionPhaseMinutes[^1]);

            if (tightest.PercentOfClearance is double tightestShare)
            {
                logger.LogDebug(
                    "TimescaleDB: tightest compression clearance this tick is {Hypertable} at {Percent:F1}% of its {Clearance}s from :{Minute:00} ({Band}); the band runs {Widest}s down to {Narrowest}s of clearance.",
                    tightest.HypertableName, tightestShare, CompressionMinuteClearanceSeconds(tightestMinute),
                    tightestMinute, tightest.ClearanceBand, widest, narrowest);
            }
            else
            {
                logger.LogDebug(
                    "TimescaleDB: tightest compression clearance this tick is {Hypertable} with NO CLEARANCE at all — it ran from :{Minute:00}, a minute an hourly refresh also starts on, so its share of clearance is UNDEFINED rather than low ({Band}); the band runs {Widest}s down to {Narrowest}s of clearance.",
                    tightest.HypertableName, tightestMinute, tightest.ClearanceBand, widest, narrowest);
            }
        }
    }

    /// <summary>
    /// Picks the reading with the larger share of its clearance, which ranks the same as its band. A null
    /// <see cref="CompressionActivity.PercentOfClearance"/> means zero clearance, the worst case, so it ranks as infinity.
    /// </summary>
    private static bool IsTighter(CompressionActivity candidate, CompressionActivity? incumbent) =>
        incumbent is null
        || (candidate.PercentOfClearance ?? double.PositiveInfinity)
            > (incumbent.PercentOfClearance ?? double.PositiveInfinity);

    /// <summary>
    /// Re-arms one stuck job via <see cref="RearmJobSql"/> (job_id bound). Returns false, logged once, when
    /// <c>alter_job</c> fails, typically because the store login does not own the job (a least-privilege
    /// bring-your-own store). Cancellation propagates.
    /// </summary>
    public static async Task<bool> TryRearmJobAsync(
        NpgsqlConnection connection, long jobId, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            using var command = new NpgsqlCommand(RearmJobSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            command.Parameters.AddWithValue(jobId);
            await command.ExecuteNonQueryAsync(cancellationToken);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not re-arm policy job {JobId} via alter_job (often a permission issue — the store login must own the job): {Message}",
                jobId, ex.Message);
            return false;
        }
    }
}
