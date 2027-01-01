/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #12103: <c>get_pg_cron_jobs</c>, the pg_cron jobs of a PostgreSQL target with the outcome of their runs, the twin of <c>get_job_history</c>. A STORED read of the
/// <c>pg_cron_job_runs</c> collector through <see cref="DarlingPgCronJobReader"/>.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgCronTools
{
    /// <summary>The most jobs one call lists (the summary counts every one).</summary>
    internal const int MaxListed = 100;

    internal const int DefaultHoursBack = 24;

    /// <summary>The longest window: the collector's 30-day retention.</summary>
    internal const int MaxHoursBack = 720;

    private const string CollectorTable = "pg_cron_job_runs";

    /// <summary>What a refused read needs: the grants, and the policies without which the login sees only its own jobs.</summary>
    internal const string GrantLines = PgCronJobRunsCollector.GrantStatements + " " + PgCronJobRunsCollector.PolicyStatements;

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_cron_jobs"), Description(
        "The pg_cron jobs of a PostgreSQL target with their last run, failures and durations in the window. <<GUIDE>> " +
        "pg_cron runs scheduled SQL inside the database, and a failed run leaves its only trace in cron.job_run_details. The pg_cron_job_runs collector (every 5 minutes, in the one database that has pg_cron created) stores the whole job list as one snapshot when a job is added, dropped or changed and at least once an hour, and each finished run. A job is listed as of the newest stored list at or before the end of the window, so a job removed from cron.job still reads as listed until the next stored list, and a collection outage keeps the last list. A list that became empty is stored as an empty list, so every job then reads as unlisted." +
        "jobs[] lists failing jobs first: schedule, active, the database and role it runs as, runs and failures in the window (hours_back, default 24), average and longest duration in seconds, the last run with its status and the first line of its return message, and the last failure. " +
        "in_job_list false means the job is not in that stored list: it was unscheduled while its runs are still stored. A run that never finished (a backend that died) is not stored. The command text is never collected, and the return message is cut to its first line and 200 characters. " +
        "pg_cron not installed answers precondition naming CREATE EXTENSION pg_cron, to run in the one database cron.database_name names. The collector needs GRANT USAGE ON SCHEMA cron and GRANT SELECT on cron.job and cron.job_run_details, which pg_monitor does not cover, and a refused read answers precondition naming them. " +
        "pg_cron's row security also hides the jobs of other logins until a policy on each table lets the monitoring login read them: with no job stored the answer is then precondition with the CREATE POLICY statements, and with jobs stored jobs_hidden_note says so. " +
        "Aurora and RDS support pg_cron, so it applies there too. Reads the pg_cron_job_runs collector, never a monitored server.")]
    public static async Task<string> GetPgCronJobs(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of runs ending at as_of (default 24).")] [HoursBackLimit(MaxHoursBack)] int hours_back = DefaultHoursBack,
        [Description("Only jobs with at least one failed run in the window. Default false.")] bool failed_only = false,
        [Description("Maximum jobs to list, failing first. Default and most 100.")] int limit = MaxListed,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        if (limit < 1 || limit > MaxListed)
            return McpHelpers.Refusal("limit", $"Invalid limit value '{limit}'. Must be 1-{MaxListed}.");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, MaxHoursBack, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            var stored = await DarlingPgCronJobReader.ReadJobsAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
            /* What was missing in a past range can be there today, so no step to take is named (#13447). */
            var past = WatchedRange.IsPast((start, windowEnd));
            var hiddenNote = past ? PgCronJobRunsCollector.JobsHiddenThenNote : PgCronJobRunsCollector.JobsHiddenNote;
            var jobsHidden = await DarlingPgCronJobReader.ReadJobsHiddenAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, CollectorTable, resolved.ServerName, start, windowEnd, cancellationToken),
                start, windowEnd, CollectorTable,
                "Runs before effective_start are not counted, so a short history understates runs and failures.",
                emptyAnswer: stored.Count == 0, cancellationToken: cancellationToken,
                watched: DarlingMcpWindowNotice.WatchedByTable(postgres, CollectorTable, resolved.ServerName, start, windowEnd, null, cancellationToken));

            if (stored.Count == 0)
            {
                var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, cancellationToken);
                if (unmet is not null) return unmet;

                if (jobsHidden)
                {
                    return McpHelpers.Status(CollectorRuntimePrecondition.StatusWord,
                        $"No pg_cron job is stored for {resolved.DisplayName}, and this is not an all-clear. {hiddenNote}",
                        past ? new { reason = "pg_cron_jobs_hidden", past_range = true } : (object)new { reason = "pg_cron_jobs_hidden" });
                }

                var (reported, installed) = await DarlingPgCronJobReader.ReadCensusAsync(postgres, resolved.ServerId, windowEnd, cancellationToken);
                var latest = await DarlingRuntimePrecondition.LatestStatusInWindowAsync(postgres, resolved.ServerId, CollectorTable, start, windowEnd, cancellationToken);
                /* A refused run proves the cron schema exists. The extension list is read once a day, so it can still say pg_cron is missing. */
                var refused = string.Equals(latest, CollectorRuntimePrecondition.DegradedStatus, StringComparison.OrdinalIgnoreCase);
                if (reported > 0 && installed == 0 && !refused && past)
                {
                    return McpHelpers.Status(CollectorRuntimePrecondition.StatusWord,
                        $"At the end of this range pg_cron was not installed on {resolved.DisplayName}: no database reported the extension then, so there were no pg_cron jobs to read.",
                        new { past_range = true });
                }

                if (reported > 0 && installed == 0 && !refused)
                {
                    var engineKind = await DarlingSqlLimitsReader.ReadEngineKindAsync(postgres, resolved.ServerId, McpCommandDeadlines.ReadSeconds, cancellationToken);
                    var preload = MonitoredEngineKind.IsGooglePostgres(engineKind)
                        ? $"First set the database flag {MonitoredEngineKind.GoogleExtensionFlag(engineKind, "pg_cron")} to on in {MonitoredEngineKind.DescribeEngineKind(engineKind)}, which restarts the server. "
                        : "The module also has to be in shared_preload_libraries first, which takes a server restart. ";

                    /* A precondition, not not_collected: the collector runs and an extension the target never created is in the way, the case the status word is for. */
                    return McpHelpers.Status(CollectorRuntimePrecondition.StatusWord,
                        $"pg_cron is not installed on {resolved.DisplayName}: no database reports the extension, so there are no pg_cron jobs to read. This is the state of the target, not a monitoring fault. " +
                        "To collect them, run CREATE EXTENSION pg_cron in the one database that cron.database_name names (SHOW cron.database_name): pg_cron keeps its tables there and refuses the statement in any other database. " +
                        preload + "The collector reads every database, so it needs no connection setting, and it starts collecting on the first cycle after the extension exists.");
                }

                if (refused && !past)
                {
                    return McpHelpers.Status(CollectorRuntimePrecondition.StatusWord,
                        $"pg_cron is installed on {resolved.DisplayName} but the monitoring login cannot read it: pg_monitor does not cover the cron schema. " +
                        $"Run in the database that has pg_cron created: {GrantLines} No pg_cron job is stored until then.");
                }

                if (installed > 0 && string.Equals(latest, CollectorRuntimePrecondition.CollectorSuccessStatus, StringComparison.OrdinalIgnoreCase))
                {
                    return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                        McpHelpers.Status("empty",
                            notice.QuietUnlessCut(
                                factual: $"pg_cron is installed on {resolved.DisplayName}. No job and no finished run is stored for the {hours_back}-hour window ending {Format(windowEnd)}",
                                coveredClaim: ", and the newest collection found none."),
                            notice.AsHints()),
                        cancellationToken, start);
                }

                var other = await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken);
                if (other is not null) return other;

                if (string.Equals(latest, "ERROR", StringComparison.OrdinalIgnoreCase))
                {
                    return McpHelpers.Status("unavailable",
                        $"No pg_cron job is stored in the {hours_back}-hour window ending {Format(windowEnd)}, and the newest run of the pg_cron_job_runs collector on {resolved.DisplayName} failed. " +
                        $"This is not an all-clear. {notice.WatchSentenceOr("")}{(notice.WatchSentence is null ? "" : " ")}get_collection_log with collector_name pg_cron_job_runs shows the error.",
                        notice.WithoutAllClear(ranInside: true).AsHints());
                }

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    McpHelpers.Status("unavailable",
                        $"No pg_cron job is stored in the {hours_back}-hour window ending {Format(windowEnd)}. "
                        + notice.WatchSentenceOr(latest is null
                            ? "No finished run of the pg_cron_job_runs collector was found in it. Widen hours_back, or wait for the first run on a target registered a moment ago."
                            : $"The newest run of the pg_cron_job_runs collector in it logged {latest}"
                                + (installed == 0 ? ", but the collected extension list does not show whether pg_cron is installed" : "")
                                + ". get_collection_log shows its runs."),
                        notice.WithoutAllClear(ranInside: latest is not null).AsHints()),
                    cancellationToken, start);
            }

            var shown = failed_only ? stored.Where(r => r.Failures > 0).ToList() : stored;
            var listed = shown.Take(limit).ToList();
            var summary = new
            {
                jobs = stored.Count(r => r.InJobList),
                active_jobs = stored.Count(r => r.InJobList && r.Active == true),
                runs = stored.Sum(r => r.Runs),
                failed_runs = stored.Sum(r => r.Failures),
                jobs_with_failures = stored.Count(r => r.Failures > 0),
                unscheduled_jobs_with_runs = stored.Count(r => !r.InJobList),
            };

            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                as_of = Format(windowEnd),
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                jobs_hidden_note = jobsHidden ? hiddenNote : null,
                failed_only,
                summary,
                jobs_returned = listed.Count,
                truncated = listed.Count < shown.Count,
                jobs = listed.Select(r => new
                {
                    job_id = r.JobId.ToString(CultureInfo.InvariantCulture),
                    job_name = r.JobName,
                    cron_database = r.DatabaseName,
                    run_in_database = r.JobDatabase,
                    run_as = r.JobUsername,
                    schedule = r.Schedule,
                    active = r.Active,
                    in_job_list = r.InJobList,
                    runs = r.Runs,
                    failures = r.Failures,
                    avg_duration_seconds = r.AvgDurationSeconds is double a ? Math.Round(a, 2) : (double?)null,
                    max_duration_seconds = r.MaxDurationSeconds is double m ? Math.Round(m, 2) : (double?)null,
                    last_run = r.LastRunStatus is null ? null : new
                    {
                        run_id = r.LastRunId?.ToString(CultureInfo.InvariantCulture),
                        status = r.LastRunStatus,
                        started = Format(r.LastRunStart),
                        ended = Format(r.LastRunEnd),
                        message = r.LastRunMessage,
                    },
                    last_failure = r.LastFailureEnd is null ? null : new { ended = Format(r.LastFailureEnd), message = r.LastFailureMessage },
                }),
                note = "Times are UTC. cron_database is the database pg_cron is created in and run_in_database the one the job's command runs in. A job with runs 0 had no finished run in the window: it may not be due yet, or it is inactive. " +
                       "Only finished runs (succeeded or failed) are stored, so a job that hangs shows no failure until it ends.",
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_cron_jobs", ex);
        }
    }
}
