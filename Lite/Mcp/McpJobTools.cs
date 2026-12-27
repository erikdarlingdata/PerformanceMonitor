using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Mcp;

[McpServerToolType]
public sealed class McpJobTools
{
    /// <summary>#7459: the answer for no running jobs once every gate and the freshness bound have passed. A successful running_jobs run
    /// says no job was running as of that run (empty); with no successful run the tool never looked (unavailable).</summary>
    internal static string EmptyRunningJobsStatus(CollectorRunFacts runFacts)
    {
        var (status, message) = runFacts.RunningJobsEmpty();
        return McpHelpers.Status(status, message);
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [McpServerTool(Name = "get_running_jobs"), Description("Gets currently running SQL Agent jobs with duration comparison. Shows each job's current duration vs its historical average and p95, flagging jobs that are running longer than usual. start_time is UTC, matching the captured_at on this payload (msdb records the Agent start in the monitored server's local clock; this read de-skews it), so start_time and current_duration_seconds agree. LATEST IS A TIME: this reads the newest running-jobs snapshot (with as_of, the newest at or before it), not a window, and captured_at is the instant it was collected - a job listed here was running AT that stamp, and current_duration_seconds is how long it had been running AT that stamp, not now.")]
    public static async Task<string> GetRunningJobs(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        var asOfError = AsOfSnapshot.Resolve(as_of, out var asOfUtc);
        if (asOfError != null) return asOfError;

        try
        {
            /* The stamps below are THIS server's local wall clock in the store, so putting them in the
               naive-UTC frame every other field on this payload uses needs THIS server's clock, not the
               desktop tab's, and converts each stamp at its own instant so one from before a daylight
               saving change is not an hour off (#4793). See McpServerLocalWindow. De-skewed HERE and not
               inside LocalDataService because the WPF grids read the same rows and render them through
               ServerTimeHelper — that surface has its own frame defect and its own issue, and folding the
               two together would fix one by breaking the other. */
            var serverClock = await McpServerLocalWindow.ClockForAsync(dataService, resolved.ServerId);

            var asOfRead = asOfUtc is DateTime asOfTime
                ? await dataService.ReadRunningJobsAsOfAsync(resolved.ServerId, asOfTime)
                : null;
            var read = asOfRead is null
                ? await dataService.ReadRunningJobsAsync(resolved.ServerId)
                : new RunningJobsRead(asOfRead.Jobs, null);
            var rows = read.Jobs;
            if (rows.Count == 0)
            {
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "running_jobs")
                    ?? (asOfRead is not null && asOfUtc is DateTime at
                        ? asOfRead.NoneFoundAt is DateTime noneAt
                            ? McpHelpers.Status("empty", $"No SQL Agent job was running at the collection of {McpHelpers.FormatUtcInstant(noneAt)}.")
                            : McpHelpers.Status("unavailable", AsOfSnapshot.NoneMessage("running jobs", asOfRead.Lookback, at))
                        : null)
                    /* #2546: the msdb case. "No running SQL Agent jobs found" is an affirmative claim about
                       the server's Agent, and it is the wrong one when the monitoring login was refused the
                       job tables — the collector runs, is denied, and records that denial with the GRANT to
                       issue. Reporting it here is the difference between "nothing is running" and "we cannot
                       see what is running". */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "running_jobs", McpEngineCapability.IsCloudSqlOf(serverManager, resolved.ServerId))
                    /* #2559, and it must land on BOTH SKUs: the gate this reports on
                       (!IsAzureSqlDb && !IsAwsRds) lives in the shared collector definition, so both SKUs
                       report it identically. The dispatch half of #2559 removed HasMsdbAccess from that gate,
                       so a login without msdb access no longer lands here at all — it dispatches, is denied,
                       and the collector's own recorded PERMISSIONS outcome answers first. */
                    ?? await McpRuntimePrecondition.GatedOffStatusAsync(
                        dataService, resolved.ServerId, resolved.DisplayName, "running_jobs",
                        CollectorRuntimePrecondition.RunningJobsPossibleCauses)
                    /* The freshness bound (#1812): the collector's last good collection is older than three missed cycles, so
                       "no jobs found" would be a claim about now that the store cannot back (an offline server, a lost msdb
                       login or a switched-off collector all look like this). It says when collection last worked. */
                    ?? (read.LastGoodCollection is DateTime lastGood
                        ? McpHelpers.Status("unavailable", PerformanceMonitor.Alerting.RunningJobsCurrency.NotCurrentNote(lastGood))
                        : null)
                    /* #7459: the last fallback used to say "empty" and hedge that the collector may not have run, which is the tool saying it
                       does not know whether it looked. A good run on record is the look: empty, as of that run. No run on record is unavailable. */
                    ?? EmptyRunningJobsStatus(await dataService.GetCollectorRunFactsAsync(resolved.ServerId, "running_jobs"));
            }

            var result = rows.Select(r => new
            {
                job_name = r.JobName,
                job_id = r.JobId,
                job_enabled = r.JobEnabled,
                start_time = serverClock.ToUtc(r.StartTime).ToString("o"),
                current_duration_seconds = r.CurrentDurationSeconds,
                current_duration_formatted = r.CurrentDurationFormatted,
                avg_duration_seconds = r.AvgDurationSeconds,
                avg_duration_formatted = r.AvgDurationFormatted,
                p95_duration_seconds = r.P95DurationSeconds,
                p95_duration_formatted = r.P95DurationFormatted,
                successful_run_count = r.SuccessfulRunCount,
                is_running_long = r.IsRunningLong,
                percent_of_average = r.PercentOfAverage
            });

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                /* #3653: captured_at, the #3637 census's one spelling for a latest read's stamp - see
                   McpServerInfoTools.GetServerProperties for why it is a cut-over and not an alias. */
                captured_at = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                running_job_count = rows.Count,
                long_running_count = rows.Count(r => r.IsRunningLong),
                jobs = result
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_running_jobs", ex);
        }
    }
}
