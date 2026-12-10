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
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The PerfCast maintenance job tags (#10527). <c>get_maintenance_jobs</c> lists a server's tagged Agent jobs, each with its maintenance window
/// projection. <c>set_maintenance_job</c> tags one job with its kind and the server-local time it must finish by, and <c>remove_maintenance_job</c>
/// removes a tag. All three run <see cref="PerfCastMaintenanceJobStore"/>. The writes are served only with <c>mcp.allowWrites</c>, record who made
/// the call from the caller's token identity (<see cref="DarlingMcpServerActionTools.ActorOf"/>), never from an argument, and are on
/// <see cref="DarlingMcpWritePolicy.NeverAgentTools"/>: a tag decides which jobs PerfCast projects, so an agent working an alert never sets one.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPerfCastMaintenanceTools
{
    /// <summary>The days of job history the list's projection reads.</summary>
    internal const int ProjectionLookbackDays = DarlingPerfCastMaintenanceReader.MaxLookbackDays;

    /// <summary>The days a tagged job's name is looked for in job history when it is set.</summary>
    internal const int RanWithinDays = 7;

    /// <summary>The note a saved tag's answer carries when the recent-run check after the write could not run.</summary>
    internal const string RanCheckFailedNote =
        "The tag is saved, but the check of whether the job ran in the last 7 days could not run, so ran_in_last_7_days is null. get_maintenance_jobs shows the tag.";

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_maintenance_jobs"), Description(
        "Lists one server's Agent jobs tagged as maintenance for PerfCast, each with its kind, the server-local time it must finish by, and its maintenance window projection: at what data growth the job's run stops fitting before that time. " +
        "<<GUIDE>>" +
        "Each job: id, job_name, kind (backup, integrity_check, index_maintenance or other), must_finish_by (HH:mm on the server's clock), created_by, created_at, modified_by, modified_at, and projection (status, crossing_growth, summary). " +
        "The projection fits each job's run duration against the server's data size at each run over the last 90 days of job history. status is crosses_window, fits_up_to, past_window_today, not_growing_with_size, weak_fit, no_growth_number, too_few_runs or no_size_spread, and summary says it in a sentence. " +
        "assumptions lists what the projection could not see, and untested is true until a lab window scores the duration fit. Reads the store's configuration and the server's job history and data sizes. " +
        "A server with no tag answers empty, or not_collected with the engine's reason when its engine has no Agent job history (an Azure SQL Database, a PostgreSQL target). " +
        "Tag a job with set_maintenance_job and remove a tag with remove_maintenance_job.")]
    public static Task<string> GetMaintenanceJobs(
        NpgsqlDataSource postgres,
        [Description("The server (the name list_servers shows, or a unique part of it).")] string server_name,
        CancellationToken cancellationToken = default) =>
        GetMaintenanceJobsAsync(postgres, server_name, DateTime.UtcNow, cancellationToken);

    internal static async Task<string> GetMaintenanceJobsAsync(NpgsqlDataSource postgres, string server_name, DateTime now, CancellationToken cancellationToken)
    {
        try
        {
            var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
            if (error is not null)
            {
                return error;
            }

            /* The registry is asked about the server's engine for a tagged server with no job history (#10632) and for a
               server with no tag (#10750). A tagged server whose engine it does not rule out for the job history collector (a
               SQL Server target, one not yet connected, or one whose registry read fails, which NotCollectedReasonsAsync
               answers with no reason) gets the sentence for how far the collector got, and one whose engine has no job history
               keeps its own. */
            var (rows, result) = await DarlingPerfCastMaintenanceReader.ProjectTaggedAsync(
                postgres, resolved.ServerId, now, ProjectionLookbackDays, 1m, McpCommandDeadlines.ReadSeconds, cancellationToken,
                jobHistoryEngineCapable: async ct => await JobHistoryNotCollectedReasonAsync(postgres, resolved.ServerId, resolved.DisplayName, ct) is null);
            if (rows.Count == 0)
            {
                /* #10750: an untagged server whose engine has no Agent job history answers not_collected with the engine's reason,
                   never a hint to tag a job it cannot have. A failed registry read makes no claim, so the answer stays empty. */
                if (await JobHistoryNotCollectedReasonAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken) is { } reason)
                {
                    return McpHelpers.Status("not_collected", $"{reason} {DarlingMcpHeadroomMaintenance.NotProjectedSentence}");
                }

                return DarlingMcpAlertTools.Outcome("empty",
                    $"No Agent job on server '{resolved.DisplayName}' is tagged as maintenance, so it has no maintenance window projection. Tag one with set_maintenance_job.");
            }

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                count = rows.Count,
                lookback_days = ProjectionLookbackDays,
                jobs = rows.Select(r => new
                {
                    job = Node(r),
                    projection = result.Jobs
                        .Where(j => string.Equals(j.JobName, r.JobName, StringComparison.Ordinal))
                        .Select(j => new
                        {
                            status = JsonNamingPolicy.SnakeCaseLower.ConvertName(j.Status.ToString()),
                            crossing_growth = j.CrossingGrowth,
                            summary = j.Summary,
                        })
                        .FirstOrDefault(),
                }),
                assumptions = result.Assumptions,
                untested = result.Untested,
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_maintenance_jobs", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "set_maintenance_job"), Description(
        "Tags one Agent job on one server as maintenance for PerfCast, with its kind and the server-local time it must finish by, so get_maintenance_jobs projects at what data growth its run stops fitting. Returns the stored tag, whether the job ran on the server in the last 7 days, previous and the undo call." +
        "<<GUIDE>>" +
        "job_name is the Agent job's name, matched to job history without case and with surrounding spaces trimmed, at most 128 characters and no control characters. One tag per job name per server: setting it again replaces the kind and the finish time. " +
        "kind is backup, integrity_check, index_maintenance or other. A backup tag also tells the projection the server has an Agent backup job. must_finish_by is HH:mm on the server's own clock, and a window may wrap midnight (a job that starts at 23:00 and must finish by 02:00). " +
        "On an engine with no Agent job history (an Azure SQL Database, a PostgreSQL target) it answers invalid with the engine's reason and saves nothing, since such a tag can never be projected. " +
        "Who made the change is taken from the caller's token. Writes only config.perfcast_maintenance_jobs, one row. ran_in_last_7_days is false when the server's job history holds no run of that name in the last 7 days, which is worth a check of the spelling, and null when that check could not run after the tag was saved, which the message says. " +
        "Answer: {status:\"set\"|\"updated\"|\"unchanged\", job, ran_in_last_7_days, previous: {kind, must_finish_by} or null, message, undo: {tool, arguments}}. Needs mcp.allowWrites or a named operator token. An agent investigation can never call it.")]
    public static Task<string> SetMaintenanceJob(
        NpgsqlDataSource postgres,
        [Description("The server the job runs on (the name list_servers shows, or a unique part of it).")] string server_name,
        [Description("The Agent job's name, as job history shows it. Matched without case.")] string job_name,
        [Description("backup, integrity_check, index_maintenance or other.")] string kind,
        [Description("The time of day on the server's own clock the job must finish by, as HH:mm, e.g. 06:00.")] string must_finish_by,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        SetMaintenanceJobAsync(postgres, server_name, job_name, kind, must_finish_by, DateTime.UtcNow, logger, cancellationToken);

    internal static async Task<string> SetMaintenanceJobAsync(
        NpgsqlDataSource postgres, string server_name, string job_name, string kind, string must_finish_by, DateTime now, ILogger? logger,
        CancellationToken cancellationToken)
    {
        try
        {
            var problem = PerfCastMaintenanceJobStore.JobNameProblem(job_name);
            if (problem is not null)
            {
                return DarlingMcpAlertTools.Outcome("invalid", problem + " Nothing was changed.");
            }

            if (PerfCastMaintenanceJobStore.ParseKind(kind) is not { } jobKind)
            {
                return DarlingMcpAlertTools.Outcome("invalid", "kind must be backup, integrity_check, index_maintenance or other. Nothing was changed.");
            }

            if (PerfCastMaintenanceJobStore.ParseFinishBy(must_finish_by) is not { } finishBy)
            {
                return DarlingMcpAlertTools.Outcome("invalid", "must_finish_by must be a time of day as HH:mm, e.g. 06:00. Nothing was changed.");
            }

            /* A write never guesses between two servers: a name that is one server's stored name and another's display name is refused. */
            var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken, NameClash.Refuse);
            if (error is not null)
            {
                return error;
            }

            /* #10750: a tag on an engine with no Agent job history can never be projected, so it is refused with the engine's reason and
               nothing is written. A failed registry read makes no claim, so the tag is saved as on a SQL Server target. */
            if (await JobHistoryNotCollectedReasonAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken) is { } reason)
            {
                return DarlingMcpAlertTools.Outcome("invalid", $"{reason} {NotTaggedSentence}");
            }

            var name = job_name.Trim();
            /* The row the write replaces is read under its lock in the write's own transaction (#10632), so a set racing
               this one never leaves previous and the undo naming a tag other than the one this write replaced. */
            var (stored, previous, changed) = await PerfCastMaintenanceJobStore.SetWithPreviousAsync(
                postgres, resolved.ServerId, name, jobKind, finishBy, DarlingMcpServerActionTools.ActorOf(), McpCommandDeadlines.ReadSeconds, cancellationToken);
            var status = !changed ? "unchanged" : previous is null ? "set" : "updated";
            if (changed)
            {
                logger?.LogInformation("MCP write set_maintenance_job by {Identity}: {Status} #{Id} {Server} {Job} {Kind} {FinishBy}",
                    ReadCaller.WriteIdentity(), status, stored.Id, resolved.DisplayName, name, PerfCastMaintenanceJobStore.KindName(jobKind), Hhmm(finishBy));
            }

            /* The tag is written by now, so a recent-run check that fails, times out or is canceled answers the saved tag
               with a null ran_in_last_7_days and a note, never a tool error for a committed write (#10632). */
            bool? ran;
            try
            {
                ran = await DarlingPerfCastMaintenanceReader.RanInLastDaysAsync(
                    postgres, resolved.ServerId, name, now, RanWithinDays, McpCommandDeadlines.ReadSeconds, cancellationToken);
            }
            catch (Exception ex)
            {
                logger?.LogWarning(ex, "MCP set_maintenance_job: the recent-run check for {Server} {Job} could not run after the tag was {Status}",
                    resolved.DisplayName, name, status);
                ran = null;
            }

            object? undo = status switch
            {
                "set" => new { tool = "remove_maintenance_job", arguments = new { server_name = resolved.DisplayName, job_name = stored.JobName } },
                "updated" => SetCall(resolved.DisplayName, previous!),
                _ => null,
            };

            return JsonSerializer.Serialize(new
            {
                status,
                job = Node(stored),
                ran_in_last_7_days = ran,
                previous = previous is null || status == "unchanged"
                    ? null
                    : new { kind = PerfCastMaintenanceJobStore.KindName(previous.Kind), must_finish_by = Hhmm(previous.MustFinishBy) },
                message = status switch
                {
                    "set" => "The job is tagged. get_maintenance_jobs projects its window.",
                    "updated" => "The job was already tagged. Its kind and finish time are replaced.",
                    _ => "The job is already tagged with this kind and finish time. Nothing changed.",
                } + (ran is null ? " " + RanCheckFailedNote : ""),
                undo,
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("set_maintenance_job", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "remove_maintenance_job"), Description(
        "Removes one Agent job's maintenance tag on one server, so PerfCast no longer projects its window. Returns the removed tag and the undo call." +
        "<<GUIDE>>" +
        "job_name is matched without case and with surrounding spaces trimmed. Writes only config.perfcast_maintenance_jobs, one row. " +
        "Answer: {status:\"removed\"|\"unchanged\", removed, undo: {tool, arguments}}, unchanged when no tag has that name on the server. Needs mcp.allowWrites or a named operator token. An agent investigation can never call it.")]
    public static Task<string> RemoveMaintenanceJob(
        NpgsqlDataSource postgres,
        [Description("The server the job runs on (the name list_servers shows, or a unique part of it).")] string server_name,
        [Description("The tagged job's name, as get_maintenance_jobs shows it. Matched without case.")] string job_name,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        RemoveMaintenanceJobAsync(postgres, server_name, job_name, logger, cancellationToken);

    internal static async Task<string> RemoveMaintenanceJobAsync(
        NpgsqlDataSource postgres, string server_name, string job_name, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken, NameClash.Refuse);
            if (error is not null)
            {
                return error;
            }

            var name = job_name?.Trim() ?? "";
            /* The delete returns the row it removed (#10632), so the answer and the undo are that row even when a set
               changed the tag a moment before. */
            var current = name.Length == 0
                ? null
                : await PerfCastMaintenanceJobStore.RemoveReturningAsync(postgres, resolved.ServerId, name, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (current is null)
            {
                return DarlingMcpAlertTools.Outcome("unchanged",
                    $"No job named '{name}' is tagged on server '{resolved.DisplayName}'. Nothing changed. get_maintenance_jobs lists the tags.");
            }

            logger?.LogInformation("MCP write remove_maintenance_job by {Identity}: removed #{Id} {Server} {Job}",
                ReadCaller.WriteIdentity(), current.Id, resolved.DisplayName, current.JobName);
            return JsonSerializer.Serialize(new
            {
                status = "removed",
                removed = Node(current),
                message = "The tag is removed. PerfCast no longer projects the job's window.",
                undo = SetCall(resolved.DisplayName, current),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("remove_maintenance_job", ex);
        }
    }

    /// <summary>The sentence after the engine's reason when <c>set_maintenance_job</c> refuses a tag on an engine with no Agent job history (#10750).</summary>
    internal const string NotTaggedSentence = "No maintenance window can be projected for this server, so the tag is not saved. Nothing was changed.";

    /// <summary>The engine's reason this server has no Agent job history (#10750), or null when its engine has it, its registry row is
    /// missing, or the registry read fails, which makes no claim. A cancellation propagates.</summary>
    private static async Task<string?> JobHistoryNotCollectedReasonAsync(NpgsqlDataSource postgres, int serverId, string displayName, CancellationToken cancellationToken) =>
        (await DarlingEngineCapability.NotCollectedReasonsAsync(postgres, [(serverId, displayName)], "job_history", cancellationToken))
            .TryGetValue(serverId, out var reason) ? reason : null;

    private static string Hhmm(TimeOnly time) => time.ToString("HH:mm", CultureInfo.InvariantCulture);

    private static object Node(PerfCastMaintenanceJob j) => new
    {
        id = j.Id,
        job_name = j.JobName,
        kind = PerfCastMaintenanceJobStore.KindName(j.Kind),
        must_finish_by = Hhmm(j.MustFinishBy),
        created_by = j.CreatedBy,
        created_at = j.CreatedAt.ToString("o", CultureInfo.InvariantCulture),
        modified_by = j.ModifiedBy,
        modified_at = j.ModifiedAt.ToString("o", CultureInfo.InvariantCulture),
    };

    /// <summary>The call that sets <paramref name="j"/> again: the undo of a removal, and of a change of its kind or finish time.</summary>
    private static object SetCall(string server, PerfCastMaintenanceJob j) => new
    {
        tool = "set_maintenance_job",
        arguments = new
        {
            server_name = server,
            job_name = j.JobName,
            kind = PerfCastMaintenanceJobStore.KindName(j.Kind),
            must_finish_by = Hhmm(j.MustFinishBy),
        },
    };
}
