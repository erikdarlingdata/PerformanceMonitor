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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>The maintenance windows section of <c>get_headroom_projection</c>: its status word, the section or null, and the note when it is null.</summary>
internal sealed record HeadroomMaintenanceSection(string Status, object? Maintenance, string? Note);

/// <summary>
/// #10527: the maintenance windows section of <c>get_headroom_projection</c>. The server's tagged Agent jobs (V339) are projected through
/// <see cref="DarlingPerfCastMaintenanceReader.ProjectTaggedAsync"/> over the tool's lookback ending at its as_of, the same window the CPU
/// section reads, at today's data. A server whose engine has no Agent job history (an Azure SQL Database, a PostgreSQL target) answers
/// <see cref="StatusNotCollected"/> whether or not a job is tagged. The section's reads share one deadline, <see cref="SectionSeconds"/>,
/// shorter than the reply's, so a stalled read cannot hold the reply past a caller's own deadline. A read that throws or passes that
/// deadline gives a null section and a note, so the CPU, storage and limits sections beside it still return. The section lists at most
/// <see cref="JobsListed"/> jobs, nearest to missing their window first, so it stays bounded on every page.
/// </summary>
internal static class DarlingMcpHeadroomMaintenance
{
    /// <summary>The most tagged jobs the section lists. Every one is counted in jobs_total.</summary>
    internal const int JobsListed = 5;

    /// <summary>The seconds the section's reads take together at most, each command included. Shorter than
    /// <see cref="McpCommandDeadlines.ReadSeconds"/>, the deadline of each of the reply's other reads.</summary>
    internal const int SectionSeconds = 20;

    /// <summary>Test seam: the section's deadline in place of <see cref="SectionSeconds"/>, so a test can stall a read past it
    /// without waiting 20 s. Unset in production.</summary>
    internal static readonly AsyncLocal<TimeSpan?> SectionDeadlineSeam = new();

    /// <summary>The status word of a section with its jobs.</summary>
    internal const string StatusOk = "ok";

    /// <summary>The status word of a server with no tagged job.</summary>
    internal const string StatusEmpty = "empty";

    /// <summary>The status word of a maintenance read that threw or timed out.</summary>
    internal const string StatusFailed = "failed";

    /// <summary>The status word of a server whose engine has no Agent job history, tagged or not.</summary>
    internal const string StatusNotCollected = "not_collected";

    /// <summary>The sentence after the engine's reason when a server's engine has no Agent job history, in this section and in
    /// <c>get_maintenance_jobs</c> (#10750).</summary>
    internal const string NotProjectedSentence = "No maintenance window is projected for this server.";

    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    private static string Snake(string name) => JsonNamingPolicy.SnakeCaseLower.ConvertName(name);

    /// <summary>
    /// Reads and builds the section over the <paramref name="lookbackDays"/> days ending at <paramref name="windowEnd"/> (naive UTC). The
    /// engine is asked first through the job history collector's capability check, the one <c>get_job_history</c> answers
    /// <c>not_collected</c> from. That read failing gives <see cref="StatusFailed"/> like the section's other reads (#10750). Only the
    /// caller's own cancellation propagates: the section's deadline gives <see cref="StatusFailed"/>.
    /// </summary>
    internal static async Task<HeadroomMaintenanceSection> ReadAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowEnd, int lookbackDays, ILogger? logger, CancellationToken cancellationToken)
    {
        var deadline = SectionDeadlineSeam.Value ?? TimeSpan.FromSeconds(SectionSeconds);
        using var section = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        section.CancelAfter(deadline);
        try
        {
            /* #10750: a registry read that fails throws to the catch below and answers failed, as any other read in the section does. With
               no claim the section would go down the SQL Server path and tell an engine with no SQL Agent to tag an Agent job. */
            /* #11067: every store read here is waited for only until the section's deadline, even on an open the store has not answered. */
            var reasons = await StoreReadDeadline.WithinAsync(
                t => DarlingEngineCapability.NotCollectedReasonsOrThrowAsync(postgres, [(serverId, serverName)], "job_history", t), section.Token);
            if (reasons.TryGetValue(serverId, out var reason))
            {
                return new HeadroomMaintenanceSection(StatusNotCollected, null,
                    $"{reason} {NotProjectedSentence} The CPU, storage and limits sections are unaffected.");
            }

            var asOf = DateTime.SpecifyKind(windowEnd, DateTimeKind.Utc);
            var (tags, result) = await StoreReadDeadline.WithinAsync(t => DarlingPerfCastMaintenanceReader.ProjectTaggedAsync(
                postgres, serverId, asOf, lookbackDays, 1m, SectionSeconds, t,
                jobHistoryEngineCapable: static _ => Task.FromResult(true)), section.Token);
            return Build(tags.Count, result);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "get_headroom_projection: the maintenance window read for server {ServerId} failed; the answer goes without its maintenance section.", serverId);
            var timedOut = section.IsCancellationRequested || ex is TimeoutException || ex.InnerException is TimeoutException;
            return new HeadroomMaintenanceSection(StatusFailed, null, timedOut
                ? string.Create(Inv, $"The maintenance windows are not shown: the store reads passed the section's {deadline.TotalSeconds:0.#} s deadline. The CPU, storage and limits sections are unaffected.")
                : $"The maintenance windows are not shown: the store read failed ({ex.GetType().Name}). The CPU, storage and limits sections are unaffected.");
        }
    }

    /// <summary>
    /// The most bytes the section takes. It is the same in every page, so with the storage and limits sections'
    /// <see cref="DarlingMcpHeadroomTools.SectionsBytes"/> it leaves the CPU days and hours the rest of the reply budget. Five jobs with
    /// 128-character ASCII names fit it, and longer encoded names list fewer.
    /// </summary>
    internal const int SectionBytes = 5 * 1024;

    /// <summary>
    /// The section from a projection, pure. <paramref name="tagged"/> is the server's tag count: none gives <see cref="StatusEmpty"/>. Jobs past
    /// their window today come first, then jobs that cross it by the lowest growth, then jobs that fit up to the engine's most, then the rest
    /// by name. While the section would pass <see cref="SectionBytes"/>, it lists one fewer job, down to one, and jobs_note says so.
    /// </summary>
    internal static HeadroomMaintenanceSection Build(int tagged, MaintenanceWindowResult result)
    {
        ArgumentNullException.ThrowIfNull(result);
        if (tagged == 0 || result.Jobs.Count == 0)
        {
            return new HeadroomMaintenanceSection(StatusEmpty, null,
                "No Agent job on this server is tagged as maintenance, so no maintenance window is projected. Tag one with set_maintenance_job.");
        }

        var ordered = result.Jobs
            .OrderBy(j => j.Status switch
            {
                MaintenanceProjectionStatus.PastWindowToday => 0,
                MaintenanceProjectionStatus.CrossesWindow => 1,
                MaintenanceProjectionStatus.FitsUpTo => 2,
                _ => 3,
            })
            .ThenBy(j => j.CrossingGrowth ?? decimal.MaxValue)
            .ThenBy(j => j.JobName, StringComparer.OrdinalIgnoreCase)
            .ThenBy(j => j.JobName, StringComparer.Ordinal)
            .ToList();
        int shown = Math.Min(JobsListed, ordered.Count);
        var node = Node(ordered, shown, budgetCut: false, result);
        while (shown > 1 && JsonSerializer.SerializeToUtf8Bytes(node, McpHelpers.JsonOptions).Length > SectionBytes)
        {
            shown--;
            node = Node(ordered, shown, budgetCut: true, result);
        }

        return new HeadroomMaintenanceSection(StatusOk, node, null);
    }

    /// <summary>The section's node listing the first <paramref name="shown"/> of <paramref name="ordered"/>.</summary>
    private static object Node(List<MaintenanceJobProjection> ordered, int shown, bool budgetCut, MaintenanceWindowResult result)
    {
        var listed = ordered.Take(shown).ToList();
        int rest = ordered.Count - listed.Count;
        return new
        {
            jobs_total = ordered.Count,
            jobs_shown = listed.Count,
            jobs_note = rest == 0
                ? null
                : string.Create(Inv, $"{listed.Count} of {ordered.Count} tagged jobs are listed, nearest to missing their window first{(budgetCut ? $", and fewer here, because the section would pass {SectionBytes:N0} bytes of the reply" : "")}. Not listed: {rest} more. get_maintenance_jobs lists every tagged job."),
            jobs = listed.Select(j => new
            {
                job_name = j.JobName,
                kind = PerfCastMaintenanceJobStore.KindName(j.Kind),
                must_finish_by = j.MustFinishBy.ToString("HH:mm", Inv),
                status = Snake(j.Status.ToString()),
                crossing_growth = j.CrossingGrowth,
                crossing_beyond_measured_size = j.CrossingBeyondMeasuredSize,
                fitted_runs = j.FittedRuns,
                r_squared = j.Fit is { } fit && double.IsFinite(fit.RSquared) ? Math.Round(fit.RSquared, 2) : (double?)null,
                fit_quality = j.Fit is { } q ? Snake(q.Quality.ToString()) : null,
                summary = j.Summary,
            }).ToList(),
            assumptions = result.Assumptions,
            untested = result.Untested,
        };
    }
}
