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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>The maintenance windows section of <c>get_headroom_projection</c>: its status word, the section or null, and the note when it is null.</summary>
internal sealed record HeadroomMaintenanceSection(string Status, object? Maintenance, string? Note);

/// <summary>
/// #10527: the maintenance windows section of <c>get_headroom_projection</c>. The server's tagged Agent jobs (V339) are projected through
/// <see cref="DarlingPerfCastMaintenanceReader.ProjectTaggedAsync"/> over the tool's lookback ending at its as_of, the same window the CPU
/// section reads, at today's data. A read that throws or times out gives a null section and a note, so the CPU, storage and limits sections
/// beside it still return. The section lists at most <see cref="JobsListed"/> jobs, nearest to missing their window first, so it stays
/// bounded on every page.
/// </summary>
internal static class DarlingMcpHeadroomMaintenance
{
    /// <summary>The most tagged jobs the section lists. Every one is counted in jobs_total.</summary>
    internal const int JobsListed = 5;

    /// <summary>The status word of a section with its jobs.</summary>
    internal const string StatusOk = "ok";

    /// <summary>The status word of a server with no tagged job.</summary>
    internal const string StatusEmpty = "empty";

    /// <summary>The status word of a maintenance read that threw or timed out.</summary>
    internal const string StatusFailed = "failed";

    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    private static string Snake(string name) => JsonNamingPolicy.SnakeCaseLower.ConvertName(name);

    /// <summary>
    /// Reads and builds the section over the <paramref name="lookbackDays"/> days ending at <paramref name="windowEnd"/> (naive UTC). Only the
    /// caller's own cancellation propagates.
    /// </summary>
    internal static async Task<HeadroomMaintenanceSection> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime windowEnd, int lookbackDays, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            var asOf = DateTime.SpecifyKind(windowEnd, DateTimeKind.Utc);
            var (tags, result) = await DarlingPerfCastMaintenanceReader.ProjectTaggedAsync(
                postgres, serverId, asOf, lookbackDays, 1m, McpCommandDeadlines.ReadSeconds, cancellationToken);
            return Build(tags.Count, result);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "get_headroom_projection: the maintenance window read for server {ServerId} failed; the answer goes without its maintenance section.", serverId);
            var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException;
            return new HeadroomMaintenanceSection(StatusFailed, null, timedOut
                ? string.Create(Inv, $"The maintenance windows are not shown: the store read timed out after {McpCommandDeadlines.ReadSeconds} s. The CPU, storage and limits sections are unaffected.")
                : $"The maintenance windows are not shown: the store read failed ({ex.GetType().Name}). The CPU, storage and limits sections are unaffected.");
        }
    }

    /// <summary>
    /// The section from a projection, pure. <paramref name="tagged"/> is the server's tag count: none gives <see cref="StatusEmpty"/>. Jobs past
    /// their window today come first, then jobs that cross it by the lowest growth, then jobs that fit up to the engine's most, then the rest
    /// by name.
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
        var listed = ordered.Take(JobsListed).ToList();
        int rest = ordered.Count - listed.Count;

        return new HeadroomMaintenanceSection(StatusOk, new
        {
            jobs_total = ordered.Count,
            jobs_shown = listed.Count,
            jobs_note = rest == 0
                ? null
                : string.Create(Inv, $"{listed.Count} of {ordered.Count} tagged jobs are listed, nearest to missing their window first. Not listed: {rest} more. get_maintenance_jobs lists every tagged job."),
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
        }, null);
    }
}
