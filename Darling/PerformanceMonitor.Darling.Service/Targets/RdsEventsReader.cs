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
using Amazon.RDS;
using Amazon.RDS.Model;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>What an RDS event means for a reader of a timeline (#12056).</summary>
public enum RdsEventKind
{
    Other = 0,
    Failover,
    Restart,
    ParameterChange,
    Maintenance,
    LowStorage,
}

/// <summary>One RDS or Aurora control-plane event, as <c>DescribeEvents</c> reports it.</summary>
public sealed record RdsInstanceEvent(
    DateTime EventTimeUtc,
    string SourceType,
    string SourceId,
    RdsEventKind Kind,
    string Categories,
    string Message);

/// <summary>
/// Reads the control-plane events of one instance or cluster with <c>DescribeEvents</c> (#12056): failover, restart, parameter
/// changes, maintenance and low storage, the changes a database connection cannot see.
///
/// <para><b>A refused call is reported, not thrown as a failure.</b> The collector's role may not hold
/// <c>rds:DescribeEvents</c> yet. AWS then answers 403 or an access-denied code, and this reader raises
/// <see cref="RdsControlPlaneUnavailableException"/> with its authorization flag set and the exact action named,
/// which the worker records as a precondition. Every other fault keeps its own message.</para>
///
/// <para>The client comes from the same factory and credential chain the log and Performance Insights readers use
/// (<see cref="AwsRoleClients.Rds"/>), so a server with its own role reads under it.</para>
/// </summary>
public static class RdsEventsReader
{
    /// <summary>The action <c>DescribeEvents</c> needs.</summary>
    public const string DescribeEventsAction = "rds:DescribeEvents";

    /// <summary>
    /// <c>DescribeEvents</c> keeps 14 days of events and refuses a longer window, so a first read asks for no more than a day
    /// and a later one for what is new since its watermark.
    /// </summary>
    public static readonly TimeSpan MaxLookback = TimeSpan.FromDays(1);

    /// <summary>The pages one read follows. A page holds up to 100 events, so a window of a day never needs more.</summary>
    internal const int MaxPages = 10;

    private static readonly IReadOnlyList<string> s_requiredActions = RdsControlPlaneUnavailableException.Actions(DescribeEventsAction);

    /// <summary>The IAM actions this read needs, for the sentence a refusal stores.</summary>
    public static IReadOnlyList<string> RequiredActions => s_requiredActions;

    /// <param name="rds">A client for the target's region and role.</param>
    /// <param name="isCluster">True for an Aurora cluster identifier, false for an instance identifier.</param>
    /// <param name="sourceId">The instance or cluster identifier.</param>
    /// <param name="sinceUtc">The newest event time already stored, or null for the first read.</param>
    /// <param name="nowUtc">The window's end.</param>
    public static async Task<IReadOnlyList<RdsInstanceEvent>> ReadAsync(
        IAmazonRDS rds, bool isCluster, string sourceId, DateTime? sinceUtc, DateTime nowUtc, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(rds);
        ArgumentException.ThrowIfNullOrEmpty(sourceId);

        var floor = nowUtc - MaxLookback;
        var start = sinceUtc.HasValue && sinceUtc.Value > floor ? sinceUtc.Value : floor;
        var found = new List<RdsInstanceEvent>();

        try
        {
            string? marker = null;

            for (var page = 0; page < MaxPages; page++)
            {
                var response = await rds.DescribeEventsAsync(
                    new DescribeEventsRequest
                    {
                        SourceIdentifier = sourceId,
                        SourceType = isCluster ? SourceType.DbCluster : SourceType.DbInstance,
                        StartTime = start,
                        EndTime = nowUtc,
                        Marker = marker,
                    },
                    cancellationToken);

                foreach (var ev in response.Events ?? [])
                {
                    var date = ev.Date;

                    if (date is not DateTime at)
                    {
                        continue;
                    }

                    var categories = ev.EventCategories ?? [];

                    found.Add(new RdsInstanceEvent(
                        DateTime.SpecifyKind(at, DateTimeKind.Utc),
                        ev.SourceType?.Value ?? (isCluster ? "db-cluster" : "db-instance"),
                        ev.SourceIdentifier ?? sourceId,
                        Classify(categories, ev.Message),
                        string.Join(",", categories),
                        ev.Message ?? string.Empty));
                }

                marker = response.Marker;

                if (string.IsNullOrEmpty(marker))
                {
                    break;
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var refused = RdsControlPlaneUnavailableException.IsRefusal(ex);

            throw new RdsControlPlaneUnavailableException(
                refused ? ex.Message : $"RDS DescribeEvents failed: {ex.Message}", refused, s_requiredActions, ex);
        }

        /* A call that is repeated or a window that overlaps its watermark reports an event twice: one row per time, source and
           message is the identity. Oldest first, so the newest event time is the last. */
        return found
            .DistinctBy(e => (e.EventTimeUtc, e.SourceId, e.Message))
            .Where(e => !sinceUtc.HasValue || e.EventTimeUtc > sinceUtc.Value)
            .OrderBy(e => e.EventTimeUtc)
            .ToList();
    }

    /// <summary>
    /// The kind of an event, from RDS's own category names, with the message deciding the one case a category cannot:
    /// <c>availability</c> covers a restart, a shutdown and a start. Pure, so it is assertable without a client.
    /// </summary>
    internal static RdsEventKind Classify(IEnumerable<string> categories, string? message)
    {
        var set = new HashSet<string>(categories, StringComparer.OrdinalIgnoreCase);
        var text = message ?? string.Empty;

        if (set.Contains("failover"))
        {
            return RdsEventKind.Failover;
        }

        if (set.Contains("low storage"))
        {
            return RdsEventKind.LowStorage;
        }

        if (set.Contains("availability")
            && (text.Contains("restart", StringComparison.OrdinalIgnoreCase)
                || text.Contains("reboot", StringComparison.OrdinalIgnoreCase)
                || text.Contains("shut down", StringComparison.OrdinalIgnoreCase)
                || text.Contains("started", StringComparison.OrdinalIgnoreCase)))
        {
            return RdsEventKind.Restart;
        }

        if (set.Contains("configuration change"))
        {
            return RdsEventKind.ParameterChange;
        }

        if (set.Contains("maintenance") || set.Contains("security patching"))
        {
            return RdsEventKind.Maintenance;
        }

        return RdsEventKind.Other;
    }
}
