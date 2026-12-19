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

    /// <summary>A first read (nothing stored yet) asks for no more than a day, so a new target starts with a short timeline.</summary>
    public static readonly TimeSpan MaxLookback = TimeSpan.FromDays(1);

    /// <summary><c>DescribeEvents</c> keeps 14 days of events and refuses a longer window.</summary>
    public static readonly TimeSpan Retention = TimeSpan.FromDays(14);

    /// <summary>Kept off the retention edge, so a window never asks for a start AWS has just aged out.</summary>
    public static readonly TimeSpan RetentionMargin = TimeSpan.FromHours(1);

    /// <summary>
    /// How far before the newest stored event a later read starts again (#12056, #12119). AWS can publish an event after a later one, and two
    /// events can share a millisecond, so the window is re-read and the ingestor skips what it already stored. A day, the same span a first read
    /// asks for: an event published more than an hour after a newer stored one was never read at one hour. The start can not come from the time
    /// of the last read instead, because every stored event is at or before that read, so it would start later than the newest event does.
    /// The wider window costs no more AWS calls while a source has under a page of events in a day, and one indexed read of a day of stored events.
    /// </summary>
    public static readonly TimeSpan Overlap = MaxLookback;

    /// <summary>The pages one read follows per source. A page holds up to 100 events, so a window of a day never needs more.</summary>
    internal const int MaxPages = 10;

    private static readonly IReadOnlyList<string> s_requiredActions = RdsControlPlaneUnavailableException.Actions(DescribeEventsAction);

    /// <summary>The IAM actions this read needs, for the sentence a refusal stores.</summary>
    public static IReadOnlyList<string> RequiredActions => s_requiredActions;

    /// <summary>
    /// Where a read starts (#12056). Nothing stored: the first read's one day. Otherwise the stored watermark less the overlap, so a service
    /// that was down for three days asks for those three days (AWS keeps 14), never only the last one. The floor is the retention less a margin.
    /// </summary>
    public static DateTime StartFor(DateTime? sinceUtc, DateTime nowUtc)
    {
        if (!sinceUtc.HasValue)
        {
            return nowUtc - MaxLookback;
        }

        var floor = nowUtc - (Retention - RetentionMargin);
        var start = sinceUtc.Value - Overlap;

        return start > floor ? start : floor;
    }

    /// <param name="rds">A client for the target's region and role.</param>
    /// <param name="isCluster">True for an Aurora cluster identifier, false for an instance identifier.</param>
    /// <param name="sourceId">The instance or cluster identifier.</param>
    /// <param name="sinceUtc">The newest event time already stored, or null for the first read.</param>
    /// <param name="nowUtc">The window's end.</param>
    /// <param name="memberInstanceIds">
    /// The instances of an Aurora cluster (#12056). A cluster read asks only for cluster events, so a restart, an instance low storage or a
    /// patch, which AWS reports against the instance, is asked for each member by its own id.
    /// </param>
    /// <returns>Every event from <see cref="StartFor"/> to <paramref name="nowUtc"/>, oldest first. The caller skips what is already stored.</returns>
    public static async Task<IReadOnlyList<RdsInstanceEvent>> ReadAsync(
        IAmazonRDS rds, bool isCluster, string sourceId, DateTime? sinceUtc, DateTime nowUtc, CancellationToken cancellationToken,
        IReadOnlyList<string>? memberInstanceIds = null)
    {
        ArgumentNullException.ThrowIfNull(rds);
        ArgumentException.ThrowIfNullOrEmpty(sourceId);

        var start = StartFor(sinceUtc, nowUtc);
        var found = new List<RdsInstanceEvent>();

        var sources = new List<(string Id, bool Cluster)> { (sourceId, isCluster) };

        if (isCluster)
        {
            sources.AddRange((memberInstanceIds ?? []).Where(id => !string.IsNullOrEmpty(id)).Distinct(StringComparer.Ordinal).Select(id => (id, false)));
        }

        try
        {
            foreach (var (id, cluster) in sources)
            {
                string? marker = null;

                for (var page = 0; page < MaxPages; page++)
                {
                    var response = await rds.DescribeEventsAsync(
                        new DescribeEventsRequest
                        {
                            SourceIdentifier = id,
                            SourceType = cluster ? SourceType.DbCluster : SourceType.DbInstance,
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
                            ev.SourceType?.Value ?? (cluster ? "db-cluster" : "db-instance"),
                            ev.SourceIdentifier ?? id,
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
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var refused = RdsControlPlaneUnavailableException.IsRefusal(ex);

            throw new RdsControlPlaneUnavailableException(
                refused ? ex.Message : RdsControlPlaneUnavailableException.FailureMessage("RDS DescribeEvents", ex), refused, s_requiredActions, ex);
        }

        /* A call that is repeated or a window that overlaps its watermark reports an event twice: one row per time, source and
           message is the identity. Oldest first, so the newest event time is the last. */
        return found
            .DistinctBy(e => (e.EventTimeUtc, e.SourceId, e.Message))
            .OrderBy(e => e.EventTimeUtc)
            .ToList();
    }

    /// <summary>
    /// The kind of an event, from RDS's own category names, with the message deciding the one case a category cannot:
    /// <c>availability</c> covers a restart, a shutdown and a start. An event with no category at all (#12090) is read from its
    /// message: parameter wording first, then failover, then restart. Pure, so it is assertable without a client.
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
                || text.Contains("shutdown", StringComparison.OrdinalIgnoreCase)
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

        /* AWS sends some events with no category (#12090), so the message is all there is to read. */
        if (set.Count == 0)
        {
            if (text.StartsWith("The parameter ", StringComparison.OrdinalIgnoreCase)
                || text.Contains("parameter group", StringComparison.OrdinalIgnoreCase))
            {
                return RdsEventKind.ParameterChange;
            }

            if (text.Contains("failover", StringComparison.OrdinalIgnoreCase))
            {
                return RdsEventKind.Failover;
            }

            if (text.Contains("restart", StringComparison.OrdinalIgnoreCase)
                || text.Contains("reboot", StringComparison.OrdinalIgnoreCase)
                || text.Contains("shut down", StringComparison.OrdinalIgnoreCase)
                || text.Contains("shutdown", StringComparison.OrdinalIgnoreCase))
            {
                return RdsEventKind.Restart;
            }
        }

        return RdsEventKind.Other;
    }
}
