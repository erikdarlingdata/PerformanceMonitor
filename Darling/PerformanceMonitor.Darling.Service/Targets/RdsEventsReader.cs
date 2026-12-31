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
using PerformanceMonitor.Darling.Storage;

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
/// Reads an instance's or cluster's control-plane events with <c>DescribeEvents</c> (#12056), the changes a database
/// connection cannot see. A refused call raises <see cref="RdsControlPlaneUnavailableException"/> with the authorization flag and
/// action set (<c>rds:DescribeEvents</c> may not be granted), which the worker records as a precondition.
/// </summary>
public static class RdsEventsReader
{
    /// <summary>The action <c>DescribeEvents</c> needs.</summary>
    public const string DescribeEventsAction = "rds:DescribeEvents";

    /// <summary>How far back a first read asks when its caller names no other span: the Azure and Google readers, whose lists can be cut (#13314).</summary>
    public static readonly TimeSpan MaxLookback = CloudEventsFirstLook.ShortLook;

    /// <summary><c>DescribeEvents</c> keeps 14 days of events and refuses a longer window.</summary>
    public static readonly TimeSpan Retention = TimeSpan.FromDays(14);

    /// <summary>Kept off the retention edge, so a window never asks for a start AWS has just aged out.</summary>
    public static readonly TimeSpan RetentionMargin = TimeSpan.FromHours(1);

    /// <summary>
    /// How far before the newest stored event a later read starts again (#12056, #12119). AWS can publish an event after
    /// a later one, and two can share a millisecond, so the window is re-read and the ingestor skips what it stored.
    /// A day: an hour missed events published later. The start cannot come from the last read time,
    /// since every stored event is at or before it.
    /// </summary>
    public static readonly TimeSpan Overlap = MaxLookback;

    /// <summary>The pages one read follows per source. A page holds up to 100 events, so two weeks fit up to 71 events a day.</summary>
    internal const int MaxPages = 10;

    private static readonly IReadOnlyList<string> s_requiredActions = RdsControlPlaneUnavailableException.Actions(DescribeEventsAction);

    /// <summary>The IAM actions this read needs, for the sentence a refusal stores.</summary>
    public static IReadOnlyList<string> RequiredActions => s_requiredActions;

    /// <summary>
    /// Where a read starts (#12056). Nothing stored: <paramref name="firstLookback"/>, or one day when it is null. Otherwise the stored watermark less the overlap, so a service
    /// that was down for three days asks for those three days (AWS keeps 14), never only the last one. The floor is the retention less a margin.
    /// </summary>
    public static DateTime StartFor(DateTime? sinceUtc, DateTime nowUtc, TimeSpan? firstLookback = null)
    {
        if (!sinceUtc.HasValue)
        {
            return nowUtc - (firstLookback ?? MaxLookback);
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
    /// <param name="memberInstanceIds">Aurora cluster instances (#12056): AWS reports restart, low storage and patch events against
    /// the instance, so each member is asked by its own id.</param>
    /// <param name="firstLookback">How far back a first read asks, when it is not a day.</param>
    /// <param name="onCut">Told the note for the run's log when a source held more pages than one read follows (#13326).</param>
    /// <returns>Every event from <see cref="StartFor"/> to <paramref name="nowUtc"/>, oldest first. The caller skips what is
    /// stored.</returns>
    public static async Task<IReadOnlyList<RdsInstanceEvent>> ReadAsync(
        IAmazonRDS rds, bool isCluster, string sourceId, DateTime? sinceUtc, DateTime nowUtc, CancellationToken cancellationToken,
        IReadOnlyList<string>? memberInstanceIds = null, TimeSpan? firstLookback = null, Action<string>? onCut = null)
    {
        ArgumentNullException.ThrowIfNull(rds);
        ArgumentException.ThrowIfNullOrEmpty(sourceId);

        var start = StartFor(sinceUtc, nowUtc, firstLookback);
        var found = new List<RdsInstanceEvent>();
        var cut = new List<string>();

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

                if (!string.IsNullOrEmpty(marker))
                {
                    cut.Add(id);
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var refused = RdsControlPlaneUnavailableException.IsRefusal(ex);

            throw new RdsControlPlaneUnavailableException(
                refused ? ex.Message : RdsControlPlaneUnavailableException.FailureMessage("RDS DescribeEvents", ex), refused, s_requiredActions, ex);
        }

        if (cut.Count > 0)
        {
            onCut?.Invoke($"RDS DescribeEvents held more than {MaxPages} pages for {string.Join(", ", cut)}, so part of this window can be missing");
        }

        /* A call that is repeated or a window that overlaps its watermark reports an event twice: one row per time, source and
           message is the identity. Oldest first, so the newest event time is the last. */
        return found
            .DistinctBy(e => (e.EventTimeUtc, e.SourceId, e.Message))
            .OrderBy(e => e.EventTimeUtc)
            .ToList();
    }

    /// <summary>
    /// The kind of an event, from RDS's category names. The message decides the case a category cannot:
    /// <c>availability</c> covers a restart, a shutdown and a start. An event with no category (#12090) is read from
    /// its message: parameter wording first, then failover, then restart.
    /// <para><see cref="IsLowStorage"/> is asked before the restart words: AWS files a full disk under availability with
    /// "shut down" in its text (#13242). A <c>configuration change</c> is a parameter change only when it names a parameter,
    /// since storage, class and backup settings share the category.</para>
    /// </summary>
    internal static RdsEventKind Classify(IEnumerable<string> categories, string? message)
    {
        var set = new HashSet<string>(categories, StringComparer.OrdinalIgnoreCase);
        var text = message ?? string.Empty;

        if (set.Contains("failover"))
        {
            return RdsEventKind.Failover;
        }

        if (set.Contains("low storage") || IsLowStorage(text))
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
            return text.Contains("parameter", StringComparison.OrdinalIgnoreCase) ? RdsEventKind.ParameterChange : RdsEventKind.Other;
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

    /// <summary>The storage events AWS sends under another category or none: a full disk, tempdb files almost full and a low gp2 burst balance.</summary>
    private static bool IsLowStorage(string text) =>
        text.Contains("storage-full", StringComparison.OrdinalIgnoreCase)
        || text.Contains("storage full", StringComparison.OrdinalIgnoreCase)
        || (text.StartsWith("Storage for ", StringComparison.OrdinalIgnoreCase) && text.Contains("almost full", StringComparison.OrdinalIgnoreCase))
        || (text.Contains("burst balance", StringComparison.OrdinalIgnoreCase) && text.Contains(" low", StringComparison.OrdinalIgnoreCase));
}
