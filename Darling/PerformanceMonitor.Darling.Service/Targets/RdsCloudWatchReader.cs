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
using Amazon.CloudWatch;
using Amazon.CloudWatch.Model;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>One CloudWatch datapoint of an instance signal: the newest one the window held for its metric.</summary>
public sealed record RdsMetricPoint(string MetricName, string Unit, DateTime TimestampUtc, double Value, string? MemberId = null);

/// <summary>
/// Reads the newest CloudWatch datapoint of each instance signal of an Aurora or RDS PostgreSQL instance with <c>GetMetricData</c> (#12056).
///
/// <para><b>A small fixed list</b> (<see cref="Signals"/>), not a catalogue: free local storage (Aurora) and free storage space (RDS),
/// serverless capacity, replica lag (Aurora and RDS spell it differently) and the billed volume I/O of an Aurora cluster. A metric the
/// engine does not publish simply returns no datapoint and no row. All are asked in one call.</para>
///
/// <para><b>A refused call is reported, not thrown as a failure.</b> The collector's role may not hold <c>cloudwatch:GetMetricData</c>
/// yet. CloudWatch then answers 403 or an access-denied code, and this reader raises <see cref="RdsControlPlaneUnavailableException"/>
/// with its authorization flag set and the exact action named. The worker records that as PERMISSIONS, through the arm the events
/// collector already uses, and every other collector of the server carries on.</para>
///
/// <para>The client comes from <see cref="AwsRoleClients.CloudWatch"/>, so a server with its own role reads under it.</para>
/// </summary>
public static class RdsCloudWatchReader
{
    /// <summary>The action <c>GetMetricData</c> needs.</summary>
    public const string GetMetricDataAction = "cloudwatch:GetMetricData";

    /// <summary>The CloudWatch namespace of RDS and Aurora.</summary>
    public const string RdsNamespace = "AWS/RDS";

    /// <summary>
    /// The window the newest datapoint is looked for in. CloudWatch publishes these at a one or five minute period and can be a couple of
    /// minutes late, so a window this long still holds the latest one when a cycle is missed.
    /// </summary>
    public static readonly TimeSpan Window = TimeSpan.FromMinutes(30);

    /// <summary>The period a datapoint covers, in seconds. Five minutes is the coarsest period any signal here is published at.</summary>
    internal const int PeriodSeconds = 300;

    /// <summary>Whether a signal is asked of an instance or of the cluster that owns it.</summary>
    public enum SignalScope
    {
        /// <summary>Published per instance. For a cluster writer endpoint it is asked of the cluster's writer role.</summary>
        Instance,

        /// <summary>Published per cluster (the billed volume I/O). Asked only for a cluster writer endpoint.</summary>
        Cluster,

        /// <summary>
        /// Published per instance and by no writer role (#12056): an Aurora replica reports <c>AuroraReplicaLag</c>, the writer does not, so it
        /// is asked of an instance identifier only and a cluster is asked <c>AuroraReplicaLagMaximum</c> by its cluster dimension instead.
        /// </summary>
        InstanceOnly,
    }

    /// <param name="Name">The CloudWatch metric name, also what is stored.</param>
    /// <param name="Unit">The unit the stored value is read in. CloudWatch's data response carries no unit, so this is the metric's documented one.</param>
    public sealed record Signal(string Name, string Unit, SignalScope Scope);

    /// <summary>The fixed signal list, in the order they are asked.</summary>
    public static readonly IReadOnlyList<Signal> Signals = new[]
    {
        new Signal("FreeLocalStorage", "bytes", SignalScope.Instance),
        new Signal("FreeStorageSpace", "bytes", SignalScope.Instance),
        new Signal("ServerlessDatabaseCapacity", "ACU", SignalScope.Instance),
        new Signal("AuroraReplicaLag", "milliseconds", SignalScope.InstanceOnly),
        new Signal("AuroraReplicaLagMaximum", "milliseconds", SignalScope.Cluster),
        new Signal("ReplicaLag", "seconds", SignalScope.Instance),
        new Signal("VolumeReadIOPs", "count", SignalScope.Cluster),
        new Signal("VolumeWriteIOPs", "count", SignalScope.Cluster),
    };

    private static readonly IReadOnlyList<string> s_requiredActions = RdsControlPlaneUnavailableException.Actions(GetMetricDataAction);

    /// <summary>The IAM actions this read needs, for the sentence a refusal stores.</summary>
    public static IReadOnlyList<string> RequiredActions => s_requiredActions;

    /// <param name="cloudWatch">A client for the target's region and role.</param>
    /// <param name="isCluster">True for an Aurora cluster identifier (a writer endpoint), false for an instance identifier.</param>
    /// <param name="identifier">The instance or cluster identifier.</param>
    /// <param name="nowUtc">The window's end.</param>
    /// <param name="memberInstanceIds">
    /// The instances of an Aurora cluster (#12119). The cluster's writer-role series averages the members away, so a single hot reader hides:
    /// each member is also asked its own per-instance signals, in the same <c>GetMetricData</c> call (a call takes up to 500 queries and an
    /// Aurora cluster has at most 16 members), so the call count is unchanged. A member's points carry its identifier in <see cref="RdsMetricPoint.MemberId"/>.
    /// A member named like the cluster itself is not asked: its points would share the cluster's source id with the writer-role series (#12119).
    /// </param>
    /// <returns>The newest datapoint of each signal that had one in the window, in <see cref="Signals"/> order, then each member's.</returns>
    public static async Task<IReadOnlyList<RdsMetricPoint>> ReadNewestAsync(
        IAmazonCloudWatch cloudWatch, bool isCluster, string identifier, DateTime nowUtc, CancellationToken cancellationToken,
        IReadOnlyList<string>? memberInstanceIds = null)
    {
        ArgumentNullException.ThrowIfNull(cloudWatch);
        ArgumentException.ThrowIfNullOrEmpty(identifier);

        var asked = Signals.Where(s => s.Scope switch
        {
            SignalScope.Cluster => isCluster,
            SignalScope.InstanceOnly => !isCluster,
            _ => true,
        }).Select(s => (Signal: s, Member: (string?)null)).ToList();

        if (isCluster)
        {
            /* AWS keeps cluster and instance identifiers in separate namespaces, so cluster x can have a member instance also named x. That
               member's points would be stored under source_id x beside the writer-role points, two series under one (source_id, metric_name),
               and the newest-time dedupe and the signals read would mix them (#12119). The member is not asked at all (it also saves its
               billed metrics): the writer-role series is the one kept under the cluster's name. Identifiers compare ignoring case, as AWS's do. */
            foreach (var member in (memberInstanceIds ?? [])
                .Where(id => !string.IsNullOrEmpty(id) && !string.Equals(id, identifier, StringComparison.OrdinalIgnoreCase))
                .Distinct(StringComparer.Ordinal))
            {
                asked.AddRange(Signals.Where(s => s.Scope != SignalScope.Cluster).Select(s => (Signal: s, Member: (string?)member)));
            }
        }

        var queries = new List<MetricDataQuery>();

        for (var i = 0; i < asked.Count; i++)
        {
            queries.Add(new MetricDataQuery
            {
                Id = "m" + i,
                Label = asked[i].Signal.Name,
                ReturnData = true,
                MetricStat = new MetricStat
                {
                    Metric = new Metric
                    {
                        Namespace = RdsNamespace,
                        MetricName = asked[i].Signal.Name,
                        Dimensions = asked[i].Member is { } own
                            ? [new Dimension { Name = "DBInstanceIdentifier", Value = own }]
                            : DimensionsFor(asked[i].Signal, isCluster, identifier),
                    },
                    Period = PeriodSeconds,
                    Stat = "Average",
                },
            });
        }

        var newest = new Dictionary<int, (DateTime At, double Value)>();

        try
        {
            string? token = null;

            /* Seven series over thirty minutes at a five minute period fit one page. A next token is followed anyway, because a
               partial answer read as complete would store a stale newest value. */
            do
            {
                var response = await cloudWatch.GetMetricDataAsync(
                    new GetMetricDataRequest
                    {
                        StartTime = nowUtc - Window,
                        EndTime = nowUtc,
                        MetricDataQueries = queries,
                        ScanBy = ScanBy.TimestampDescending,
                        NextToken = token,
                    },
                    cancellationToken);

                foreach (var result in response.MetricDataResults ?? [])
                {
                    var index = queries.FindIndex(q => string.Equals(q.Id, result.Id, StringComparison.Ordinal));

                    if (index < 0)
                    {
                        continue;
                    }

                    var timestamps = result.Timestamps ?? [];
                    var values = result.Values ?? [];

                    for (var p = 0; p < Math.Min(timestamps.Count, values.Count); p++)
                    {
                        var at = timestamps[p];
                        var value = values[p];

                        /* The order a page comes in is not relied on, and a series split over pages keeps its newest point. */
                        if (!newest.TryGetValue(index, out var held) || at > held.At)
                        {
                            newest[index] = (at, value);
                        }
                    }
                }

                token = response.NextToken;
            }
            while (!string.IsNullOrEmpty(token));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var refused = RdsControlPlaneUnavailableException.IsRefusal(ex);

            throw new RdsControlPlaneUnavailableException(
                refused ? ex.Message : $"CloudWatch GetMetricData failed: {ex.Message}", refused, s_requiredActions, ex);
        }

        return Enumerable.Range(0, asked.Count)
            .Where(newest.ContainsKey)
            .Select(i => new RdsMetricPoint(
                asked[i].Signal.Name, asked[i].Signal.Unit, DateTime.SpecifyKind(newest[i].At, DateTimeKind.Utc), newest[i].Value, asked[i].Member))
            .ToList();
    }

    /// <summary>
    /// An instance is asked by its identifier. A cluster writer endpoint names the cluster, so an instance-scoped signal is asked of the
    /// cluster's writer role and a cluster-scoped one of the cluster alone.
    /// </summary>
    private static List<Dimension> DimensionsFor(Signal signal, bool isCluster, string identifier)
    {
        if (!isCluster)
        {
            return [new Dimension { Name = "DBInstanceIdentifier", Value = identifier }];
        }

        var dimensions = new List<Dimension> { new() { Name = "DBClusterIdentifier", Value = identifier } };

        if (signal.Scope == SignalScope.Instance)
        {
            dimensions.Add(new Dimension { Name = "Role", Value = "WRITER" });
        }

        return dimensions;
    }
}
