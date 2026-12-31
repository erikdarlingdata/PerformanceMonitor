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
/// The newest CloudWatch datapoint of each instance signal (<see cref="Signals"/>) of an Aurora or RDS PostgreSQL
/// instance, in one <c>GetMetricData</c> call (#12056). An unpublished metric returns no row.
/// <para>A missing <c>cloudwatch:GetMetricData</c> (403 or access-denied) raises
/// <see cref="RdsControlPlaneUnavailableException"/> with the authorization flag and action. The worker records
/// PERMISSIONS and the server's other collectors carry on. <see cref="AwsRoleClients.CloudWatch"/> gives each server
/// its own role.</para>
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

    /// <summary>The billed volume I/O, one value per 5 minutes (never scaled). Every point is kept, so a gap fills.</summary>
    public static readonly IReadOnlyList<string> BackfilledMetrics = new[] { "VolumeReadIOPs", "VolumeWriteIOPs" };

    /// <summary>How far back a gap in <see cref="BackfilledMetrics"/> is filled.</summary>
    public static readonly TimeSpan BackfillLimit = TimeSpan.FromHours(24);

    /// <summary>The period a datapoint covers, in seconds. Five minutes is the coarsest period any signal here is published at.</summary>
    internal const int PeriodSeconds = 300;

    /// <summary>How long after its start a <see cref="SignalScope.Reader"/> period is complete: its length, plus the couple of minutes
    /// CloudWatch can publish late. A stored period is never read again, so an incomplete one is left for the next cycle.</summary>
    internal static readonly TimeSpan CompleteAfter = TimeSpan.FromSeconds(PeriodSeconds + 120);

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

        /// <summary>Published per instance and asked only of a cluster's reader members.</summary>
        Reader,
    }

    /// <param name="Name">The CloudWatch metric name, also what is stored.</param>
    /// <param name="Unit">The unit the stored value is read in. CloudWatch's data response carries no unit, so this is the metric's documented one.</param>
    /// <param name="Stat">The CloudWatch statistic of each period.</param>
    public sealed record Signal(string Name, string Unit, SignalScope Scope, string Stat = "Average");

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
        new Signal("DatabaseConnections", "count", SignalScope.Reader, "Maximum"),
        new Signal("CPUUtilization", "percent", SignalScope.Reader),
    };

    /// <summary>What a SQL Server on RDS is asked for (#13242): only what SQL does not already collect. The four checks are 1 when a limit was
    /// passed within a minute, so a period keeps its maximum.</summary>
    public static readonly IReadOnlyList<Signal> SqlServerSignals = new[]
    {
        new Signal("FreeStorageSpace", "bytes", SignalScope.Instance),
        new Signal("ReadIOPS", "count", SignalScope.Instance),
        new Signal("WriteIOPS", "count", SignalScope.Instance),
        new Signal("ReadThroughput", "bytes_per_second", SignalScope.Instance),
        new Signal("WriteThroughput", "bytes_per_second", SignalScope.Instance),
        new Signal("ReadLatency", "milliseconds", SignalScope.Instance),
        new Signal("WriteLatency", "milliseconds", SignalScope.Instance),
        new Signal("DiskQueueDepth", "count", SignalScope.Instance),
        new Signal("FreeableMemory", "bytes", SignalScope.Instance),
        new Signal("BurstBalance", "percent", SignalScope.Instance),
        new Signal("CPUCreditBalance", "count", SignalScope.Instance),
        new Signal("EBSByteBalance%", "percent", SignalScope.Instance),
        new Signal("EBSIOBalance%", "percent", SignalScope.Instance),
        new Signal("DataVolumeIOPSExceededCheck", "count", SignalScope.Instance, "Maximum"),
        new Signal("DataVolumeThroughputExceededCheck", "count", SignalScope.Instance, "Maximum"),
        new Signal("InstanceEBSIOPSExceededCheck", "count", SignalScope.Instance, "Maximum"),
        new Signal("InstanceEBSThroughputExceededCheck", "count", SignalScope.Instance, "Maximum"),
    };

    /// <summary>How long after its start a SQL Server period is complete: its last minute starts at 240 s and was seen up to 200 s late.</summary>
    internal static readonly TimeSpan SqlServerCompleteAfter = TimeSpan.FromSeconds(240 + 200);

    private static readonly IReadOnlyList<string> s_requiredActions = RdsControlPlaneUnavailableException.Actions(GetMetricDataAction);

    /// <summary>The IAM actions this read needs, for the sentence a refusal stores.</summary>
    public static IReadOnlyList<string> RequiredActions => s_requiredActions;

    /// <param name="cloudWatch">A client for the target's region and role.</param>
    /// <param name="isCluster">True for an Aurora cluster identifier (a writer endpoint), false for an instance.</param>
    /// <param name="identifier">The instance or cluster identifier.</param>
    /// <param name="nowUtc">The window's end.</param>
    /// <param name="memberInstanceIds">
    /// Aurora cluster instances (#12119). The writer-role series averages a hot reader away, so each member (capped) is
    /// also asked in the same call, and its points carry <see cref="RdsMetricPoint.MemberId"/>. A member named like the
    /// cluster is skipped: its points would share the writer-role series' source id.
    /// </param>
    /// <param name="readerInstanceIds">The members that are readers. Only they are asked for the <see cref="SignalScope.Reader"/> signals.</param>
    /// <param name="volumeStoredUntilUtc">A cluster: the older of the newest stored times of <see cref="BackfilledMetrics"/>. Null, or older
    /// than <see cref="BackfillLimit"/>, reads that far back.</param>
    /// <returns>Each signal's newest datapoint in the window (a reader signal's newest complete period), in <see cref="Signals"/> order, then each member's. A
    /// <see cref="BackfilledMetrics"/> signal returns every datapoint read, oldest first.</returns>
    public static async Task<IReadOnlyList<RdsMetricPoint>> ReadNewestAsync(
        IAmazonCloudWatch cloudWatch, bool isCluster, string identifier, DateTime nowUtc, CancellationToken cancellationToken,
        IReadOnlyList<string>? memberInstanceIds = null, IReadOnlyList<string>? readerInstanceIds = null,
        DateTime? volumeStoredUntilUtc = null)
    {
        ArgumentNullException.ThrowIfNull(cloudWatch);
        ArgumentException.ThrowIfNullOrEmpty(identifier);

        var asked = Signals.Where(s => s.Scope switch
        {
            SignalScope.Cluster => isCluster,
            SignalScope.InstanceOnly => !isCluster,
            SignalScope.Reader => false,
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
                var isReader = readerInstanceIds?.Contains(member, StringComparer.Ordinal) == true;
                asked.AddRange(Signals.Where(s => s.Scope != SignalScope.Cluster && (s.Scope != SignalScope.Reader || isReader))
                    .Select(s => (Signal: s, Member: (string?)member)));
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
                    Stat = asked[i].Signal.Stat,
                },
            });
        }

        var newest = new Dictionary<int, (DateTime At, double Value)>();
        var backfill = new Dictionary<int, SortedDictionary<DateTime, double>>();
        var recent = nowUtc - Window;
        var start = recent;

        if (isCluster)
        {
            var limit = nowUtc - BackfillLimit;
            var from = volumeStoredUntilUtc is { } until && until > limit ? until : limit;
            start = from < recent ? from : recent;
            /* CloudWatch counts periods from the start asked for. On a period boundary, two reads get the same periods, so a late
               volume point meets its place in the store (#13409). */
            start = OnPeriodBoundary(start);
        }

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
                        StartTime = start,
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

                        if (BackfilledMetrics.Contains(asked[index].Signal.Name))
                        {
                            if (!backfill.TryGetValue(index, out var series))
                            {
                                backfill[index] = series = [];
                            }

                            series[at] = value;
                            continue;
                        }

                        /* A widened window is for the backfilled metrics only: an older point of another signal is not its newest news. */
                        if (start < recent && at < recent)
                        {
                            continue;
                        }

                        if (asked[index].Signal.Scope == SignalScope.Reader && at + CompleteAfter > nowUtc)
                        {
                            continue;
                        }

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
                refused ? ex.Message : $"CloudWatch GetMetricData failed: {RdsControlPlaneUnavailableException.TextOf(ex)}", refused, s_requiredActions, ex);
        }

        return Enumerable.Range(0, asked.Count)
            .SelectMany(i => backfill.TryGetValue(i, out var series)
                ? series.Select(p => Point(i, p.Key, p.Value))
                : newest.TryGetValue(i, out var held) ? [Point(i, held.At, held.Value)] : [])
            .ToList();

        RdsMetricPoint Point(int i, DateTime at, double value) => new(
            asked[i].Signal.Name, asked[i].Signal.Unit, DateTime.SpecifyKind(at, DateTimeKind.Utc), value, asked[i].Member);
    }

    /// <summary>
    /// Where a SQL Server's read starts (#13242): one window before the newest stored point, because some metrics arrive later than others and
    /// the last read was 15 minutes ago or more (#13302). Never more than <see cref="BackfillLimit"/> back, which is also the first read's start.
    /// </summary>
    internal static DateTime SqlServerStart(IReadOnlyDictionary<(string SourceId, string MetricName), DateTime> stored, DateTime nowUtc)
    {
        var limit = nowUtc - BackfillLimit;
        var newest = stored.Where(s => SqlServerSignals.Any(signal => signal.Name == s.Key.MetricName)).Select(s => s.Value).DefaultIfEmpty(limit).Max();
        /* A clock that was set back leaves stored points after now, and CloudWatch takes no start after the end. */
        var start = (newest < nowUtc ? newest : nowUtc) - Window;

        return start > limit ? start : limit;
    }

    /// <summary>
    /// Every complete period of each <see cref="SqlServerSignals"/> metric in the window, oldest first (#13242). The caller skips what it
    /// stored, so a passed limit between two runs is not lost, nor one from a stop of up to <see cref="BackfillLimit"/> (<see cref="SqlServerStart"/>). The start is on a period boundary, which keeps
    /// the periods of two runs the same. A metric that the instance does not send returns nothing.
    /// </summary>
    public static async Task<IReadOnlyList<RdsMetricPoint>> ReadSqlServerAsync(
        IAmazonCloudWatch cloudWatch, string identifier, DateTime nowUtc, CancellationToken cancellationToken, DateTime? fromUtc = null)
    {
        ArgumentNullException.ThrowIfNull(cloudWatch);
        ArgumentException.ThrowIfNullOrEmpty(identifier);

        var queries = SqlServerSignals.Select((signal, i) => new MetricDataQuery
        {
            Id = "m" + i,
            Label = signal.Name,
            ReturnData = true,
            MetricStat = new MetricStat
            {
                Metric = new Metric
                {
                    Namespace = RdsNamespace,
                    MetricName = signal.Name,
                    Dimensions = [new Dimension { Name = "DBInstanceIdentifier", Value = identifier }],
                },
                Period = PeriodSeconds,
                Stat = signal.Stat,
            },
        }).ToList();

        var start = fromUtc ?? nowUtc - Window;
        start = OnPeriodBoundary(start);
        var points = new List<RdsMetricPoint>();

        try
        {
            string? token = null;

            do
            {
                var response = await cloudWatch.GetMetricDataAsync(
                    new GetMetricDataRequest
                    {
                        StartTime = start,
                        EndTime = nowUtc,
                        MetricDataQueries = queries,
                        ScanBy = ScanBy.TimestampAscending,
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

                    var signal = SqlServerSignals[index];

                    foreach (var (at, value) in (result.Timestamps ?? []).Zip(result.Values ?? []))
                    {
                        var time = at.Kind == DateTimeKind.Local ? at.ToUniversalTime() : DateTime.SpecifyKind(at, DateTimeKind.Utc);

                        if (time + SqlServerCompleteAfter <= nowUtc)
                        {
                            /* CloudWatch gives a latency in seconds, and SSD latencies are fractions of a millisecond. */
                            points.Add(new RdsMetricPoint(signal.Name, signal.Unit, time, signal.Unit == "milliseconds" ? value * 1000 : value));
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
                refused ? ex.Message : RdsControlPlaneUnavailableException.FailureMessage("CloudWatch GetMetricData", ex), refused, s_requiredActions, ex);
        }

        return points.OrderBy(p => p.TimestampUtc).ToList();
    }

    private static DateTime OnPeriodBoundary(DateTime at) => at.AddTicks(-(at.Ticks % TimeSpan.FromSeconds(PeriodSeconds).Ticks));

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
