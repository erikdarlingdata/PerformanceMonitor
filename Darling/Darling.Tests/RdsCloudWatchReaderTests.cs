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
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Amazon.CloudWatch;
using Amazon.CloudWatch.Model;
using Amazon.Runtime;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12056: the CloudWatch instance signals read, against a fake client. No AWS account is touched. The newest datapoint of each
/// metric is what comes back whatever order the points arrive in, a metric with no data has no entry, and a role without
/// <c>cloudwatch:GetMetricData</c> comes out as a named setup step while another fault does not.
/// </summary>
public class RdsCloudWatchReaderTests
{
    private static readonly DateTime Now = new(2026, 12, 18, 12, 0, 0, DateTimeKind.Utc);

    /// <summary>A CloudWatch client that answers each requested metric from a table and records what it was asked.</summary>
    internal sealed class FakeCloudWatch : AmazonCloudWatchClient
    {
        public FakeCloudWatch() : base(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1) { }

        /// <summary>Datapoints by metric name, in the order CloudWatch is made to return them.</summary>
        public Dictionary<string, List<(DateTime At, double Value)>> Series { get; } = new(StringComparer.Ordinal);

        public Exception? Throw { get; set; }

        /// <summary>True to answer only with the points inside the asked window, as CloudWatch does.</summary>
        public bool KeepsToTheWindow { get; set; }

        public List<GetMetricDataRequest> Requests { get; } = [];

        public override Task<GetMetricDataResponse> GetMetricDataAsync(GetMetricDataRequest request, CancellationToken cancellationToken = default)
        {
            Requests.Add(request);

            if (Throw is not null)
            {
                throw Throw;
            }

            var results = new List<MetricDataResult>();

            foreach (var query in request.MetricDataQueries)
            {
                if (!Series.TryGetValue(query.MetricStat.Metric.MetricName, out var points))
                {
                    results.Add(new MetricDataResult { Id = query.Id, Label = query.Label });
                    continue;
                }

                if (KeepsToTheWindow)
                {
                    points = points.Where(p => p.At >= request.StartTime && p.At < request.EndTime).ToList();
                }

                results.Add(new MetricDataResult
                {
                    Id = query.Id,
                    Label = query.Label,
                    Timestamps = points.Select(p => p.At).ToList(),
                    Values = points.Select(p => p.Value).ToList(),
                });
            }

            return Task.FromResult(new GetMetricDataResponse { MetricDataResults = results });
        }
    }

    [Fact]
    public async Task TheNewestDatapointOfEachMetric_IsReturned_WhateverOrderTheyArriveIn_AndAMetricWithNoDataHasNoEntry()
    {
        var fake = new FakeCloudWatch();
        fake.Series["FreeLocalStorage"] = [(Now.AddMinutes(-10), 500), (Now.AddMinutes(-5), 300), (Now.AddMinutes(-15), 700)];
        fake.Series["ReplicaLag"] = [(Now.AddMinutes(-3), 2.5)];

        var points = await RdsCloudWatchReader.ReadNewestAsync(fake, isCluster: false, "solo", Now, CancellationToken.None);

        Assert.Equal(["FreeLocalStorage", "ReplicaLag"], points.Select(p => p.MetricName).ToArray());

        var storage = points.Single(p => p.MetricName == "FreeLocalStorage");
        Assert.Equal(300, storage.Value);
        Assert.Equal(Now.AddMinutes(-5), storage.TimestampUtc);
        Assert.Equal(DateTimeKind.Utc, storage.TimestampUtc.Kind);
        Assert.Equal("bytes", storage.Unit);
        Assert.Equal("seconds", points.Single(p => p.MetricName == "ReplicaLag").Unit);
    }

    [Fact]
    public async Task AnInstanceIsAskedByItsIdentifier_AndAClusterWriterByItsClusterWithTheWriterRole()
    {
        var instance = new FakeCloudWatch();
        await RdsCloudWatchReader.ReadNewestAsync(instance, isCluster: false, "solo", Now, CancellationToken.None);

        var instanceQueries = instance.Requests.Single().MetricDataQueries;
        Assert.All(instanceQueries, q => Assert.Equal(["DBInstanceIdentifier=solo"], Dimensions(q)));
        Assert.DoesNotContain(instanceQueries, q => q.MetricStat.Metric.MetricName.StartsWith("Volume", StringComparison.Ordinal));
        Assert.Equal(Now - RdsCloudWatchReader.Window, instance.Requests.Single().StartTime);

        var cluster = new FakeCloudWatch();
        await RdsCloudWatchReader.ReadNewestAsync(cluster, isCluster: true, "pg-cluster", Now, CancellationToken.None);

        var clusterQueries = cluster.Requests.Single().MetricDataQueries;
        Assert.Equal(["DBClusterIdentifier=pg-cluster", "Role=WRITER"], Dimensions(Query(clusterQueries, "FreeLocalStorage")));
        Assert.Equal(["DBClusterIdentifier=pg-cluster"], Dimensions(Query(clusterQueries, "VolumeReadIOPs")));
        Assert.Equal(["DBClusterIdentifier=pg-cluster"], Dimensions(Query(clusterQueries, "VolumeWriteIOPs")));
    }

    [Fact]
    public async Task AClusterReplicaLag_IsTheClusterMaximum_NotTheWriterRoleSeriesAndAnInstanceKeepsItsOwnLag()
    {
        /* AuroraReplicaLag is published by replicas only, so asked with Role=WRITER it never returns a point (#12056). */
        var cluster = new FakeCloudWatch();
        cluster.Series["AuroraReplicaLagMaximum"] = [(Now.AddMinutes(-4), 12.0)];
        var points = await RdsCloudWatchReader.ReadNewestAsync(cluster, isCluster: true, "pg-cluster", Now, CancellationToken.None);

        var queries = cluster.Requests.Single().MetricDataQueries;
        Assert.DoesNotContain(queries, q => q.MetricStat.Metric.MetricName == "AuroraReplicaLag");
        Assert.Equal(["DBClusterIdentifier=pg-cluster"], Dimensions(Query(queries, "AuroraReplicaLagMaximum")));
        Assert.Equal(["AuroraReplicaLagMaximum"], points.Select(p => p.MetricName).ToArray());
        Assert.Equal("milliseconds", points.Single().Unit);

        var instance = new FakeCloudWatch();
        await RdsCloudWatchReader.ReadNewestAsync(instance, isCluster: false, "reader-1", Now, CancellationToken.None);

        var instanceQueries = instance.Requests.Single().MetricDataQueries;
        Assert.Equal(["DBInstanceIdentifier=reader-1"], Dimensions(Query(instanceQueries, "AuroraReplicaLag")));
        Assert.DoesNotContain(instanceQueries, q => q.MetricStat.Metric.MetricName == "AuroraReplicaLagMaximum");
    }

    [Fact]
    public async Task ARoleWithoutGetMetricData_IsAnAuthorizationFailureNamingTheAction_AndAThrottleIsNot()
    {
        var denied = new FakeCloudWatch
        {
            Throw = new AmazonServiceException(
                "User is not authorized to perform: cloudwatch:GetMetricData", (Exception?)null, ErrorType.Sender, "AccessDenied", "req-1",
                HttpStatusCode.Forbidden),
        };

        var refusal = await Assert.ThrowsAsync<RdsControlPlaneUnavailableException>(
            () => RdsCloudWatchReader.ReadNewestAsync(denied, false, "solo", Now, CancellationToken.None));

        Assert.True(refusal.IsAuthorizationFailure);
        Assert.Equal(["cloudwatch:GetMetricData"], refusal.RequiredActions.ToArray());
        Assert.Contains("cloudwatch:GetMetricData", RdsControlPlaneUnavailableException.RemedyFor(refusal.Message, refusal.RequiredActions), StringComparison.Ordinal);

        var throttled = new FakeCloudWatch
        {
            Throw = new AmazonServiceException("Rate exceeded", (Exception?)null, ErrorType.Sender, "Throttling", "req-2", HttpStatusCode.BadRequest),
        };

        var fault = await Assert.ThrowsAsync<RdsControlPlaneUnavailableException>(
            () => RdsCloudWatchReader.ReadNewestAsync(throttled, false, "solo", Now, CancellationToken.None));

        Assert.False(fault.IsAuthorizationFailure);
        Assert.Contains("Rate exceeded", fault.Message, StringComparison.Ordinal);
    }

    /// <summary>Answers a metric only for the instance whose DBInstanceIdentifier dimension it was asked with, so a member's series is its own.</summary>
    private sealed class PerInstanceCloudWatch : AmazonCloudWatchClient
    {
        public PerInstanceCloudWatch() : base(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1) { }

        public Dictionary<(string Instance, string Metric), double> Values { get; } = [];

        public int Calls { get; private set; }

        public override Task<GetMetricDataResponse> GetMetricDataAsync(GetMetricDataRequest request, CancellationToken cancellationToken = default)
        {
            Calls++;

            return Task.FromResult(new GetMetricDataResponse
            {
                MetricDataResults = request.MetricDataQueries.Select(q =>
                {
                    var instance = q.MetricStat.Metric.Dimensions.FirstOrDefault(d => d.Name == "DBInstanceIdentifier")?.Value ?? string.Empty;
                    var found = Values.TryGetValue((instance, q.MetricStat.Metric.MetricName), out var value);

                    return new MetricDataResult
                    {
                        Id = q.Id,
                        Timestamps = found ? [Now.AddMinutes(-2)] : [],
                        Values = found ? [value] : [],
                    };
                }).ToList(),
            });
        }
    }

    [Fact]
    public async Task AClusterReadsEachMembersOwnSignals_InTheSameCall_SoOneHotReaderIsNotAveragedAway()
    {
        /* #12119: the writer-role series says nothing of one reader. A member is asked by its own instance identifier, in the one request. */
        var cloudWatch = new PerInstanceCloudWatch();
        cloudWatch.Values[("", "FreeLocalStorage")] = 900;
        cloudWatch.Values[("reader-1", "FreeLocalStorage")] = 50;
        cloudWatch.Values[("reader-2", "FreeLocalStorage")] = 800;
        cloudWatch.Values[("reader-1", "AuroraReplicaLag")] = 4000;

        var points = await RdsCloudWatchReader.ReadNewestAsync(
            cloudWatch, isCluster: true, "pg-cluster", Now, CancellationToken.None, ["writer-1", "reader-1", "reader-2"]);

        Assert.Equal(1, cloudWatch.Calls);
        Assert.Equal(900, points.Single(p => p.MemberId is null && p.MetricName == "FreeLocalStorage").Value);
        Assert.Equal(50, points.Single(p => p.MemberId == "reader-1" && p.MetricName == "FreeLocalStorage").Value);
        Assert.Equal(800, points.Single(p => p.MemberId == "reader-2" && p.MetricName == "FreeLocalStorage").Value);
        Assert.Equal(4000, points.Single(p => p.MemberId == "reader-1" && p.MetricName == "AuroraReplicaLag").Value);
        Assert.DoesNotContain(points, p => p.MemberId == "writer-1");
    }

    [Fact]
    public async Task AnInstanceEndpoint_IgnoresMembers_AndAsksOnlyItself()
    {
        var cloudWatch = new FakeCloudWatch();

        await RdsCloudWatchReader.ReadNewestAsync(cloudWatch, isCluster: false, "solo", Now, CancellationToken.None, ["other"]);

        Assert.All(cloudWatch.Requests.Single().MetricDataQueries, q => Assert.Equal(["DBInstanceIdentifier=solo"], Dimensions(q)));
    }

    [Fact]
    public async Task AReadersConnections_AreTheMaximumOfItsNewestCompletePeriod()
    {
        var cloudWatch = new FakeCloudWatch();
        cloudWatch.Series["DatabaseConnections"] = [(Now.AddMinutes(-2), 1), (Now.AddMinutes(-7), 40), (Now.AddMinutes(-12), 3)];

        var points = await RdsCloudWatchReader.ReadNewestAsync(
            cloudWatch, isCluster: true, "pg-cluster", Now, CancellationToken.None, ["reader-1"], ["reader-1"]);

        var point = Assert.Single(points);
        Assert.Equal((Now.AddMinutes(-7), 40.0), (point.TimestampUtc, point.Value));
        Assert.Equal("Maximum", Query(cloudWatch.Requests.Single().MetricDataQueries, "DatabaseConnections").MetricStat.Stat);
    }

    private static MetricDataQuery Query(IEnumerable<MetricDataQuery> queries, string metric) =>
        queries.Single(q => q.MetricStat.Metric.MetricName == metric);

    private static string[] Dimensions(MetricDataQuery query) =>
        query.MetricStat.Metric.Dimensions.Select(d => d.Name + "=" + d.Value).ToArray();
}
