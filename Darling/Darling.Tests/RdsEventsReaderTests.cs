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
using Amazon.RDS;
using Amazon.RDS.Model;
using Amazon.Runtime;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12056: the control-plane events read, against a fake client. No AWS account is touched. The refusal tests are the
/// point of the precondition: a role without <c>rds:DescribeEvents</c> must come out as a named setup step with the exact
/// action, and a different fault must not be read as one.
/// </summary>
public class RdsEventsReaderTests
{
    private static readonly DateTime Now = new(2026, 12, 18, 12, 0, 0, DateTimeKind.Utc);

    [Fact]
    public async Task Events_are_classified_oldest_first_and_a_repeated_event_is_kept_once()
    {
        var fake = new FakeRds
        {
            Pages =
            [
                [
                    Ev(Now.AddMinutes(-5), "Multi-AZ instance failover completed", "failover"),
                    Ev(Now.AddMinutes(-30), "DB instance restarted", "availability"),
                    Ev(Now.AddMinutes(-30), "DB instance restarted", "availability"),
                    Ev(Now.AddMinutes(-20), "Finished applying modified parameter group", "configuration change"),
                    Ev(Now.AddMinutes(-10), "Pending maintenance applied", "maintenance"),
                    Ev(Now.AddMinutes(-2), "Free storage is low", "low storage"),
                    Ev(Now.AddMinutes(-1), "Backup finished", "backup"),
                ],
            ],
        };

        var events = await RdsEventsReader.ReadAsync(fake, isCluster: false, "db-a", null, Now, CancellationToken.None);

        Assert.Equal(
            [RdsEventKind.Restart, RdsEventKind.ParameterChange, RdsEventKind.Maintenance, RdsEventKind.Failover, RdsEventKind.LowStorage, RdsEventKind.Other],
            events.Select(e => e.Kind).ToArray());
        Assert.Equal(events.OrderBy(e => e.EventTimeUtc).ToList(), events);
        Assert.All(events, e => Assert.Equal(DateTimeKind.Utc, e.EventTimeUtc.Kind));
        Assert.Equal("db-instance", fake.Requests[0].SourceType?.Value);
    }

    [Fact]
    public async Task A_cluster_is_asked_by_cluster_source_type_and_every_page_is_followed()
    {
        var fake = new FakeRds
        {
            Pages =
            [
                [Ev(Now.AddMinutes(-3), "Failover started", "failover")],
                [Ev(Now.AddMinutes(-2), "Failover completed", "failover")],
            ],
        };

        var events = await RdsEventsReader.ReadAsync(fake, isCluster: true, "cluster-a", null, Now, CancellationToken.None);

        Assert.Equal(2, events.Count);
        Assert.Equal(2, fake.Requests.Count);
        Assert.Equal("db-cluster", fake.Requests[0].SourceType?.Value);
        Assert.Null(fake.Requests[0].Marker);
        Assert.Equal("page-1", fake.Requests[1].Marker);
    }

    [Fact]
    public async Task The_window_starts_at_the_watermark_and_never_before_the_lookback_and_older_events_are_dropped()
    {
        var watermark = Now.AddMinutes(-10);
        var fake = new FakeRds
        {
            Pages = [[Ev(watermark, "already stored", "failover"), Ev(Now.AddMinutes(-4), "new", "failover")]],
        };

        var events = await RdsEventsReader.ReadAsync(fake, false, "db-a", watermark, Now, CancellationToken.None);

        Assert.Equal(["new"], events.Select(e => e.Message).ToArray());
        Assert.Equal(watermark, (DateTime)fake.Requests[0].StartTime!);

        var first = new FakeRds { Pages = [[]] };
        await RdsEventsReader.ReadAsync(first, false, "db-a", Now.AddDays(-9), Now, CancellationToken.None);
        Assert.Equal(Now - RdsEventsReader.MaxLookback, (DateTime)first.Requests[0].StartTime!);
    }

    [Fact]
    public async Task A_refused_call_is_a_precondition_naming_the_exact_action()
    {
        var fake = new FakeRds
        {
            Throw = new AmazonServiceException(
                "User is not authorized to perform: rds:DescribeEvents", (Exception?)null, ErrorType.Sender, "AccessDenied", "req-1",
                HttpStatusCode.Forbidden),
        };

        var ex = await Assert.ThrowsAsync<RdsControlPlaneUnavailableException>(
            () => RdsEventsReader.ReadAsync(fake, false, "db-a", null, Now, CancellationToken.None));

        Assert.True(ex.IsAuthorizationFailure);
        Assert.Equal(["rds:DescribeEvents"], ex.RequiredActions.ToArray());

        var sentence = RdsControlPlaneUnavailableException.RemedyFor(ex.Message, ex.RequiredActions);
        Assert.Contains("rds:DescribeEvents", sentence);
        Assert.Contains("NOT 'no events happened'", sentence);
    }

    [Fact]
    public async Task A_throttle_is_not_read_as_a_missing_grant()
    {
        var fake = new FakeRds
        {
            Throw = new AmazonServiceException(
                "Rate exceeded", (Exception?)null, ErrorType.Sender, "Throttling", "req-2", HttpStatusCode.BadRequest),
        };

        var ex = await Assert.ThrowsAsync<RdsControlPlaneUnavailableException>(
            () => RdsEventsReader.ReadAsync(fake, false, "db-a", null, Now, CancellationToken.None));

        Assert.False(ex.IsAuthorizationFailure);
        Assert.Contains("Rate exceeded", ex.Message);
    }

    private static Event Ev(DateTime at, string message, params string[] categories) => new()
    {
        Date = at,
        Message = message,
        EventCategories = categories.ToList(),
        SourceIdentifier = "db-a",
        SourceType = SourceType.DbInstance,
    };

    private sealed class FakeRds : AmazonRDSClient
    {
        public FakeRds() : base(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1) { }

        public List<List<Event>> Pages { get; init; } = [];

        public Exception? Throw { get; init; }

        public List<DescribeEventsRequest> Requests { get; } = [];

        public override Task<DescribeEventsResponse> DescribeEventsAsync(
            DescribeEventsRequest request, CancellationToken cancellationToken = default)
        {
            Requests.Add(request);

            if (Throw is not null)
            {
                throw Throw;
            }

            var index = Requests.Count - 1;

            return Task.FromResult(new DescribeEventsResponse
            {
                Events = index < Pages.Count ? Pages[index] : [],
                Marker = index + 1 < Pages.Count ? $"page-{index + 1}" : null,
            });
        }
    }
}
