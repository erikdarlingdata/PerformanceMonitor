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

    /* #12090: AWS sends some events with no category, and the message then gives the kind. A category that names no kind keeps other.
       AWS writes shutdown as one word, with and without the availability category. */
    [Theory]
    [InlineData("The parameter max_wal_senders was set to a value incompatible with replication. It has been adjusted from 5 to 10.", "", RdsEventKind.ParameterChange)]
    [InlineData("Finished applying modified parameter group", "", RdsEventKind.ParameterChange)]
    [InlineData("The parameter shared_buffers needs a reboot to apply", "", RdsEventKind.ParameterChange)]
    [InlineData("Completed failover to DB instance", "", RdsEventKind.Failover)]
    [InlineData("DB instance restarted", "", RdsEventKind.Restart)]
    [InlineData("DB instance shut down", "", RdsEventKind.Restart)]
    [InlineData("DB instance shutdown", "", RdsEventKind.Restart)]
    [InlineData("DB instance shutdown", "availability", RdsEventKind.Restart)]
    [InlineData("DB instance started", "", RdsEventKind.Other)]
    [InlineData("Backup finished", "", RdsEventKind.Other)]
    [InlineData("The parameter max_wal_senders was adjusted", "notification", RdsEventKind.Other)]
    [InlineData("DB instance restarted", "backup", RdsEventKind.Other)]
    /* #13242: the category is not enough, on either engine. */
    [InlineData("Storage for tempdb data files is almost full. Shrink the tempdb files, or reboot the DB instance to reset the file size.", "", RdsEventKind.LowStorage)]
    [InlineData("DB instance has reached the storage-full threshold, and the database has been shut down.", "availability", RdsEventKind.LowStorage)]
    [InlineData("The gp2 burst balance credits for the RDS database instance are low.", "notification", RdsEventKind.LowStorage)]
    [InlineData("Finished applying modification to allocated storage", "configuration change", RdsEventKind.Other)]
    [InlineData("Finished updating DB parameter group", "configuration change", RdsEventKind.ParameterChange)]
    [InlineData("Preparing to restart your DB instance. The restart will begin after in-progress operations complete.", "availability", RdsEventKind.Restart)]
    [InlineData("DB instance created", "creation", RdsEventKind.Other)]
    public void An_event_takes_its_kind_from_the_message_when_the_category_does_not_say(string message, string category, RdsEventKind expected)
    {
        string[] categories = category.Length == 0 ? [] : [category];

        Assert.Equal(expected, RdsEventsReader.Classify(categories, message));
    }

    [Fact]
    public async Task An_event_read_with_no_category_list_is_classified_from_its_message()
    {
        var fake = new FakeRds
        {
            Pages = [[new Event { Date = Now.AddMinutes(-5), Message = "The parameter max_wal_senders was adjusted from 5 to 10.", SourceIdentifier = "db-a", SourceType = SourceType.DbInstance }]],
        };

        var events = await RdsEventsReader.ReadAsync(fake, isCluster: false, "db-a", null, Now, CancellationToken.None);

        Assert.Equal(RdsEventKind.ParameterChange, Assert.Single(events).Kind);
        Assert.Equal(string.Empty, events[0].Categories);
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
    public async Task A_service_down_for_three_days_asks_for_all_three_not_only_the_last_day()
    {
        var watermark = Now.AddDays(-3);
        var fake = new FakeRds { Pages = [[Ev(Now.AddDays(-2), "restarted two days ago", "availability")]] };

        var events = await RdsEventsReader.ReadAsync(fake, false, "db-a", watermark, Now, CancellationToken.None);

        /* The old start was the later of now - 1 day and the watermark, which dropped the two older days AWS still keeps (#12056). */
        Assert.Equal(watermark - RdsEventsReader.Overlap, (DateTime)fake.Requests[0].StartTime!);
        Assert.Equal(["restarted two days ago"], events.Select(e => e.Message).ToArray());
    }

    [Fact]
    public void The_first_read_asks_one_day_and_an_old_watermark_is_floored_inside_the_fourteen_day_retention()
    {
        Assert.Equal(Now - RdsEventsReader.MaxLookback, RdsEventsReader.StartFor(null, Now));

        var floor = Now - (RdsEventsReader.Retention - RdsEventsReader.RetentionMargin);
        Assert.Equal(floor, RdsEventsReader.StartFor(Now.AddDays(-20), Now));
        Assert.True(RdsEventsReader.StartFor(Now.AddDays(-20), Now) > Now - RdsEventsReader.Retention);
    }

    [Fact]
    public async Task An_event_at_or_before_the_watermark_is_returned_for_the_caller_to_compare_with_what_is_stored()
    {
        var watermark = Now.AddMinutes(-10);
        var fake = new FakeRds
        {
            Pages = [[Ev(watermark.AddMinutes(-20), "published late", "failover"), Ev(watermark, "same millisecond", "failover"), Ev(watermark, "same millisecond, other message", "failover")]],
        };

        var events = await RdsEventsReader.ReadAsync(fake, false, "db-a", watermark, Now, CancellationToken.None);

        Assert.Equal(3, events.Count);
    }

    [Fact]
    public async Task A_cluster_read_also_asks_each_member_instance_and_keeps_the_real_source_of_each_event()
    {
        var fake = new FakeRds
        {
            BySource =
            {
                ["cluster-a"] = [EvFrom("cluster-a", SourceType.DbCluster, Now.AddMinutes(-9), "Failover completed", "failover")],
                ["member-1"] = [EvFrom("member-1", SourceType.DbInstance, Now.AddMinutes(-8), "DB instance restarted", "availability")],
                ["member-2"] = [EvFrom("member-2", SourceType.DbInstance, Now.AddMinutes(-7), "Free storage is low", "low storage")],
            },
        };

        var events = await RdsEventsReader.ReadAsync(fake, true, "cluster-a", null, Now, CancellationToken.None, ["member-1", "member-2"]);

        Assert.Equal(
            ["db-cluster:cluster-a", "db-instance:member-1", "db-instance:member-2"],
            fake.Requests.Select(r => r.SourceType.Value + ":" + r.SourceIdentifier).ToArray());
        Assert.Equal(
            ["db-cluster:cluster-a:Failover", "db-instance:member-1:Restart", "db-instance:member-2:LowStorage"],
            events.Select(e => e.SourceType + ":" + e.SourceId + ":" + e.Kind).ToArray());
    }

    [Fact]
    public void A_failed_call_names_its_error_class_and_the_class_reads_back_without_the_aws_text()
    {
        var throttle = new AmazonServiceException("Rate exceeded for account 111111111111", (Exception?)null, ErrorType.Sender, "Throttling", "req", HttpStatusCode.BadRequest);

        var stored = RdsControlPlaneUnavailableException.FailureMessage("RDS DescribeEvents", throttle);

        Assert.Equal("Throttling", RdsControlPlaneUnavailableException.ClassFromMessage(stored));
        Assert.Null(RdsControlPlaneUnavailableException.ClassFromMessage("Rate exceeded"));
    }

    [Fact]
    public void An_error_run_stored_before_classes_were_recorded_reads_as_that_not_as_unclassified()
    {
        /* #12119: the stored text of a run written before the bracketed class. Its class was never recorded, and it was a failed AWS call. */
        Assert.Equal(
            RdsControlPlaneUnavailableException.RecordedBeforeClassesClass,
            RdsControlPlaneUnavailableException.ClassOfStoredMessage("RDS DescribeEvents failed: Rate exceeded for account"));

        var throttle = new AmazonServiceException("Rate exceeded", (Exception?)null, ErrorType.Sender, "Throttling", "req", HttpStatusCode.BadRequest);
        Assert.Equal("Throttling", RdsControlPlaneUnavailableException.ClassOfStoredMessage(RdsControlPlaneUnavailableException.FailureMessage("RDS DescribeEvents", throttle)));
        Assert.Equal(RdsControlPlaneUnavailableException.UnclassifiedClass, RdsControlPlaneUnavailableException.ClassOfStoredMessage("boom"));
        Assert.Equal(RdsControlPlaneUnavailableException.UnclassifiedClass, RdsControlPlaneUnavailableException.ClassOfStoredMessage(null));
    }

    [Fact]
    public async Task A_late_event_stamped_hours_before_the_newest_stored_one_is_still_asked_for()
    {
        /* #12119: at a one hour overlap this event, five hours behind the newest stored one, was never asked for. */
        var watermark = Now.AddHours(-2);
        var fake = new FakeRds { Pages = [[Ev(Now.AddHours(-7), "late backup finished", "backup")]] };

        var events = await RdsEventsReader.ReadAsync(fake, false, "db-a", watermark, Now, CancellationToken.None);

        Assert.True((DateTime)fake.Requests[0].StartTime! <= Now.AddHours(-7));
        Assert.Equal(["late backup finished"], events.Select(e => e.Message).ToArray());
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

        /* The page shows the first sentence: who lacks what, and not AWS's own text. */
        foreach (var hasRole in new[] { false, true })
        {
            var first = RdsControlPlaneUnavailableException.RemedyFor(ex.Message, ex.RequiredActions, hasRole).Split(". ")[0];
            Assert.StartsWith(RdsControlPlaneUnavailableException.RefusedIdentity(hasRole), first, StringComparison.Ordinal);
            Assert.Contains("rds:DescribeEvents", first, StringComparison.Ordinal);
            Assert.DoesNotContain(ex.Message, first, StringComparison.Ordinal);
        }

        Assert.NotEqual(RdsControlPlaneUnavailableException.RefusedIdentity(false), RdsControlPlaneUnavailableException.RefusedIdentity(true));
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
        Assert.Equal("Throttling", RdsControlPlaneUnavailableException.ClassFromMessage(ex.Message));
    }

    private static Event EvFrom(string source, SourceType type, DateTime at, string message, string category) => new()
    {
        Date = at,
        Message = message,
        EventCategories = [category],
        SourceIdentifier = source,
        SourceType = type,
    };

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

        /// <summary>When filled, each request is answered from its source identifier alone, with no paging.</summary>
        public Dictionary<string, List<Event>> BySource { get; } = new(StringComparer.Ordinal);

        public List<DescribeEventsRequest> Requests { get; } = [];

        public override Task<DescribeEventsResponse> DescribeEventsAsync(
            DescribeEventsRequest request, CancellationToken cancellationToken = default)
        {
            Requests.Add(request);

            if (Throw is not null)
            {
                throw Throw;
            }

            if (BySource.Count > 0)
            {
                return Task.FromResult(new DescribeEventsResponse { Events = BySource.GetValueOrDefault(request.SourceIdentifier) ?? [] });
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
