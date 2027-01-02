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
using System.Net.Http;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Amazon.RDS;
using Amazon.RDS.Model;
using Amazon.Runtime;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13242: a SQL Server on Amazon RDS through the worker's own dispatch, over scripted AWS clients (no AWS) and a live store.</summary>
// #1776 own-store: each test mints its store through ScratchPostgres.
public sealed class SqlServerRdsCloudLiveTests
{
    private const int ServerId = 913242;
    private const string ServerName = "sql-on-rds";
    private const string Host = "solo.abc123.us-east-1.rds.amazonaws.com";
    private const string Role = "arn:aws:iam::123456789012:role/monitor";
    private static readonly DateTime s_noon = new(2026, 12, 25, 12, 0, 0, DateTimeKind.Utc);
    private const string PointsSql =
        "SELECT metric_name || ' ' || to_char(metric_time, 'HH24:MI') || ' ' || metric_value FROM collect.instance_cloud_metrics WHERE metric_name LIKE '%IOPS' AND metric_name <> 'BaselineIOPS'";
    private static readonly string[] s_collectors = ["instance_cloud_events", "instance_cloud_metrics", "instance_cloud_state"];

    [Fact]
    public Task TheThreeCollectors_FillTheSqlServerTables_AndNoPostgresTable() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        var period = DateTime.UtcNow.AddMinutes(-20);
        period = DateTime.SpecifyKind(period.AddTicks(-(period.Ticks % TimeSpan.FromMinutes(5).Ticks)), DateTimeKind.Utc);
        aws.CloudWatch.Series["ReadLatency"] = [(period, 0.0005), (period.AddMinutes(5), 0.002)];
        aws.CloudWatch.Series["EBSIOBalance%"] = [(period, 87)];
        aws.CloudWatch.Series["DataVolumeIOPSExceededCheck"] = [(period, 1)];
        var run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask));

        foreach (var collector in s_collectors.Concat(s_collectors))
        {
            await run(collector, Host, null, ct);
            Assert.Equal("SUCCESS", (await LastRunAsync(connection, collector, ct)).Status);
        }

        Assert.Equal(["low_storage|solo", "restart|solo"], await RowsAsync(connection, "SELECT event_kind || '|' || source_id FROM collect.instance_cloud_events ORDER BY 1", ct));
        Assert.Equal(
            ["AllocatedStorage=26843545600 bytes", "BaselineIOPS=100 count", "DataVolumeIOPSExceededCheck=1 count", "EBSIOBalance%=87 percent", "ReadLatency=0.5 milliseconds", "ReadLatency=2 milliseconds"],
            await RowsAsync(connection, "SELECT metric_name || '=' || metric_value || ' ' || unit FROM collect.instance_cloud_metrics ORDER BY 1", ct));
        Assert.Equal(
            ["maintenance|solo|system-update", "member|solo|db.t3.small|gp2|available|Single-AZ|in-sync"],
            await RowsAsync(connection, "SELECT DISTINCT concat_ws('|', row_kind, item_id, action, instance_class, storage_type, state, availability, parameter_group_status) FROM collect.instance_cloud_state ORDER BY 1", ct));
        Assert.Equal(["0"], await RowsAsync(connection,
            "SELECT ((SELECT count(*) FROM collect.pg_instance_events) + (SELECT count(*) FROM collect.pg_instance_metrics) + (SELECT count(*) FROM collect.pg_instance_cluster))::text", ct));

        /* The four checks are 0 or 1 a minute, so an average would hide a passed limit. */
        Assert.All(
            aws.CloudWatch.Requests.SelectMany(r => r.MetricDataQueries).Where(q => q.MetricStat.Metric.MetricName.EndsWith("Check", StringComparison.Ordinal)),
            q => Assert.Equal("Maximum", q.MetricStat.Stat));

        var answer = await ToolAsync(store, ct);
        Assert.Equal("AWS", answer.GetProperty("provider").GetString());
        Assert.Equal(2, answer.GetProperty("events").GetArrayLength());
    });

    [Fact]
    public Task WithNoRoleAndNoCredentials_EveryRunSaysWhatToSet_AfterOneSearch() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        var searches = 0;
        var now = new DateTime(2026, 12, 25, 12, 0, 0, DateTimeKind.Utc);
        var run = Runs(store, aws, new AwsHostCredentials(
            _ => { searches++; return Task.FromException(new AmazonClientException("no credentials")); }, () => now));

        foreach (var collector in s_collectors)
        {
            await run(collector, Host, null, ct);
            Assert.Equal(("SUCCESS", SqlServerRdsRun.NoCredentialsNote), await LastRunAsync(connection, collector, ct));
        }

        Assert.Equal(1, searches);
        Assert.Equal(0, aws.Rds.Calls);

        var answer = await ToolAsync(store, ct);
        Assert.Equal("precondition", answer.GetProperty("events_status").GetString());
        Assert.All(["events_note", "signals_note", "cluster_note", "pending_note"],
            note => Assert.Contains("No AWS credentials were found", answer.GetProperty(note).GetString(), StringComparison.Ordinal));

        now += AwsHostCredentials.NoneLifetime;
        await run(s_collectors[0], Host, null, ct);
        Assert.Equal(2, searches);

        await run(s_collectors[0], "sql.example.test", null, ct);
        var (status, message) = await LastRunAsync(connection, s_collectors[0], ct);
        Assert.Equal("SUCCESS", status);
        Assert.Contains("'sql.example.test', which is not an Amazon RDS endpoint name", message, StringComparison.Ordinal);
        Assert.True(CollectorHealthClassifier.DidNotLookReason(message) is not null);
    });

    [Fact]
    public Task ARefusedCredential_NamesNoGrant() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        aws.Rds.Fault = new AmazonServiceException(
            "signed with TOKEN-TEXT", (Exception?)null, ErrorType.Sender, "ExpiredToken", "req-1", HttpStatusCode.Forbidden);
        var run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask));

        foreach (var role in new string?[] { null, Role })
        {
            await run(s_collectors[0], Host, role, ct);
            var (status, message) = await LastRunAsync(connection, s_collectors[0], ct);
            Assert.Equal(role is null ? "SUCCESS" : "ERROR", status);
            Assert.Contains("ExpiredToken", message, StringComparison.Ordinal);
            Assert.DoesNotContain("rds:", message, StringComparison.Ordinal);
            Assert.DoesNotContain("TOKEN-TEXT", message, StringComparison.Ordinal);
        }
    });

    [Fact]
    public Task ARefusal_IsANoteWithoutARole_AndPermissionsWithOne() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        aws.Rds.Fault = new AmazonServiceException(
            "User is not authorized to perform: rds:DescribeEvents", (Exception?)null, ErrorType.Sender, "AccessDenied", "req-1", HttpStatusCode.Forbidden);
        var run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask));

        await run(s_collectors[0], Host, null, ct);
        var (status, message) = await LastRunAsync(connection, s_collectors[0], ct);
        Assert.Equal("SUCCESS", status);
        Assert.Contains(RdsEventsReader.DescribeEventsAction, message, StringComparison.Ordinal);
        Assert.Contains(CollectorHealthClassifier.DidNotLookNoteWords, message, StringComparison.Ordinal);

        await run(s_collectors[0], Host, Role, ct);
        (status, message) = await LastRunAsync(connection, s_collectors[0], ct);
        Assert.Equal(CollectorRuntimePrecondition.DegradedStatus, status);
        Assert.Contains(RdsEventsReader.DescribeEventsAction, message, StringComparison.Ordinal);
        Assert.StartsWith(RdsControlPlaneUnavailableException.RefusedIdentity(serverHasRole: true), message, StringComparison.Ordinal);
    });

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task AReadThatRunsOutOfTime_NeverCancelsThePass_AndWithARoleIsTriedLessOften(bool sdkCancels) => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        var credentials = new AwsHostCredentials(_ => Task.CompletedTask) { RunLimit = sdkCancels ? TimeSpan.FromMinutes(10) : TimeSpan.Zero };
        aws.Rds.Describe = token => sdkCancels ? throw new TaskCanceledException("the HTTP client's own limit") : Task.Delay(TimeSpan.FromSeconds(20), token);
        /* The 20 seconds only end a run that has no limit, so the test fails instead of hanging. */
        var state = new DarlingWorker.ServerLoopState { Config = new MonitoredServer { Name = ServerName, Host = Host } };
        var run = Runs(store, aws, credentials, state);

        await run(s_collectors[0], Host, null, ct);
        var (status, message) = await LastRunAsync(connection, s_collectors[0], ct);
        Assert.Equal("SUCCESS", status);
        Assert.True(CollectorHealthClassifier.IsDidNotLookNote(message));

        for (var i = 0; i <= RefusedCollectorBackoff.FreeRefusals; i++)
        {
            await run(s_collectors[0], Host, Role, ct);
            Assert.Equal("ERROR", (await LastRunAsync(connection, s_collectors[0], ct)).Status);
        }

        Assert.True(state.RefusedBackoff.IsBackedOff(s_collectors[0], DateTime.UtcNow, TimeSpan.FromMinutes(15)));
    });

    [Fact]
    public Task ARoleThatStsGivesNoAnswerFor_EndsInsideTheLimit_AndIsTriedLessOften_ButARefusalStaysASetupStep() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        var never = new TaskCompletionSource<AWSCredentials>();
        var credentials = new AwsHostCredentials(_ => Task.CompletedTask) { RunLimit = TimeSpan.Zero };
        var state = new DarlingWorker.ServerLoopState { Config = new MonitoredServer { Name = ServerName, Host = Host } };
        var run = Runs(store, aws, credentials, state, new AwsRoleCredentialCache(AwsRoleAllowlist.From([Role]), source: _ => never.Task));

        for (var i = 0; i <= RefusedCollectorBackoff.FreeRefusals; i++)
        {
            await run(s_collectors[0], Host, Role, ct);
            var (status, message) = await LastRunAsync(connection, s_collectors[0], ct);
            Assert.Equal("ERROR", status);
            Assert.Contains(Role, message, StringComparison.Ordinal);
        }

        Assert.True(state.RefusedBackoff.IsBackedOff(s_collectors[0], DateTime.UtcNow, TimeSpan.FromMinutes(15)));
        Assert.Equal(0, aws.Rds.Calls);

        var refusing = new FakeSts((_, _) => throw FakeSts.Error("AccessDenied", "denied"));
        run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask), roles: new AwsRoleCredentialCache(AwsRoleAllowlist.From([Role]), stsFactory: refusing.Factory, source: FakeSts.Source));
        await run(s_collectors[0], Host, Role, ct);
        Assert.Equal(CollectorRuntimePrecondition.DegradedStatus, (await LastRunAsync(connection, s_collectors[0], ct)).Status);
        never.SetException(new AmazonClientException("the test is over"));
    });

    [Fact]
    public async Task AStoreThatTakesTheTime_IsNotTakenForAnAwsWithoutAnAnswer()
    {
        var credentials = new AwsHostCredentials(_ => Task.CompletedTask) { RunLimit = TimeSpan.Zero };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = Host },
            ConnectionString = $"Data Source={Host}",
            Target = new CollectorTargetInfo { IsAwsRds = true },
            StorageName = ServerName,
            ServerId = ServerId,
        };

        var slow = await Assert.ThrowsAsync<RdsRunTimeoutException>(() => SqlServerRdsRun.RunAsync(
            server, credentials, new AwsRoleCredentialCache(), readsCloudWatch: true,
            async (_, store, ct) =>
            {
                await store.TimeAsync(() => Task.Delay(Timeout.Infinite, ct));
                return RdsIngestOutcome.Read(0);
            }, TestContext.Current.CancellationToken));

        Assert.True(slow.StoreWasSlow);
        Assert.Null(credentials.HeldFailure("us-east-1", readsCloudWatch: true));
    }

    [Fact]
    public async Task CredentialsThatWereFoundOnce_AreSearchedForAgainAfterMinutes()
    {
        var ct = TestContext.Current.CancellationToken;
        var now = new DateTime(2026, 12, 25, 12, 0, 0, DateTimeKind.Utc);
        var gone = false;
        var credentials = new AwsHostCredentials(_ => gone ? Task.FromException(new AmazonClientException("no answer")) : Task.CompletedTask, () => now);

        Assert.True(await credentials.ExistAsync("us-east-1", ct));
        credentials.Unreachable("us-east-1", false, "timeout");
        gone = true;
        Assert.False(await credentials.ExistAsync("us-east-1", ct));
        gone = false;
        Assert.False(await credentials.ExistAsync("us-east-1", ct));
        now += AwsHostCredentials.UnreachableLifetime;
        Assert.True(await credentials.ExistAsync("us-east-1", ct));
    }

    [Fact]
    public Task WithoutARole_AFailureAwsNeverAnswered_IsQuietAndHeldForTheRegion_AndAThrottleIsAnError() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        var searches = 0;
        var now = new DateTime(2026, 12, 25, 12, 0, 0, DateTimeKind.Utc);
        var run = Runs(store, aws, new AwsHostCredentials(_ => { searches++; return Task.CompletedTask; }, () => now));
        async Task<string> QuietAsync(string collector)
        {
            await run(collector, Host, null, ct);
            var (status, message) = await LastRunAsync(connection, collector, ct);
            Assert.Equal("SUCCESS", status);
            Assert.True(CollectorHealthClassifier.IsDidNotLookNote(message), message);
            return message;
        }

        /* CloudWatch alone has no route: the reads that ask RDS go on. */
        aws.CloudWatch.Throw = new HttpRequestException("no route");
        await QuietAsync("instance_cloud_metrics");
        await run("instance_cloud_state", Host, null, ct);
        Assert.False(CollectorHealthClassifier.IsDidNotLookNote((await LastRunAsync(connection, "instance_cloud_state", ct)).Message));

        /* The SDK's own exception for credentials that are gone has no status and no code. */
        aws.Rds.Fault = new AmazonServiceException("Unable to get IAM security credentials");
        var first = await QuietAsync("instance_cloud_events");
        var calls = aws.Rds.Calls;
        Assert.Equal(first, await QuietAsync("instance_cloud_state"));
        Assert.Equal(calls, aws.Rds.Calls);

        now += AwsHostCredentials.UnreachableLifetime;
        var before = searches;
        aws.Rds.Fault = new AmazonServiceException("Rate exceeded", (Exception?)null, ErrorType.Sender, "Throttling", "req-1", HttpStatusCode.BadRequest);
        await run("instance_cloud_events", Host, null, ct);
        Assert.Equal("ERROR", (await LastRunAsync(connection, "instance_cloud_events", ct)).Status);
        Assert.Equal(before + 1, searches);

        /* The metrics run is the first to find that RDS has no route: the other two do not ask it again. */
        aws = new FakeAws();
        aws.Rds.Describe = _ => throw new HttpRequestException("no route");
        run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask, () => now));
        await QuietAsync("instance_cloud_metrics");
        calls = aws.Rds.Calls;
        await QuietAsync("instance_cloud_events");
        Assert.Equal(calls, aws.Rds.Calls);
    });

    [Fact]
    public Task AWeekWithoutCredentials_IsNotAQuietWeek_AndTheFirstReadFindsWhatHappenedInIt() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        aws.Rds.Events.Clear();
        await DarlingMcpTestData.ExecAsync(connection, ct, """
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, duration_ms, rows_collected, error_message)
            SELECT n, $1, $2, 'instance_cloud_events', $3::timestamp - make_interval(hours => n), 'SUCCESS', 1, 0, $4
            FROM generate_series(1, 200) AS n
            """, ServerId, ServerName, DarlingMcpTestData.Naive(DateTime.UtcNow), SqlServerRdsRun.NoCredentialsNote);
        var run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask));

        await run("instance_cloud_state", Host, null, ct);
        var before = await ToolAsync(store, ct, hoursBack: 168);
        Assert.NotNull(before.GetProperty("events_status").GetString());
        await run("instance_cloud_events", Host, null, ct);
        var quiet = await ToolAsync(store, ct, hoursBack: 168);
        Assert.Equal(0, quiet.GetProperty("events").GetArrayLength());
        /* The first good read asked AWS for the whole week (#13314). */
        Assert.Null(quiet.GetProperty("events_status").GetString());
        Assert.Null(quiet.GetProperty("events_note").GetString());

        aws.Rds.Events.Add((DateTime.UtcNow.AddDays(-3), "Multi-AZ instance failover completed", "failover"));
        await run("instance_cloud_events", Host, null, ct);
        var found = await ToolAsync(store, ct, hoursBack: 168);
        Assert.Equal("failover", Assert.Single(found.GetProperty("events").EnumerateArray()).GetProperty("event_kind").GetString());

        /* A run that stored rows before it stopped looking counts as a watched one. */
        const string Good = "SELECT count(*)::text FROM collect.collection_log WHERE log_id = 100 AND " + CollectorWatchRules.GoodRunPredicateSql;
        Assert.Equal(["0"], await RowsAsync(connection, Good, ct));
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.collection_log SET rows_collected = 1 WHERE log_id = 100");
        Assert.Equal(["1"], await RowsAsync(connection, Good, ct));
    });

    [Theory]
    [InlineData(13, WatchKind.AllClear)]
    [InlineData(15, WatchKind.PartlyWatched)]
    public void AHoleBetweenEventReads_IsHarmlessOnlyWhileAwsKeepsTheEvents(int days, WatchKind expected)
    {
        var end = new DateTime(2026, 12, 25, 0, 0, 0, DateTimeKind.Utc);
        var start = end.AddDays(-30);
        var range = new WatchedRange(
            "instance_cloud_events", start, end, 15, CollectorWatchRules.CatchesUp("instance_cloud_events"),
            FirstOkUtc: start, LastOkUtc: end, OkRuns: 1000, HoleCount: 1, HoleFromUtc: start.AddDays(5), HoleToUtc: start.AddDays(5 + days),
            TypicalMinutes: 15, RowsStored: 0, MaxCatchup: CollectorWatchRules.MaxCatchup("instance_cloud_events", azureSqlDatabase: false));

        Assert.Equal(expected, range.Judge().Kind);
    }

    [Fact]
    public Task EventsAreShown_WithTheReasonTheReadingStopped_ButNotForAWindowBeforeIt() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        var run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask));
        await run("instance_cloud_events", Host, null, ct);
        await DarlingMcpTestData.AgeRowsAsync(connection, ct, "collect.collection_log", minutes: 2);
        Assert.Null((await ToolAsync(store, ct)).GetProperty("events_note").GetString());

        aws.Rds.Fault = new AmazonServiceException("denied", (Exception?)null, ErrorType.Sender, "AccessDenied", "req-1", HttpStatusCode.Forbidden);
        await run("instance_cloud_events", Host, null, ct);

        var stopped = await ToolAsync(store, ct);
        Assert.Equal(2, stopped.GetProperty("events").GetArrayLength());
        Assert.Contains(RdsEventsReader.DescribeEventsAction, stopped.GetProperty("events_note").GetString(), StringComparison.Ordinal);

        var earlier = await ToolAsync(store, ct, asOf: DateTime.UtcNow.AddMinutes(-1));
        Assert.Equal(2, earlier.GetProperty("events").GetArrayLength());
        Assert.Null(earlier.GetProperty("events_note").GetString());
    });

    [Fact]
    public Task EventsThatThePageLimitCut_AreNotedOnTheRun_AndNoReaderCallsItStopped() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        aws.Rds.Marker = "more";
        var run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask));

        for (var i = 0; i < 2; i++)
        {
            await run("instance_cloud_events", Host, null, ct);
            var (status, message) = await LastRunAsync(connection, "instance_cloud_events", ct);
            Assert.Equal("SUCCESS", status);
            Assert.Contains("solo", message, StringComparison.Ordinal);

            var answer = await ToolAsync(store, ct);
            Assert.Equal(2, answer.GetProperty("events").GetArrayLength());
            Assert.NotNull(answer.GetProperty("events_note").GetString());
            Assert.Null(answer.GetProperty("events_status").GetString());
        }

        Assert.Equal(["2"], await RowsAsync(connection, $"SELECT count(*)::text FROM collect.collection_log WHERE {CollectorWatchRules.GoodRunPredicateSql}", ct));
    });

    /// <summary>#13386: a read that left pages unread proves no quiet range, also for a range that ended just before it. A range that ends before
    /// a whole read stays quiet.</summary>
    [Fact]
    public Task AnEmptyRangeThatACutReadCovers_IsNotEmpty() => WithStoreAsync(async (connection, store, ct) =>
    {
        const string Events = "instance_cloud_events";
        for (var hour = 50; hour >= 1; hour--)
        {
            foreach (var collector in new[] { "wait_stats", Events })
            {
                await InsertRunAsync(connection, collector, hour, rows: 0, null, ct);
            }
        }

        var aws = new FakeAws();
        aws.Rds.Events.Clear();
        aws.Rds.Marker = "more";
        await Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask))(Events, Host, null, ct);

        var now = DateTime.UtcNow;
        async Task<bool> PartAsync(int minutesAgo) =>
            (await CollectorWatchReader.JudgeAsync(store, ServerId, null, Events, now.AddMinutes(-minutesAgo).AddHours(-24), now.AddMinutes(-minutesAgo), cancellationToken: ct)).ReadInPart;
        Assert.Equal((true, true, false), (await PartAsync(0), await PartAsync(30), await PartAsync(90)));

        var full = await ToolAsync(store, ct);
        Assert.Equal("unavailable", full.GetProperty("events_status").GetString());
        Assert.NotNull(full.GetProperty("events_note").GetString());
        Assert.Null((await ToolAsync(store, ct, asOf: now.AddMinutes(-90))).GetProperty("events_status").GetString());

        for (var hour = 50; hour >= 0; hour--)
        {
            await InsertRunAsync(connection, "instance_cloud_metrics", hour, rows: 0, null, ct);
            await InsertRunAsync(connection, "instance_cloud_state", hour, rows: 0, null, ct);
        }

        var brief = await ToolAsync(store, ct);
        Assert.Equal(("unavailable", "partly_read"), (brief.GetProperty("status").GetString(), brief.GetProperty("hints").GetProperty("window_state").GetString()));
        Assert.Equal("empty", (await ToolAsync(store, ct, asOf: now.AddMinutes(-90))).GetProperty("status").GetString());
    });

    /// <summary>#13326: the rule calls a day watched when its last good run is an hour old. The failure since then is named until a run has made up for it.</summary>
    [Fact]
    public Task AFailureAfterTheLastGoodRun_StaysBesideTheQuietAnswer_UntilARunReadsAgain() => WithStoreAsync(async (connection, store, ct) =>
    {
        const string Events = "instance_cloud_events";
        var throttle = new AmazonServiceException("Rate exceeded", (Exception?)null, ErrorType.Sender, "Throttling", "req-1", HttpStatusCode.BadRequest);
        for (var hour = 25; hour >= 0; hour--)
        {
            await InsertRunAsync(connection, "wait_stats", hour, rows: 1, null, ct);
            await (hour > 0
                ? InsertRunAsync(connection, Events, hour, rows: 0, null, ct)
                : InsertRunAsync(connection, Events, hour, rows: 0, RdsControlPlaneUnavailableException.FailureMessage("RDS DescribeEvents", throttle), ct, "ERROR"));
        }

        var full = await ToolAsync(store, ct);
        Assert.Null(full.GetProperty("events_status").GetString());
        Assert.Contains("Throttling", full.GetProperty("events_note").GetString(), StringComparison.Ordinal);
        Assert.Contains("Throttling", full.GetProperty("failed_run_note").GetString(), StringComparison.Ordinal);
        /* #13345: the page says a collector's name in words only where "collector" follows it. */
        Assert.Contains(Events + " collector", full.GetProperty("failed_run_note").GetString(), StringComparison.Ordinal);

        for (var hour = 25; hour >= 0; hour--)
        {
            await InsertRunAsync(connection, "instance_cloud_metrics", hour, rows: 0, null, ct);
            await InsertRunAsync(connection, "instance_cloud_state", hour, rows: 0, null, ct);
        }

        var brief = await ToolAsync(store, ct);
        Assert.Equal("empty", brief.GetProperty("status").GetString());
        Assert.Contains("Throttling", brief.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Contains("Throttling", brief.GetProperty("hints").GetProperty("failed_run_note").GetString(), StringComparison.Ordinal);

        await InsertRunAsync(connection, Events, hoursAgo: 0, rows: 0, null, ct);
        Assert.DoesNotContain("Throttling", (await ToolAsync(store, ct)).ToString(), StringComparison.Ordinal);
    });

    /// <summary>#13524: reads stopped 40 days ago and worked again 10 days ago, so AWS no longer had the events of the first 16 days of the stop.</summary>
    [Fact]
    public Task AStopLongerThanAwsKeepsEvents_IsNamedForARangeThatTouchesTheLostTime_AndForNoOther() => WithStoreAsync(async (connection, store, ct) =>
    {
        await SeedStopAsync(connection, ct);
        var (from, to) = (await LoggedAsync(connection, 40, TimeSpan.Zero, ct), await LoggedAsync(connection, 10, CollectorWatchRules.MaxCatchup(CloudEvents, azureSqlDatabase: false)!.Value, ct));

        var (overStart, overEnd, inside) = (await RangeAsync(store, 42, 37, ct), await RangeAsync(store, 27, 21, ct), await RangeAsync(store, 29, 28, ct));
        Assert.Single(overStart.GetProperty("events").EnumerateArray());
        Assert.Single(overEnd.GetProperty("events").EnumerateArray());
        Assert.All([overStart, overEnd, inside], answer =>
        {
            var note = answer.GetProperty(answer.TryGetProperty("events_note", out _) ? "events_note" : "message").GetString();
            Assert.Contains(from, note, StringComparison.Ordinal);
            Assert.Contains(to, note, StringComparison.Ordinal);
        });

        foreach (var outside in new[] { await RangeAsync(store, 42, 40.5, ct), await RangeAsync(store, 23, 21, ct) })
        {
            Assert.Single(outside.GetProperty("events").EnumerateArray());
            Assert.Null(outside.GetProperty("events_note").GetString());
        }

        /* The Viewer writes the times in its own zone. */
        var now = DateTime.UtcNow;
        var viewer = await CollectorWatchReader.PartReadNoteAsync(store, ServerId, CloudEvents, now.AddDays(-42), now.AddDays(-20), at => $"<{at:yyyy-MM-dd}>", cancellationToken: ct);
        Assert.Contains($"<{from[..10]}>", viewer, StringComparison.Ordinal);
        Assert.DoesNotContain("UTC", viewer, StringComparison.Ordinal);

        /* Each stop is now shorter than what AWS keeps, so the next run read all of it. */
        await InsertRunAsync(connection, CloudEvents, 30 * 24, rows: 0, null, ct);
        await InsertRunAsync(connection, CloudEvents, 20 * 24, rows: 0, null, ct);
        Assert.Null((await RangeAsync(store, 42, 37, ct)).GetProperty("events_note").GetString());
        Assert.Null((await RangeAsync(store, 27, 21, ct)).GetProperty("events_note").GetString());
    });

    /// <summary>#13524: the last clean run, 65 days ago, is purged from the log, so only the end of the lost time is known: with refused runs in the log,
    /// and with none, as a disabled server leaves it.</summary>
    [Fact]
    public Task AStopThatIsOlderThanTheRunLog_SaysThatEventsMayBeMissing_AndNamesNoStart() => WithStoreAsync(async (connection, store, ct) =>
    {
        await SeedEventsAsync(connection, ct, (65, 65), (30, 42));
        await SeedRunsAsync(connection, 59, 30, day => day == 30, ct);
        var to = await LoggedAsync(connection, 30, CollectorWatchRules.MaxCatchup(CloudEvents, azureSqlDatabase: false)!.Value, ct);

        foreach (var disabled in new[] { false, true })
        {
            if (disabled)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.collection_log WHERE server_id = $1 AND status <> 'SUCCESS'", ServerId);
            }

            var note = (await RangeAsync(store, 47, 41, ct)).GetProperty("events_note").GetString();
            Assert.Contains(to, note, StringComparison.Ordinal);
            Assert.Equal(2, note!.Split(" UTC").Length);
        }
    });

    /// <summary>#13524: one failed run at the edge of the purged log is no stop, because the next run read what it missed.</summary>
    [Fact]
    public Task AFailedRunAtTheEdgeOfTheRunLog_GivesNoNote() => WithStoreAsync(async (connection, store, ct) =>
    {
        await SeedEventsAsync(connection, ct, (77, 77));
        await SeedRunsAsync(connection, 59, 0, day => day != 59, ct);

        var answer = await RangeAsync(store, 80, 74, ct);
        Assert.Single(answer.GetProperty("events").EnumerateArray());
        Assert.Null(answer.GetProperty("events_note").GetString());
    });

    private const string CloudEvents = "instance_cloud_events";

    private static Task<JsonElement> RangeAsync(NpgsqlDataSource store, double fromDaysAgo, double toDaysAgo, CancellationToken ct) =>
        ToolAsync(store, ct, (int)((fromDaysAgo - toDaysAgo) * 24), DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddDays(-toDaysAgo)));

    /// <summary>The logged time of the run <paramref name="daysAgo"/>, less <paramref name="back"/>, as the tool writes it.</summary>
    private static async Task<string> LoggedAsync(NpgsqlConnection connection, int daysAgo, TimeSpan back, CancellationToken ct) =>
        Assert.Single(await RowsAsync(connection, $"""
            SELECT to_char(collection_time - make_interval(hours => {(int)back.TotalHours}), 'YYYY-MM-DD HH24:MI:SS') || ' UTC'
            FROM collect.collection_log
            WHERE server_id = {ServerId} AND collector_name = '{CloudEvents}' AND status = 'SUCCESS'
            AND   abs(extract(epoch FROM (now() AT TIME ZONE 'UTC') - collection_time) - {daysAgo * 86400}) < 3600
            """, ct));

    /// <summary>Clean runs 42 to 40 days ago, refused runs until the clean one 10 days ago, and an event 41 and one 22 days ago.</summary>
    private static async Task SeedStopAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await SeedRunsAsync(connection, 42, 10, day => day is >= 40 or 10, ct);
        await SeedEventsAsync(connection, ct, (41, 41), (10, 22));
    }

    /// <summary>One run a day on a server added 90 days ago, refused where it is not clean.</summary>
    private static async Task SeedRunsAsync(NpgsqlConnection connection, int fromDaysAgo, int toDaysAgo, Func<int, bool> clean, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-90)));
        for (var day = fromDaysAgo; day >= toDaysAgo; day--)
        {
            await InsertRunAsync(connection, CloudEvents, day * 24, rows: 0, clean(day) ? null : "Grant rds:DescribeEvents to the role.", ct, clean(day) ? "SUCCESS" : "PERMISSIONS");
        }
    }

    private static async Task SeedEventsAsync(NpgsqlConnection connection, CancellationToken ct, params (int StoredDaysAgo, int HappenedDaysAgo)[] events)
    {
        foreach (var (stored, happened) in events)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO collect.instance_cloud_events (collection_id, collection_time, server_id, server_name, event_time, source_type, source_id, event_kind, categories, message)
                VALUES ($1, $2, $3, $4, $5, 'db-instance', 'solo', 'restart', 'test', 'restarted')
                """, CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-stored)), ServerId, ServerName, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-happened)));
        }
    }

    /// <summary>#13326: a window of refused runs gives the Viewer's verdict, and says what AWS answered for the part that no read reached.</summary>
    [Theory]
    [InlineData("PERMISSIONS", 2, 24, true, WatchKind.AllClear)]
    [InlineData("ERROR", 2, 24, true, WatchKind.AllClear)]
    [InlineData("SUCCESS", 2, 24, true, WatchKind.AllClear)]
    [InlineData("PERMISSIONS", 13, 48, true, WatchKind.PartlyWatched)]
    [InlineData("SUCCESS", 13, 48, true, WatchKind.PartlyWatched)]
    [InlineData("PERMISSIONS", 16, 24, true, WatchKind.EveryRunFailed)]
    [InlineData("SUCCESS", 16, 24, true, WatchKind.EveryRunFailed)]
    [InlineData("PERMISSIONS", 2, 24, false, WatchKind.EveryRunFailed)]
    [InlineData("SUCCESS", 2, 24, false, WatchKind.EveryRunFailed)]
    public Task AWindowOfRefusedRuns_IsJudgedByTheReadThatCameLater(string status, int endDaysAgo, int hours, bool readLater, WatchKind expected) => WithStoreAsync(async (connection, store, ct) =>
    {
        const string Events = "instance_cloud_events";
        var now = DateTime.UtcNow;
        /* "SUCCESS" is a run that did not look: the service has no AWS credentials. */
        var note = status == "SUCCESS" ? SqlServerRdsRun.NoCredentialsNote : "Grant rds:DescribeEvents to the role.";
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(now.AddDays(-20)));
        await DarlingMcpTestData.ExecAsync(connection, ct, """
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected, error_message)
            SELECT $1 + row_number() OVER (), $2, $3, c.name, $4 - make_interval(mins => m.ago), CASE WHEN c.name = $5 THEN $6 ELSE 'SUCCESS' END, 0, CASE WHEN c.name = $5 THEN $7 END
            FROM unnest(ARRAY[$5, 'wait_stats']) AS c(name) CROSS JOIN generate_series(30, 19 * 24 * 60, 30) AS m(ago)
            """, CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(now), Events, status, note);
        if (readLater)
        {
            await InsertRunAsync(connection, Events, hoursAgo: 0, rows: 0, null, ct);
        }

        var end = DarlingMcpTestData.TruncateToSeconds(now.AddDays(-endDaysAgo));
        var verdict = await CollectorWatchReader.JudgeAsync(store, ServerId, null, Events, end.AddHours(-hours), end, cancellationToken: ct);
        Assert.Equal(expected, verdict.Kind);

        var answer = await ToolAsync(store, ct, hours, end);
        var word = answer.GetProperty("events_status").GetString();
        var text = answer.GetProperty("events_note").GetString() ?? "";
        var reason = status == "SUCCESS" ? "No AWS credentials were found" : "rds:DescribeEvents";
        Assert.Equal(expected == WatchKind.AllClear ? null : expected == WatchKind.PartlyWatched ? "empty" : !readLater || status == "PERMISSIONS" ? "precondition" : "unavailable", word);
        Assert.Equal(expected != WatchKind.AllClear, text.Contains(reason, StringComparison.Ordinal));
        Assert.Equal(expected == WatchKind.PartlyWatched, text.Contains(verdict.Sentence ?? "no sentence", StringComparison.Ordinal));
    });

    [Fact]
    public Task AfterAStop_TheMetricsAreReadFromTheNewestStoredPoint() => WithStoreAsync(async (_, store, ct) =>
    {
        var aws = new FakeAws();
        var now = s_noon;
        var stop = now.AddHours(-5);
        aws.CloudWatch.Series["ReadIOPS"] = [(stop, 1)];
        var run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask), clock: () => now);

        await run("instance_cloud_metrics", Host, null, ct);
        now = now.AddMinutes(15);
        await run("instance_cloud_metrics", Host, null, ct);

        var start = aws.CloudWatch.Requests[1].StartTime!.Value.ToUniversalTime();
        Assert.InRange(start, stop.AddHours(-1), stop);

        /* The clock is set back to before the newest stored point. */
        now = stop.AddHours(-2);
        await run("instance_cloud_metrics", Host, null, ct);

        var afterSetBack = aws.CloudWatch.Requests[2];
        Assert.True(afterSetBack.StartTime < afterSetBack.EndTime, $"{afterSetBack.StartTime:O} to {afterSetBack.EndTime:O}");
    });

    [Fact]
    public Task CloudWatch_IsAskedOnEveryThirdRun_AndEveryPointIsStored_ALateMetricToo() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        aws.CloudWatch.KeepsToTheWindow = true;
        var now = s_noon;
        var run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask), clock: () => now);
        var asked = new List<int>();

        /* Five minutes apart, a few seconds early or late. */
        foreach (var second in new[] { 0, 297, 602, 895, 1200, 1503, 1794 })
        {
            now = s_noon.AddSeconds(second);
            var periods = Enumerable.Range(-6, 13).Select(i => s_noon.AddMinutes(5 * i)).Where(at => at <= now).ToList();
            /* A period that is not over has another average. */
            aws.CloudWatch.Series["ReadIOPS"] = periods.Select(at => (at, now - at >= TimeSpan.FromMinutes(5) ? 1.0 : 99.0)).ToList();
            aws.CloudWatch.Series["WriteIOPS"] = periods.Where(at => at.AddMinutes(25) <= now).Select(at => (at, 2.0)).ToList();

            /* The run stores the size again, and a run that stored a row still says that it did not ask. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.instance_cloud_metrics WHERE metric_name = 'AllocatedStorage'");
            await run("instance_cloud_metrics", Host, null, ct);
            asked.Add(aws.CloudWatch.Requests.Count);
            var (status, message) = await LastRunAsync(connection, "instance_cloud_metrics", ct);
            Assert.Equal("SUCCESS", status);

            if (asked.Count > 1 && asked[^1] == asked[^2])
            {
                Assert.NotEqual("", message);
                Assert.NotEqual(DarlingCollectorRunner.RdsMetricsEmptyNote, message);
                Assert.False(CollectorHealthClassifier.IsDidNotLookNote(message), message);
            }
        }

        Assert.Equal([1, 1, 1, 2, 2, 2, 3], asked);
        Assert.Equal(
            Enumerable.Range(-6, 11).Select(i => $"ReadIOPS {s_noon.AddMinutes(5 * i):HH:mm} 1")
                .Concat(Enumerable.Range(-6, 7).Select(i => $"WriteIOPS {s_noon.AddMinutes(5 * i):HH:mm} 2")),
            await RowsAsync(connection, PointsSql, ct));
    });

    /// <summary>#13409: CloudWatch can publish a point after a newer one of the same metric.</summary>
    [Fact]
    public Task APointThatArrivesAfterANewerOne_IsStoredOnce() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        aws.CloudWatch.KeepsToTheWindow = true;
        var now = s_noon;
        var run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask), clock: () => now);

        aws.CloudWatch.Series["ReadIOPS"] = [(s_noon.AddMinutes(-20), 1), (s_noon.AddMinutes(-10), 1)];
        await run("instance_cloud_metrics", Host, null, ct);

        aws.CloudWatch.Series["ReadIOPS"] = [(s_noon.AddMinutes(-20), 1), (s_noon.AddMinutes(-15), 3), (s_noon.AddMinutes(-10), 1)];
        for (var i = 0; i < 2; i++)
        {
            now = now.AddMinutes(15);
            await run("instance_cloud_metrics", Host, null, ct);
        }

        Assert.Equal(3, aws.CloudWatch.Requests.Count);
        Assert.Equal(["ReadIOPS 11:40 1", "ReadIOPS 11:45 3", "ReadIOPS 11:50 1"], (await RowsAsync(connection, PointsSql, ct)).Order(StringComparer.Ordinal));
    });

    /// <summary>Three runs without a row read as a collector that stopped, so a shorter schedule leaves out two runs as well.</summary>
    [Fact]
    public Task OnAShorterSchedule_CloudWatch_IsStillAskedOnEveryThirdRun() => WithStoreAsync(async (_, store, ct) =>
    {
        var aws = new FakeAws();
        var now = s_noon;
        var run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask), clock: () => now);
        var asked = new List<int>();

        for (var i = 0; i < 7; i++)
        {
            await run("instance_cloud_metrics", Host, null, ct);
            asked.Add(aws.CloudWatch.Requests.Count);
            now = now.AddMinutes(3);
        }

        Assert.Equal([1, 1, 1, 2, 2, 2, 3], asked);
    });

    [Fact]
    public Task AReadThatFailed_OrWasNotStored_IsAskedAgainOnTheNextRun_AndSoIsTheFirstAfterAStart() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        aws.CloudWatch.Series["ReadIOPS"] = [(s_noon.AddMinutes(-10), 1)];
        var now = s_noon;
        var run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask), clock: () => now);
        async Task<(string Status, int Asked)> NextAsync()
        {
            await run("instance_cloud_metrics", Host, null, ct);
            now = now.AddMinutes(5);
            return ((await LastRunAsync(connection, "instance_cloud_metrics", ct)).Status, aws.CloudWatch.Requests.Count);
        }

        aws.CloudWatch.Throw = new AmazonServiceException("Rate exceeded", (Exception?)null, ErrorType.Sender, "Throttling", "req-1", HttpStatusCode.BadRequest);
        Assert.Equal(("ERROR", 1), await NextAsync());

        aws.CloudWatch.Throw = null;
        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE collect.instance_cloud_metrics ADD CONSTRAINT refuses_rows CHECK (metric_value < 0)");
        Assert.Equal(("ERROR", 2), await NextAsync());

        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE collect.instance_cloud_metrics DROP CONSTRAINT refuses_rows");
        Assert.Equal(("SUCCESS", 3), await NextAsync());
        Assert.Equal(["ReadIOPS 11:50 1"], await RowsAsync(connection, PointsSql, ct));
        Assert.Equal(("SUCCESS", 3), await NextAsync());

        run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask), clock: () => now);
        Assert.Equal(("SUCCESS", 4), await NextAsync());
    });

    [Fact]
    public Task APointWhosePeriodIsNotOver_IsLeftForALaterRun() => WithStoreAsync(async (connection, store, ct) =>
    {
        var aws = new FakeAws();
        aws.CloudWatch.Series["ReadIOPS"] = [(s_noon.AddMinutes(-10), 1), (s_noon.AddMinutes(-5), 99)];
        var run = Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask), clock: () => s_noon);

        await run("instance_cloud_metrics", Host, null, ct);

        Assert.Equal(["ReadIOPS 11:50 1"], await RowsAsync(connection, PointsSql, ct));
    });

    [Fact]
    public Task ARefusedRead_WritesNoWarning_AndAThrottledOneDoes() => WithStoreAsync(async (connection, store, ct) =>
    {
        async Task<string> LoggedAsync(string collector, string code, HttpStatusCode http)
        {
            var fault = new AmazonServiceException("the answer of AWS", (Exception?)null, ErrorType.Sender, code, "req-1", http);
            var aws = new FakeAws();
            if (collector == "instance_cloud_state")
            {
                aws.Rds.MaintenanceFault = fault;
            }
            else
            {
                aws.Rds.Describe = _ => throw fault;
            }

            var log = new CapturingTestLogger();
            await Runs(store, aws, new AwsHostCredentials(_ => Task.CompletedTask), log: log)(collector, Host, null, ct);
            return log.Joined;
        }

        foreach (var (collector, action) in new[]
        {
            ("instance_cloud_events", RdsEventsReader.DescribeEventsAction), ("instance_cloud_state", "rds:DescribePendingMaintenanceActions"),
        })
        {
            Assert.DoesNotContain("the answer of AWS", await LoggedAsync(collector, "AccessDenied", HttpStatusCode.Forbidden), StringComparison.Ordinal);
            var (status, note) = await LastRunAsync(connection, collector, ct);
            Assert.Equal("SUCCESS", status);
            Assert.Contains(action, note, StringComparison.Ordinal);
            Assert.True(CollectorHealthClassifier.IsDidNotLookNote(note), note);

            Assert.Contains("the answer of AWS", await LoggedAsync(collector, "Throttling", HttpStatusCode.BadRequest), StringComparison.Ordinal);
            Assert.Equal("ERROR", (await LastRunAsync(connection, collector, ct)).Status);
        }
    });

    /// <summary>#13303: the reply as the page gets it. A run that did not ask AWS starts no panel, and each first read starts its own.</summary>
    [Fact]
    public Task ACloudPanel_StartsAtItsOwnFirstGoodRead_LessWhatThatReadLookedBack() => WithStoreAsync(async (connection, store, ct) =>
    {
        await RefusedAsync(connection, fromHours: 60, toHours: 1, createdDaysAgo: 3, ct);
        var never = await WebAsync(store, 168, ct);
        Assert.Equal("precondition", never["events_status"]?.GetValue<string>());
        Assert.Null(never["window_truncated"]);
        Assert.Null(never["data_start_utc"]);
        Assert.Null(never["panel_starts"]);

        var run = Runs(store, new FakeAws(), new AwsHostCredentials(_ => Task.CompletedTask));
        foreach (var collector in s_collectors)
        {
            await run(collector, Host, null, ct);
        }

        var read = await WebAsync(store, 168, ct);
        Assert.Equal(2, read["events"]!.AsArray().Count);
        Assert.Null(read["window_truncated"]);
        AssertStart(read, "instance_signals", hoursAgo: 24);
        AssertStart(read, "cluster_members", hoursAgo: 0);
        AssertStart(read, "pending_maintenance", hoursAgo: 0);

        /* #13345: a snapshot whose answer AWS gave before the run is where the instances start. The maintenance list keeps the run's time. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.instance_cloud_state SET observed_time = observed_time - interval '2 hours'");
        var shared = await WebAsync(store, 168, ct);
        AssertStart(shared, "cluster_members", hoursAgo: 2);
        AssertStart(shared, "pending_maintenance", hoursAgo: 0);

        /* #13345: the refused hours still name the refusal after a later run read, and the last hours keep their rows. */
        var past = await ToolAsync(store, ct, 4, DateTime.UtcNow.AddHours(-10));
        Assert.Contains("No AWS credentials were found", past.GetProperty("cluster_note").GetString(), StringComparison.Ordinal);
        Assert.Contains("No AWS credentials were found", past.GetProperty("pending_note").GetString(), StringComparison.Ordinal);
        Assert.NotEmpty((await ToolAsync(store, ct)).GetProperty("cluster_members").EnumerateArray());
    });

    /// <summary>#13303: the metrics run before the refusals left CloudWatch out because its last answer was new, which is coverage.</summary>
    [Fact]
    public Task AServerThatWasRefusedForTwoDays_KeepsTheStartItHadBefore() => WithStoreAsync(async (connection, store, ct) =>
    {
        await RefusedAsync(connection, fromHours: 48, toHours: 1, createdDaysAgo: 10, ct);
        foreach (var collector in s_collectors)
        {
            await InsertRunAsync(connection, collector, hoursAgo: 60, rows: 0, "CloudWatch was asked less than 15 minutes ago", ct);
            await InsertRunAsync(connection, collector, hoursAgo: 0, rows: 1, null, ct);
        }

        var answer = await WebAsync(store, 24, ct);
        Assert.Null(answer["window_truncated"]);
        Assert.Null(answer["panel_starts"]);
    });

    [Fact]
    public Task AMaintenanceListThatWasNeverRead_HasNoStart_BesideInstancesThatHaveOne() => WithStoreAsync(async (connection, store, ct) =>
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET created_date = $2 WHERE server_id = $1",
            ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddHours(-5)));
        await InsertRunAsync(connection, "instance_cloud_state", hoursAgo: 5, rows: 1, SqlServerRdsRun.NoCredentialsNote, ct);

        var answer = await WebAsync(store, 24, ct);
        Assert.Null(answer["window_truncated"]);
        AssertStart(answer, "cluster_members", hoursAgo: 5);
        Assert.Null(answer["panel_starts"]!["pending_maintenance"]);
    });

    /// <summary>#13303: with a role of its own, a server whose maintenance list AWS refuses logs PERMISSIONS and still stores its instance.</summary>
    [Fact]
    public Task WithARole_ARunThatStoredTheInstance_StartsItsPanel_AndTheMaintenanceListStartsWhenAwsGivesIt() => WithStoreAsync(async (connection, store, ct) =>
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET created_date = $2 WHERE server_id = $1",
            ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddHours(-10)));
        /* The run as the worker logs it when a server has a role: PERMISSIONS, with the one instance that it stored. */
        var refusal = RdsControlPlaneUnavailableException.RemedyFor(
            "RDS DescribePendingMaintenanceActions was refused", [RdsPendingMaintenanceReader.DescribePendingMaintenanceActionsAction], serverHasRole: true);
        await InsertRunAsync(connection, "instance_cloud_state", hoursAgo: 10, rows: 1, refusal, ct, CollectorRuntimePrecondition.DegradedStatus);

        var refused = await WebAsync(store, 24, ct);
        AssertStart(refused, "cluster_members", hoursAgo: 10);
        Assert.Null(refused["panel_starts"]!["pending_maintenance"]);

        await Runs(store, new FakeAws(), new AwsHostCredentials(_ => Task.CompletedTask))("instance_cloud_state", Host, null, ct);
        Assert.Equal("SUCCESS", (await LastRunAsync(connection, "instance_cloud_state", ct)).Status);

        var given = await WebAsync(store, 24, ct);
        AssertStart(given, "cluster_members", hoursAgo: 10);
        AssertStart(given, "pending_maintenance", hoursAgo: 0);
    });

    /// <summary>#13303: a window that starts before the run log does. The day the server was added counts only when the log's first run read.</summary>
    [Fact]
    public Task OverNinetyDays_ARefusalInTheLogKeepsTheFirstRead_AndWithoutOneTheServersAddedDateCounts() => WithStoreAsync(async (connection, store, ct) =>
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET created_date = $2 WHERE server_id = $1",
            ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-100)));
        await InsertRunAsync(connection, "instance_cloud_events", hoursAgo: 50 * 24, rows: 0, SqlServerRdsRun.NoCredentialsNote, ct);
        await InsertRunAsync(connection, "instance_cloud_events", hoursAgo: 48, rows: 1, null, ct);

        var end = DateTime.UtcNow;
        async Task<DateTime> EventsStartAsync() =>
            (await CloudDataStart.ReadAsync(store, CloudDataStart.Read, ServerId, end.AddDays(-90), end, ct))[CloudDataStart.Events];

        var firstRead = end.AddDays(-2).Add(-CollectorWatchRules.MaxCatchup("instance_cloud_events", azureSqlDatabase: false)!.Value);
        Assert.InRange(await EventsStartAsync(), firstRead.AddMinutes(-6), firstRead.AddMinutes(6));

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "DELETE FROM collect.collection_log WHERE server_id = $1 AND rows_collected = 0", ServerId);
        Assert.InRange(await EventsStartAsync(), end.AddDays(-101), end.AddDays(-90));
    });

    private static void AssertStart(JsonObject answer, string panel, double hoursAgo)
    {
        var own = answer["panel_starts"]?[panel];
        Assert.NotNull(own);
        Assert.True(own["window_truncated"]!.GetValue<bool>());
        Assert.False(string.IsNullOrEmpty(own["truncation_note"]?.GetValue<string>()));
        var start = DateTime.Parse(own["data_start_utc"]!.GetValue<string>(), System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind);
        var expected = DateTime.UtcNow.AddHours(-hoursAgo);
        Assert.InRange(start, expected.AddMinutes(-6), expected.AddMinutes(6));
    }

    /// <summary>The tool's reply with the notes that the web route adds.</summary>
    private static async Task<JsonObject> WebAsync(NpgsqlDataSource store, int hours, CancellationToken ct)
    {
        var tool = await DarlingMcpInstanceEventsTools.GetInstanceEvents(store, ServerName, hours, cancellationToken: ct);
        return JsonNode.Parse(await WebDataStartNote.AddAsync(store, "get_instance_events", ServerName, hours, null, tool, null, ct))!.AsObject();
    }

    private static async Task RefusedAsync(NpgsqlConnection connection, int fromHours, int toHours, int createdDaysAgo, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET created_date = $2 WHERE server_id = $1",
            ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-createdDaysAgo)));
        for (var hour = fromHours; hour >= toHours; hour--)
        {
            foreach (var collector in s_collectors)
            {
                await InsertRunAsync(connection, collector, hour, rows: 0, SqlServerRdsRun.NoCredentialsNote, ct);
            }
        }
    }

    private static Task InsertRunAsync(NpgsqlConnection connection, string collector, int hoursAgo, int rows, string? note, CancellationToken ct, string status = "SUCCESS") =>
        DarlingMcpTestData.ExecAsync(connection, ct, """
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, duration_ms, rows_collected, error_message)
            VALUES ($1, $2, $3, $4, $5, $8, 1, $6, NULLIF($7, ''))
            """, CollectionIdGenerator.Next(), ServerId, ServerName, collector, DarlingMcpTestData.Naive(DateTime.UtcNow.AddHours(-hoursAgo).AddSeconds(-5)), rows, note ?? "", status);

    [Theory]
    [InlineData(Host, Host)]
    [InlineData("tcp:" + Host + ",1433", Host)]
    [InlineData(Host + "\\SQLEXPRESS", Host)]
    public void TheHost_IsReadFromTheDataSource(string dataSource, string expected) =>
        Assert.Equal(expected, SqlServerRdsRun.HostOf($"Data Source={dataSource};Integrated Security=true"));

    private sealed class FakeAws
    {
        public FakeRds Rds { get; } = new();

        public RdsCloudWatchReaderTests.FakeCloudWatch CloudWatch { get; } = new();
    }

    /// <summary>One gp2 instance with a restart, a full tempdb volume and a queued update.</summary>
    private sealed class FakeRds : AmazonRDSClient
    {
        public FakeRds() : base(new BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1) { }

        public Exception? Fault { get; set; }

        /// <summary>Set: every page of events says that another one follows.</summary>
        public string? Marker { get; set; }

        public Exception? MaintenanceFault { get; set; }

        public int Calls { get; private set; }

        /// <summary>What the instance's own describe call does before it answers.</summary>
        public Func<CancellationToken, Task>? Describe { get; set; }

        private static readonly DateTime s_at = DateTime.SpecifyKind(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10)), DateTimeKind.Utc);

        public List<(DateTime At, string Message, string Category)> Events { get; } =
        [
            (s_at, "DB instance restarted", "availability"),
            (s_at.AddMinutes(1), "Storage for tempdb data files is almost full. Shrink the tempdb files, or reboot the DB instance to reset the file size.", "notification"),
        ];

        public override Task<DescribeEventsResponse> DescribeEventsAsync(DescribeEventsRequest request, CancellationToken cancellationToken = default)
        {
            Calls++;
            return Fault is not null
                ? throw Fault
                : Task.FromResult(new DescribeEventsResponse
                {
                    Marker = Marker,
                    Events = Events.Where(e => e.At >= request.StartTime).Select(e => new Event
                    {
                        Date = e.At, Message = e.Message, EventCategories = [e.Category], SourceIdentifier = "solo", SourceType = SourceType.DbInstance,
                    }).ToList(),
                });
        }

        public override async Task<DescribeDBInstancesResponse> DescribeDBInstancesAsync(DescribeDBInstancesRequest request, CancellationToken cancellationToken = default)
        {
            Calls++;
            await (Describe?.Invoke(cancellationToken) ?? Task.CompletedTask);
            return new DescribeDBInstancesResponse
            {
                DBInstances =
                [
                    new DBInstance
                    {
                        DBInstanceIdentifier = request.DBInstanceIdentifier,
                        Endpoint = new Endpoint { Address = Host },
                        DBInstanceClass = "db.t3.small",
                        DBInstanceStatus = "available",
                        AllocatedStorage = 25,
                        StorageType = "gp2",
                        MultiAZ = false,
                        DBParameterGroups = [new DBParameterGroupStatus { ParameterApplyStatus = "in-sync" }],
                    },
                ],
            };
        }

        public override Task<DescribePendingMaintenanceActionsResponse> DescribePendingMaintenanceActionsAsync(
            DescribePendingMaintenanceActionsRequest request, CancellationToken cancellationToken = default)
        {
            Calls++;
            return MaintenanceFault is not null ? throw MaintenanceFault : Task.FromResult(new DescribePendingMaintenanceActionsResponse
            {
                PendingMaintenanceActions =
                [
                    new ResourcePendingMaintenanceActions
                    {
                        ResourceIdentifier = "arn:aws:rds:us-east-1:123456789012:db:solo",
                        PendingMaintenanceActionDetails = [new PendingMaintenanceAction { Action = "system-update", Description = "test" }],
                    },
                ],
            });
        }
    }

    /// <summary>A run of one collector through the worker, with the worker's own dispatch.</summary>
    private static Func<string, string, string?, CancellationToken, Task> Runs(
        NpgsqlDataSource store, FakeAws aws, AwsHostCredentials credentials, DarlingWorker.ServerLoopState? state = null, AwsRoleCredentialCache? roles = null,
        Func<DateTime>? clock = null, CapturingTestLogger? log = null)
    {
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(), databaseScope: (_, _) => new List<string>(),
            separatelyMonitoredDatabases: _ => new List<string>(), installId: () => "0a1b2c3d")
        {
            AwsRolesForTests = roles ?? new AwsRoleCredentialCache(AwsRoleAllowlist.From([Role]), stsFactory: new FakeSts().Factory, source: FakeSts.Source),
        };
        var verifier = RdsEndpointVerifier.ForTests(loginProbe: (_, _) => Task.FromResult<string?>(null));
        runner.UseRdsEventsIngestorForTests(new RdsInstanceEventsIngestor(store, logger: log, verifier: verifier, roleRdsClientFactory: (_, _) => aws.Rds));
        runner.UseRdsMetricsIngestorForTests(new RdsInstanceMetricsIngestor(store, _ => aws.CloudWatch, _ => aws.Rds, log, verifier) { UtcNow = clock });
        runner.UseRdsClusterIngestorForTests(new RdsInstanceClusterIngestor(store, _ => aws.Rds, log, verifier: verifier));
        runner.UseAwsHostCredentialsForTests(credentials);

        var worker = new DarlingWorker(
            NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(), new MonitoredServerRegistryState(),
            new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator())
        {
            StoreForTests = store,
        };

        return async (collector, host, role, ct) =>
        {
            var runtime = new ServerRuntime
            {
                Config = new MonitoredServer { Name = ServerName, Host = host, AwsRoleArn = role },
                ConnectionString = $"Data Source=tcp:{host},1433;User ID=none;Password=none",
                Target = new CollectorTargetInfo { IsAwsRds = true },
                StorageName = ServerName,
                ServerId = ServerId,
            };
            if (state is not null)
            {
                state.Runtime = runtime;
            }

            await worker.RunOnLoadAsync(
                state ?? new DarlingWorker.ServerLoopState { Config = runtime.Config, Runtime = runtime }, runner, collector, ServerId,
                StoreConfigProvider.ResolveSchedule(collector, ServerId, worker.ScheduleOverridesForTest), ct);
        };
    }

    private static async Task<(string Status, string Message)> LastRunAsync(NpgsqlConnection connection, string collector, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT status, coalesce(error_message, '') FROM collect.collection_log WHERE server_id = $1 AND collector_name = $2 ORDER BY collection_time DESC, log_id DESC LIMIT 1", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(collector);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"{collector} wrote no collection_log row");
        return (reader.GetString(0), reader.GetString(1));
    }

    private static async Task<List<string>> RowsAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0));
        }

        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    private static async Task<JsonElement> ToolAsync(NpgsqlDataSource store, CancellationToken ct, int hoursBack = 24, DateTime? asOf = null)
    {
        using var doc = JsonDocument.Parse(await DarlingMcpInstanceEventsTools.GetInstanceEvents(
            store, ServerName, hoursBack, as_of: asOf?.ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture), cancellationToken: ct));
        return doc.RootElement.Clone();
    }

    private static async Task WithStoreAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the SQL Server on RDS test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.SqlServer, 17, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.servers SET is_aws_rds = TRUE WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host, is_enabled) VALUES ($1, $2, $3, TRUE)", ServerId, ServerName, Host);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, store, ct);
    }
}
