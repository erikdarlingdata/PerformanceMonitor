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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Amazon.PI;
using Amazon.RDS;
using Amazon.RDS.Model;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using PiModel = Amazon.PI.Model;

namespace Darling.Tests;

/// <summary>
/// #12055 step 2: Aurora waits by statement from Performance Insights. Driven through the ingestor against stub RDS and Performance Insights
/// clients (no AWS call) and the live store: a grouped load answer is stored and read back as waits by statement, a refused or switched-off
/// Performance Insights stores nothing and leaves the sampler's answer with the reason, and the read of the new table sums windows.
/// </summary>
[Collection("live-postgres")]
public sealed class PgWaitInsightsLiveTests
{
    /* #1776 own-store: every row is keyed by this distinctive fake server id and removed in the cleanup. */
    private const int ServerId = -120551;
    private const string ServerName = "pi-waits";
    private const string InstanceHost = "solo.abc123.us-east-1.rds.amazonaws.com";

    private const string IamAnswer =
        "User: arn:aws:sts::123456789012:assumed-role/monitor/session is not authorized to perform: pi:DescribeDimensionKeys "
        + "on resource: arn:aws:pi:us-east-1:123456789012:metrics/rds/db-EXAMPLE because no identity-based policy allows the pi:DescribeDimensionKeys action";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private sealed class StubRds : AmazonRDSClient
    {
        public StubRds()
            : base(new Amazon.Runtime.BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1)
        {
        }

        public bool? PerformanceInsightsEnabled { get; set; } = true;

        /// <summary>The writer of the cluster. When it is set, each instance has its own resource id, <c>db-</c> and its name.</summary>
        public string? Writer { get; set; }

        /// <summary>An instance that no longer exists.</summary>
        public string? Deleted { get; set; }

        public List<DateTime> Failovers { get; } = new();

        public override Task<DescribeDBClustersResponse> DescribeDBClustersAsync(
            DescribeDBClustersRequest request, CancellationToken cancellationToken = default) =>
            Task.FromResult(new DescribeDBClustersResponse
            {
                DBClusters = new List<DBCluster> { new() { DBClusterMembers = new List<DBClusterMember> { new() { DBInstanceIdentifier = Writer, IsClusterWriter = true } } } },
            });

        public override Task<DescribeEventsResponse> DescribeEventsAsync(DescribeEventsRequest request, CancellationToken cancellationToken = default) =>
            Task.FromResult(new DescribeEventsResponse
            {
                Events = Failovers.Select(at => new Event { Date = at, SourceIdentifier = request.SourceIdentifier, SourceType = request.SourceType, EventCategories = new List<string> { "failover" }, Message = "failover" }).ToList(),
            });

        public override Task<DescribeDBInstancesResponse> DescribeDBInstancesAsync(
            DescribeDBInstancesRequest request, CancellationToken cancellationToken = default) =>
            Writer is not null && request.DBInstanceIdentifier == Deleted
            ? Task.FromException<DescribeDBInstancesResponse>(new DBInstanceNotFoundException("gone") { StatusCode = System.Net.HttpStatusCode.NotFound })
            : Task.FromResult(new DescribeDBInstancesResponse
            {
                DBInstances = new List<DBInstance> { new() { DbiResourceId = Writer is null ? "db-EXAMPLE" : "db-" + request.DBInstanceIdentifier, PerformanceInsightsEnabled = PerformanceInsightsEnabled } },
            });
    }

    /// <summary>A Performance Insights client answering <c>DescribeDimensionKeys</c> with load grouped by statement and partitioned by wait, or raising <see cref="Fault"/>.</summary>
    private sealed class StubPi : AmazonPIClient
    {
        public StubPi()
            : base(new Amazon.Runtime.BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1)
        {
        }

        public Exception? Fault { get; set; }

        /// <summary>The number, from 1, of the one request to fail.</summary>
        public int? FailAtRequest { get; set; }

        /// <summary>The number, from 1, of the one request that never reaches AWS.</summary>
        public int? UnansweredRequest { get; set; }

        public List<PiModel.DescribeDimensionKeysRequest> Requests { get; } = new();

        public DateTime AlignedEnd { get; set; }

        /// <summary>#12055: the <c>db.sql_tokenized.db_id</c> to answer for a statement id. A statement not listed has none.</summary>
        public Dictionary<string, string> DbIds { get; } = new();

        /// <summary>#12293: the keys to answer with instead of the two default statements. Each is built by <see cref="Statement"/>.</summary>
        public List<PiModel.DimensionKeyDescription>? Keys { get; set; }

        /// <summary>One answered key: the statement's id, its text (none when null) and its load per partition key.</summary>
        public PiModel.DimensionKeyDescription Statement(string id, string? text, params double[] load)
        {
            var dimensions = new Dictionary<string, string> { ["db.sql_tokenized.id"] = id };

            if (text is not null)
            {
                dimensions["db.sql_tokenized.statement"] = text;
            }

            if (DbIds.TryGetValue(id, out var dbId))
            {
                dimensions["db.sql_tokenized.db_id"] = dbId;
            }

            return new() { Dimensions = dimensions, Partitions = load.ToList(), Total = load.Sum() };
        }

        public override Task<PiModel.DescribeDimensionKeysResponse> DescribeDimensionKeysAsync(
            PiModel.DescribeDimensionKeysRequest request, CancellationToken cancellationToken = default)
        {
            Requests.Add(request);

            if (Fault is not null)
            {
                throw Fault;
            }

            if (Requests.Count == UnansweredRequest)
            {
                throw new System.Net.Http.HttpRequestException("no answer");
            }

            if (Requests.Count == FailAtRequest)
            {
                throw new AmazonPIException("Rate exceeded");
            }

            return Task.FromResult(new PiModel.DescribeDimensionKeysResponse
            {
                AlignedStartTime = request.StartTime,
                AlignedEndTime = AlignedEnd,
                PartitionKeys = new List<PiModel.ResponsePartitionKey>
                {
                    new PiModel.ResponsePartitionKey { Dimensions = new Dictionary<string, string> { ["db.wait_event.name"] = "DataFileRead", ["db.wait_event.type"] = "IO" } },
                    new PiModel.ResponsePartitionKey { Dimensions = new Dictionary<string, string> { ["db.wait_event.name"] = "CPU", ["db.wait_event.type"] = "CPU" } },
                },
                Keys = Keys ?? new List<PiModel.DimensionKeyDescription>
                {
                    Statement("S-1", "SELECT * FROM orders WHERE id = ?", 0.5, 0.25),
                    Statement("S-2", "UPDATE stock SET qty = ? WHERE sku = ?", 0, 1.0),
                },
            });
        }
    }

    private static RdsWaitInsightsIngestor Ingestor(NpgsqlDataSource postgres, StubRds rds, StubPi pi, DateTime now) => new(
        postgres,
        rdsClientFactory: _ => rds,
        piClientFactory: _ => pi,
        verifier: RdsEndpointVerifier.ForTests(enforce: false))
    {
        UtcNow = () => now,
    };

    [Fact]
    public async Task GroupedLoad_IsStoredPerStatementAndWait_AndTheReadSumsWindows()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var t0 = new DateTime(2026, 12, 1, 10, 0, 0, DateTimeKind.Utc);
            var rds = new StubRds();
            var pi = new StubPi { AlignedEnd = t0 };

            var first = await Ingestor(postgres, rds, pi, t0).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);

            /* S-1 has two waits and S-2 has one with load: a partition with no load stores nothing. */
            Assert.Equal(3, first.Rows);

            var request = Assert.Single(pi.Requests);
            Assert.Equal("db.load.avg", request.Metric);
            Assert.Equal("db.sql_tokenized", request.GroupBy.Group);
            Assert.Equal(25, request.GroupBy.Limit);
            /* #12179 review: the period is named, not left for the service to choose. */
            Assert.Equal(RdsWaitInsightsIngestor.PeriodInSeconds, request.PeriodInSeconds);
            Assert.Equal(t0 - RdsWaitInsightsIngestor.SettleMargin, request.EndTime!.Value.ToUniversalTime());
            Assert.Equal("db.wait_event", request.PartitionBy.Group);

            /* The next window starts where the stored one ended: each window ends the settle margin behind now (#12179 review), so the first ended at t0 - 5 min. */
            pi.AlignedEnd = t0.AddMinutes(5);
            var second = await Ingestor(postgres, rds, pi, t0.AddMinutes(5)).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);
            Assert.Equal(3, second.Rows);
            Assert.Equal(t0 - RdsWaitInsightsIngestor.SettleMargin, pi.Requests[1].StartTime!.Value.ToUniversalTime());

            /* Collection time is the insert time, so read a window that holds it. */
            var page = await DarlingPgWaitSamplingReader.GetPgWaitInsightsPageAsync(
                postgres, ServerId, DateTime.UtcNow.AddHours(-1), DateTime.UtcNow.AddHours(1), 10, ct);

            Assert.Equal(3, page.Rows.Count);
            /* S-2 CPU: 1.0 sessions for 15 minutes (the first window is the lookback) plus 1.0 for 5 minutes. S-1 IO: 0.5 for the same windows. */
            var top = page.Rows[0];
            Assert.Equal("S-2", top.SqlId);
            Assert.Equal("CPU", top.Event);
            Assert.Equal(1.0 * 900 + 1.0 * 300, top.SessionSeconds, 3);
            Assert.Equal(page.Rows.Sum(r => r.SessionSeconds), page.WindowTotalSessionSeconds, 3);

            var json = JsonDocument.Parse(DarlingMcpPgWaitSamplingTools.BuildInsightsJson(ServerName, 24, page, 2, fullText: false)).RootElement;
            Assert.Equal("performance_insights", json.GetProperty("source").GetString());
            Assert.True(json.GetProperty("truncated").GetBoolean());
            Assert.Equal(2, json.GetProperty("waits").GetArrayLength());
            Assert.Equal("S-2", json.GetProperty("waits")[0].GetProperty("statement_id").GetString());

            /* The tool itself picks the source: with rows in the window it answers from Performance Insights and never reads the sampler. */
            var viaTool = JsonDocument.Parse(await DarlingMcpPgWaitSamplingTools.GetPgWaitSampling(postgres, ServerName, hours_back: 24, limit: 2, cancellationToken: ct)).RootElement;
            Assert.Equal("performance_insights", viaTool.GetProperty("source").GetString());
            Assert.Equal("S-2", viaTool.GetProperty("waits")[0].GetProperty("statement_id").GetString());
        });
    }

    /// <summary>
    /// #12055: <c>db.sql_tokenized.db_id</c> is requested beside the id and the text and stored as text exactly as Performance Insights returns it. A native id
    /// and a synthetic <c>pi-</c> id are both kept verbatim, and a statement with no such dimension stores NULL.
    /// </summary>
    [Fact]
    public async Task TheEnginesDbId_IsStoredVerbatim_AndNullWhenTheAnswerHasNone()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var t0 = new DateTime(2026, 12, 1, 10, 0, 0, DateTimeKind.Utc);
            var pi = new StubPi { AlignedEnd = t0 };
            pi.DbIds["S-1"] = "-4219043572201840561";
            pi.DbIds["S-2"] = "pi-2372568224";

            await Ingestor(postgres, new StubRds(), pi, t0).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);

            Assert.Contains(RdsWaitInsightsIngestor.SqlDbIdDimension, Assert.Single(pi.Requests).GroupBy.Dimensions);
            Assert.Equal(new (string, string?)[] { ("S-1", "-4219043572201840561"), ("S-2", "pi-2372568224") }, await DbIdsAsync(connection, ct));

            /* A later answer without the dimension stores NULL, never an empty string or the id. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_wait_insights WHERE server_id = $1", ServerId);
            pi.DbIds.Clear();
            pi.AlignedEnd = t0.AddMinutes(5);
            await Ingestor(postgres, new StubRds(), pi, t0.AddMinutes(5)).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);
            Assert.Equal(new (string, string?)[] { ("S-1", null), ("S-2", null) }, await DbIdsAsync(connection, ct));
        });
    }

    private static async Task<(string SqlId, string? DbId)[]> DbIdsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT DISTINCT sql_id, sql_db_id FROM collect.pg_wait_insights WHERE server_id = $1 ORDER BY sql_id", connection);
        command.Parameters.AddWithValue(ServerId);
        var found = new List<(string, string?)>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            found.Add((reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1)));
        }

        return found.ToArray();
    }

    /// <summary>
    /// #13408: the writer moves from <c>node-a</c> to <c>node-b</c> between two runs of two service lives. The time before the failover is
    /// read from the old writer, the new one is never asked for a time before it was the writer, and what nobody can own is a gap.
    /// </summary>
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public async Task AFailover_IsReadFromEachWriterForItsOwnTime(bool timeKnown, bool oldWriterDeleted)
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            const string clusterHost = "duo.cluster-abc123.us-east-1.rds.amazonaws.com";
            var first = WholeSecondsNow().AddHours(-1);
            var failover = first.AddMinutes(4);
            var second = first.AddMinutes(10);
            var rds = new StubRds { Writer = "node-a" };
            var pi = new StubPi { AlignedEnd = second };

            await Ingestor(postgres, rds, pi, first).IngestAsync(ServerId, ServerName, clusterHost, cancellationToken: ct);
            pi.Requests.Clear();

            rds.Writer = "node-b";
            rds.Deleted = oldWriterDeleted ? "node-a" : null;
            if (timeKnown)
            {
                rds.Failovers.AddRange(new[] { failover, failover });
            }

            var outcomes = new List<RdsIngestOutcome>();
            foreach (var now in new[] { second, second.AddMinutes(10) })
            {
                outcomes.Add(await Ingestor(postgres, rds, pi, now).IngestAsync(ServerId, ServerName, clusterHost, cancellationToken: ct));
            }

            var asked = pi.Requests.Select(r => (r.Identifier, r.StartTime!.Value.ToUniversalTime(), r.EndTime!.Value.ToUniversalTime())).ToList();
            var margin = RdsWaitInsightsIngestor.SettleMargin;
            var expected = new List<(string, DateTime, DateTime)>();
            if (!oldWriterDeleted)
            {
                expected.Add(("db-node-a", first - margin, timeKnown ? failover : first));
            }

            if (timeKnown)
            {
                expected.Add(("db-node-b", failover, second - margin));
            }

            expected.Add(("db-node-b", timeKnown ? second - margin : second, second.AddMinutes(10) - margin));
            Assert.Equal(expected, asked);
            Assert.Equal(!timeKnown || oldWriterDeleted, outcomes.Any(o => o.ReadGapNote is not null));
        });
    }

    /// <summary>
    /// #13408: a request for the old writer that got no answer is asked again, and a failover whose end AWS has not published yet does not
    /// give the new writer the time from its start.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AFailover_AskedTooEarlyOrInVain_IsAskedAgain(bool unanswered)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the wait insights tests.");

        await WithStoreAsync(cs!, async (postgres, connection, ct) =>
        {
            const string clusterHost = "duo.cluster-abc123.us-east-1.rds.amazonaws.com";
            var first = WholeSecondsNow().AddHours(-1);
            var began = first.AddMinutes(4);
            var ended = unanswered ? began : began.AddMinutes(2);
            var second = first.AddMinutes(10);
            var third = second.AddMinutes(10);
            var margin = RdsWaitInsightsIngestor.SettleMargin;
            var rds = new StubRds { Writer = "node-a" };
            var pi = new StubPi { AlignedEnd = second };

            await Ingestor(postgres, rds, pi, first).IngestAsync(ServerId, ServerName, clusterHost, cancellationToken: ct);
            pi.Requests.Clear();

            rds.Writer = "node-b";
            rds.Failovers.Add(began);
            var expected = new List<(string, DateTime, DateTime)> { ("db-node-a", first - margin, began) };

            if (unanswered)
            {
                rds.Failovers.Add(ended);
                pi.UnansweredRequest = 1;
                await Assert.ThrowsAnyAsync<Exception>(() => Ingestor(postgres, rds, pi, second).IngestAsync(ServerId, ServerName, clusterHost, cancellationToken: ct));
                expected.Add(expected[0]);
            }
            else
            {
                await Ingestor(postgres, rds, pi, second).IngestAsync(ServerId, ServerName, clusterHost, cancellationToken: ct);
                rds.Failovers.Add(ended);
            }

            var outcome = await Ingestor(postgres, rds, pi, third).IngestAsync(ServerId, ServerName, clusterHost, cancellationToken: ct);

            expected.Add(("db-node-b", ended, third - margin));
            Assert.Equal(expected, pi.Requests.Select(r => (r.Identifier, r.StartTime!.Value.ToUniversalTime(), r.EndTime!.Value.ToUniversalTime())));
            Assert.Equal(!unanswered, outcome.ReadGapNote is not null);
        });
    }

    /// <summary>
    /// #12179 review: Performance Insights answers with an <c>AlignedEndTime</c> at or after the requested end. The window stored is the requested one, so a
    /// later aligned end cannot push the next window's start past seconds that were never asked for.
    /// </summary>
    [Fact]
    public async Task AnAlignedEndAfterTheRequestedEnd_DoesNotMoveTheNextWindowPastWhatWasRead()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var t0 = new DateTime(2026, 12, 1, 10, 0, 0, DateTimeKind.Utc);
            var rds = new StubRds();
            /* Ten minutes after t0: past the first window's requested end (t0 minus the settle margin) and past the second's (t0 + 5 min minus it). */
            var pi = new StubPi { AlignedEnd = t0.AddMinutes(10) };

            await Ingestor(postgres, rds, pi, t0).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);
            var requestedEnd = Assert.Single(pi.Requests).EndTime!.Value.ToUniversalTime();

            await using var query = new NpgsqlCommand("SELECT MAX(window_end) FROM collect.pg_wait_insights WHERE server_id = $1", connection);
            query.Parameters.AddWithValue(ServerId);
            var stored = DateTime.SpecifyKind((DateTime)(await query.ExecuteScalarAsync(ct))!, DateTimeKind.Utc);
            Assert.Equal(requestedEnd, stored);

            await Ingestor(postgres, rds, pi, t0.AddMinutes(5)).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);

            Assert.Equal(2, pi.Requests.Count);
            Assert.True(pi.Requests[1].StartTime!.Value.ToUniversalTime() <= stored, "the next window must start no later than the stored end");
        });
    }

    [Fact]
    public async Task AStoredEndFortyMinutesBack_IsReadInJoinedWindows_AndALateWindowIsReadAtItsOwnTime()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var now = WholeSecondsNow();
            var end = now - RdsWaitInsightsIngestor.SettleMargin;
            await SeedStoredEndAsync(connection, end.AddMinutes(-40), ct);
            var pi = new StubPi { AlignedEnd = now };

            var outcome = await Ingestor(postgres, new StubRds(), pi, now).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);

            var expected = new[] { (end.AddMinutes(-40), end.AddMinutes(-25)), (end.AddMinutes(-25), end.AddMinutes(-10)), (end.AddMinutes(-10), end) };
            Assert.Equal(expected, pi.Requests.Select(r => (r.StartTime!.Value.ToUniversalTime(), r.EndTime!.Value.ToUniversalTime())));
            Assert.Equal(expected, await StoredWindowsAsync(connection, end.AddMinutes(-40), ct));
            Assert.Equal(9, outcome.Rows);
            Assert.Null(outcome.ReadGapNote);

            /* 1.75 sessions in every window: the last eight minutes hold the newest window only, and the hour holds all forty minutes. */
            var newest = await DarlingPgWaitSamplingReader.GetPgWaitInsightsPageAsync(postgres, ServerId, now.AddMinutes(-8), now.AddHours(1), 10, ct);
            Assert.Equal(1.75 * 600, newest.WindowTotalSessionSeconds, 3);
            var hour = await DarlingPgWaitSamplingReader.GetPgWaitInsightsPageAsync(postgres, ServerId, now.AddHours(-1), now.AddHours(1), 10, ct);
            Assert.Equal(1.75 * 2400, hour.WindowTotalSessionSeconds, 3);
        });
    }

    [Fact]
    public async Task AStoredEndOlderThanADay_IsReadTwelveWindowsARun_PastIdleOnes_AndTheNoteIsSaidOnce()
    {
        Assert.Equal(12, RdsWaitInsightsIngestor.WindowLimit(5));
        Assert.Equal(15, RdsWaitInsightsIngestor.WindowLimit(60));
        Assert.Equal(96, RdsWaitInsightsIngestor.WindowLimit(1440));
        Assert.Equal(96, RdsWaitInsightsIngestor.WindowLimit(525_600));

        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var now = WholeSecondsNow();
            var end = now - RdsWaitInsightsIngestor.SettleMargin;
            await SeedStoredEndAsync(connection, end.AddHours(-30), ct);
            /* No load anywhere, so no run stores a row, and the second request of the first run fails. */
            var pi = new StubPi { AlignedEnd = now, Keys = new(), FailAtRequest = 2 };
            var clock = now;
            var ingestor = new RdsWaitInsightsIngestor(
                postgres, rdsClientFactory: _ => new StubRds(), piClientFactory: _ => pi, verifier: RdsEndpointVerifier.ForTests(enforce: false))
            {
                UtcNow = () => clock,
            };

            await Assert.ThrowsAsync<PiMetricsUnavailableException>(
                () => ingestor.IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct));
            Assert.Equal(end.AddHours(-24), pi.Requests[0].StartTime!.Value.ToUniversalTime());

            clock = now.AddMinutes(1);
            var next = await ingestor.IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);
            Assert.Equal(2 + 12, pi.Requests.Count);
            Assert.Equal(pi.Requests[0].EndTime, pi.Requests[2].StartTime);
            Assert.Equal(RdsWaitInsightsIngestor.ReadGapNote, next.ReadGapNote);

            clock = now.AddMinutes(6);
            var later = await ingestor.IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);
            Assert.Equal(2 + 24, pi.Requests.Count);
            Assert.Equal(pi.Requests[13].EndTime, pi.Requests[14].StartTime);
            Assert.Null(later.ReadGapNote);
        });
    }

    [Fact]
    public async Task AFailureInTheSecondWindow_KeepsTheFirst_AndTheNextRunContinuesAfterIt()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var now = WholeSecondsNow();
            var end = now - RdsWaitInsightsIngestor.SettleMargin;
            await SeedStoredEndAsync(connection, end.AddMinutes(-40), ct);
            var pi = new StubPi { AlignedEnd = now, FailAtRequest = 2 };

            await Assert.ThrowsAsync<PiMetricsUnavailableException>(
                () => Ingestor(postgres, new StubRds(), pi, now).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct));
            Assert.Equal([(end.AddMinutes(-40), end.AddMinutes(-25))], await StoredWindowsAsync(connection, end.AddMinutes(-40), ct));

            /* A new ingestor, as after a restart: the stored end alone says where to go on. */
            var outcome = await Ingestor(postgres, new StubRds(), pi, now).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);

            Assert.Equal(6, outcome.Rows);
            Assert.Equal(
                [(end.AddMinutes(-40), end.AddMinutes(-25)), (end.AddMinutes(-25), end.AddMinutes(-10)), (end.AddMinutes(-10), end)],
                await StoredWindowsAsync(connection, end.AddMinutes(-40), ct));
            await using var count = new NpgsqlCommand("SELECT count(*) FROM collect.pg_wait_insights WHERE server_id = $1", connection);
            count.Parameters.AddWithValue(ServerId);
            Assert.Equal(1L + 9, await count.ExecuteScalarAsync(ct));
        });
    }

    private static DateTime WholeSecondsNow()
    {
        var now = DateTime.UtcNow;
        return new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);
    }

    /// <summary>One row with no load whose window ends at <paramref name="windowEnd"/>: what an earlier run left behind.</summary>
    private static async Task SeedStoredEndAsync(NpgsqlConnection connection, DateTime windowEnd, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand(
            """
            INSERT INTO collect.pg_wait_insights
              (collection_id, collection_time, server_id, server_name, window_start, window_end, sql_id, sql_text, wait_event_type, wait_event, active_sessions)
            VALUES (1, $3, $1, $2, $4, $5, 'seed', 'SELECT 1', 'CPU', 'CPU', 0)
            """, connection);
        var naive = DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified);
        insert.Parameters.AddWithValue(ServerId);
        insert.Parameters.AddWithValue(ServerName);
        insert.Parameters.AddWithValue(naive + RdsWaitInsightsIngestor.SettleMargin);
        insert.Parameters.AddWithValue(naive.AddMinutes(-15));
        insert.Parameters.AddWithValue(naive);
        await insert.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The distinct stored windows that start at or after <paramref name="from"/>, oldest first.</summary>
    private static async Task<List<(DateTime, DateTime)>> StoredWindowsAsync(NpgsqlConnection connection, DateTime from, CancellationToken ct)
    {
        await using var query = new NpgsqlCommand(
            "SELECT DISTINCT window_start, window_end FROM collect.pg_wait_insights WHERE server_id = $1 AND window_start >= $2 ORDER BY 1", connection);
        query.Parameters.AddWithValue(ServerId);
        query.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        var windows = new List<(DateTime, DateTime)>();
        await using var reader = await query.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            windows.Add((DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc), DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc)));
        }

        return windows;
    }

    /// <summary>
    /// #12179 review, #4966: Performance Insights answers on any row, so a window that starts before its first row says where its coverage starts, the way the
    /// sampler's answer does, and the sampler's rows are not merged in.
    /// </summary>
    [Fact]
    public async Task APerformanceInsightsAnswer_SaysWhereItsCoverageOfTheWindowStarts()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var now = DateTime.UtcNow;
            await Ingestor(postgres, new StubRds(), new StubPi { AlignedEnd = now }, now).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);

            /* The rows were collected just now, so a 24-hour window starts hours before the first of them. */
            var json = JsonDocument.Parse(await DarlingMcpPgWaitSamplingTools.GetPgWaitSampling(postgres, ServerName, hours_back: 24, limit: 5, cancellationToken: ct)).RootElement;
            Assert.Equal("performance_insights", json.GetProperty("source").GetString());
            Assert.True(json.GetProperty("window_truncated").GetBoolean());
            Assert.False(string.IsNullOrEmpty(json.GetProperty("effective_start").GetString()));
            Assert.Contains("pg_wait_insights", json.GetProperty("truncation_note").GetString());
        });
    }

    /// <summary>#12179 review, #11776: a Performance Insights read the store deadline stops answers <c>timed_out</c>, as the sampler's read does, not an error.</summary>
    [Fact]
    public async Task APerformanceInsightsReadTheDeadlineStops_AnswersTimedOut_NotAnError()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            /* The same cancel the store's deadline raises, made short: a server statement timeout, with the table held so the read waits. */
            var builder = new NpgsqlConnectionStringBuilder(cs) { Options = "-c statement_timeout=1000" };
            await using var shortDeadline = NpgsqlDataSource.Create(builder.ConnectionString);

            await using var holder = new NpgsqlConnection(cs);
            await holder.OpenAsync(ct);
            await using var transaction = await holder.BeginTransactionAsync(ct);
            await DarlingMcpTestData.ExecAsync(holder, ct, "LOCK TABLE collect.pg_wait_insights IN ACCESS EXCLUSIVE MODE");

            try
            {
                var json = JsonDocument.Parse(await DarlingMcpPgWaitSamplingTools.GetPgWaitSampling(shortDeadline, ServerName, hours_back: 24, cancellationToken: ct)).RootElement;
                Assert.Equal("timed_out", json.GetProperty("status").GetString());
            }
            finally
            {
                await transaction.RollbackAsync(ct);
            }
        });
    }

    private const string SleepStatement = "SELECT pg_sleep(?)";

    /// <summary>The wait sampler's sleep as Performance Insights stores it: the statement, a line break and the service's marker comment (#12293).</summary>
    private static readonly string ServiceSleepStatement = SleepStatement + "\n" + PerformanceMonitor.Collectors.PgOwnStatement.Marker;

    /// <summary>One stored Performance Insights row of the 300-second collection window ending at <paramref name="at"/>. Its load is <paramref name="sessions"/> times 300 session-seconds.</summary>
    private static Task SeedInsightsRowAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, string sqlId, string? sqlText, string eventType, string wait, double sessions) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.pg_wait_insights
                  (collection_id, collection_time, server_id, server_name, window_start, window_end, sql_id, sql_text, wait_event_type, wait_event, active_sessions)
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            PerformanceMonitor.Collectors.CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName,
            DarlingMcpTestData.Naive(at.AddMinutes(-5)), DarlingMcpTestData.Naive(at), sqlId, sqlText, eventType, wait, sessions);

    /// <summary>
    /// #12293: the service's own statements are on neither the page nor the window's total. The wait sampler's sleep is the largest load in the window, so it would lead
    /// the page and make most of the total. Each share is of the ordinary statement and the application's own sleep, which has the same text without the marker and stays.
    /// </summary>
    [Fact]
    public async Task TheServicesOwnStatement_IsOnNeitherThePageNorTheWindowTotal()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-10);
            await SeedInsightsRowAsync(connection, ct, at, "S-ORDERS", "SELECT * FROM orders WHERE id = ?", "CPU", "CPU", 0.5);
            await SeedInsightsRowAsync(connection, ct, at, "S-SAMPLER", ServiceSleepStatement, "Timeout", "PgSleep", 2.0);
            await SeedInsightsRowAsync(connection, ct, at, "S-APP-SLEEP", SleepStatement, "Timeout", "PgSleep", 0.25);

            var page = await DarlingPgWaitSamplingReader.GetPgWaitInsightsPageAsync(postgres, ServerId, at.AddHours(-1), at.AddHours(1), 10, ct);
            Assert.Equal(2, page.Rows.Count);
            Assert.Equal("S-ORDERS", page.Rows[0].SqlId);
            Assert.Equal("S-APP-SLEEP", page.Rows[1].SqlId);
            Assert.Equal(150.0, page.Rows[0].SessionSeconds, 3);
            Assert.Equal(75.0, page.Rows[1].SessionSeconds, 3);
            Assert.Equal(225.0, page.WindowTotalSessionSeconds, 3);

            var json = JsonDocument.Parse(await DarlingMcpPgWaitSamplingTools.GetPgWaitSampling(postgres, ServerName, hours_back: 1, limit: 10, cancellationToken: ct)).RootElement;
            Assert.Equal("performance_insights", json.GetProperty("source").GetString());
            Assert.Equal(225.0, json.GetProperty("total_session_seconds").GetDouble(), 3);
            var waits = json.GetProperty("waits");
            Assert.Equal(2, waits.GetArrayLength());
            Assert.Equal("S-ORDERS", waits[0].GetProperty("statement_id").GetString());
            Assert.Equal(66.7, waits[0].GetProperty("pct_of_load").GetDouble(), 1);
            Assert.Equal("S-APP-SLEEP", waits[1].GetProperty("statement_id").GetString());
            Assert.Equal(33.3, waits[1].GetProperty("pct_of_load").GetDouble(), 1);
        });
    }

    /// <summary>#12293: white space after the marker does not hide a service statement, and a row with no text at all is not one, so it stays.</summary>
    [Fact]
    public async Task AMarkerFollowedByWhiteSpace_IsLeftOutToo_AndARowWithNoText_IsKept()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-10);
            await SeedInsightsRowAsync(connection, ct, at, "S-ORDERS", "SELECT * FROM orders WHERE id = ?", "CPU", "CPU", 0.5);
            await SeedInsightsRowAsync(connection, ct, at, "S-SAMPLER", ServiceSleepStatement + " \r\n\t ", "Timeout", "PgSleep", 2.0);
            await SeedInsightsRowAsync(connection, ct, at, "S-NO-TEXT", null, "IO", "DataFileRead", 0.25);

            var page = await DarlingPgWaitSamplingReader.GetPgWaitInsightsPageAsync(postgres, ServerId, at.AddHours(-1), at.AddHours(1), 10, ct);
            Assert.Equal(2, page.Rows.Count);
            Assert.Equal("S-ORDERS", page.Rows[0].SqlId);
            Assert.Equal("S-NO-TEXT", page.Rows[1].SqlId);
            Assert.Null(page.Rows[1].SqlText);
            Assert.Equal(75.0, page.Rows[1].SessionSeconds, 3);
            Assert.Equal(225.0, page.WindowTotalSessionSeconds, 3);
        });
    }

    /// <summary>
    /// #12293: Performance Insights answers a window only when it holds a stored row that is not the service's own. A window whose only stored rows are the service's own
    /// leaves the page and its total empty and answers from the sampler, with the sampler's rows.
    /// </summary>
    [Fact]
    public async Task AWindowOfOnlyTheServicesOwnStoredRows_AnswersFromTheSampler_WithTheSamplersRows()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var now = DateTime.UtcNow;
            var at = now.AddMinutes(-10);
            await SeedInsightsRowAsync(connection, ct, at.AddMinutes(-5), "S-SAMPLER", ServiceSleepStatement, "Timeout", "PgSleep", 1.0);
            await SeedInsightsRowAsync(connection, ct, at, "S-SAMPLER", ServiceSleepStatement, "Timeout", "PgSleep", 1.0);
            await SeedSamplerRowsAsync(connection, ct, now);

            var page = await DarlingPgWaitSamplingReader.GetPgWaitInsightsPageAsync(postgres, ServerId, now.AddHours(-1), now.AddHours(1), 10, ct);
            Assert.Empty(page.Rows);
            Assert.Equal(0.0, page.WindowTotalSessionSeconds, 3);

            AssertSamplerAnswer(await ToolAsync(postgres, ct));
        });
    }

    /// <summary>
    /// #12293: the probe behind <c>StatementWaitsRead.InsightsRows</c> counts only a stored row that is not the service's own, so "Performance Insights has waits for this
    /// window" is said only when the wait read would show some.
    /// </summary>
    [Fact]
    public async Task TheInsightsProbe_CountsAnApplicationsRow_AndNotTheServicesOwn()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-10);
            await SeedInsightsRowAsync(connection, ct, at.AddMinutes(-5), "S-SAMPLER", ServiceSleepStatement, "Timeout", "PgSleep", 1.0);
            await SeedInsightsRowAsync(connection, ct, at, "S-SAMPLER", ServiceSleepStatement, "Timeout", "PgSleep", 1.0);
            Assert.False(await DarlingPgWaitSamplingReader.HasInsightsRowsAsync(postgres, ServerId, at.AddHours(-1), at.AddHours(1), ct));

            await SeedInsightsRowAsync(connection, ct, at, "S-ORDERS", "SELECT * FROM orders WHERE id = ?", "CPU", "CPU", 0.5);
            Assert.True(await DarlingPgWaitSamplingReader.HasInsightsRowsAsync(postgres, ServerId, at.AddHours(-1), at.AddHours(1), ct));
        });
    }

    [Fact]
    public async Task RefusedGrant_StoresNothing_AndTheSamplerAnswerNamesTheGrant()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var pi = new StubPi { Fault = new PiModel.NotAuthorizedException(IamAnswer) };

            var ex = await Assert.ThrowsAsync<PiMetricsUnavailableException>(() =>
                Ingestor(postgres, new StubRds(), pi, DateTime.UtcNow).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct));
            Assert.True(ex.IsAuthorizationFailure);

            var page = await DarlingPgWaitSamplingReader.GetPgWaitInsightsPageAsync(
                postgres, ServerId, DateTime.UtcNow.AddHours(-1), DateTime.UtcNow.AddHours(1), 10, ct);
            Assert.Empty(page.Rows);

            /* The tool then answers from the sampler, and says which source and why. */
            var note = DarlingMcpPgWaitSamplingTools.InsightsNote("PERMISSIONS");
            Assert.Contains("pi:DescribeDimensionKeys", note);
            var json = JsonDocument.Parse(DarlingMcpPgWaitSamplingTools.BuildWaitSamplingJson(
                ServerName, 24, new DarlingPgWaitSamplingReader.PgWaitSamplingPage(new List<DarlingPgWaitSamplingReader.PgWaitSamplingRow>(), 0), 20, insightsNote: note)).RootElement;
            Assert.Equal("sampler", json.GetProperty("source").GetString());
            Assert.Equal(note, json.GetProperty("performance_insights").GetString());
        });
    }

    [Fact]
    public async Task PerformanceInsightsOff_IsASetupState_NotAFailure()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var pi = new StubPi();
            var rds = new StubRds { PerformanceInsightsEnabled = false };

            await Assert.ThrowsAsync<PerformanceInsightsOffException>(() =>
                Ingestor(postgres, rds, pi, DateTime.UtcNow).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct));

            Assert.Empty(pi.Requests);
            Assert.Contains("instance", DarlingMcpPgWaitSamplingTools.InsightsNote("EXTENSION_MISSING"));
            Assert.Null(DarlingMcpPgWaitSamplingTools.InsightsNote("SUCCESS"));
        });
    }

    /// <summary>
    /// #12300: an instance whose describe answer reports Performance Insights off stores the waits sentence, not the CPU collector's, and the
    /// Performance Insights call is never made.
    /// </summary>
    [Fact]
    public async Task DescribeReportsOff_RaisesTheWaitsSentence_NotTheCpuSentence()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var pi = new StubPi();
            var rds = new StubRds { PerformanceInsightsEnabled = false };

            var ex = await Assert.ThrowsAsync<PerformanceInsightsOffException>(() =>
                Ingestor(postgres, rds, pi, DateTime.UtcNow).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct));

            Assert.Equal(PerformanceInsightsOffException.WaitsSentence, ex.Message);
            Assert.NotEqual(PerformanceInsightsOffException.Sentence, ex.Message);
            Assert.IsType<PerformanceInsightsOffException>(ex.InnerException);
            Assert.Empty(pi.Requests);
        });
    }

    /// <summary>#12300: the Performance Insights call answering off, with a describe that omits the field, raises the waits sentence too.</summary>
    [Fact]
    public async Task PerformanceInsightsAnswersOff_RaisesTheWaitsSentence()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            /* The not-authorized type with no IAM action in its text is the answer an instance with Performance Insights off gives. */
            var pi = new StubPi { Fault = new PiModel.NotAuthorizedException("The specified resource is not authorized for this account") };
            var rds = new StubRds { PerformanceInsightsEnabled = null };

            var ex = await Assert.ThrowsAsync<PerformanceInsightsOffException>(() =>
                Ingestor(postgres, rds, pi, DateTime.UtcNow).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct));

            Assert.Equal(PerformanceInsightsOffException.WaitsSentence, ex.Message);
            Assert.NotEqual(PerformanceInsightsOffException.Sentence, ex.Message);
            Assert.Single(pi.Requests);
        });
    }

    private static async Task<(string SqlId, string SqlText)[]> StoredRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT sql_id, sql_text FROM collect.pg_wait_insights WHERE server_id = $1 ORDER BY sql_id", connection);
        command.Parameters.AddWithValue(ServerId);
        var found = new List<(string, string)>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            found.Add((reader.GetString(0), reader.GetString(1)));
        }

        return found.ToArray();
    }

    /// <summary>
    /// #12293: the collector leaves the service's own statement out of what it stores. Of three statements in the answer, the wait sampler's sleep (marker last) is one:
    /// the other two are stored, and the application's own sleep, which has the same text without the marker, is one of them. The request still asks for 25.
    /// </summary>
    [Fact]
    public async Task TheServicesOwnStatement_IsNotStored_AndAnApplicationsSleepIs()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var t0 = new DateTime(2026, 12, 1, 10, 0, 0, DateTimeKind.Utc);
            var pi = new StubPi { AlignedEnd = t0 };
            pi.Keys = new List<PiModel.DimensionKeyDescription>
            {
                pi.Statement("S-ORDERS", "SELECT * FROM orders WHERE id = ?", 0.5),
                pi.Statement("S-SAMPLER", ServiceSleepStatement, 2.0),
                pi.Statement("S-APP-SLEEP", SleepStatement, 0.25),
            };

            var outcome = await Ingestor(postgres, new StubRds(), pi, t0).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);

            Assert.Equal(RdsWaitInsightsIngestor.TopStatements, Assert.Single(pi.Requests).GroupBy.Limit);
            Assert.Equal(2, outcome.Rows);
            var stored = await StoredRowsAsync(connection, ct);
            Assert.Equal(new[] { "S-APP-SLEEP", "S-ORDERS" }, stored.Select(r => r.SqlId).ToArray());
            Assert.DoesNotContain(stored, r => PerformanceMonitor.Collectors.PgOwnStatement.IsOwn(r.SqlText));
        });
    }

    /// <summary>#12293: white space after the marker does not keep a service statement in, and a key with no statement text is not one, so it is stored.</summary>
    [Fact]
    public async Task AMarkerFollowedByWhiteSpace_IsNotStored_AndAKeyWithNoText_IsStored()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var t0 = new DateTime(2026, 12, 1, 10, 0, 0, DateTimeKind.Utc);
            var pi = new StubPi { AlignedEnd = t0 };
            pi.Keys = new List<PiModel.DimensionKeyDescription>
            {
                pi.Statement("S-ORDERS", "SELECT * FROM orders WHERE id = ?", 0.5),
                pi.Statement("S-SAMPLER", ServiceSleepStatement + " \r\n\t ", 2.0),
                pi.Statement("S-NO-TEXT", null, 0.25),
            };

            var outcome = await Ingestor(postgres, new StubRds(), pi, t0).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);

            Assert.Equal(2, outcome.Rows);
            Assert.Equal(new[] { "S-NO-TEXT", "S-ORDERS" }, (await StoredRowsAsync(connection, ct)).Select(r => r.SqlId).ToArray());
        });
    }

    /// <summary>
    /// #12293: an answer whose only statement is the service's own is a successful read of nothing to store: no row is written and the run is not a failure.
    /// The read for the window then answers from the sampler.
    /// </summary>
    [Fact]
    public async Task AnAnswerOfOnlyTheServicesOwnStatement_StoresNoRow_AndTheReadAnswersFromTheSampler()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var t0 = new DateTime(2026, 12, 1, 10, 0, 0, DateTimeKind.Utc);
            var pi = new StubPi { AlignedEnd = t0 };
            pi.Keys = new List<PiModel.DimensionKeyDescription> { pi.Statement("S-SAMPLER", ServiceSleepStatement, 2.0, 1.0) };

            var outcome = await Ingestor(postgres, new StubRds(), pi, t0).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);

            Assert.True(outcome.SourceReached);
            Assert.Equal(0, outcome.Rows);
            Assert.Empty(await StoredRowsAsync(connection, ct));

            await SeedSamplerRowsAsync(connection, ct, DateTime.UtcNow);
            AssertSamplerAnswer(await ToolAsync(postgres, ct));
        });
    }

    /// <summary>
    /// #12293: a window with a successful run and no stored row answers from the sampler, whatever the run log says: a run can make no Performance Insights call at all, and its
    /// rows can be gone while the log stays. The sampler's rows are on the answer.
    /// </summary>
    [Fact]
    public async Task AWindowWithASuccessfulRunAndNoRow_AnswersFromTheSampler()
    {
        var cs = ConnectionString;
        if (string.IsNullOrEmpty(cs))
        {
            return;
        }

        await WithStoreAsync(cs, async (postgres, connection, ct) =>
        {
            var now = DateTime.UtcNow;
            await SeedRunAsync(connection, ct, now.AddMinutes(-10), "SUCCESS");
            await SeedSamplerRowsAsync(connection, ct, now);

            var page = await DarlingPgWaitSamplingReader.GetPgWaitInsightsPageAsync(postgres, ServerId, now.AddHours(-1), now.AddHours(1), 10, ct);
            Assert.Empty(page.Rows);

            AssertSamplerAnswer(await ToolAsync(postgres, ct));
        });
    }

    private const long SamplerQueryId = 7001;

    /// <summary>Two cumulative captures of one extension-sampled series (100, then 160) 30 and 10 minutes before <paramref name="now"/>: the window gains 60 samples.</summary>
    private static async Task SeedSamplerRowsAsync(NpgsqlConnection connection, CancellationToken ct, DateTime now)
    {
        foreach (var (at, count) in new[] { (now.AddMinutes(-30), 100L), (now.AddMinutes(-10), 160L) })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.pg_wait_sampling
                      (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count)
                  VALUES ($1, $2, $3, $4, 'IO', 'DataFileRead', $5, $6, 10, 1)",
                PerformanceMonitor.Collectors.CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, SamplerQueryId, count);
        }
    }

    private static async Task<JsonElement> ToolAsync(NpgsqlDataSource postgres, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpPgWaitSamplingTools.GetPgWaitSampling(postgres, ServerName, hours_back: 1, limit: 10, cancellationToken: ct)).RootElement;

    private static void AssertSamplerAnswer(JsonElement json)
    {
        Assert.Equal("sampler", json.GetProperty("source").GetString());
        var waits = json.GetProperty("waits");
        Assert.Equal(1, waits.GetArrayLength());
        Assert.Equal(SamplerQueryId.ToString(System.Globalization.CultureInfo.InvariantCulture), waits[0].GetProperty("queryid").GetString());
        Assert.Equal(60, waits[0].GetProperty("samples").GetInt64());
    }

    /// <summary>One <c>pg_wait_insights</c> run in <c>collection_log</c> at <paramref name="at"/> with the given status and no rows.</summary>
    private static Task SeedRunAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at, string status) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
              VALUES ($1, $2, $3, 'pg_wait_insights', $4, 12, $5, 0)",
            PerformanceMonitor.Collectors.CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(at), status);

    private static async Task WithStoreAsync(
        string cs, Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await body(postgres, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs, bodySucceeded, DeleteRowsAsync);
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_wait_insights WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.pg_wait_sampling WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collector_state WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }
}
