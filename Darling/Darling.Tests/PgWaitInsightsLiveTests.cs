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

        public override Task<DescribeDBInstancesResponse> DescribeDBInstancesAsync(
            DescribeDBInstancesRequest request, CancellationToken cancellationToken = default) =>
            Task.FromResult(new DescribeDBInstancesResponse
            {
                DBInstances = new List<DBInstance> { new() { DbiResourceId = "db-EXAMPLE", PerformanceInsightsEnabled = PerformanceInsightsEnabled } },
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

        public List<PiModel.DescribeDimensionKeysRequest> Requests { get; } = new();

        public DateTime AlignedEnd { get; set; }

        public override Task<PiModel.DescribeDimensionKeysResponse> DescribeDimensionKeysAsync(
            PiModel.DescribeDimensionKeysRequest request, CancellationToken cancellationToken = default)
        {
            Requests.Add(request);

            if (Fault is not null)
            {
                throw Fault;
            }

            PiModel.DimensionKeyDescription Statement(string id, string text, params double[] load) => new()
            {
                Dimensions = new Dictionary<string, string> { ["db.sql_tokenized.id"] = id, ["db.sql_tokenized.statement"] = text },
                Partitions = load.ToList(),
                Total = load.Sum(),
            };

            return Task.FromResult(new PiModel.DescribeDimensionKeysResponse
            {
                AlignedStartTime = request.StartTime,
                AlignedEndTime = AlignedEnd,
                PartitionKeys = new List<PiModel.ResponsePartitionKey>
                {
                    new PiModel.ResponsePartitionKey { Dimensions = new Dictionary<string, string> { ["db.wait_event.name"] = "DataFileRead", ["db.wait_event.type"] = "IO" } },
                    new PiModel.ResponsePartitionKey { Dimensions = new Dictionary<string, string> { ["db.wait_event.name"] = "CPU", ["db.wait_event.type"] = "CPU" } },
                },
                Keys = new List<PiModel.DimensionKeyDescription>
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
            Assert.Equal("db.wait_event", request.PartitionBy.Group);

            /* The next window starts where the stored one ended, five minutes (300 s) later. */
            pi.AlignedEnd = t0.AddMinutes(5);
            var second = await Ingestor(postgres, rds, pi, t0.AddMinutes(5)).IngestAsync(ServerId, ServerName, InstanceHost, cancellationToken: ct);
            Assert.Equal(3, second.Rows);
            Assert.Equal(t0, pi.Requests[1].StartTime!.Value.ToUniversalTime());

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
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collector_state WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }
}
