/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Amazon.RDS;
using Amazon.RDS.Model;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12048: an Aurora target that lists csvlog in <c>log_destination</c> is read through the RDS plan route's csv file, and the plan is attributed
/// to its statement by the record's own <c>query_id</c> column, so no <c>%Q</c> in <c>log_line_prefix</c> is needed. The tests drive that route with a
/// fake RDS client and a row writer that keeps the rows in memory, so no store, no AWS call and no server version is involved.
///
/// <para>Two facts the readiness text now relies on: a csv plan record is stored under the id the record carries, and a plan-shaped record that a
/// PL/pgSQL <c>RAISE LOG</c> wrote (the #4058 imitation, which carries whatever <c>query_id</c> its author chose) is never stored.</para>
/// </summary>
public sealed class AuroraCsvlogPlanRouteTests
{
    private const string DeadStore = "Host=127.0.0.1;Port=1;Username=none;Password=none;Database=none;Timeout=15";
    private const string Host = "solo.abc123.us-east-1.rds.amazonaws.com";
    private const string StderrFile = "error/postgresql.log.2026-08-26-15";
    private const string CsvFile = StderrFile + ".csv";
    private const long RecordQueryId = -3560200806914842915;
    private const string RaiseContext = "\"PL/pgSQL function raise_fake_plan(text) line 3 at RAISE\"";

    /* A real auto_explain csvlog record, the shape RdsPlanIngestorTests builds on. The context column is the fifth field after the message. */
    private static string PlanRecord(string contextField) =>
        "2026-09-24 04:29:03.817 UTC,\"postgres\",\"postgres\",352,\"[local]\",6ab4a70f.160,1,\"SELECT\","
        + "2026-09-24 04:29:03 UTC,6/2,781,LOG,00000,\"duration: 0.020 ms  plan:\n"
        + "{\n"
        + "  \"\"Plan\"\": {\n"
        + "    \"\"Node Type\"\": \"\"Seq Scan\"\",\n"
        + "    \"\"Relation Name\"\": \"\"plan_capture_c3\"\"\n"
        + "  }\n"
        + "}\",,,,," + contextField + ",,,,\"psql\",\"client backend\",," + RecordQueryId + "\n";

    private sealed class CsvFakeRds : AmazonRDSClient
    {
        public CsvFakeRds(string csvBody) : base(new Amazon.Runtime.BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1) => CsvBody = csvBody;

        public List<DownloadDBLogFilePortionRequest> Downloads { get; } = new();

        public string CsvBody { get; }

        public override Task<DescribeDBLogFilesResponse> DescribeDBLogFilesAsync(
            DescribeDBLogFilesRequest request, CancellationToken cancellationToken = default)
            => Task.FromResult(new DescribeDBLogFilesResponse
            {
                DescribeDBLogFiles = new List<DescribeDBLogFilesDetails>
                {
                    new() { LogFileName = StderrFile, LastWritten = 9999 },
                    new() { LogFileName = CsvFile, LastWritten = 10000 },
                },
            });

        public override Task<DownloadDBLogFilePortionResponse> DownloadDBLogFilePortionAsync(
            DownloadDBLogFilePortionRequest request, CancellationToken cancellationToken = default)
        {
            Downloads.Add(request);

            return Task.FromResult(new DownloadDBLogFilePortionResponse
            {
                LogFileData = request.LogFileName.EndsWith(".csv", StringComparison.Ordinal) ? CsvBody : "stderr body",
                Marker = "MARKER-1",
                AdditionalDataPending = false,
            });
        }
    }

    private static async Task<(RdsIngestOutcome Outcome, List<PgPlanCaptureCollector.Row> Stored, CsvFakeRds Client)> IngestAsync(string csvBody)
    {
        var stored = new List<PgPlanCaptureCollector.Row>();
        var client = new CsvFakeRds(csvBody);

        await using var store = NpgsqlDataSource.Create(DeadStore);
        var ingestor = new RdsPlanIngestor(store, new RdsLogSource(_ => client))
        {
            RowWriter = (rows, _) =>
            {
                stored.AddRange(rows);
                return Task.FromResult(rows.Count);
            },
        };

        var outcome = await ingestor.IngestAsync(1, "target-a", Host, pgLogUsesCsvlog: true);
        return (outcome, stored, client);
    }

    [Fact]
    public async Task ACsvPlanRecord_IsStoredThroughTheRdsRoute_UnderTheQueryIdTheRecordCarries()
    {
        var (outcome, stored, client) = await IngestAsync(PlanRecord(string.Empty));

        var row = Assert.Single(stored);
        Assert.Equal(RecordQueryId, row.QueryId);
        Assert.Equal(1, outcome.Rows);
        Assert.Equal(0, outcome.ForgedCaptures);
        Assert.Equal(CsvFile, Assert.Single(client.Downloads).LogFileName);
    }

    [Fact]
    public async Task ARaiseLogImitationOfAPlanRecord_IsNotStored_AndIsCountedAsForged()
    {
        var (outcome, stored, _) = await IngestAsync(PlanRecord(RaiseContext));

        Assert.Empty(stored);
        Assert.Equal(0, outcome.Rows);
        Assert.Equal(1, outcome.ForgedCaptures);
    }
}
