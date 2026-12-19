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
using System.Text;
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
/// #12120: the slow-statement cap of the RDS log route is the cycle's. A cycle reads up to
/// <see cref="RdsLogSource.MaxPassesPerCycle"/> passes, and the cap used to apply to each pass, so one cycle could store four times
/// <see cref="PgSlowStatementCap.MaxRowsPerCycle"/> rows while the setting and the docs say 500 a cycle.
/// </summary>
public sealed class RdsLogSlowStatementCycleCapTests
{
    private const string Host = "solo.abc123.us-east-1.rds.amazonaws.com";
    private const string DeadStore = "Host=127.0.0.1;Port=1;Username=none;Password=none;Database=none;Timeout=1";
    private const string Older = "error/postgresql.log.2026-08-25-17";
    private const string Newest = "error/postgresql.log.2026-08-25-18";
    private const string Prefix = "2026-08-26 22:25:25.100 UTC:192.0.2.10(52345):app_rw@app_db:[1550]:";

    /// <summary>Hands out the queued bodies one per download, with a fresh marker each, and reports more pending on the older file
    /// only while <see cref="OlderPending"/> is set.</summary>
    private sealed class QueuedRds : AmazonRDSClient
    {
        private readonly Queue<string> _bodies;
        private int _markers;

        public QueuedRds(IEnumerable<string> bodies)
            : base(new Amazon.Runtime.BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1)
        {
            _bodies = new Queue<string>(bodies);
        }

        public string[] Listed { get; set; } = new[] { Older };
        public bool OlderPending { get; set; }
        public List<DownloadDBLogFilePortionRequest> Downloads { get; } = new();

        public override Task<DescribeDBLogFilesResponse> DescribeDBLogFilesAsync(
            DescribeDBLogFilesRequest request, CancellationToken cancellationToken = default)
            => Task.FromResult(new DescribeDBLogFilesResponse
            {
                DescribeDBLogFiles = Listed
                    .Select((name, i) => new DescribeDBLogFilesDetails { LogFileName = name, LastWritten = 1000L * (i + 1) })
                    .ToList(),
            });

        public override Task<DownloadDBLogFilePortionResponse> DownloadDBLogFilePortionAsync(
            DownloadDBLogFilePortionRequest request, CancellationToken cancellationToken = default)
        {
            Downloads.Add(request);
            return Task.FromResult(new DownloadDBLogFilePortionResponse
            {
                LogFileData = _bodies.Count > 0 ? _bodies.Dequeue() : string.Empty,
                Marker = "M" + (++_markers),
                AdditionalDataPending = OlderPending && request.LogFileName == Older,
            });
        }
    }

    private static string SlowLines(int from, int to)
    {
        var body = new StringBuilder();
        for (var i = from; i <= to; i++)
        {
            body.Append(Prefix).Append("LOG:  duration: ").Append(i % 97 + 1).Append(".000 ms  statement: SELECT ").Append(i).Append(" FROM orders\n");
        }

        return body.ToString();
    }

    /// <summary>
    /// One cycle of four passes that together read 1,200 slow statements stores 500 and counts the rest as left out on the outcome the
    /// runner records (the existing slow-statement signal). The next cycle reads on from where the last pass stopped, stores what it finds
    /// with a fresh allowance, and no row is stored twice. Fails on a cap applied to each pass, which stores 4 x 300.
    /// </summary>
    [Fact]
    public async Task TheCapIsTheCyclesAcrossPasses_AndTheNextCycleResumesWhereTheLastStopped()
    {
        const int PerPass = 300;
        var client = new QueuedRds(new[]
        {
            string.Empty,
            SlowLines(1, PerPass), SlowLines(301, 600), SlowLines(601, 900), SlowLines(901, 1200),
            SlowLines(1201, 1210), SlowLines(1211, 1220),
        });

        var stored = new List<PgLogEvent>();
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var ingestor = new RdsLogEventIngestor(store, TestLogHashKeys.Fixed, new RdsLogSource(_ => client))
        {
            RowWriter = (rows, _) =>
            {
                stored.AddRange(rows);
                return Task.FromResult(rows.Count);
            },
        };

        await ingestor.IngestAsync(1, "s", Host, logTimezoneIsUtc: true);

        client.Listed = new[] { Older, Newest };
        client.OlderPending = true;
        client.Downloads.Clear();

        var busy = await ingestor.IngestAsync(1, "s", Host, logTimezoneIsUtc: true);

        Assert.Equal(RdsLogSource.MaxPassesPerCycle, client.Downloads.Count);
        Assert.Equal(PgSlowStatementCap.MaxRowsPerCycle, busy.Rows);
        Assert.Equal(PgSlowStatementCap.MaxRowsPerCycle, stored.Count);
        Assert.Equal(4 * PerPass - PgSlowStatementCap.MaxRowsPerCycle - 1, busy.SlowStatementsDropped);

        client.OlderPending = false;
        client.Downloads.Clear();
        stored.Clear();

        var quiet = await ingestor.IngestAsync(1, "s", Host, logTimezoneIsUtc: true);

        Assert.Equal("M5", client.Downloads[0].Marker);
        Assert.Equal(Older, client.Downloads[0].LogFileName);
        Assert.Equal(Newest, client.Downloads[1].LogFileName);
        Assert.Equal(0, quiet.SlowStatementsDropped);
        Assert.Equal(21, quiet.Rows);
        Assert.Equal(21, stored.Select(e => e.RawLineHash).Distinct().Count());
    }
}
