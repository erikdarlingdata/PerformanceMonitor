/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Amazon.RDS;
using Amazon.RDS.Model;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;

namespace Darling.Tests;

/// <summary>
/// #12603: the scripted RDS client, the csvlog records and the three csvlog ingestors the discard-count tests read through.
/// </summary>
internal static class RdsCsvlogDiscardSupport
{
    internal const string DeadStore = "Host=127.0.0.1;Port=1;Username=none;Password=none;Database=none;Timeout=1";
    internal const string Host = "solo.abc123.us-east-1.rds.amazonaws.com";
    internal const string StderrFile = "error/postgresql.log.2026-09-24-04";
    internal const string FileA = "error/postgresql.log.2026-09-24-05.csv";
    internal const string FileB = "error/postgresql.log.2026-09-24-06.csv";

    /* A failed-login record whose log_time second is its own. */
    internal static string Failed(int second) =>
        "2026-09-24 01:54:" + second.ToString("D2", CultureInfo.InvariantCulture) + ".008 UTC,\"nosuchuser\",\"postgres\",83,"
        + "\"::1:35192\",6ab482e3.53,1,\"startup\",2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"role does not exist\","
        + ",,,,,,,,\"\",\"client backend\",,0\n";

    /* A read can stop anywhere in a record. The cut is after the record's first quoted field, and RestOf is what follows it, '\n' included. */
    private static int CutOf(string record) => record.IndexOf(",\"", 30, StringComparison.Ordinal) + 1;

    internal static string HeadOf(string record) => record[..CutOf(record)];

    internal static string RestOf(string record) => record[CutOf(record)..];

    /* The stderr file is the OLDEST entry, so the stale-csv check never fires. */
    internal static List<DescribeDBLogFilesDetails> Listing(params string[] csvFiles)
    {
        var files = new List<DescribeDBLogFilesDetails> { new() { LogFileName = StderrFile, LastWritten = 1000 } };
        for (var i = 0; i < csvFiles.Length; i++)
        {
            files.Add(new() { LogFileName = csvFiles[i], LastWritten = 2000 + i });
        }

        return files;
    }

    /// <summary>A listing a test sets between cycles, and a script of (body, pending, marker) answers served in order.</summary>
    internal sealed class ScriptedRds : AmazonRDSClient
    {
        public ScriptedRds(params (string Body, bool Pending, string? Marker)[] script)
            : base(new Amazon.Runtime.BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1)
        {
            Script = new Queue<(string, bool, string?)>(script);
        }

        public List<DescribeDBLogFilesDetails> Files { get; set; } = Listing(FileA);

        public Queue<(string Body, bool Pending, string? Marker)> Script { get; }

        public List<DownloadDBLogFilePortionRequest> Downloads { get; } = new();

        public override Task<DescribeDBLogFilesResponse> DescribeDBLogFilesAsync(
            DescribeDBLogFilesRequest request, CancellationToken cancellationToken = default)
            => Task.FromResult(new DescribeDBLogFilesResponse { DescribeDBLogFiles = Files });

        public override Task<DownloadDBLogFilePortionResponse> DownloadDBLogFilePortionAsync(
            DownloadDBLogFilePortionRequest request, CancellationToken cancellationToken = default)
        {
            Downloads.Add(request);
            var (body, pending, marker) = Script.Dequeue();

            return Task.FromResult(new DownloadDBLogFilePortionResponse
            {
                LogFileData = body,
                AdditionalDataPending = pending,
                Marker = marker,
            });
        }
    }

    /// <summary>One read of the csvlog ingestor named by <paramref name="reader"/> ("log events", "deadlocks" or "plans") over
    /// <paramref name="client"/>. Every write succeeds and stores nothing.</summary>
    internal static Func<Task<RdsIngestOutcome>> IngestorFor(
        string reader, ScriptedRds client, NpgsqlDataSource store, RdsLookupCache? lookups = null)
    {
        var logs = new RdsLogSource(_ => client, lookups: lookups);

        switch (reader)
        {
            case "log events":
            {
                var ingestor = new RdsLogEventIngestor(store, TestLogHashKeys.Fixed, logs)
                {
                    RowWriter = (rows, _) => Task.FromResult(rows.Count),
                };

                return () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);
            }

            case "deadlocks":
            {
                var ingestor = new RdsDeadlockIngestor(store, logs)
                {
                    RowWriter = (rows, _) => Task.FromResult(rows.Count),
                };

                return () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);
            }

            case "plans":
            {
                var ingestor = new RdsPlanIngestor(store, logs)
                {
                    RowWriter = (rows, _) => Task.FromResult(rows.Count),
                };

                return () => ingestor.IngestAsync(1, "target-a", Host, pgLogUsesCsvlog: true);
            }

            default:
                throw new ArgumentOutOfRangeException(nameof(reader), reader, "Unknown csvlog reader.");
        }
    }
}
