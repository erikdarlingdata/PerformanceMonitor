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
using System.Linq;
using System.Runtime.CompilerServices;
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
/// #12520: the csvlog readers of an RDS or Aurora target hold the text after a portion's last whole record as a carry. When the
/// server rotates its log, the read that finishes the old file stores the record that carry completes, and the position then moves to
/// the next file. The carry commits with that move, so the next file's first read counts no discard for a record that was stored.
/// </summary>
public sealed class RdsCsvlogRotationLastRecordTests
{
    private const string DeadStore = "Host=127.0.0.1;Port=1;Username=none;Password=none;Database=none;Timeout=1";
    private const string Host = "solo.abc123.us-east-1.rds.amazonaws.com";
    private const string StderrFile = "error/postgresql.log.2026-09-24-04";
    private const string FileA = "error/postgresql.log.2026-09-24-05.csv";
    private const string FileB = "error/postgresql.log.2026-09-24-06.csv";
    private const string FileC = "error/postgresql.log.2026-09-24-07.csv";

    /* A failed-login record whose log_time second is its own, so the events a read stores name the records they came from. */
    private static string Failed(int second) =>
        "2026-09-24 01:54:" + second.ToString("D2", CultureInfo.InvariantCulture) + ".008 UTC,\"nosuchuser\",\"postgres\",83,"
        + "\"::1:35192\",6ab482e3.53,1,\"startup\",2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"role does not exist\","
        + ",,,,,,,,\"\",\"client backend\",,0\n";

    private const string DeadlockDetail =
        "Process 5012 waits for ShareLock on transaction 809; blocked by process 5013."
        + "\nProcess 5013 waits for ShareLock on transaction 810; blocked by process 5012."
        + "\nProcess 5012: UPDATE accounts SET balance = balance - 1 WHERE card = 1"
        + "\nProcess 5013: UPDATE accounts SET note = 'x' WHERE id = 7";

    private static string DeadlockRecord() =>
        "2026-09-24 01:54:43.008 UTC,\"app_rw\",\"app_db\",5012,\"10.0.0.5:41000\",6ab482e3.60,1,"
        + "\"client backend\",2026-09-24 01:54:40 UTC,3/9,0,ERROR,40P01,\"deadlock detected\","
        + "\"" + DeadlockDetail.Replace("\"", "\"\"", StringComparison.Ordinal) + "\",\"See server log for query details.\","
        + ",,,,,,\"client backend\",,,0\n";

    private const long PlanQueryId = -3560200806914842915;

    private static string PlanRecord() =>
        "2026-09-24 04:29:03.817 UTC,\"postgres\",\"postgres\",352,\"[local]\",6ab4a70f.160,1,\"SELECT\","
        + "2026-09-24 04:29:03 UTC,6/2,781,LOG,00000,\"duration: 0.020 ms  plan:\n"
        + "{\n"
        + "  \"\"Plan\"\": {\n"
        + "    \"\"Node Type\"\": \"\"Seq Scan\"\",\n"
        + "    \"\"Relation Name\"\": \"\"plan_capture_rotation\"\"\n"
        + "  }\n"
        + "}\",,,,,,,,,\"psql\",\"client backend\",," + PlanQueryId.ToString(CultureInfo.InvariantCulture) + "\n";

    /* A read can stop anywhere in a record. The cut is after the record's first quoted field, and RestOf is what follows it, '\n' included. */
    private static int CutOf(string record) => record.IndexOf(",\"", 30, StringComparison.Ordinal) + 1;

    private static string HeadOf(string record) => record[..CutOf(record)];

    private static string RestOf(string record) => record[CutOf(record)..];

    /* The stderr file is the OLDEST entry, so the stale-csv check never fires. */
    private static List<DescribeDBLogFilesDetails> Listing(params string[] csvFiles)
    {
        var files = new List<DescribeDBLogFilesDetails> { new() { LogFileName = StderrFile, LastWritten = 1000 } };
        for (var i = 0; i < csvFiles.Length; i++)
        {
            files.Add(new() { LogFileName = csvFiles[i], LastWritten = 2000 + i });
        }

        return files;
    }

    /// <summary>A listing a test sets between cycles, and a script of (body, pending, marker) answers served in order.</summary>
    private sealed class ScriptedRds : AmazonRDSClient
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

    /// <summary>The ingestor over a scripted client, and the seconds of the events it stores. While <paramref name="writeFailures"/> is above
    /// zero, a write throws before it stores anything, as a cancellation when <paramref name="cancelled"/> is set.</summary>
    private static (RdsLogEventIngestor Ingestor, List<int> Seconds, NpgsqlDataSource Store) LogEventIngestor(
        ScriptedRds client, StrongBox<int>? writeFailures = null, bool cancelled = false)
    {
        var seconds = new List<int>();
        var store = NpgsqlDataSource.Create(DeadStore);
        var ingestor = new RdsLogEventIngestor(store, TestLogHashKeys.Fixed, new RdsLogSource(_ => client))
        {
            RowWriter = (events, _) =>
            {
                if (writeFailures is { Value: > 0 })
                {
                    writeFailures.Value--;
                    throw cancelled ? new OperationCanceledException() : new InvalidOperationException("The store write failed.");
                }

                seconds.AddRange(events.Select(e => e.OccurredAtUtc.Second));
                return Task.FromResult(events.Count);
            },
        };

        return (ingestor, seconds, store);
    }

    private static Task<RdsIngestOutcome> Ingest(RdsLogEventIngestor ingestor) =>
        ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);

    /// <summary>The first read of a file stops inside a record. At the rotation the read of the old file completes it and the record is
    /// stored once, whether or not that read's answer carries a Marker. The next file's first read counts no discard for it, and no later
    /// read stores it again.</summary>
    [Theory]
    [InlineData("A-2")]
    [InlineData(null)]
    public async Task LogEvents_RecordFinishedByTheOldFilesLastRead_IsStoredOnce_AndNotCountedAsDiscarded(string? lastReadMarker)
    {
        var client = new ScriptedRds(
            (Failed(1) + HeadOf(Failed(2)), false, "A-1"),
            (RestOf(Failed(2)), false, lastReadMarker),
            (Failed(3), false, "B-1"),
            (string.Empty, false, "B-2"));
        var (ingestor, stored, store) = LogEventIngestor(client);
        await using var disposeStore = store;

        await Ingest(ingestor);
        Assert.Equal(new[] { 1 }, stored);

        client.Files = Listing(FileA, FileB);
        var rotation = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 2, 3 }, stored);
        Assert.Equal(2, rotation.Rows);
        Assert.Equal(0, rotation.CsvRecordsDiscarded);
        Assert.Equal(FileA, client.Downloads[1].LogFileName);
        Assert.Equal("A-1", client.Downloads[1].Marker);
        Assert.Equal(FileB, client.Downloads[2].LogFileName);
        Assert.Equal("0", client.Downloads[2].Marker);

        var after = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 2, 3 }, stored);
        Assert.Equal(0, after.CsvRecordsDiscarded);
        Assert.Equal("B-1", client.Downloads[3].Marker);
    }

    /// <summary>The same rotation for the deadlock reader: the deadlock the old file's last read completes is stored once and counts no discard.</summary>
    [Theory]
    [InlineData("A-2")]
    [InlineData(null)]
    public async Task Deadlocks_RecordFinishedByTheOldFilesLastRead_IsStoredOnce_AndNotCountedAsDiscarded(string? lastReadMarker)
    {
        var client = new ScriptedRds(
            (Failed(1) + HeadOf(DeadlockRecord()), false, "A-1"),
            (RestOf(DeadlockRecord()), false, lastReadMarker),
            (string.Empty, false, "B-1"),
            (string.Empty, false, "B-2"));
        var stored = new List<PgDeadlocksCollector.Row>();
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var ingestor = new RdsDeadlockIngestor(store, new RdsLogSource(_ => client))
        {
            RowWriter = (rows, _) =>
            {
                stored.AddRange(rows);
                return Task.FromResult(rows.Count);
            },
        };

        await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);
        Assert.Empty(stored);

        client.Files = Listing(FileA, FileB);
        var rotation = await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);

        Assert.Single(stored);
        Assert.Equal(1, rotation.Rows);
        Assert.Equal(0, rotation.CsvRecordsDiscarded);
        Assert.Equal(FileA, client.Downloads[1].LogFileName);
        Assert.Equal("A-1", client.Downloads[1].Marker);
        Assert.Equal(FileB, client.Downloads[2].LogFileName);
        Assert.Equal("0", client.Downloads[2].Marker);

        var after = await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);

        Assert.Single(stored);
        Assert.Equal(0, after.CsvRecordsDiscarded);
    }

    /// <summary>The same rotation for the plan reader: the plan the old file's last read completes is stored once and counts no discard.</summary>
    [Theory]
    [InlineData("A-2")]
    [InlineData(null)]
    public async Task Plans_RecordFinishedByTheOldFilesLastRead_IsStoredOnce_AndNotCountedAsDiscarded(string? lastReadMarker)
    {
        var client = new ScriptedRds(
            (Failed(1) + HeadOf(PlanRecord()), false, "A-1"),
            (RestOf(PlanRecord()), false, lastReadMarker),
            (string.Empty, false, "B-1"),
            (string.Empty, false, "B-2"));
        var stored = new List<PgPlanCaptureCollector.Row>();
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var ingestor = new RdsPlanIngestor(store, new RdsLogSource(_ => client))
        {
            RowWriter = (rows, _) =>
            {
                stored.AddRange(rows);
                return Task.FromResult(rows.Count);
            },
        };

        await ingestor.IngestAsync(1, "target-a", Host, pgLogUsesCsvlog: true);
        Assert.Empty(stored);

        client.Files = Listing(FileA, FileB);
        var rotation = await ingestor.IngestAsync(1, "target-a", Host, pgLogUsesCsvlog: true);

        Assert.Equal(PlanQueryId, Assert.Single(stored).QueryId);
        Assert.Equal(1, rotation.Rows);
        Assert.Equal(0, rotation.CsvRecordsDiscarded);
        Assert.Equal(FileA, client.Downloads[1].LogFileName);
        Assert.Equal("A-1", client.Downloads[1].Marker);
        Assert.Equal(FileB, client.Downloads[2].LogFileName);
        Assert.Equal("0", client.Downloads[2].Marker);

        var after = await ingestor.IngestAsync(1, "target-a", Host, pgLogUsesCsvlog: true);

        Assert.Single(stored);
        Assert.Equal(0, after.CsvRecordsDiscarded);
    }

    /// <summary>The file really ends inside a record: the old file's last read adds text that does not finish it. Nothing is stored for
    /// that record, and the next file's first read drops it and counts one discard, once.</summary>
    [Theory]
    [InlineData("A-2")]
    [InlineData(null)]
    public async Task LogEvents_RecordTheOldFileNeverFinishes_IsDroppedAndCountedOnce(string? lastReadMarker)
    {
        var rest = RestOf(Failed(2));
        var client = new ScriptedRds(
            (Failed(1) + HeadOf(Failed(2)), false, "A-1"),
            (rest[..(rest.Length / 2)], false, lastReadMarker),
            (Failed(3), false, "B-1"),
            (string.Empty, false, "B-2"));
        var (ingestor, stored, store) = LogEventIngestor(client);
        await using var disposeStore = store;

        await Ingest(ingestor);
        Assert.Equal(new[] { 1 }, stored);

        client.Files = Listing(FileA, FileB);
        var rotation = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 3 }, stored);
        Assert.Equal(1, rotation.Rows);
        Assert.Equal(1, rotation.CsvRecordsDiscarded);
        Assert.Equal(FileA, client.Downloads[1].LogFileName);
        Assert.Equal(FileB, client.Downloads[2].LogFileName);
        Assert.Equal("0", client.Downloads[2].Marker);

        var after = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 3 }, stored);
        Assert.Equal(0, after.CsvRecordsDiscarded);
    }

    /// <summary>A store that fails or is cancelled at the old file's last read moves neither the position nor the carry, with or without a
    /// Marker in the answer. The next cycle reads the old file from the same place, stores the record once, and counts no discard.</summary>
    [Theory]
    [InlineData(null, false)]
    [InlineData("A-2", false)]
    [InlineData(null, true)]
    [InlineData("A-2", true)]
    public async Task LogEvents_AFailedOrCancelledStoreAtTheOldFilesLastRead_LeavesThePositionAndCarry_SoTheRecordIsStoredOnce(
        string? lastReadMarker, bool cancelled)
    {
        var client = new ScriptedRds(
            (Failed(1) + HeadOf(Failed(2)), false, "A-1"),
            (RestOf(Failed(2)), false, lastReadMarker),
            (RestOf(Failed(2)), false, lastReadMarker),
            (Failed(3), false, "B-1"),
            (string.Empty, false, "B-2"));
        var writeFailures = new StrongBox<int>(0);
        var (ingestor, stored, store) = LogEventIngestor(client, writeFailures, cancelled);
        await using var disposeStore = store;

        await Ingest(ingestor);

        client.Files = Listing(FileA, FileB);
        writeFailures.Value = 1;
        var thrown = await Assert.ThrowsAnyAsync<Exception>(() => Ingest(ingestor));

        Assert.Equal(cancelled, thrown is OperationCanceledException);
        Assert.Equal(new[] { 1 }, stored);

        var retry = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 2, 3 }, stored);
        Assert.Equal(2, retry.Rows);
        Assert.Equal(0, retry.CsvRecordsDiscarded);
        Assert.Equal(FileA, client.Downloads[2].LogFileName);
        Assert.Equal("A-1", client.Downloads[2].Marker);
        Assert.Equal(FileB, client.Downloads[3].LogFileName);

        var after = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 2, 3 }, stored);
        Assert.Equal(0, after.CsvRecordsDiscarded);
    }

    /// <summary>After a rotation whose old-file read finished the held record without a Marker, a file that ends on a record boundary
    /// rotates too. The empty carry the first rotation committed is not counted again at either rotation.</summary>
    [Fact]
    public async Task LogEvents_AnEmptyCarryCommittedAtARotation_IsNotCountedAgainAtTheNextRotation()
    {
        var client = new ScriptedRds(
            (Failed(1) + HeadOf(Failed(2)), false, "A-1"),
            (RestOf(Failed(2)), false, null),
            (Failed(3), false, "B-1"),
            (Failed(4), false, "B-2"),
            (string.Empty, false, null),
            (Failed(5), false, "C-1"),
            (string.Empty, false, "C-2"));
        var (ingestor, stored, store) = LogEventIngestor(client);
        await using var disposeStore = store;
        var discarded = new List<int>();

        discarded.Add((await Ingest(ingestor)).CsvRecordsDiscarded);

        client.Files = Listing(FileA, FileB);
        discarded.Add((await Ingest(ingestor)).CsvRecordsDiscarded);
        discarded.Add((await Ingest(ingestor)).CsvRecordsDiscarded);

        client.Files = Listing(FileA, FileB, FileC);
        discarded.Add((await Ingest(ingestor)).CsvRecordsDiscarded);
        discarded.Add((await Ingest(ingestor)).CsvRecordsDiscarded);

        Assert.Equal(new[] { 1, 2, 3, 4, 5 }, stored);
        Assert.Equal(new[] { 0, 0, 0, 0, 0 }, discarded);
        Assert.Equal("A-1", client.Downloads[1].Marker);
        Assert.Equal(FileB, client.Downloads[2].LogFileName);
        Assert.Equal("0", client.Downloads[2].Marker);
        Assert.Equal(FileB, client.Downloads[4].LogFileName);
        Assert.Equal("B-2", client.Downloads[4].Marker);
        Assert.Equal(FileC, client.Downloads[5].LogFileName);
        Assert.Equal("0", client.Downloads[5].Marker);
    }
}
