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
using System.Threading.Tasks;
using Amazon.RDS.Model;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;
using static Darling.Tests.RdsCsvlogDiscardSupport;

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

    /* Another reader of the same runner: one read of the newest csv file, committed. */
    private static async Task PeerRead(RdsLogSource peer)
    {
        var chunk = await peer.ReadNewestAsync(Host, RdsLogSource.LogFileKind.Csv, TestContext.Current.CancellationToken);
        peer.CommitResume(chunk!.Value.Resume);
    }

    /// <summary>A portion of the old file that another reader fetched before the rotation is still held when the listing shows a newer
    /// file. The old file's last read asks for its own portion, so the record the file received in between is stored once.</summary>
    [Theory]
    [InlineData("log events")]
    [InlineData("deadlocks")]
    [InlineData("plans")]
    public async Task APortionHeldFromBeforeTheRotation_IsNotTheOldFilesLastRead_SoTheRecordIsStoredOnce(string reader)
    {
        var record = reader switch { "deadlocks" => DeadlockRecord(), "plans" => PlanRecord(), _ => Failed(2) };
        var client = new ScriptedRds(
            (Failed(1) + HeadOf(record), false, "A-1"),
            (string.Empty, false, "A-1"),
            (RestOf(record), false, "A-2"),
            (string.Empty, false, "B-1"));
        var now = new DateTime(2026, 9, 24, 1, 54, 43, DateTimeKind.Utc);
        var lookups = new RdsLookupCache(() => now);
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var ingest = IngestorFor(reader, client, store, lookups);
        var peer = new RdsLogSource(_ => client, lookups: lookups);

        await PeerRead(peer);
        await ingest();

        now += TimeSpan.FromSeconds(20);
        await PeerRead(peer);

        /* The listing's lifetime has ended and the portion the peer fetched is still held. */
        now += TimeSpan.FromSeconds(15);
        client.Files = Listing(FileA, FileB);
        var rotation = await ingest();

        Assert.Equal(1, rotation.Rows);
        Assert.Equal(0, rotation.CsvRecordsDiscarded);
        Assert.Empty(client.Script);
    }

    /// <summary>The three readers share the old file's last read: one call for the old file and one for the new one.</summary>
    [Fact]
    public async Task TheThreeReadersAtOneRotation_MakeOneLastReadOfTheOldFileBetweenThem()
    {
        var client = new ScriptedRds(
            (Failed(1) + HeadOf(Failed(2)), false, "A-1"),
            (string.Empty, false, "A-1"),
            (RestOf(Failed(2)), false, "A-2"),
            (string.Empty, false, "B-1"));
        var now = new DateTime(2026, 9, 24, 1, 54, 43, DateTimeKind.Utc);
        var lookups = new RdsLookupCache(() => now);
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var readers = new[] { "log events", "deadlocks", "plans" }
            .Select(reader => IngestorFor(reader, client, store, lookups))
            .ToList();
        var peer = new RdsLogSource(_ => client, lookups: lookups);

        await PeerRead(peer);
        foreach (var ingest in readers)
        {
            await ingest();
        }

        now += TimeSpan.FromSeconds(20);
        await PeerRead(peer);

        now += TimeSpan.FromSeconds(15);
        client.Files = Listing(FileA, FileB);
        var before = client.Downloads.Count;
        foreach (var ingest in readers)
        {
            await ingest();
        }

        Assert.Equal(new[] { FileA, FileB }, client.Downloads.Skip(before).Select(d => d.LogFileName));
    }

    /// <summary>A read that begins inside a record holds only that record's end, over more than one read here. At the rotation it is
    /// counted as a head fragment.</summary>
    [Theory]
    [InlineData("log events")]
    [InlineData("deadlocks")]
    [InlineData("plans")]
    public async Task AHeldCutEnd_CountsAsAHeadFragmentAtARotation(string reader)
    {
        var end = RestOf(Failed(1));
        var client = new ScriptedRds(
            (end[..(end.Length / 2)], false, "A-1"),
            (end[(end.Length / 2)..], false, "A-2"),
            (string.Empty, false, "B-1"));
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var ingest = IngestorFor(reader, client, store);

        var first = await ingest();
        client.Files = Listing(FileA, FileB);
        var rotation = await ingest();

        Assert.Equal(0, first.CsvRecordsDiscarded);
        Assert.Equal(new CsvDiscardCounts(HeadFragment: 1), rotation.CsvDiscards);
    }

    /// <summary>Held text that follows a whole record, and the text of a read from a file's first byte, are unfinished records. Each
    /// counts as a rotation drop, also when it ends a line.</summary>
    [Theory]
    [InlineData("log events")]
    [InlineData("deadlocks")]
    [InlineData("plans")]
    public async Task AnUnfinishedRecordThatEndsALine_CountsAsARotationDrop(string reader)
    {
        /* Cut after the first newline inside a quoted field. */
        var unfinished = DeadlockRecord()[..(DeadlockRecord().IndexOf('\n') + 1)];
        var client = new ScriptedRds(
            (Failed(1) + unfinished, true, "A-1"),
            (string.Empty, false, "A-1"),
            (unfinished, false, "B-1"),
            (string.Empty, false, "B-1"),
            (string.Empty, false, "C-1"));
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var ingest = IngestorFor(reader, client, store);

        await ingest();
        client.Files = Listing(FileA, FileB);
        var afterARecord = await ingest();
        client.Files = Listing(FileA, FileB, FileC);
        var fromTheFirstByte = await ingest();

        Assert.Equal(new CsvDiscardCounts(RotationDrop: 1), afterARecord.CsvDiscards);
        Assert.Equal(new CsvDiscardCounts(RotationDrop: 1), fromTheFirstByte.CsvDiscards);
        Assert.Empty(client.Script);
    }

    /// <summary>A read ends on a whole record and the next one holds only the first lines of a record. That record is unfinished, so it
    /// counts as a rotation drop.</summary>
    [Fact]
    public async Task ARecordsFirstLinesHeldAfterAReadThatEndedOnARecord_CountAsARotationDrop()
    {
        var firstLines = DeadlockRecord()[..(DeadlockRecord().IndexOf('\n') + 1)];
        var client = new ScriptedRds(
            (Failed(1), false, "A-1"),
            (firstLines, false, "A-2"),
            (string.Empty, false, "A-2"),
            (string.Empty, false, "B-1"));
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var ingest = IngestorFor("log events", client, store);

        await ingest();
        await ingest();
        client.Files = Listing(FileA, FileB);
        var rotation = await ingest();

        Assert.Equal(new CsvDiscardCounts(RotationDrop: 1), rotation.CsvDiscards);
        Assert.Empty(client.Script);
    }

    /// <summary>The old file is no longer listed, so nothing read it to its end. The text held from it counts as a rotation drop, also
    /// when it is a cut record's end.</summary>
    [Fact]
    public async Task ACutEndHeldFromAFileThatIsNoLongerListed_CountsAsARotationDrop()
    {
        var client = new ScriptedRds(
            (RestOf(Failed(1)), false, "A-1"),
            (string.Empty, false, "B-1"));
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var ingest = IngestorFor("log events", client, store);

        await ingest();
        client.Files = Listing(FileB);
        var next = await ingest();

        Assert.True(next.ResumeFileMissing);
        Assert.Equal(new CsvDiscardCounts(RotationDrop: 1), next.CsvDiscards);
        Assert.Empty(client.Script);
    }
}
