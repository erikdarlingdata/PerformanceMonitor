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
/// #12520: the csvlog readers of an RDS or Aurora target hold a portion's last record as a carry, because a file's end is not
/// trusted while the file can still grow. When the server rotates its log, the read of the old file that follows is its last,
/// and its end is final, so the held record is parsed with it. Each reader (log events, deadlocks, plans) stores that record once
/// and counts no discard for it.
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

    /* The text of a record the writer has not finished: the quoted message field is still open. */
    private const string Fragment =
        "2026-09-24 01:54:59.008 UTC,\"nosuchuser\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,\"startup\","
        + "2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"role does not exi";

    /* The same unfinished record cut between two fields: every quote it holds is closed. */
    private const string EvenFragment =
        "2026-09-24 01:54:59.008 UTC,\"nosuchuser\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,\"startup\","
        + "2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,";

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

    private static string Unterminated(string record) => record.TrimEnd('\n');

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

    /// <summary>The ingestor over a scripted client, and the seconds of the events it stores. Each count in <paramref name="writeFailures"/>
    /// makes one write throw before it stores anything.</summary>
    private static (RdsLogEventIngestor Ingestor, List<int> Seconds, NpgsqlDataSource Store) LogEventIngestor(
        ScriptedRds client, StrongBox<int>? writeFailures = null)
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
                    throw new InvalidOperationException("The store write failed.");
                }

                seconds.AddRange(events.Select(e => e.OccurredAtUtc.Second));
                return Task.FromResult(events.Count);
            },
        };

        return (ingestor, seconds, store);
    }

    private static Task<RdsIngestOutcome> Ingest(RdsLogEventIngestor ingestor) =>
        ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);

    /// <summary>A file's last record sits in the carry while the file is the newest, because its end can still move. The rotation's
    /// read of the old file ends it for good, so the record is stored once by that read, with no discard, and the read of the new
    /// file and every later one store nothing more for it. The rotation costs the old file's one read and the new file's first.</summary>
    [Fact]
    public async Task LogEvents_TheLastRecordOfARotatedFile_IsStoredOnce_AndNothingIsDiscarded()
    {
        var client = new ScriptedRds(
            (Failed(1) + Unterminated(Failed(2)), false, "A-1"),
            (string.Empty, false, "A-2"),
            (string.Empty, false, "A-3"),
            (string.Empty, false, "B-1"),
            (string.Empty, false, "B-2"));
        var (ingestor, stored, store) = LogEventIngestor(client);
        await using var disposeStore = store;

        await Ingest(ingestor);
        Assert.Equal(new[] { 1 }, stored);

        /* The file is still the newest: its last record is held, and a read that adds nothing does not store it. */
        await Ingest(ingestor);
        Assert.Equal(new[] { 1 }, stored);
        Assert.Equal("A-1", client.Downloads[^1].Marker);

        client.Files = Listing(FileA, FileB);
        var rotation = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 2 }, stored);
        Assert.Equal(1, rotation.Rows);
        Assert.Equal(0, rotation.CsvRecordsDiscarded);
        Assert.Equal(4, client.Downloads.Count);
        Assert.Equal(FileA, client.Downloads[2].LogFileName);
        Assert.Equal("A-2", client.Downloads[2].Marker);
        Assert.Equal(FileB, client.Downloads[3].LogFileName);
        Assert.Equal("0", client.Downloads[3].Marker);

        var after = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 2 }, stored);
        Assert.Equal(0, after.CsvRecordsDiscarded);
    }

    /// <summary>The same rotation for the deadlock reader: the deadlock that is the old file's last record is stored once.</summary>
    [Fact]
    public async Task Deadlocks_TheLastRecordOfARotatedFile_IsStoredOnce_AndNothingIsDiscarded()
    {
        var client = new ScriptedRds(
            (Failed(1) + Unterminated(DeadlockRecord()), false, "A-1"),
            (string.Empty, false, "A-2"),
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
        Assert.Equal(3, client.Downloads.Count);
        Assert.Equal(FileA, client.Downloads[1].LogFileName);
        Assert.Equal("A-1", client.Downloads[1].Marker);
        Assert.Equal(FileB, client.Downloads[2].LogFileName);

        var after = await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);

        Assert.Single(stored);
        Assert.Equal(0, after.CsvRecordsDiscarded);
    }

    /// <summary>The same rotation for the plan reader: the plan that is the old file's last record is stored once.</summary>
    [Fact]
    public async Task Plans_TheLastRecordOfARotatedFile_IsStoredOnce_AndNothingIsDiscarded()
    {
        var client = new ScriptedRds(
            (Failed(1) + Unterminated(PlanRecord()), false, "A-1"),
            (string.Empty, false, "A-2"),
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
        Assert.Equal(3, client.Downloads.Count);
        Assert.Equal(FileA, client.Downloads[1].LogFileName);
        Assert.Equal("A-1", client.Downloads[1].Marker);
        Assert.Equal(FileB, client.Downloads[2].LogFileName);

        var after = await ingestor.IngestAsync(1, "target-a", Host, pgLogUsesCsvlog: true);

        Assert.Single(stored);
        Assert.Equal(0, after.CsvRecordsDiscarded);
    }

    /// <summary>A held record that is whole is stored at the rotation. Text that is still not a whole record (a record the writer
    /// had not finished) is not stored, and the first read of the next file drops it and counts one discard, once.</summary>
    [Fact]
    public async Task LogEvents_AHeldFragmentThatIsNotAWholeRecord_IsStillDroppedAndCountedOnce()
    {
        var client = new ScriptedRds(
            (Failed(1) + Unterminated(Failed(2)), false, "A-1"),
            (string.Empty, false, "A-2"),
            (Failed(3) + Fragment, false, "B-1"),
            (string.Empty, false, "B-2"),
            (string.Empty, false, "C-1"),
            (string.Empty, false, "C-2"));
        var (ingestor, stored, store) = LogEventIngestor(client);
        await using var disposeStore = store;

        await Ingest(ingestor);

        /* A's last record is whole: stored at A's rotation, beside the first record of B. */
        client.Files = Listing(FileA, FileB);
        var first = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 2, 3 }, stored);
        Assert.Equal(0, first.CsvRecordsDiscarded);

        /* B ends in a record the writer had not finished: nothing is stored for it, and the rotation counts it once. */
        client.Files = Listing(FileA, FileB, FileC);
        var second = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 2, 3 }, stored);
        Assert.Equal(1, second.CsvRecordsDiscarded);
        Assert.Equal("0", client.Downloads[^1].Marker);
        Assert.Equal(FileC, client.Downloads[^1].LogFileName);

        var third = await Ingest(ingestor);

        Assert.Equal(0, third.CsvRecordsDiscarded);
    }

    /// <summary>The last read of a rotated file returns whole records followed by a record the writer had not finished, whether the
    /// unfinished text holds an open quote or not. The whole records are stored once each, and the unfinished text is one discard, counted
    /// when the next file's first read drops it.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LogEvents_WholeRecordsThenAFragmentInTheLastRead_AreStoredOnce_AndTheFragmentIsOneDiscard(bool fragmentHoldsAnOpenQuote)
    {
        var client = new ScriptedRds(
            (Failed(1), false, "A-1"),
            (Failed(4) + Failed(5) + (fragmentHoldsAnOpenQuote ? Fragment : EvenFragment), false, "A-2"),
            (string.Empty, false, "B-1"),
            (string.Empty, false, "B-2"));
        var (ingestor, stored, store) = LogEventIngestor(client);
        await using var disposeStore = store;

        await Ingest(ingestor);
        Assert.Equal(new[] { 1 }, stored);

        client.Files = Listing(FileA, FileB);
        var rotation = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 4, 5 }, stored);
        Assert.Equal(2, rotation.Rows);
        Assert.Equal(1, rotation.CsvRecordsDiscarded);
        Assert.Equal(FileA, client.Downloads[1].LogFileName);
        Assert.Equal("A-1", client.Downloads[1].Marker);
        Assert.Equal(FileB, client.Downloads[2].LogFileName);
        Assert.Equal("0", client.Downloads[2].Marker);

        var after = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 4, 5 }, stored);
        Assert.Equal(0, after.CsvRecordsDiscarded);
    }

    /// <summary>The csvlog step at a file's final end carries the unfinished text exactly as it was read, in both modes and whether the
    /// text holds an open quote or not: the whole records before it are returned, and nothing is counted until the carry is dropped.</summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void ParseCsvPortion_AtAFinalEnd_CarriesTheUnfinishedTextAsRead(bool startKnown, bool fragmentHoldsAnOpenQuote)
    {
        var fragment = fragmentHoldsAnOpenQuote ? Fragment : EvenFragment;

        var portion = RdsCsvlogCarry.ParseCsvPortion(
            new RdsCsvlogCarry.CsvCarry(string.Empty, startKnown), Failed(4) + fragment, additionalDataPending: false, fileEndIsFinal: true);

        Assert.Single(portion.Entries);
        Assert.Equal(0, portion.RecordsDiscarded);
        Assert.Equal(fragment, portion.Next.Partial);
    }

    /// <summary>The same step stores a last record that has no terminator, in both modes, and carries nothing.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ParseCsvPortion_AtAFinalEnd_ReadsAnUnterminatedLastRecordAsFinished(bool startKnown)
    {
        var portion = RdsCsvlogCarry.ParseCsvPortion(
            new RdsCsvlogCarry.CsvCarry(string.Empty, startKnown), Failed(4) + Unterminated(Failed(5)), additionalDataPending: false, fileEndIsFinal: true);

        Assert.Equal(2, portion.Entries.Count);
        Assert.Equal(0, portion.RecordsDiscarded);
        Assert.Equal(string.Empty, portion.Next.Partial);
    }

    /// <summary>A store that fails on the last read of a rotated file moves neither the position nor the carry, with or without a
    /// Marker in the answer. The next cycle reads the old file from the same place, stores its last record once, and counts no discard.</summary>
    [Theory]
    [InlineData(null)]
    [InlineData("A-2")]
    public async Task LogEvents_AFailedStoreAtARotation_LeavesThePositionAndCarry_SoTheRecordIsStoredOnce(string? drainMarker)
    {
        var client = new ScriptedRds(
            (Failed(1) + Unterminated(Failed(2)), false, "A-1"),
            (string.Empty, false, drainMarker),
            (string.Empty, false, drainMarker),
            (Failed(3), false, "B-1"),
            (string.Empty, false, "B-2"));
        var writeFailures = new StrongBox<int>(0);
        var (ingestor, stored, store) = LogEventIngestor(client, writeFailures);
        await using var disposeStore = store;

        await Ingest(ingestor);

        client.Files = Listing(FileA, FileB);
        writeFailures.Value = 1;
        await Assert.ThrowsAnyAsync<InvalidOperationException>(() => Ingest(ingestor));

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

    /// <summary>The read of a closed file can come back with no Marker. It stores the held record once, the position moves to the start
    /// of the next file, and the next file's first read counts no discard for it.</summary>
    [Fact]
    public async Task LogEvents_ADrainAnsweredWithNoMarker_StoresTheLastRecordOnce_AndCountsNoDiscard()
    {
        var client = new ScriptedRds(
            (Failed(1) + Unterminated(Failed(2)), false, "A-1"),
            (string.Empty, false, null),
            (Failed(3), false, "B-1"),
            (string.Empty, false, "B-2"),
            (string.Empty, false, "B-3"));
        var (ingestor, stored, store) = LogEventIngestor(client);
        await using var disposeStore = store;

        await Ingest(ingestor);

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
        var later = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 2, 3 }, stored);
        Assert.Equal(0, after.CsvRecordsDiscarded);
        Assert.Equal(0, later.CsvRecordsDiscarded);
        Assert.Equal("B-1", client.Downloads[3].Marker);
        Assert.Equal("B-2", client.Downloads[4].Marker);
    }

    /* A file's last record, cut inside its quoted statement field. The statement spans two lines and the file ends after the second. */
    private const string CutInMultiLineStatement =
        "2026-09-24 01:54:06.008 UTC,\"app_rw\",\"app_db\",5012,\"10.0.0.5:41000\",6ab482e3.60,1,\"client backend\","
        + "2026-09-24 01:54:40 UTC,3/9,0,ERROR,22012,\"division by zero\",,,,,,\"SELECT 1/0 -- x\n"
        + "2026-09-24 01:54:07.008 UTC,nosuchuser,postgres,83,::1:35192,6ab482e3.53,1,startup,2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,"
        + "role does not exist,,,,,,,,,,client backend,,0";

    /// <summary>The last read of a rotated file returns whole records followed by a last record cut inside a quoted statement field that
    /// spans lines. The whole records are stored once each, as they are when the file is read before its end is final, and nothing else
    /// is stored. The cut record is one discard, counted when the next file's first read drops it.</summary>
    [Fact]
    public async Task LogEvents_AFinalRecordCutInAMultiLineStatement_LeavesTheWholeRecordsStored_AndTheCutRecordOneDiscard()
    {
        var client = new ScriptedRds(
            (Failed(1), false, "A-1"),
            (Failed(4) + Failed(5) + CutInMultiLineStatement, false, "A-2"),
            (string.Empty, false, "B-1"),
            (string.Empty, false, "B-2"));
        var (ingestor, stored, store) = LogEventIngestor(client);
        await using var disposeStore = store;

        await Ingest(ingestor);
        Assert.Equal(new[] { 1 }, stored);

        client.Files = Listing(FileA, FileB);
        var rotation = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 4, 5 }, stored);
        Assert.Equal(2, rotation.Rows);
        Assert.Equal(1, rotation.CsvRecordsDiscarded);
        Assert.Equal(FileA, client.Downloads[1].LogFileName);
        Assert.Equal("A-1", client.Downloads[1].Marker);
        Assert.Equal(FileB, client.Downloads[2].LogFileName);
        Assert.Equal("0", client.Downloads[2].Marker);

        var after = await Ingest(ingestor);

        Assert.Equal(new[] { 1, 4, 5 }, stored);
        Assert.Equal(0, after.CsvRecordsDiscarded);
    }

    /// <summary>The csvlog step at a file's final end returns the whole records before a last record cut inside a multi-line quoted
    /// field, in both modes, and carries the cut record exactly as it was read.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ParseCsvPortion_AtAFinalEnd_ReadsOnlyTheWholeRecordsBeforeARecordCutInAMultiLineField(bool startKnown)
    {
        var portion = RdsCsvlogCarry.ParseCsvPortion(
            new RdsCsvlogCarry.CsvCarry(string.Empty, startKnown),
            Failed(4) + Failed(5) + CutInMultiLineStatement,
            additionalDataPending: false,
            fileEndIsFinal: true);

        Assert.Equal(new[] { 4, 5 }, portion.Entries.Select(e => e.OccurredAtUtc.Second));
        Assert.Equal(0, portion.RecordsDiscarded);
        Assert.Equal(CutInMultiLineStatement, portion.Next.Partial);
    }
}
