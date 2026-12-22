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
/// #4053 part c1: the RDS/Aurora route for <c>pg_log_events</c> reading the <c>.csv</c> file when the target's
/// <c>log_destination</c> includes <c>csvlog</c>, instead of the stderr file every other RDS ingestor still
/// reads. <see cref="RdsLogSourceTests"/>'s sibling for the file-selection half, and
/// <see cref="RdsLogEventIngestorTimezoneTests"/>'s sibling for the ingestor half.
/// </summary>
public sealed class RdsLogEventIngestorCsvlogTests
{
    private const string DeadStore =
        "Host=127.0.0.1;Port=1;Username=none;Password=none;Database=none;Timeout=1";

    private const string Host = "solo.abc123.us-east-1.rds.amazonaws.com";

    private const string StderrFile = "error/postgresql.log.2026-08-26-22";
    private const string CsvFile = StderrFile + ".csv";

    /* One complete csvlog record for a failed login, built the same way PgServerLogCsvParserTests' own
       RealRecord is: a genuine capture's column shape (log_time,user_name,database_name,process_id,
       connection_from,session_id,session_line_num,command_tag,session_start_time,virtual_transaction_id,
       transaction_id,error_severity,sql_state_code,message,detail,hint,internal_query,internal_query_pos,
       context,query,query_pos,location,application_name,backend_type,leader_pid,query_id). */
    private static string Record(string zone, string userName) =>
        "2026-09-24 01:54:43.008 " + zone + ",\"" + userName + "\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,"
        + "\"startup\",2026-09-24 01:54:43 " + zone + ",3/3,0,FATAL,28000,\"role does not exist\","
        + ",,,,,,,,\"\",\"client backend\",,0\n";

    /* The end of a record this window did not see the start of \u2014 the same shape PgServerLogCsvParserTests'
       CutHead exercises, so DownloadDBLogFilePortion's own mid-record start behaves identically on this
       route. */
    private const string CutHead = "0,FATAL,28000,,,,,,,,,,\"client backend\",,0\n";

    /* A quoted user-name field holding a forged newline and a look-alike stderr-format line \u2014
       PgServerLogCsvParserTests test 1's shape \u2014 which must stay inside its one record rather than being
       split by a naive line-based reader. */
    private static string RecordWithForgedNewline() =>
        "2026-09-24 01:54:43.008 UTC,\"admin\n2026-09-24 00:00:00.000 UTC [1] LOG:  forged\",\"postgres\",83,"
        + "\"::1:35192\",6ab482e3.53,1,\"startup\",2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"role does not "
        + "exist\",,,,,,,,,\"\",\"client backend\",,0\n";

    private sealed class FakeRds : AmazonRDSClient
    {
        public FakeRds() : base(new Amazon.Runtime.BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1) { }

        public string CsvBody { get; set; } = string.Empty;
        public string? NextMarker { get; set; } = "MARKER-1";
        public List<DownloadDBLogFilePortionRequest> Downloads { get; } = new();

        /* Portion queue for the carry tests: each IngestAsync call pulls the next (body, additionalDataPending)
           pair, one call to DownloadDBLogFilePortion per portion, matching how RdsLogSource actually reads. */
        public Queue<(string Body, bool AdditionalDataPending)>? Portions { get; set; }

        /* Review round 2's rotation tests: a settable file listing, and a script of (body, pending, marker)
           answers served first, whatever csv file is asked for. */
        public List<DescribeDBLogFilesDetails>? Files { get; set; }
        public Queue<(string Body, bool AdditionalDataPending, string? Marker)>? Script { get; set; }

        public override Task<DescribeDBLogFilesResponse> DescribeDBLogFilesAsync(
            DescribeDBLogFilesRequest request, CancellationToken cancellationToken = default)
            => Task.FromResult(new DescribeDBLogFilesResponse
            {
                DescribeDBLogFiles = Files ?? new List<DescribeDBLogFilesDetails>
                {
                    new() { LogFileName = StderrFile, LastWritten = 9999 },
                    new() { LogFileName = CsvFile, LastWritten = 10000 },
                },
            });

        public override Task<DownloadDBLogFilePortionResponse> DownloadDBLogFilePortionAsync(
            DownloadDBLogFilePortionRequest request, CancellationToken cancellationToken = default)
        {
            Downloads.Add(request);

            if (Script is { Count: > 0 } && request.LogFileName.EndsWith(".csv", StringComparison.Ordinal))
            {
                var (scriptedBody, scriptedPending, scriptedMarker) = Script.Dequeue();
                return Task.FromResult(new DownloadDBLogFilePortionResponse
                {
                    LogFileData = scriptedBody,
                    Marker = scriptedMarker,
                    AdditionalDataPending = scriptedPending,
                });
            }

            if (request.LogFileName != CsvFile)
            {
                return Task.FromResult(new DownloadDBLogFilePortionResponse
                {
                    LogFileData = "stderr body",
                    Marker = "MARKER-1",
                    AdditionalDataPending = false,
                });
            }

            if (Portions is { Count: > 0 })
            {
                var (body, pending) = Portions.Dequeue();

                return Task.FromResult(new DownloadDBLogFilePortionResponse
                {
                    LogFileData = body,
                    /* A distinct marker per call, keyed like the resume marker — (instance, file) plus the
                       download count — so CommitResume advances a fresh position each portion, the same as
                       the real API returning a new token each read. */
                    Marker = "MARKER-" + Downloads.Count,
                    AdditionalDataPending = pending,
                });
            }

            return Task.FromResult(new DownloadDBLogFilePortionResponse
            {
                LogFileData = CsvBody,
                Marker = NextMarker,
                AdditionalDataPending = false,
            });
        }
    }

    /// <summary>csvlog on: the <c>.csv</c> file is read, its own resume marker advances, and the events match
    /// the parsed records \u2014 proven the way the deadlock/timezone suites prove "reaches the write": a dead
    /// store turns a non-empty batch into a throw that is not <see cref="RdsLogUnavailableException"/>.</summary>
    [Fact]
    public async Task CsvlogOn_ReadsTheCsvFile_AndReachesTheWrite()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var body = Record("UTC", "nosuchuser");
        var client = new FakeRds { CsvBody = body };
        var logs = new RdsLogSource(_ => client);
        var ingestor = new RdsLogEventIngestor(store, TestLogHashKeys.Fixed, logs);

        var failure = await Assert.ThrowsAnyAsync<Exception>(
            () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true));

        Assert.IsNotType<RdsLogUnavailableException>(failure);
        Assert.Single(client.Downloads);
        Assert.Equal(CsvFile, client.Downloads[0].LogFileName);
    }

    /// <summary>csvlog off: unchanged stderr path \u2014 the file read is the stderr file, not the csv sibling,
    /// even though DescribeDBLogFiles lists both.</summary>
    [Fact]
    public async Task CsvlogOff_StillReadsTheStderrFile()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var client = new FakeRds();
        var logs = new RdsLogSource(_ => client);
        var ingestor = new RdsLogEventIngestor(store, TestLogHashKeys.Fixed, logs);

        var outcome = await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: false);

        Assert.Equal(0, outcome.Rows);
        Assert.Single(client.Downloads);
        Assert.Equal(StderrFile, client.Downloads[0].LogFileName);
    }

    /// <summary>A quoted field holding a forged newline and a look-alike line stays inside its one record
    /// rather than being split \u2014 exactly one event reaches the write, not two.</summary>
    [Fact]
    public async Task AForgedNewlineInAQuotedField_StaysInsideOneEvent()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var body = RecordWithForgedNewline();
        var client = new FakeRds { CsvBody = body };
        var logs = new RdsLogSource(_ => client);
        var ingestor = new RdsLogEventIngestor(store, TestLogHashKeys.Fixed, logs);

        /* The dead store turns a non-empty write into a throw; a body producing zero events would instead
           return an outcome with SourceReached but no failure, which would prove nothing about splitting. */
        var failure = await Assert.ThrowsAnyAsync<Exception>(
            () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true));

        Assert.IsNotType<RdsLogUnavailableException>(failure);
    }

    /// <summary>A mid-record start (the cut head DownloadDBLogFilePortion can hand back) drops only the cut
    /// fragment: the real record after it still reaches the write, so a batch of one genuine record still
    /// throws past the dead store rather than the zero-row outcome an over-eager discard would produce.</summary>
    [Fact]
    public async Task AMidRecordStart_DropsOnlyTheCutHead()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var body = CutHead + Record("UTC", "nosuchuser");
        var client = new FakeRds { CsvBody = body };
        var logs = new RdsLogSource(_ => client);
        var ingestor = new RdsLogEventIngestor(store, TestLogHashKeys.Fixed, logs);

        var failure = await Assert.ThrowsAnyAsync<Exception>(
            () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true));

        Assert.IsNotType<RdsLogUnavailableException>(failure);
    }

    /* --- #4053 part c1: the carry across portions -------------------------------------------------------- */

    /* A complete record whose message field is multi-line, so a physical-line cut can land right after a
       newline that is still INSIDE that quoted field — the exact shape DownloadDBLogFilePortion produces. */
    private static string RecordWithMultiLineMessage(string message, string zone = "UTC") =>
        "2026-09-24 01:54:43.008 " + zone + ",\"nosuchuser\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,"
        + "\"startup\",2026-09-24 01:54:43 " + zone + ",3/3,0,FATAL,28000,\"" + message + "\","
        + ",,,,,,,,\"\",\"client backend\",,0\n";

    private static RdsCsvlogCarry.CsvPortion Step(RdsCsvlogCarry.CsvCarry carry, string text, bool pending) =>
        RdsCsvlogCarry.ParseCsvPortion(carry, text, pending);

    /// <summary>Portion 1 (pending) ends right after a newline inside a multi-line quoted message; portion 2
    /// finishes that record. The record before the straddle comes out of portion 1, and the straddling record
    /// comes out once, from portion 2. The inferred-edge parse #4135 used to call throws portion 1 away
    /// (asserted first), which the committed resume marker then made permanent.</summary>
    [Fact]
    public void AChunkEndingInsideARecord_LosesNothing_AndTheStraddlerComesOutOnce()
    {
        var straddler = RecordWithMultiLineMessage("line one\nline two");
        var cut = straddler.IndexOf("line one\n", StringComparison.Ordinal) + "line one\n".Length;
        var portion1 = Record("UTC", "first") + straddler[..cut];

        Assert.Empty(PgServerLogCsvParser.Parse(portion1, out _));

        var p1 = Step(RdsCsvlogCarry.CsvCarry.Empty, portion1, pending: true);
        Assert.Equal(new[] { "first" }, p1.Entries.ConvertAll(e => e.UserName ?? ""));
        Assert.Equal(0, p1.RecordsDiscarded);
        Assert.Equal(straddler[..cut], p1.Next.Partial);

        var p2 = Step(p1.Next, straddler[cut..], pending: false);
        var only = Assert.Single(p2.Entries);
        Assert.Equal("line one\nline two", only.Message);
        Assert.Equal(string.Empty, p2.Next.Partial);

        /* #4053 review round 1, item A: this portion ran with no known start (Step's carry above never
           passed through a file-start read), so the forward-only route's rule is that an unknown-start
           mode's next carry NEVER hands on a known start — it stays unknown until the next file's own
           offset-0 read. */
        Assert.False(p2.Next.StartKnown);
    }

    /// <summary>The portion read from offset 0 has a known start and the portion after it an unknown one: a
    /// straddling statement whose quoted field holds look-alike record lines keeps them inside its one
    /// record across both, with no extra entries at any step.</summary>
    [Fact]
    public void AKnownStart_KeepsLookAlikeLinesInsideTheStraddlingRecord()
    {
        /* csvlog doubles every quote inside a quoted field, so a planted look-alike reaches the file that way. */
        var lookAlikeBody = Record("UTC", "planted").TrimEnd('\n').Replace("\"", "\"\"", StringComparison.Ordinal);
        var straddler = RecordWithMultiLineMessage("line one\n" + lookAlikeBody + "\n" + lookAlikeBody + "\nline four");
        var cut = straddler.IndexOf("line one\n", StringComparison.Ordinal) + "line one\n".Length;

        /* #4053 review round 1, item A: the known start a real file-start read gives (CsvCarry with an
           empty partial and StartKnown true) — not derived from an end-of-file portion's own end, which the
           forward-only design no longer trusts. */
        var knownStart = new RdsCsvlogCarry.CsvCarry(string.Empty, true);

        var p1 = Step(knownStart, straddler[..cut], pending: true);
        Assert.Empty(p1.Entries);
        Assert.Equal(0, p1.RecordsDiscarded);
        Assert.False(p1.Next.StartKnown);

        var p2 = Step(p1.Next, straddler[cut..] + Record("UTC", "after"), pending: false);
        Assert.Equal(new[] { "nosuchuser", "after" }, p2.Entries.ConvertAll(e => e.UserName ?? ""));
        Assert.DoesNotContain(p2.Entries, e => e.UserName == "planted");
    }

    /// <summary>Bound: a pending portion with no boundary carries whole until the carry passes 1 MiB, when it is
    /// dropped, counted once, and the next start is unknown.</summary>
    [Fact]
    public void ACarryOverOneMiB_IsDroppedAndCountedOnce()
    {
        var p1 = Step(RdsCsvlogCarry.CsvCarry.Empty, new string('x', 600_000), pending: true);
        Assert.Equal(0, p1.RecordsDiscarded);
        Assert.Equal(600_000, p1.Next.Partial.Length);

        var p2 = Step(p1.Next, new string('x', 600_000), pending: true);
        Assert.Empty(p2.Entries);
        Assert.Equal(1, p2.RecordsDiscarded);
        Assert.Equal(string.Empty, p2.Next.Partial);
        Assert.False(p2.Next.StartKnown);
    }

    /// <summary>The wiring: the ingestor feeds each csv portion through the step with its carry. Portion 1
    /// (pending, one complete record plus a straddler's head) reaches the store for its one record.</summary>
    [Fact]
    public async Task TheIngestor_ReachesTheWriteForAPendingPortionsCompleteRecords()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var straddler = RecordWithMultiLineMessage("line one\nline two");
        var cut = straddler.IndexOf("line one\n", StringComparison.Ordinal) + "line one\n".Length;
        var client = new FakeRds
        {
            Portions = new Queue<(string, bool)>(new[] { (Record("UTC", "first") + straddler[..cut], true) }),
        };
        var ingestor = new RdsLogEventIngestor(store, TestLogHashKeys.Fixed, new RdsLogSource(_ => client));

        var failure = await Assert.ThrowsAnyAsync<Exception>(
            () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true));
        Assert.IsNotType<RdsLogUnavailableException>(failure);
    }

    /* --- #4053 review round 1, item 6: the remaining pure-step tests --------------------------------------- */

    /// <summary>Forward mode + a half-written last record: a portion with no pending data (the file's
    /// current end) that still ends mid-record, because the last write landed there. It's carried, not
    /// discarded and not scored as a boundary — forward mode never trusts a file's end — and the next
    /// portion completes it exactly once.</summary>
    [Fact]
    public void ForwardMode_AHalfWrittenLastRecord_IsCarriedThenCompletedOnce()
    {
        var knownStart = new RdsCsvlogCarry.CsvCarry(string.Empty, true);
        var full = Record("UTC", "first");
        var half = RecordWithMultiLineMessage("line one\nline two");
        var cut = half.IndexOf("line one\n", StringComparison.Ordinal) + "line one\n".Length;

        /* pending: false — this IS the file's current end, and forward mode must not treat
           that as license to score the cut as a boundary. */
        var p1 = Step(knownStart, full + half[..cut], pending: false);
        var only1 = Assert.Single(p1.Entries);
        Assert.Equal("first", only1.UserName);
        Assert.Equal(half[..cut], p1.Next.Partial);
        Assert.False(p1.Next.StartKnown);

        var p2 = Step(p1.Next, half[cut..], pending: false);
        var only2 = Assert.Single(p2.Entries);
        Assert.Equal("line one\nline two", only2.Message);
        Assert.Equal(string.Empty, p2.Next.Partial);
    }

    /// <summary>Forward mode + the race shape: a portion ends right after a newline that is still INSIDE a
    /// quoted field holding look-alike record lines. Neither this portion nor the next emits a look-alike —
    /// the review's own finding, now pinned on the forward-only route rather than the removed resync.</summary>
    [Fact]
    public void ForwardMode_TheRaceShape_NeverEmitsALookAlike()
    {
        var knownStart = new RdsCsvlogCarry.CsvCarry(string.Empty, true);
        var lookAlikeBody = Record("UTC", "planted").TrimEnd('\n').Replace("\"", "\"\"", StringComparison.Ordinal);
        var straddler = RecordWithMultiLineMessage("line one\n" + lookAlikeBody + "\nline three");
        var cut = straddler.IndexOf("line one\n", StringComparison.Ordinal) + "line one\n".Length;

        var p1 = Step(knownStart, straddler[..cut], pending: true);
        Assert.Empty(p1.Entries);
        Assert.Equal(0, p1.RecordsDiscarded);

        var p2 = Step(p1.Next, straddler[cut..] + Record("UTC", "after"), pending: false);
        Assert.Equal(new[] { "nosuchuser", "after" }, p2.Entries.ConvertAll(e => e.UserName ?? ""));
        Assert.DoesNotContain(p2.Entries, e => e.UserName == "planted");
    }

    /// <summary>Unknown-start mode never hands on a known start, over several portions — not just the one
    /// step <see cref="AChunkEndingInsideARecord_LosesNothing_AndTheStraddlerComesOutOnce"/> already checks.
    /// The only way this route's start ever becomes known again is a file-start read
    /// (<see cref="RdsLogSource.LogChunk.StartsAtFileStart"/>), never a forward walk in this mode.</summary>
    [Fact]
    public void UnknownStartMode_NeverHandsOnAKnownStart_OverSeveralPortions()
    {
        var carry = RdsCsvlogCarry.CsvCarry.Empty;

        for (var i = 0; i < 4; i++)
        {
            var step = Step(carry, Record("UTC", "user" + i), pending: true);
            Assert.False(step.Next.StartKnown);
            carry = step.Next;
        }
    }

    /// <summary>No end edge when the body doesn't end in '\n': unknown-start mode with no more data pending
    /// still must not state <c>EndsOnRecordBoundary</c> when the body's last character isn't a newline —
    /// merely stopping pending is not the same fact as ending on a boundary.</summary>
    [Fact]
    public void UnknownStartMode_NoTrailingNewline_DoesNotStateAnEndEdge()
    {
        /* One full record followed by a record's worth of text with the trailing newline removed — if
           EndsOnRecordBoundary were (wrongly) stated here, the parser would treat the missing newline's
           position as a boundary anyway and this second, truncated record would be scored rather than
           carried whole for the next portion to complete. */
        var body = Record("UTC", "first") + Record("UTC", "second").TrimEnd('\n');

        var step = Step(RdsCsvlogCarry.CsvCarry.Empty, body, pending: false);

        var only = Assert.Single(step.Entries);
        Assert.Equal("first", only.UserName);
        Assert.NotEmpty(step.Next.Partial);
        Assert.False(step.Next.StartKnown);
    }

    /// <summary>The bound on the portion read from offset 0: an unfinished record over 1 MiB at its end is
    /// dropped and counted once, the carry handed on is empty with an unknown start, and the complete
    /// records of the next read come out (#12335).</summary>
    [Fact]
    public void AFileStartRead_EndingInAnUnfinishedRecordOverTheBound_CountsOneDiscard_AndTheNextReadStoresItsRecords()
    {
        var knownStart = new RdsCsvlogCarry.CsvCarry(string.Empty, true);
        var oversized = Record("UTC", "first") + "2026-09-24 01:54:43.008 UTC,\"" + new string('x', RdsCsvlogCarry.MaxCarryLength + 10);

        var p1 = Step(knownStart, oversized, pending: true);

        var only = Assert.Single(p1.Entries);
        Assert.Equal("first", only.UserName);
        Assert.Equal(1, p1.RecordsDiscarded);
        Assert.Equal(string.Empty, p1.Next.Partial);
        Assert.False(p1.Next.StartKnown);

        var p2 = Step(p1.Next, Record("UTC", "second") + Record("UTC", "third"), pending: false);
        Assert.Equal(new[] { "second", "third" }, p2.Entries.ConvertAll(e => e.UserName ?? ""));
        Assert.Equal(0, p2.RecordsDiscarded);
    }

    /* --- #4053 review round 2: item 1, the RDS truncation notice ------------------------------------------ */

    /// <summary>Forward mode: a portion ending with the notice parses its records before the cut as usual,
    /// then hands on <see cref="RdsCsvlogCarry.CsvCarry.Empty"/> instead of the carried tail — the
    /// missing bytes past the cut mean the next portion's start is no longer known — and counts the drop
    /// as one discard.</summary>
    [Fact]
    public void ATruncationNoticeAtTheEnd_DropsTheCarry_AndCountsOneDiscard()
    {
        var knownStart = new RdsCsvlogCarry.CsvCarry(string.Empty, true);
        var body = Record("UTC", "first") + "2026-09-24 01:54:43.008 UTC,\"second\",\"postgres\",83,"
            + RdsCsvlogCarry.RdsTruncationNotice;

        var step = Step(knownStart, body, pending: true);

        var only = Assert.Single(step.Entries);
        Assert.Equal("first", only.UserName);
        Assert.Equal(1, step.RecordsDiscarded);
        Assert.Equal(string.Empty, step.Next.Partial);
        Assert.False(step.Next.StartKnown);
    }

    /// <summary>The notice text planted inside a quoted field (not at the portion's own end) must not force
    /// the downgrade: the carry keeps its known start and nothing is discarded for it, because a client's
    /// own field content, not AWS's own cut, put the text there.</summary>
    [Fact]
    public void ATruncationNoticeInTheMiddle_DoesNotDowngradeTheCarry()
    {
        var knownStart = new RdsCsvlogCarry.CsvCarry(string.Empty, true);
        var body = RecordWithMultiLineMessage(RdsCsvlogCarry.RdsTruncationNotice + "\nmore text");

        var step = Step(knownStart, body, pending: false);

        var only = Assert.Single(step.Entries);
        Assert.Equal(RdsCsvlogCarry.RdsTruncationNotice + "\nmore text", only.Message);
        Assert.Equal(0, step.RecordsDiscarded);
    }

    /// <summary>A replay (empty <c>Resume.Marker</c>) doesn't touch the carry: the ingestor updates its
    /// carry dictionary only when <c>CommitResume</c> actually advances, so a chunk RDS sent no token with
    /// must not glue this portion's tail onto itself and must not consume the marker/carry pair a later
    /// successful read still needs.</summary>
    [Fact]
    public async Task AReplayWithAnEmptyMarker_LeavesTheCarryUntouched()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);

        /* Review round 2: the old form of this test was vacuous, since both calls threw on the dead store
           before CommitResume and never reached the empty-marker path. Here, neither portion reaches a write
           unless the carry is WRONGLY updated:
           1. The first read has no marker (null NextMarker: the replay shape) and holds only a straddling
              record's head, so it has no events, no write, and reaches the carry bookkeeping. With an empty
              marker the carry must NOT be recorded.
           2. The second read holds only the straddler's tail. Without a carry, it is a cut head in
              unknown-start mode: no events, no write, no throw. Had the first read's carry been recorded,
              the two would glue into one complete record, reach the write, and throw on the dead store. */
        var straddler = RecordWithMultiLineMessage("line one\nline two");
        var cut = straddler.IndexOf("line one\n", StringComparison.Ordinal) + "line one\n".Length;

        var client = new FakeRds { CsvBody = straddler[..cut], NextMarker = null };
        var ingestor = new RdsLogEventIngestor(store, TestLogHashKeys.Fixed, new RdsLogSource(_ => client));
        var outcome1 = await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);
        Assert.Equal(0, outcome1.Rows);

        client.CsvBody = straddler[cut..];
        client.NextMarker = "MARKER-2";
        var outcome2 = await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);
        Assert.Equal(0, outcome2.Rows);
        Assert.Equal(2, client.Downloads.Count);
    }

    private static List<DescribeDBLogFilesDetails> Listing(params string[] csvFiles)
    {
        /* The stderr file is always the OLDEST entry, so the stale-csv check never fires in these tests. */
        var files = new List<DescribeDBLogFilesDetails> { new() { LogFileName = StderrFile, LastWritten = 1000 } };
        for (var i = 0; i < csvFiles.Length; i++)
        {
            files.Add(new() { LogFileName = csvFiles[i], LastWritten = 2000 + i });
        }

        return files;
    }

    /// <summary>A rotation through the whole ingestor. The first contact with file A reads its tail
    /// (a cut head, no events). File B then appears: the next cycle finishes A from its marker (#4708, nothing
    /// more in A here) and, in the same call, reads B from Marker "0", with a known start. B's first
    /// portion holds only a straddling record's head, and its second, in the following cycle, the tail. Joined,
    /// the two make one complete record, which reaches the write (and throws on the dead store).</summary>
    [Fact]
    public async Task ARotation_ReadsTheNewFileFromItsStart_AndWalksItForward()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        const string fileA = "error/postgresql.log.2026-09-24-05.csv";
        const string fileB = "error/postgresql.log.2026-09-24-06.csv";
        var straddler = RecordWithMultiLineMessage("line one\nline two");
        var cut = straddler.IndexOf("line one\n", StringComparison.Ordinal) + "line one\n".Length;

        var client = new FakeRds
        {
            Files = Listing(fileA),
            Script = new Queue<(string, bool, string?)>(new (string, bool, string?)[]
            {
                (CutHead, false, "A-1"),
                (string.Empty, false, "A-2"),
                (straddler[..cut], true, "B-1"),
                (straddler[cut..], false, "B-2"),
            }),
        };
        var ingestor = new RdsLogEventIngestor(store, TestLogHashKeys.Fixed, new RdsLogSource(_ => client));

        var first = await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);
        Assert.Equal(0, first.Rows);

        client.Files = Listing(fileA, fileB);
        var rotated = await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);
        Assert.Equal(0, rotated.Rows);
        Assert.Equal(fileA, client.Downloads[^2].LogFileName);
        Assert.Equal("A-1", client.Downloads[^2].Marker);
        Assert.Equal(fileB, client.Downloads[^1].LogFileName);
        Assert.Equal("0", client.Downloads[^1].Marker);

        var third = await Assert.ThrowsAnyAsync<Exception>(
            () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true));
        Assert.IsNotType<RdsLogUnavailableException>(third);
    }

    /// <summary>Review round 2 (item 4): a record dropped over the 1 MiB bound counts as one discard when it is
    /// dropped, and the rotation that follows counts nothing more for it (#12335).</summary>
    [Fact]
    public async Task ARotationAfterAnOverBoundDrop_CountsTheDroppedRecordOnceInTotal()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        const string fileA = "error/postgresql.log.2026-09-24-05.csv";
        const string fileB = "error/postgresql.log.2026-09-24-06.csv";
        const string fileC = "error/postgresql.log.2026-09-24-07.csv";
        var oversized = new string('x', RdsCsvlogCarry.MaxCarryLength + 10);

        var client = new FakeRds
        {
            Files = Listing(fileA),
            Script = new Queue<(string, bool, string?)>(new (string, bool, string?)[]
            {
                /* An empty first read: A gets a committed marker and no carry at all, so the only record a later
                   rotation can drop is B's over-bound one. */
                (string.Empty, false, "A-1"),
                /* The reads that finish A and B on their rotations (#4708): nothing more in either. */
                (string.Empty, false, "A-2"),
                (oversized, true, "B-1"),
                (string.Empty, false, "B-2"),
                ("no newline here", true, "C-1"),
            }),
        };
        var ingestor = new RdsLogEventIngestor(store, TestLogHashKeys.Fixed, new RdsLogSource(_ => client));

        await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);

        /* One call finishes A and opens B, whose oversized unfinished record is dropped and counted. */
        client.Files = Listing(fileA, fileB);
        var overTheBound = await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);
        Assert.Equal(1, overTheBound.CsvRecordsDiscarded);

        /* The next call finishes B and opens C from its first line: nothing is held for B, so nothing more is counted. */
        client.Files = Listing(fileA, fileB, fileC);
        var rotated = await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);
        Assert.Equal("0", client.Downloads[^1].Marker);
        Assert.Equal(0, rotated.CsvRecordsDiscarded);
    }

    /* --- #12335: a marker read starts with an unknown record start ---------------------------------------- */

    /* A record whose log_time second is unique to it, so the events a read stores name the records they came from. */
    private static string Numbered(int second, string message = "role does not exist") =>
        RecordWithMultiLineMessage(message).Replace(
            "01:54:43.008", "01:54:" + second.ToString("D2", CultureInfo.InvariantCulture) + ".008", StringComparison.Ordinal);

    /* The text of a read that begins a few dozen characters before the previous read's end, inside the quoted
       message field of that read's last record. */
    private static string RepeatOfTheEnd(string previousRead) =>
        previousRead[previousRead.LastIndexOf("exist\"", StringComparison.Ordinal)..];

    /* A record without its first characters: the text begins inside its quoted user_name field. */
    private static string FromInsideTheFirstField(string record) =>
        record[(record.IndexOf("\"nosuchuser", StringComparison.Ordinal) + 2)..];

    /// <summary>Reads of ONE file through the ingestor: a rotation opens the file, so its first read is a read
    /// from offset 0 and every later read is a marker read. Returns the events each read stored.</summary>
    private static async Task<List<PgLogEvent[]>> EventsOfOneFileAsync(params (string Body, bool Pending)[] reads)
    {
        const string fileA = "error/postgresql.log.2026-09-24-05.csv";
        const string fileB = "error/postgresql.log.2026-09-24-06.csv";
        var script = new List<(string, bool, string?)> { (string.Empty, false, "A-1"), (string.Empty, false, "A-2") };
        for (var i = 0; i < reads.Length; i++)
        {
            script.Add((reads[i].Body, reads[i].Pending, "B-" + (i + 1).ToString(CultureInfo.InvariantCulture)));
        }

        var client = new FakeRds { Files = Listing(fileA), Script = new Queue<(string, bool, string?)>(script) };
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

        await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);
        client.Files = Listing(fileA, fileB);

        var perRead = new List<PgLogEvent[]>();
        for (var i = 0; i < reads.Length; i++)
        {
            stored.Clear();
            await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);
            perRead.Add(stored.ToArray());
        }

        Assert.Equal(reads.Length + 2, client.Downloads.Count);
        Assert.Equal("0", client.Downloads[2].Marker);
        return perRead;
    }

    /// <summary>The seconds of the events each read of <c>EventsOfOneFileAsync</c> stored.</summary>
    private static async Task<List<int[]>> ReadsOfOneFileAsync(params (string Body, bool Pending)[] reads) =>
        (await EventsOfOneFileAsync(reads)).ConvertAll(events => events.Select(e => e.OccurredAtUtc.Second).ToArray());

    /// <summary>Marker reads whose text starts with the end of the previous read's text, inside a quoted field of
    /// that read's last record, still store every complete record of each read.</summary>
    [Fact]
    public async Task AMarkerReadThatRepeatsTheEndOfTheLastRead_StoresItsCompleteRecords()
    {
        var read1 = Numbered(1) + Numbered(2, "line one\nline two") + Numbered(3);
        var read2 = RepeatOfTheEnd(read1) + Numbered(4) + Numbered(5, "line one\nline two") + Numbered(6);
        var read3 = RepeatOfTheEnd(read2) + Numbered(7, "line one\nline two") + Numbered(8);
        var read4 = RepeatOfTheEnd(read3) + Numbered(9) + Numbered(10, "line one\nline two") + Numbered(11);

        var stored = await ReadsOfOneFileAsync((read1, true), (read2, true), (read3, true), (read4, true));

        Assert.Equal(new[] { 1, 2, 3 }, stored[0]);
        Assert.Equal(new[] { 4, 5, 6 }, stored[1]);
        Assert.Equal(new[] { 7, 8 }, stored[2]);
        Assert.Equal(new[] { 9, 10, 11 }, stored[3]);
    }

    /// <summary>Marker reads whose text is missing its first characters, so it starts inside a quoted field of its
    /// own first record, still store every record that is whole in the read. The cut first record does not come out.</summary>
    [Fact]
    public async Task AMarkerReadThatStartsInsideAQuotedField_StoresItsCompleteRecords()
    {
        var read1 = Numbered(1) + Numbered(2, "line one\nline two") + Numbered(3);
        var read2 = FromInsideTheFirstField(Numbered(4)) + Numbered(5, "line one\nline two") + Numbered(6);
        var read3 = FromInsideTheFirstField(Numbered(7)) + Numbered(8) + Numbered(9, "line one\nline two");
        var read4 = FromInsideTheFirstField(Numbered(10)) + Numbered(11, "line one\nline two") + Numbered(12);

        var stored = await ReadsOfOneFileAsync((read1, true), (read2, true), (read3, true), (read4, true));

        Assert.Equal(new[] { 1, 2, 3 }, stored[0]);
        Assert.Equal(new[] { 5, 6 }, stored[1]);
        Assert.Equal(new[] { 8, 9 }, stored[2]);
        Assert.Equal(new[] { 11, 12 }, stored[3]);
    }

    /// <summary>Marker reads that each start exactly where the previous one ended, one of them ending inside a
    /// multi-line record that the next read completes, store every record once.</summary>
    [Fact]
    public async Task AMarkerReadThatStartsWhereTheLastEnded_StoresEveryRecordOnce()
    {
        var straddler = Numbered(5, "line one\nline two");
        var cut = straddler.IndexOf("line one\n", StringComparison.Ordinal) + "line one\n".Length;
        var read1 = Numbered(1) + Numbered(2, "line one\nline two") + Numbered(3);
        var read2 = Numbered(4) + straddler[..cut];
        var read3 = straddler[cut..] + Numbered(6) + Numbered(7);
        var read4 = Numbered(8) + Numbered(9, "line one\nline two");

        var stored = await ReadsOfOneFileAsync((read1, true), (read2, true), (read3, true), (read4, true));

        Assert.Equal(new[] { 1, 2, 3 }, stored[0]);
        Assert.Equal(new[] { 4 }, stored[1]);
        Assert.Equal(new[] { 5, 6, 7 }, stored[2]);
        Assert.Equal(new[] { 8, 9 }, stored[3]);
    }

    /// <summary>A read from offset 0 that returns no text leaves no known start behind: the marker read after it is
    /// parsed with an unknown start, so a text that begins inside a quoted field still yields its complete records.</summary>
    [Fact]
    public async Task AMarkerReadAfterAnEmptyFileStartRead_IsParsedWithAnUnknownStart()
    {
        var marker = FromInsideTheFirstField(Numbered(1)) + Numbered(2) + Numbered(3, "line one\nline two");

        var stored = await ReadsOfOneFileAsync((string.Empty, false), (marker, true));

        Assert.Empty(stored[0]);
        Assert.Equal(new[] { 2, 3 }, stored[1]);
    }

    /// <summary>A marker read has no known start, so this read is decided from its stated end, as on the first reads
    /// after a service start (#12335).</summary>
    [Fact]
    public void AMarkerRead_EndingInsideAnOpenQuotedField_RightAfterALookAlike_ReadsTheLookAlikeAsItsLastRecord()
    {
        var lookAlikeBody = Record("UTC", "planted").TrimEnd('\n').Replace("\"", "\"\"", StringComparison.Ordinal);
        var straddler = RecordWithMultiLineMessage("line one\n" + lookAlikeBody + "\nline four");
        var cut = straddler.IndexOf("line four", StringComparison.Ordinal);

        var p1 = Step(RdsCsvlogCarry.CsvCarry.Empty, straddler[..cut], pending: false);
        var lookAlike = Assert.Single(p1.Entries);
        Assert.Contains("planted", lookAlike.RawText, StringComparison.Ordinal);
        Assert.Equal(0, p1.RecordsDiscarded);
        Assert.Equal(string.Empty, p1.Next.Partial);
        Assert.False(p1.Next.StartKnown);

        var p2 = Step(p1.Next, straddler[cut..] + Record("UTC", "after"), pending: false);
        Assert.Equal(new[] { "after" }, p2.Entries.ConvertAll(e => e.UserName ?? ""));
        Assert.Equal(0, p2.RecordsDiscarded);
    }

    /* --- #12344: a long quoted field of short lines that each look like a whole record -------------------- */

    /// <summary>A marker read holds real records, then one record whose quoted message is many short lines that each
    /// look like a whole record, then more real records, then an unfinished record. It stores the long record as one
    /// event with its whole message and every real record, and no look-alike line as an event of its own.</summary>
    [Fact]
    public async Task AMarkerReadWithALongQuotedFieldOfShortLines_StoresItAsOneEvent_AndTheRecordsAroundIt()
    {
        /* The look-alike lines carry second 59 and every real record its own number below it. */
        var lookAlike = Numbered(59, "look-alike").TrimEnd('\n');
        var longMessage = "first line\n" + string.Join("\n", Enumerable.Repeat(lookAlike, 8)) + "\nlast line";
        var unfinished = Numbered(6, "still open");
        var openRecord = unfinished[..(unfinished.IndexOf("still open", StringComparison.Ordinal) + "still open".Length)];
        var marker = Numbered(1) + Numbered(2) + Numbered(3, longMessage.Replace("\"", "\"\"", StringComparison.Ordinal))
            + Numbered(4) + Numbered(5) + openRecord;

        var stored = await EventsOfOneFileAsync((Numbered(9), true), (marker, true));

        Assert.Equal(new[] { 9 }, stored[0].Select(e => e.OccurredAtUtc.Second).ToArray());
        var seconds = stored[1].Select(e => e.OccurredAtUtc.Second).ToArray();
        Assert.DoesNotContain(59, seconds);
        Assert.Equal(new[] { 1, 2, 3, 4, 5 }, seconds);
        Assert.StartsWith("first line", stored[1][2].Message, StringComparison.Ordinal);
        Assert.EndsWith("last line", stored[1][2].Message, StringComparison.Ordinal);
    }
}
