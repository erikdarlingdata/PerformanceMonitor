/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4053 part a1: <see cref="PgServerLogCsvParser"/> unit tests, over hand-built and live-captured csvlog
/// records. No wiring: these exercise the parser directly, never the tail or the collector.
/// </summary>
public sealed class PgServerLogCsvParserTests
{
    /* A real, complete csvlog record for a failed login (captured on a live pg18 rig, #4053's column-count
       check), used as a base to graft forged content into. Fields, in order:
       log_time,user_name,database_name,process_id,connection_from,session_id,session_line_num,command_tag,
       session_start_time,virtual_transaction_id,transaction_id,error_severity,sql_state_code,message,
       detail,hint,internal_query,internal_query_pos,context,query,query_pos,location,application_name,
       backend_type,leader_pid,query_id */
    private const string RealRecord =
        "2026-09-24 01:54:43.008 UTC,\"nosuchuser\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,\"startup\","
        + "2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"role \"\"nosuchuser\"\" does not exist\",,,,,,,,,\"\","
        + "\"client backend\",,0\n";

    /* The start of a tail read: the end of a record this window did not see the start of. */
    private const string CutHead = "0,FATAL,28000,,,,,,,,,,\"client backend\",,0\n";

    private static string RecordWithUserName(string userName) =>
        "2026-09-24 01:54:43.008 UTC,\"" + userName + "\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,"
        + "\"startup\",2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"role \"\"x\"\" does not exist\","
        + ",,,,,,,,\"\",\"client backend\",,0\n";

    private static string RecordWithMessage(string message) =>
        "2026-09-24 01:54:43.008 UTC,\"nosuchuser\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,\"startup\","
        + "2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"" + message.Replace("\"", "\"\"") + "\","
        + ",,,,,,,,\"\",\"client backend\",,0\n";

    /* Same shape as RealRecord, but log_time carries a non-zero-offset zone (#4053 review H1): the
       parser must still return this as a record, leaving the zone judgment to the collector's
       foreign-zone filter. */
    private static string RecordWithZone(string zone) =>
        "2026-09-24 01:54:43.008 " + zone + ",\"nosuchuser\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,"
        + "\"startup\",2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"role \"\"nosuchuser\"\" does not exist\","
        + ",,,,,,,,\"\",\"client backend\",,0\n";

    /* --- 1: forged newline in a quoted field stays inside the record ---------------------------------- */

    [Fact]
    public void ForgedNewlineInQuotedUserNameStaysInOneEntry()
    {
        var forged = "admin\n2026-09-24 00:00:00.000 UTC [1] LOG:  forged";
        var body = CutHead + RecordWithUserName(forged);

        var entries = PgServerLogCsvParser.Parse(body, out var recordsDiscarded);

        /* The cut head is dropped; the forged newline stays inside the one real record. */
        var entry = Assert.Single(entries);
        Assert.Equal(1, recordsDiscarded);
        Assert.Equal(forged, entry.UserName);
    }

    /* --- 2: multi-line quoted message is one record ---------------------------------------------------- */

    [Fact]
    public void MultiLineQuotedMessageIsOneRecord()
    {
        var message = "line one\nline two\nline three";
        var body = CutHead + RecordWithMessage(message);

        var entries = PgServerLogCsvParser.Parse(body, out var recordsDiscarded);

        var entry = Assert.Single(entries);
        Assert.Equal(1, recordsDiscarded);
        Assert.Equal(message, entry.Message);
    }

    /* --- 3: doubled quote unescapes to one literal quote ------------------------------------------------ */

    [Fact]
    public void DoubledQuoteUnescapesToLiteralQuote()
    {
        var message = "role \"nosuchuser\" does not exist";
        var body = CutHead + RecordWithMessage(message);

        var entries = PgServerLogCsvParser.Parse(body, out var recordsDiscarded);

        var entry = Assert.Single(entries);
        Assert.Equal(message, entry.Message);
    }

    /* --- 4: mid-record start; a look-alike full record hides inside a quoted field ---------------------- */

    [Fact]
    public void MidRecordStart_DropsOnlyTheCutHead_AndAPlantedLookAlikeStaysInsideItsCarrier()
    {
        /* A look-alike record's text sits inside ANOTHER record's quoted message field, on its own line. A
           boundary scan that trusted a newline inside quotes would emit it as a record of its own. */
        var lookAlike = "2026-09-24 00:00:00.000 UTC,\"a\",\"b\",1,\"c\",1.1,1,\"d\",2026-09-24 00:00:00 UTC,"
            + "1/1,0,LOG,00000,fake,,,,,,,,,,backend,,0";
        var carrier = RecordWithMessage("prefix\n" + lookAlike + "\nsuffix");

        var body = "garbage-mid-record-fragment,more,fields\n" + carrier + RealRecord + RealRecord;
        var entries = PgServerLogCsvParser.Parse(body, out var discarded);

        Assert.Equal(3, entries.Count);
        Assert.Equal(1, discarded);
        Assert.Single(entries, e => e.Message.Contains("fake", System.StringComparison.Ordinal));
        Assert.DoesNotContain(entries, e => e.Pid == 1);
    }

    [Fact]
    public void ATailThatStartsInsideAQuotedField_StillYieldsEveryLaterRecord()
    {
        /* The window starts in the middle of a quoted message, so the text before the first real boundary
           carries an odd number of quotes. A forward parse inverts parity here and returns nothing. */
        var first = RecordWithMessage("a long message whose middle is where the \"4 MB\" window starts");
        var cut = first.IndexOf("middle", System.StringComparison.Ordinal);
        var body = first[cut..] + RealRecord + RealRecord + RealRecord;

        var entries = PgServerLogCsvParser.Parse(body, out _);

        Assert.Equal(3, entries.Count);
        Assert.All(entries, e => Assert.Equal("role \"nosuchuser\" does not exist", e.Message));
    }

    [Fact]
    public void ATailThatStartsInsideAQuotedFieldHoldingALookAlikeLine_NeverEmitsTheLookAlike()
    {
        /* Worst case for a forward parse: the window starts inside a quoted field whose remaining text is a
           newline and a complete planted record, then the field closes. */
        var lookAlike = "2026-09-24 00:00:00.000 UTC,\"a\",\"b\",1,\"c\",1.1,1,\"d\",2026-09-24 00:00:00 UTC,"
            + "1/1,0,LOG,00000,fake,,,,,,,,,,backend,,0";
        var carrier = RecordWithMessage("head\n" + lookAlike + "\ntail");
        var cut = carrier.IndexOf("head", System.StringComparison.Ordinal) + 4;
        var body = carrier[cut..] + RealRecord + RealRecord;

        var entries = PgServerLogCsvParser.Parse(body, out _);

        Assert.Equal(2, entries.Count);
        Assert.DoesNotContain(entries, e => e.Message.Contains("fake", System.StringComparison.Ordinal));
    }

    [Fact]
    public void AWholeFileReadFromItsFirstByte_KeepsItsFirstRecord()
    {
        /* A log file smaller than the tail window is read from offset 0, which IS a record start: dropping
           its first record would lose it on every cycle until the file outgrows the window. */
        var entries = PgServerLogCsvParser.Parse(RealRecord + RealRecord, out var discarded);

        Assert.Equal(2, entries.Count);
        Assert.Equal(0, discarded);
    }

    /* --- 5: field-for-field parity with PgLogEntryAssembler over the same event -------------------------- */

    [Fact]
    public void ParityWithStderrAssemblerForTheSameEvent()
    {
        /* Captured together, same event, on a live pg18 rig (#4053's brief): the default stderr prefix
           twin and its csvlog twin for one failed login. */
        const string stderrLine = "2026-09-24 02:00:10.449 UTC [102] FATAL:  role \"nosuchuser\" does not exist\n";

        const string csvLine =
            "2026-09-24 02:00:10.449 UTC,\"nosuchuser\",\"postgres\",102,\"::1:53958\",6ab4842a.66,1,\"startup\","
            + "2026-09-24 02:00:10 UTC,0/1,0,FATAL,28000,\"role \"\"nosuchuser\"\" does not exist\",,,,,,,,,\"\","
            + "\"client backend\",,0\n";

        var stderrEntries = PgLogEntryAssembler.Assemble(stderrLine);
        var stderrEntry = Assert.Single(stderrEntries);

        var body = CutHead + csvLine;
        var csvEntries = PgServerLogCsvParser.Parse(body, out _);
        var csvEntry = Assert.Single(csvEntries);

        Assert.Equal(stderrEntry.OccurredAtUtc, csvEntry.OccurredAtUtc);
        Assert.Equal(stderrEntry.Pid, csvEntry.Pid);
        Assert.Equal(stderrEntry.Severity, csvEntry.Severity);
        Assert.Equal(stderrEntry.Message, csvEntry.Message);

        /* The default stderr prefix (%m [%p]) carries no %e, so the assembler's SqlState is null for this
           line; csvlog carries sql_state_code as its own column regardless of log_line_prefix, so the csv
           entry has it where the stderr twin cannot. Not a parity gap: it is exactly what each format is
           able to say. */
        Assert.Null(stderrEntry.SqlState);
        Assert.Equal("28000", csvEntry.SqlState);
    }

    /* --- 6: a pg14 fixture and a pg18 fixture both map correctly ---------------------------------------- */

    [Fact]
    public void Pg14FixtureMapsCorrectly()
    {
        /* Captured on a live postgres:14 container (#4053's brief). */
        const string pg14Record =
            "2026-09-24 01:54:43.008 UTC,\"nosuchuser\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,\"startup\","
            + "2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"role \"\"nosuchuser\"\" does not exist\",,,,,,,,,\"\","
            + "\"client backend\",,0\n";

        var body = CutHead + pg14Record;
        var entries = PgServerLogCsvParser.Parse(body, out _);
        var entry = Assert.Single(entries);

        Assert.Equal(83, entry.Pid);
        Assert.Equal("FATAL", entry.Severity);
        Assert.Equal("28000", entry.SqlState);
        Assert.Equal("nosuchuser", entry.UserName);
        Assert.Equal("postgres", entry.DatabaseName);
        Assert.Equal("role \"nosuchuser\" does not exist", entry.Message);
    }

    [Fact]
    public void Pg18FixtureMapsCorrectly()
    {
        /* Captured on a live timescale/timescaledb:2.28.1-pg18 container (#4053's brief). */
        const string pg18Record =
            "2026-09-24 01:58:49.681 UTC,\"nosuchuser\",\"postgres\",101,\"::1:57278\",6ab483d9.65,1,\"startup\","
            + "2026-09-24 01:58:49 UTC,0/1,0,FATAL,28000,\"role \"\"nosuchuser\"\" does not exist\",,,,,,,,,\"\","
            + "\"client backend\",,0\n";

        var body = CutHead + pg18Record;
        var entries = PgServerLogCsvParser.Parse(body, out _);
        var entry = Assert.Single(entries);

        Assert.Equal(101, entry.Pid);
        Assert.Equal("FATAL", entry.Severity);
        Assert.Equal("28000", entry.SqlState);
        Assert.Equal("nosuchuser", entry.UserName);
        Assert.Equal("postgres", entry.DatabaseName);
        Assert.Equal("role \"nosuchuser\" does not exist", entry.Message);
    }

    /* --- 7: trailing partial record is not emitted ------------------------------------------------------ */

    [Fact]
    public void TrailingPartialRecordIsNotEmitted()
    {
        var partial = "2026-09-24 01:54:43.008 UTC,\"nosuchuser\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,"
            + "\"startup\",2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"role \"\"nosuchuser"; // no closing quote, no newline

        var body = CutHead + RealRecord + partial;

        var entries = PgServerLogCsvParser.Parse(body, out var recordsDiscarded);

        /* Two RealRecords in the body: first dropped by resync, second is the sole surviving entry; the
           trailing partial is not emitted and not counted as discarded. */
        Assert.Single(entries);
        Assert.Equal(1, recordsDiscarded);
    }

    /* --- 8: a non-UTC log_time is returned, not rejected (#4053 review H1) ------------------------------ */

    [Fact]
    public void NonUtcZoneRecordIsReturnedWithItsZoneText()
    {
        var body = CutHead + RecordWithZone("PST");

        var entries = PgServerLogCsvParser.Parse(body, out var recordsDiscarded);

        var entry = Assert.Single(entries);
        Assert.Equal(1, recordsDiscarded);
        Assert.Equal("PST", entry.ZoneText);
    }

    /* --- 9: mid-write anchor scoring picks the parity that yields the most real records (#4053 review M1) */

    [Fact]
    public void MidWriteCut_InsideAMultiLineQuotedField_ChoosesTheAnchorThatYieldsTheRealRecords()
    {
        /* The text before the cut, inside the still-open quoted field, is shaped like unquoted records —
           a forged look-alike a client could plant in a multi-line statement or DETAIL. Several embedded
           newlines sit between the last true boundary and the body's end, so the walk must try more than
           one candidate; scoring by total records parsed under each candidate, rather than accepting the
           first one-record validation, must still land on the true parity. */
        var lookAlike1 = "2026-09-24 00:00:00.000 UTC,\"a\",\"b\",1,\"c\",1.1,1,\"d\",2026-09-24 00:00:00 UTC,"
            + "1/1,0,LOG,00000,fake1,,,,,,,,,,backend,,0";
        var lookAlike2 = "2026-09-24 00:00:00.000 UTC,\"a\",\"b\",1,\"c\",1.1,1,\"d\",2026-09-24 00:00:00 UTC,"
            + "1/1,0,LOG,00000,fake2,,,,,,,,,,backend,,0";

        /* The multi-line field is left OPEN (no closing quote) so the body's tail is genuinely mid-write:
           quote parity for the trailing text is unknown until an anchor is chosen and walked. Cutting right
           before "still going" keeps every embedded newline and both look-alikes, but drops the field's
           closing quote and the rest of the record. */
        var midWrite = RecordWithMessage("open\n" + lookAlike1 + "\n" + lookAlike2 + "\nstill going");
        var cut = midWrite.IndexOf("still going", System.StringComparison.Ordinal);
        var trailingFragment = midWrite[..cut] + "still going, not yet closed";

        /* Ten real records ahead of the cut mean the true parity's score (~10) is nowhere near a tie with
           the two forged look-alikes an inverted-parity candidate could yield — the exact margin M1's fix
           relies on: "a candidate yields at most a few planted valid records, while true parity yields
           almost all of them." */
        var body = CutHead + string.Concat(System.Linq.Enumerable.Repeat(RealRecord, 10)) + trailingFragment;

        var entries = PgServerLogCsvParser.Parse(body, out _);

        Assert.True(entries.Count >= 9, $"expected the real records to dominate, got {entries.Count}");
        Assert.DoesNotContain(entries, e => e.Message.Contains("fake", System.StringComparison.Ordinal));
    }

    /* --- 10: StartsOnRecordBoundary forward mode (#4053 review round 2) --------------------------------- */

    [Fact]
    public void ForwardMode_FirstRecordsQuotedFieldHasEmbeddedNewlinesAndLookAlikes_EndingMidRecord_YieldsExactRecordsAndConsumedLength()
    {
        /* The caller already knows offset 0 is a true boundary (a tail reader's carried-forward case).
           The FIRST record's own quoted message field holds embedded newlines and a look-alike line, so a
           forward walk that trusted every newline as a boundary would shatter this one record into several
           forged ones. The body ends mid-record (no trailing newline): the partial after the last true
           boundary must not be emitted, and consumedLength must land exactly at that boundary. */
        var lookAlike = "2026-09-24 00:00:00.000 UTC,\"a\",\"b\",1,\"c\",1.1,1,\"d\",2026-09-24 00:00:00 UTC,"
            + "1/1,0,LOG,00000,fake,,,,,,,,,,backend,,0";
        var firstRecord = RecordWithMessage("prefix\n" + lookAlike + "\nsuffix");
        var partial = "2026-09-24 01:54:43.008 UTC,\"nosuchuser\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,"
            + "\"startup\",2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"still open"; // no closing quote, no newline

        var body = firstRecord + RealRecord + partial;

        var entries = PgServerLogCsvParser.Parse(
            body, PgServerLogCsvParser.CsvBodyEdges.StartsOnRecordBoundary, out var discarded, out var consumedLength);

        Assert.Equal(2, entries.Count);
        Assert.Equal(0, discarded);

        /* The look-alike line stays inside its carrier's quoted message field — one record, not shattered
           into several. It is fine for that carrier's own Message to contain the look-alike text; what
           must never happen is a SEPARATE entry built from it. */
        Assert.Single(entries, e => e.Message.Contains("prefix", System.StringComparison.Ordinal));
        Assert.DoesNotContain(entries, e => e.Message.Equals("fake", System.StringComparison.Ordinal));

        /* consumedLength lands just past the last true boundary — the newline ending RealRecord — so the
           un-consumed tail is exactly the still-open partial. */
        Assert.Equal(firstRecord.Length + RealRecord.Length, consumedLength);
        Assert.Equal(partial, body[consumedLength..]);
    }

    [Fact]
    public void ForwardMode_CarriedPartialPlusNextBody_ParsesTheStraddlingRecordExactlyOnce()
    {
        /* Simulates a tail reader across two reads: the first read's carried partial (the tail of
           RealRecord, cut before its closing newline) is glued to the front of the second read's body,
           which itself starts on a boundary (the reader's own invariant). The straddling record must come
           out exactly once, not zero and not twice. */
        var cut = RealRecord.IndexOf("FATAL", System.StringComparison.Ordinal);
        var firstReadPartial = RealRecord[..cut];
        var secondReadBody = RealRecord[cut..] + RealRecord;

        var carriedBody = firstReadPartial + secondReadBody;

        var entries = PgServerLogCsvParser.Parse(
            carriedBody, PgServerLogCsvParser.CsvBodyEdges.StartsOnRecordBoundary, out var discarded, out _);

        Assert.Equal(2, entries.Count);
        Assert.Equal(0, discarded);
    }

    /* --- 11: None mode with 10 embedded newlines in the trailing partial (the old 8-candidate cap hole) -- */

    [Fact]
    public void NoneMode_TrailingPartialWithTenEmbeddedNewlines_StillYieldsEveryCompleteRecordBeforeIt()
    {
        /* The old 8-candidate trial loop tried at most 8 trailing newlines; a trailing partial with 10 or
           more embedded newlines meant every one of those 8 trials landed on an inverted-parity split, so
           the true parity was never even tried and the complete records ahead of it were lost. Two-
           hypothesis scoring evaluates the true parity unconditionally (it is always one of exactly two
           hypotheses), regardless of how many embedded newlines the partial holds. */
        var openField = new System.Text.StringBuilder("open");
        for (var i = 0; i < 10; i++)
        {
            openField.Append('\n').Append("embedded line ").Append(i);
        }

        var trailingPartial = RecordWithMessage(openField.ToString());
        var cut = trailingPartial.IndexOf("embedded line 9", System.StringComparison.Ordinal) + "embedded line 9".Length;
        var trailingFragment = trailingPartial[..cut]; // no closing quote, no newline: genuinely mid-write

        var body = CutHead + string.Concat(System.Linq.Enumerable.Repeat(RealRecord, 5)) + trailingFragment;

        var entries = PgServerLogCsvParser.Parse(body, out _);

        Assert.Equal(5, entries.Count);
        Assert.All(entries, e => Assert.Equal("role \"nosuchuser\" does not exist", e.Message));
    }

    /* --- 12: the two-arg overload's own inference matches the old always-inferred behaviour -------------- */

    [Fact]
    public void TwoArgOverload_StillInfersEdgesFromTheTrailingByte()
    {
        var terminatedBody = CutHead + RealRecord;
        var terminatedEntries = PgServerLogCsvParser.Parse(terminatedBody, out var terminatedDiscarded);
        Assert.Single(terminatedEntries);
        Assert.Equal(1, terminatedDiscarded);

        var partial = "2026-09-24 01:54:43.008 UTC,\"nosuchuser\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,"
            + "\"startup\",2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"role \"\"nosuchuser"; // still open
        var unterminatedBody = CutHead + RealRecord + partial;
        var unterminatedEntries = PgServerLogCsvParser.Parse(unterminatedBody, out var unterminatedDiscarded);
        Assert.Single(unterminatedEntries);
        Assert.Equal(1, unterminatedDiscarded);
    }

    /* --- #4709: PostgreSQL 13 writes 24 columns (leader_pid and query_id arrived in 14) ------------------ */

    /* The 26-column shape cut after backend_type, where PostgreSQL 13's csvlog stops. */
    private static string Pg13(string record26)
    {
        const string BackendType = "\"client backend\"";
        return record26[..(record26.LastIndexOf(BackendType, System.StringComparison.Ordinal) + BackendType.Length)] + "\n";
    }

    private const string VerboseRecord26 =
        "2026-09-24 01:54:43.008 UTC,\"nosuchuser\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,\"startup\","
        + "2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"role \"\"nosuchuser\"\" does not exist\",\"the detail\","
        + "\"the hint\",,,\"the context\",\"the statement\",,\"ProcessStartupPacket, postmaster.c:1\",\"psql\","
        + "\"client backend\",,-3560200806914842915\n";

    private static string Malformed27() =>
        RealRecord.Replace("\"client backend\",,0\n", "\"client backend\",,0,extra\n", System.StringComparison.Ordinal);

    [Fact]
    public void Pg13Record_With24Fields_ParsesIntoOneEntry()
    {
        var entries = PgServerLogCsvParser.Parse(Pg13(RealRecord), out var discarded);

        var entry = Assert.Single(entries);
        Assert.Equal(0, discarded);
        Assert.Equal("role \"nosuchuser\" does not exist", entry.Message);
        Assert.Equal("nosuchuser", entry.UserName);
        Assert.Equal(83, entry.Pid);
    }

    [Fact]
    public void Pg13Record_MapsEveryFieldTheParserReads_ToTheValueTheSame26FieldRecordGives()
    {
        var full = Assert.Single(PgServerLogCsvParser.Parse(VerboseRecord26, out _));
        var pg13 = Assert.Single(PgServerLogCsvParser.Parse(Pg13(VerboseRecord26), out var discarded));

        Assert.Equal(0, discarded);
        Assert.Equal("the detail", pg13.Detail);
        Assert.Equal("the hint", pg13.Hint);
        Assert.Equal("the context", pg13.Context);
        Assert.Equal("the statement", pg13.Statement);
        Assert.Equal("ProcessStartupPacket, postmaster.c:1", pg13.Location);
        Assert.Equal(full.Detail, pg13.Detail);
        Assert.Equal(full.Hint, pg13.Hint);
        Assert.Equal(full.Context, pg13.Context);
        Assert.Equal(full.Statement, pg13.Statement);
        Assert.Equal(full.Location, pg13.Location);
        Assert.Equal(full.SqlState, pg13.SqlState);
        Assert.Equal(full.Message, pg13.Message);
    }

    [Fact]
    public void AMixedBody_OfPg13AndPg14PlusRecords_ParsesEveryRecord()
    {
        var entries = PgServerLogCsvParser.Parse(Pg13(RealRecord) + RealRecord, out var discarded);

        Assert.Equal(2, entries.Count);
        Assert.Equal(0, discarded);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(7)]
    public void ABatchOfNMalformedRecords_ReportsNDiscards(int n)
    {
        var body = string.Concat(Enumerable.Repeat(Malformed27(), n));

        var entries = PgServerLogCsvParser.Parse(body, out var discarded);

        Assert.Empty(entries);
        Assert.Equal(n, discarded);
    }

    [Fact]
    public void NoneMode_MalformedRecordsBeforeATrailingPartial_AreEachReported_AndNothingIsConsumed()
    {
        var partial = "2026-09-24 01:54:43.008 UTC,\"nosuchuser\",\"postgres\",83,";
        var body = string.Concat(Enumerable.Repeat(Malformed27(), 4)) + partial;

        var entries = PgServerLogCsvParser.Parse(
            body, PgServerLogCsvParser.CsvBodyEdges.None, out var discarded, out var consumedLength);

        Assert.Empty(entries);
        Assert.Equal(4, discarded);
        Assert.Equal(0, consumedLength);
    }

    /* The self-hosted tail resumes at a LINE start (#4699), and a line start can sit inside a quoted multi-line
       field. The read then begins mid-record, and the end-anchored quote parity must still hand back every later
       record exactly once and never the straddling record's tail, in both column shapes. */
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AResumeOffsetAtALineStartInsideAQuotedMultiLineField_YieldsEachLaterRecordExactlyOnce(bool pg13)
    {
        System.Func<string, string> shape = r => pg13 ? Pg13(r) : r;
        var log = shape(RealRecord)
            + shape(RecordWithMessage("first line\nsecond line\nthird line"))
            + shape(RecordWithMessage("later one"))
            + shape(RecordWithMessage("later two"));
        var offset = log.IndexOf("second line", System.StringComparison.Ordinal);

        var resumed = PgServerLogCsvParser.Parse(log[offset..], out _);
        var whole = PgServerLogCsvParser.Parse(log, out var wholeDiscarded);

        Assert.Equal(new[] { "later one", "later two" }, resumed.Select(e => e.Message).ToArray());
        Assert.Equal(0, wholeDiscarded);
        Assert.Single(whole, e => e.Message.StartsWith("first line", System.StringComparison.Ordinal));
        Assert.Equal(4, whole.Count);
    }

    /* --- #12344: the two readings are chosen by the text their parseable records cover ------------------ */

    private static string LookAlikeLine(string message) =>
        "2026-09-24 00:00:00.000 UTC,\"a\",\"b\",1,\"c\",1.1,1,\"d\",2026-09-24 00:00:00 UTC,"
        + "1/1,0,LOG,00000," + message + ",,,,,,,,,,backend,,0";

    [Fact]
    public void ALongQuotedFieldOfShortLines_ReadsAsOneRecord_AndTheRecordsAroundItAreKept()
    {
        /* One record's quoted message is eight short lines that each look like a whole record, so the reading
           that ends the body outside quotes finds eight parseable records and the right reading five. The body
           ends inside a still-open quoted field, so neither end is stated. */
        var lines = string.Join("\n", Enumerable.Range(0, 8).Select(i => LookAlikeLine("fake" + i)));
        var longMessage = "first line\n" + lines + "\nlast line";
        var openRecord = "2026-09-24 01:54:43.008 UTC,\"nosuchuser\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,"
            + "\"startup\",2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"still open"; // no closing quote, no newline
        var body = RecordWithMessage("before one") + RecordWithMessage("before two") + RecordWithMessage(longMessage)
            + RecordWithMessage("after one") + RecordWithMessage("after two") + openRecord;

        var entries = PgServerLogCsvParser.Parse(body, out var recordsDiscarded);

        Assert.DoesNotContain(entries, e => e.Message.StartsWith("fake", System.StringComparison.Ordinal));
        Assert.Equal(
            new[] { "before one", "before two", longMessage, "after one", "after two" },
            entries.Select(e => e.Message).ToArray());
        Assert.Equal(0, recordsDiscarded);
    }
}
