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
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Parses PostgreSQL deadlock reports out of the server log (#2661).
///
/// <para>PostgreSQL writes <c>ERROR: deadlock detected</c> followed by a <c>DETAIL:</c> block holding the whole
/// graph: one wait edge per participant, then each participant's full statement text. Nothing needs enabling
/// (no preload, restart or extension).</para>
///
/// <para><c>log_error_verbosity = terse</c> drops DETAIL, and the block pattern requires the DETAIL group. The
/// <c>ERROR:  deadlock detected</c> line is still written, so the log looks like it holds deadlocks while this
/// parser matches nothing. Check the verbosity before believing an empty result (#3030).</para>
/// </summary>
public static class PgDeadlockLogParser
{
    /// <param name="GraphText">The DETAIL block as PostgreSQL wrote it, tab indenting stripped, each participant's
    /// query normalized (#4005): every literal is <c>?</c>, and a query that cannot be read to its end is withheld
    /// (<see cref="PgLogTextRedactor.RedactDetail"/>, as #3944 does for stored log events). The wait-for lines stay
    /// as written, because the parsed fields are an interpretation and the block is the evidence.</param>
    /// <param name="VictimStatement">The victim's query as <paramref name="GraphText"/> holds it, normalized or
    /// withheld the same way.</param>
    /// <param name="DeadlockHash">Identity across repeated log reads. The <c>pg_read_file</c> route re-reads a
    /// bounded tail every cycle, and the RDS route repeats after a restart discards the resume marker or after #3008
    /// leaves it in place following a write that did not land. See <see cref="IdentityOf"/>.</param>
    public readonly record struct ParsedDeadlock(
        DateTime OccurredAtUtc,
        int VictimPid,
        int ParticipantCount,
        string DeadlockHash,
        string? LockModes,
        string? Resources,
        string? VictimStatement,
        string GraphText);

    /* The report as PostgreSQL writes it, under either family of log_line_prefix this parser meets. The
       two families are ALTERNATIVES rather than one relaxed pattern, and that is the load-bearing part.

       PostgreSQL's own default is '%m [%p] ', rendering `2026-08-26 22:25:24.100 UTC [1549] `: the zone
       runs to a SPACE, and a space is the one character it cannot contain, so [^ \n]+ reads it whole
       whatever it is. The system default on a managed parameter group is '%t:%r:%u@%d:[%p]:', rendering
       `2026-08-26 22:25:24 UTC:<host>(<port>):<user>@<db>:[1549]:`: the zone runs to a COLON, %r and
       %u@%d follow it, and %r renders EMPTY on a line with no client connection, so that run can collapse
       to consecutive colons. [^\n]*? is lazy, so the pid is the FIRST bracketed run of digits after the
       delimiter - an %r rendering an IPv6 address brings its own brackets, and an all-digit pid is what
       tells them apart.

       ONE pattern spanning both, with the delimiter as [ :] and the zone as an abbreviation-or-offset
       alternation, is WRONG, and the way it is wrong is a wrong answer rather than no answer. A numeric
       offset carries colons of its own (-03:30), so a zone allowed to keep them cannot tell its own colon
       from the prefix's: on `+00:2001:db8::1(...)` — a zero-offset zone and an IPv6 %r — the offset loop
       eats `:2001` as another of its groups, IPv6's own colon then satisfies the delimiter, nothing
       backtracks, and the zone reads `+00:2001`. IsZeroOffsetLogZone refuses that, so a target that IS
       UTC has every window abandoned with a message naming a setting already correct. Bounding the
       offset's groups to two digits only moves the boundary: `+00:20:db8::1(...)` breaks it again.

       Splitting by delimiter removes the ambiguity instead of narrowing it, because the colon family's
       zone then excludes ':' outright. The trade is that a numeric offset under a colon-delimited prefix
       is read up to its first colon, so a non-zero one is refused as `-03` rather than `-03:30`. The
       VERDICT is unchanged in every case; only the token in the message is shorter, and only on a prefix
       family that no measured target combines with a numeric zone. Reading a UTC server as non-UTC is the
       failure worth designing against; a terser refusal message is not.

       The FRACTION is optional in both, because %m renders fractional seconds and %t does not.

       %Q puts the query id immediately before the severity with NO separator — measured output reads
       `[1549] 322048460535975151ERROR:  deadlock detected` — so this must not require whitespace there.
       The gap between the pid and ERROR: covers the query id whether the prefix carries one or not (it may
       not cross a field label; see the narrowing below).

       The DETAIL block is the first line plus every TAB-INDENTED line after it. It ends at the next line
       carrying a log prefix, which is what (?:\t[^\n]*\n)* expresses: a statement inside the block can
       itself contain newlines, and each continuation arrives tab-indented, so a line-count rule or a
       blank-line rule would truncate multi-line SQL silently.

       The zone is READ (#2993), by the assembler FromReport hands the candidate to, which splits the same
       two families the same way. PostgreSQL renders the stamp in log_timezone and prints that zone's
       abbreviation beside it, so this token is the setting's own rendered value for THIS line, and it is
       what decides whether the naive timestamp next to it is already UTC. See IsZeroOffsetLogZone for why
       that question is answerable from an abbreviation when "which zone is this" is not.

       Not \w+ for either zone: \w matches neither a sign nor a colon, and a prefix the pattern cannot
       match produces no block at all, which reads as a server with no deadlocks.

       PgDeadlocksCollector holds this pattern's counterpart for the pg_read_file route, as SQL. It carried
       the space family only, with the fraction required, until #4041 gave it this prefix clause whole.

       A CANDIDATE, not a verdict (#4005). `ERROR:  deadlock detected` and `DETAIL:  ` are found anywhere on
       their lines, so a statement's literal holding those words matched as a report, and under a translated
       lc_messages it is the only thing that can. What a candidate is, is decided by PgLogEntryAssembler, the
       reader #3996 hardened for exactly that (FromReport): its label is the line's own, never one inside the
       text, and its DETAIL is the same backend's. The pattern only has to never miss a report the assembler
       would accept.

       The candidate runs one line past the DETAIL, when that line carries a prefix: DeadLockReport always
       writes a HINT after the DETAIL, and that line is the proof the DETAIL arrived whole, which
       PgLogTextRedactor.RedactDetail needs to trust a query after one that does not read to its end. Never a
       line that opens another report, so a candidate cannot take the next report's first line from it.

       The candidate is narrowed to the assembler's own rule as well (#4014), so the pattern does not hand it
       text a real report never looks like:
       - Between the pid and ERROR:, and before DETAIL:, the gap may not contain a field label's ":  ". Every
         real line carries exactly one label, so the ERROR: matched is the line's own and never an echo inside a
         STATEMENT or a LOG line's text. The %Q query id directly before ERROR: has no ":  ", so it still fits.
         A prefix that itself renders ":  " (an application_name holding one, under %a) would hide that
         line's report; that is the rare side, and it can only hide a report, never forge one.
       - The managed family's gap to the pid bracket excludes '[', as plan capture's does since #4008, so it
         cannot slide past the line's real bracket to one inside the text. The lazy '[^\n]*?' it replaces
         could, when the rest of the pattern failed at the real one. Both gaps pass one bracket, the exact text
         '[local]' (#7182): %r and %h render it for a Unix-socket session, so '%m %r [%p] ' and the managed
         '%t:%r:%u@%d:[%p]:' write it before the pid, and without it a local-socket session's deadlocks were all
         dropped. It is not '[digits]', so the gap still cannot consume the real pid bracket.
       - The space family admits fields between the zone and the pid (#4041), as '%m %u@%d [%p] ' renders them,
         because the assembler does: a report under that prefix matched nothing here and read as a server with no
         deadlocks. Its gap excludes '[' for the same reason as the managed family's, and may not contain a ":  "
         either, the assembler's label rule in the form this pattern spells it. Both only ever narrow the
         candidate toward the assembler's reading, so no report the assembler accepts is missed: on every line it
         reads, the first bracket after the zone is the pid and no label comes before it.

       PgDeadlocksCollector carries this prefix clause into its SQL as written (#4041), both families and the
       optional fraction, so the pg_read_file route offers every candidate this one does. */
    private static readonly Regex s_deadlockBlock = new(
        BlockHeaderPattern + @"\n"
        + @"(?:(?!:  )[^\n])*DETAIL:  (?:[^\n]*\n)(?:\t[^\n]*\n)*"
        + @"(?<" + AfterGroup + @">(?![^\n]*" + MarkerPattern + @")\d{4}-\d\d-\d\d [^\n]*\n)?",
        RegexOptions.Compiled | RegexOptions.Multiline);

    /* The report's message, and the SQLSTATE DeadLockReport raises. log_error_verbosity = verbose writes the
       SQLSTATE and ': ' between the severity and the message (#12065), so the marker accepts that one fixed
       literal and nothing wider, and the assembled entry's message then reads `40P01: deadlock detected`. */
    private const string ReportMessage = "deadlock detected";
    private const string VerboseStatePrefix = "40P01: ";
    private const string MarkerPattern = @"ERROR:  (?:" + VerboseStatePrefix + ")?" + ReportMessage;

    /* The candidate's first line, up to where its newline goes (#4735 item 4): the prefix and the ERROR line, spelled
       once for the block pattern above and the header pattern below. */
    private const string BlockHeaderPattern =
        @"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d+)? "
        + @"(?:[^ \n]+ (?:(?!:  )(?:[^\[\n]|\[local\]))*\[\d+\]|[^ :\n]+:(?:[^\[\n]|\[local\])*\[\d+\])"
        + @"(?:(?!:  )[^\n])*" + MarkerPattern + @"\s*";

    /* The line after the DETAIL block, when it carries a prefix and does not open another report: the HINT
       PostgreSQL writes there, or whatever log line follows. Named so a caller can tell a candidate that has it from one
       the read ended before (#4735 item 4). */
    private const string AfterGroup = "after";

    /* The same first line as the block pattern's, for a report whose DETAIL has not arrived: the newline may be the
       last thing the read held, or not have arrived at all. */
    private static readonly Regex s_deadlockHeader = new(
        BlockHeaderPattern + @"(?:\n|\z)",
        RegexOptions.Compiled | RegexOptions.Multiline);

    /* `Process 1549 waits for ShareLock on transaction 809; blocked by process 1556.`
       The resource is captured WHOLE rather than decomposed: it is `transaction N` here but also
       `relation N of database N`, `tuple (b,o) of relation N`, `advisory lock ...` and more, and an
       enumeration would silently drop the shapes it did not anticipate. */
    private static readonly Regex s_edge = new(
        @"Process (?<waiter>\d+) waits for (?<mode>[A-Za-z ]+) on (?<resource>[^;]+); blocked by process (?<blocker>\d+)\.",
        RegexOptions.Compiled);

    /* A numeric log-prefix offset that is zero: +00, -00, +00:00, -0000. Anchored, so a non-zero offset
       sharing a prefix with a zero one (+0030) cannot match part of itself and pass. */
    private static readonly Regex s_zeroOffset = new(
        @"^[+-]0+(?::0+)*$",
        RegexOptions.Compiled);

    /* `Process 1549: ` then the statement, which runs to the next such header or the end of the block. */
    private static readonly Regex s_participant = new(
        @"^Process (?<pid>\d+): ?[ \t]*\n?",
        RegexOptions.Compiled | RegexOptions.Multiline);

    /// <summary>
    /// Every deadlock in a raw slab of server log.
    ///
    /// <para>A block that will not parse is skipped, matching <see cref="PgPlanLogParser"/>. Both transports read a
    /// bounded window, so a report cut at the edge is ordinary.</para>
    ///
    /// <para>Recovery depends on the transport (#3009). <see cref="PgDeadlocksCollector"/>'s <c>pg_read_file</c>
    /// route re-reads a 4 MB tail every five minutes, so a cut report arrives whole next cycle only while the log
    /// grows under roughly 14 KB/s. Above that, bytes between reads are lost entirely. Neither collector measures
    /// the write rate. The RDS log-API route is consume-once: <c>RdsLogSource</c> holds a resume marker per
    /// (instance, file), so a report straddling a chunk boundary is never completed.</para>
    ///
    /// <para>On the RDS route a chunk ending before <c>DETAIL:</c> matches nothing. A chunk ending mid-DETAIL still
    /// matches, because <c>(?:\t[^\n]*\n)*</c> accepts any number of continuation lines, so <see cref="FromReport"/>
    /// stores a row with only the participants inside the chunk, indistinguishable from a smaller deadlock.
    /// <c>ParticipantCount</c> derives from the same edges as <c>GraphText</c>, so only a participant count
    /// exceeding the edge count betrays a fragment (a whole report has one edge per participant).</para>
    ///
    /// <para>This method stores whatever parses. The readers withhold a report the end of a read cut:
    /// <see cref="UnfinishedTailStart"/> finds it, <c>RdsDeadlockIngestor</c> holds it for the next chunk, and
    /// <see cref="PgDeadlocksCollector"/>'s <c>pg_read_file</c> route skips it (<see cref="IsUnfinished"/>)
    /// because the next read covers those lines (#4735 item 4).</para>
    ///
    /// <para>A log stamped in a non-UTC zone throws <see cref="PgLogTimezoneUnsupportedException"/> (see
    /// <see cref="FromReport"/>), abandoning the whole read, siblings included. A window mixing zones only occurs
    /// while a <c>log_timezone</c> change straddles the read, and storing the UTC half would leave a partial
    /// history with nothing marking what is missing. The refusal loses nothing permanently on either transport
    /// (#3008): the overlapping tail returns the text, and on RDS the resume marker is committed after the write,
    /// so the same window is requested again. A truncated block parses and commits, so the marker advances past
    /// the fragment. #3008 does not cover that.</para>
    /// </summary>
    public static List<ParsedDeadlock> Extract(string? logBody) => Extract(logBody, logTimezoneIsUtc: false, out _);

    /// <summary>
    /// The managed-route overload (#4046 part 1b). When the target's <c>log_timezone</c> renders UTC
    /// (<see cref="IsUtcLogTimezoneSetting"/>), a block in another zone is not the server's own, so it is skipped
    /// and counted in <paramref name="foreignZoneLines"/> instead of refusing the read. False refuses, for a caller
    /// that could not read the setting.
    /// </summary>
    public static List<ParsedDeadlock> Extract(string? logBody, bool logTimezoneIsUtc, out int foreignZoneLines) =>
        Extract(logBody, logTimezoneIsUtc, zones: null, out foreignZoneLines);

    /// <summary>
    /// <see cref="Extract(string?, bool, out int)"/> for a <c>log_timezone</c> that is a named local zone the
    /// server proved the lines of (#6866, <see cref="PgLogNamedZone"/>): a line is kept only where
    /// <paramref name="zones"/> holds its stamp and zone. Null is the overload above.
    /// </summary>
    public static List<ParsedDeadlock> Extract(
        string? logBody, bool logTimezoneIsUtc, PgLogZoneMap? zones, out int foreignZoneLines)
    {
        var results = new List<ParsedDeadlock>();
        foreignZoneLines = 0;

        if (string.IsNullOrEmpty(logBody))
        {
            return results;
        }

        foreach (Match match in s_deadlockBlock.Matches(logBody))
        {
            var parsed = FromReport(match.Value, logTimezoneIsUtc, zones, out var blockForeignZoneLines);
            foreignZoneLines += blockForeignZoneLines;

            if (parsed is not null)
            {
                results.Add(parsed.Value);
            }
        }

        return results;
    }

    /// <summary>
    /// Whether one candidate (a block-pattern match, as <see cref="PgDeadlocksCollector"/>'s query returns it)
    /// stops before the line after its DETAIL block (#4735 item 4). <c>DeadLockReport</c> writes a HINT there, which
    /// proves the DETAIL arrived whole. Any prefixed line after the DETAIL also means it is not unfinished. The
    /// caller decides whether the read ended there: only a read's newest candidate can have.
    /// </summary>
    public static bool IsUnfinished(string? candidate)
    {
        if (string.IsNullOrEmpty(candidate))
        {
            return false;
        }

        var match = s_deadlockBlock.Match(candidate);

        return match.Success && match.Index == 0 && !match.Groups[AfterGroup].Success;
    }

    /// <summary>
    /// Where the unfinished report at the end of a slab of log text begins, or -1 (#4735 item 4). The last report
    /// header is unfinished when nothing after it is a whole line other than its own DETAIL block (the text ends
    /// before the DETAIL arrives, or before the HINT). Read by <c>RdsDeadlockIngestor</c>, which holds the text
    /// from this index until the next chunk.
    /// </summary>
    public static int UnfinishedTailStart(string? logBody)
    {
        if (string.IsNullOrEmpty(logBody))
        {
            return -1;
        }

        Match? header = null;

        foreach (Match match in s_deadlockHeader.Matches(logBody))
        {
            header = match;
        }

        if (header is null)
        {
            return -1;
        }

        var block = s_deadlockBlock.Match(logBody, header.Index);
        var reachedTo = header.Index + header.Length;

        if (block.Success && block.Index == header.Index)
        {
            if (block.Groups[AfterGroup].Success)
            {
                return -1;
            }

            reachedTo = block.Index + block.Length;
        }

        return logBody.IndexOf('\n', reachedTo) < 0 ? header.Index : -1;
    }

    /// <summary>
    /// One report, from the log text of a candidate block: its <c>ERROR:  deadlock detected</c> line, the DETAIL
    /// block, and the line after it. Null when the text holds no deadlock report or no wait edge.
    ///
    /// <para>Read through <see cref="PgLogEntryAssembler"/> (#4005), shared by every log family, so the label is
    /// the line's own, the DETAIL is the same backend's, continuation lines lose only the tab PostgreSQL added, and
    /// a HINT after the DETAIL proves it whole (<see cref="PgLogEntry.DetailComplete"/>).</para>
    /// </summary>
    /// <exception cref="PgLogTimezoneUnsupportedException">The prefix zone is not a zero-offset one, so the
    /// timestamp is local rather than UTC and the report cannot be stored (#2993). Thrown by the assembler, whose
    /// zone check is <see cref="IsZeroOffsetLogZone"/>.</exception>
    public static ParsedDeadlock? FromReport(string? reportText) => FromReport(reportText, logTimezoneIsUtc: false, out _);

    /// <summary>
    /// <see cref="FromReport(string?)"/> for a caller that read the target's <c>log_timezone</c> in the statement
    /// that returned <paramref name="reportText"/> (#4046). When it renders UTC
    /// (<see cref="IsUtcLogTimezoneSetting"/>), a line in another zone is skipped and counted in
    /// <paramref name="foreignZoneLines"/> instead of refusing, so one planted line cannot refuse every read.
    /// Otherwise identical to <see cref="FromReport(string?)"/>.
    /// </summary>
    /// <exception cref="PgLogTimezoneUnsupportedException">Only when <paramref name="logTimezoneIsUtc"/> is false:
    /// see <see cref="FromReport(string?)"/>.</exception>
    public static ParsedDeadlock? FromReport(string? reportText, bool logTimezoneIsUtc, out int foreignZoneLines) =>
        FromReport(reportText, logTimezoneIsUtc, zones: null, out foreignZoneLines);

    /// <summary>
    /// <see cref="FromReport(string?, bool, out int)"/> for a named local zone the server proved (#6866), see
    /// <see cref="PgLogEntryAssembler.Assemble(string?, bool, string?, PgLogZoneMap?, out int)"/>. Null
    /// <paramref name="zones"/> is the overload above.
    /// </summary>
    public static ParsedDeadlock? FromReport(
        string? reportText, bool logTimezoneIsUtc, PgLogZoneMap? zones, out int foreignZoneLines)
    {
        foreignZoneLines = 0;

        if (string.IsNullOrEmpty(reportText))
        {
            return null;
        }

        /* THROWN rather than skipped, and it is the only thing in this parser that is not tolerant.
           Everything else a block can be wrong about is tolerated because the pg_read_file route reads it
           again on the next overlapping pass, so skipping it costs nothing THERE. The consume-once RDS
           route has no such pass, so a skip on it stands for the life of its resume marker — see
           Extract's remarks and #3009.
           This one neither clears itself nor announces itself: the timestamp
           below parses PERFECTLY under a non-UTC prefix, AssumeUniversal takes it for UTC, and the row
           lands in the wrong hour with nothing anywhere disagreeing. Returning null instead would store no
           deadlocks and read as a server that has none, which is the same silent-wrong one layer up. A
           refusal the runner can classify is the only outcome that names the setting.

           Per BLOCK, so it abandons the whole read from inside Extract's loop and the collector's row
           loop alike. See Extract's remarks for why losing the readable siblings is preferred to storing
           a partial history nothing marks as partial — and for why that trade is cheap on the
           re-reading transport and NOT cheap on the consume-once one. The check is the assembler's, per
           primary line, through IsZeroOffsetLogZone. Under a UTC log_timezone the assembler skips and counts a
           line in another zone instead (#4046): the setting says the server did not write it. */
        foreach (var entry in PgLogEntryAssembler.Assemble(reportText, logTimezoneIsUtc, null, zones, out foreignZoneLines))
        {
            if (entry.Severity == "ERROR"
                && IsReportMessage(entry.Message.TrimEnd())
                && !string.IsNullOrWhiteSpace(entry.Detail))
            {
                /* #4058: the same RAISE-shaped check FromEntry applies below, applied here to the stderr
                   route's own candidate entry. FAILS OPEN on this route in a way FromEntry does not: the
                   assembler's block pattern captures the primary line and DETAIL, but the CONTEXT line a
                   PL/pgSQL RAISE appends is not guaranteed to fall inside what this pattern captured, so a
                   forged report whose CONTEXT landed outside the match is not caught here even though the
                   csvlog route (whole assembled entry, no pattern to miss a line past) would catch it. */
                if (PgDeadlockLogParser.IsRaiseShaped(entry))
                {
                    continue;
                }

                return BuildFromEntry(entry);
            }
        }

        return null;
    }

    /* The stderr route's entry message: the report text, with the verbose SQLSTATE in front of it when the server
       writes one (#12065). Exactly those two spellings. */
    private static bool IsReportMessage(string message) =>
        message == ReportMessage || message == VerboseStatePrefix + ReportMessage;

    /// <summary>
    /// #4058: true when <paramref name="e"/>, already matched as an ERROR "deadlock detected" row with a DETAIL,
    /// was not written by PostgreSQL's <c>DeadLockReport</c>: a PL/pgSQL <c>RAISE</c>
    /// (<see cref="PgLogEntryProvenance.RaisedByPlpgsql"/>) or a verbose <c>Location</c> naming another C function
    /// (<see cref="PgLogEntryProvenance.ReportedByOther"/>). Both callers return null for such an entry, so a
    /// forged deadlock row cannot be stored.
    /// </summary>
    public static bool IsRaiseShaped(PgLogEntry e) =>
        PgLogEntryProvenance.RaisedByPlpgsql(e) || PgLogEntryProvenance.ReportedByOther(e, "DeadLockReport");

    /// <summary>
    /// One report, built from an already-assembled <see cref="PgLogEntry"/> (#4053 part b1), the csvlog route's
    /// entry point. Applies the check <see cref="FromReport(string?, bool, out int)"/> applies in its assembler
    /// loop: severity ERROR, message "deadlock detected", non-empty DETAIL. Null is the normal answer, since most
    /// csvlog entries are not deadlocks.
    /// </summary>
    public static ParsedDeadlock? FromEntry(PgLogEntry entry)
    {
        if (entry.Severity != "ERROR"
            || entry.Message.TrimEnd() != "deadlock detected"
            || string.IsNullOrWhiteSpace(entry.Detail)
            || IsRaiseShaped(entry))
        {
            return null;
        }

        return BuildFromEntry(entry);
    }

    private static ParsedDeadlock? BuildFromEntry(PgLogEntry entry)
    {
        /* The queries normalized before anything is read out of the block (#4005): the victim's statement is
           then the graph's own, and the identity is over text a reader of the row can see. Newlines stay: they
           separate the edges from the statements and are inside the statements too. */
        var graph = NormalizeGraph(entry.Detail, entry.DetailComplete)!.TrimEnd('\n');

        var edges = s_edge.Matches(graph);

        if (edges.Count == 0)
        {
            return null;
        }

        var modes = edges
            .Select(e => e.Groups["mode"].Value.Trim())
            .Where(m => m.Length > 0)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(m => m, StringComparer.Ordinal)
            .ToList();

        var resources = edges
            .Select(e => e.Groups["resource"].Value.Trim())
            .Where(r => r.Length > 0)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(r => r, StringComparer.Ordinal)
            .ToList();

        /* Participants are counted from the EDGES rather than from the `Process N:` headers, because the
           statement headers are absent when the server could not recover the text — a participant with no
           statement is still a participant, and counting headers would under-report the cycle. */
        var participants = edges
            .SelectMany(e => new[] { e.Groups["waiter"].Value, e.Groups["blocker"].Value })
            .Distinct(StringComparer.Ordinal)
            .Count();

        var victimStatement = VictimStatementOf(graph, entry.Pid);

        return new ParsedDeadlock(
            OccurredAtUtc: entry.OccurredAtUtc,
            VictimPid: entry.Pid,
            ParticipantCount: participants,
            DeadlockHash: IdentityOf(entry.OccurredAtUtc, graph),
            LockModes: modes.Count > 0 ? string.Join(", ", modes) : null,
            Resources: resources.Count > 0 ? string.Join(", ", resources) : null,
            VictimStatement: victimStatement,
            GraphText: graph);
    }

    /// <summary>
    /// Whether a log-prefix zone token means an offset of exactly zero, so the timestamp beside it is already UTC.
    ///
    /// <para>Detection, not conversion. An abbreviation cannot be converted from (<c>CST</c> is US Central, China
    /// Standard and Cuba Standard), but the token answers "is this offset zero" exactly: three abbreviations are
    /// zero by definition, a numeric offset says so arithmetically, and anything else is treated as nonzero.</para>
    ///
    /// <para>Per line rather than per server, so <c>log_timezone</c> is not read from the target. The token was
    /// written under the setting in force then. <c>Europe/London</c> stamps <c>GMT</c> in winter (genuinely UTC)
    /// and a GUC read would refuse those lines. The managed transport receives log text and has no connection to
    /// ask. The setting is read on the <c>pg_read_file</c> route only to decide what a rejected line means
    /// (<see cref="IsUtcLogTimezoneSetting"/>, #4046), never which lines are accepted.</para>
    /// </summary>
    public static bool IsZeroOffsetLogZone(string? zone)
    {
        if (string.IsNullOrWhiteSpace(zone))
        {
            /* Nothing said the timestamp was UTC. Unreachable through Extract, whose pattern requires
               the token, and reachable through the collector, which reads the zone from a result column
               that can come back NULL. */
            return false;
        }

        var token = zone.Trim();

        /* UT is deliberately absent: it is not a zone PostgreSQL renders, and an over-long allowlist is
           the same silent-wrong defect as no check at all, arriving one entry at a time. */
        if (string.Equals(token, "UTC", StringComparison.OrdinalIgnoreCase)
            || string.Equals(token, "GMT", StringComparison.OrdinalIgnoreCase)
            || string.Equals(token, "UCT", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        /* A zone with no abbreviation renders as a numeric offset, and a numerically zero one is UTC by
           another spelling. Matched as a SHAPE rather than enumerated, because the rendering carries only
           as much precision as the offset needs (+00, +00:00, -0000) and an allowlist that missed a form
           would refuse a server that is perfectly UTC. */
        return s_zeroOffset.IsMatch(token);
    }

    /// <summary>
    /// Whether a target's <c>log_timezone</c> setting (from <c>current_setting('log_timezone')</c>) stamps every
    /// line at a zero offset all year (#4046). A line in another zone then cannot be the server's own, and the
    /// readers skip and count it instead of refusing the target.
    ///
    /// <para>PostgreSQL renders <c>%u</c> and <c>%d</c> into <c>log_line_prefix</c> unescaped from the startup
    /// packet, so one failed login with a newline in the role name writes a whole line, stamp and zone included.</para>
    ///
    /// <para>An allowlist of zero-offset zone names, never "the offset now": <c>Europe/London</c> is zero all winter
    /// and writes genuine <c>BST</c> lines all summer. Every name here renders <c>UTC</c> or <c>GMT</c> (<c>UCT</c>
    /// under old tz data), which <see cref="IsZeroOffsetLogZone"/> accepts. A POSIX spec like <c>UTC0</c> is not
    /// UTC here and keeps the refusal. Compared ignoring case, as PostgreSQL resolves zone names.</para>
    ///
    /// <para>A majority rule is not used: a client can flood failed logins to outnumber genuine lines on a quiet
    /// server.</para>
    /// </summary>
    public static bool IsUtcLogTimezoneSetting(string? setting) =>
        !string.IsNullOrWhiteSpace(setting) && s_utcLogTimezoneSettings.Contains(setting.Trim());

    private static readonly HashSet<string> s_utcLogTimezoneSettings = new(StringComparer.OrdinalIgnoreCase)
    {
        "UTC", "Etc/UTC", "UCT", "Etc/UCT", "Universal", "Etc/Universal", "Zulu", "Etc/Zulu",
        "GMT", "Etc/GMT", "GMT0", "Etc/GMT0", "GMT+0", "Etc/GMT+0", "GMT-0", "Etc/GMT-0", "Greenwich", "Etc/Greenwich",
    };

    /// <summary>
    /// Each participant's statement, keyed by pid. A statement runs from its <c>Process N:</c> header to the next
    /// header or the end of the block, because user SQL contains newlines.
    /// </summary>
    public static Dictionary<int, string> ParseStatements(string graph)
    {
        var statements = new Dictionary<int, string>();
        var headers = s_participant.Matches(graph);

        for (var i = 0; i < headers.Count; i++)
        {
            if (!int.TryParse(headers[i].Groups["pid"].Value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var pid))
            {
                continue;
            }

            var start = headers[i].Index + headers[i].Length;
            var end = i + 1 < headers.Count ? headers[i + 1].Index : graph.Length;

            if (end <= start)
            {
                continue;
            }

            var text = graph[start..end].Trim();

            if (text.Length > 0)
            {
                statements[pid] = text;
            }
        }

        return statements;
    }

    /// <summary>
    /// Identity for a report (#4005): <see cref="HashOf"/> over its timestamp and its normalized graph. The same
    /// report arrives more than once on either transport (see the <c>DeadlockHash</c> parameter) and is stored once.
    ///
    /// <para>Over the normalized graph, never the raw one: an unkeyed hash of text holding a literal is a test for
    /// that literal (#4004).</para>
    ///
    /// <para>With the timestamp, because normalizing makes deadlocks that differ only in literals read alike. The
    /// timestamp also keeps this from equalling <see cref="HashOf"/> over the graph alone, which tells a row stored
    /// before #4005 apart (<see cref="RawGraphHashSql"/>).</para>
    /// </summary>
    public static string IdentityOf(DateTime occurredAtUtc, string graph) =>
        HashOf(occurredAtUtc.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "\n" + graph);

    /// <summary>
    /// SHA-256 over <paramref name="text"/>, the first 16 bytes as upper-case hex. Before #4005 a report's
    /// identity was this over its raw graph.
    /// </summary>
    public static string HashOf(string text)
    {
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(text));
        return Convert.ToHexString(bytes)[..32];
    }

    /// <summary>
    /// A SQL predicate, true for a row whose <c>deadlock_hash</c> is <see cref="HashOf"/> over its
    /// <c>graph_text</c>: a row stored before #4005, when the graph was stored and hashed raw. That hash is a test
    /// for literals a read normalizes away (#4004), so a read never returns it. <see cref="ReportIdentity"/> names
    /// such a row instead.
    /// </summary>
    public static string RawGraphHashSql(string hashColumn, string graphColumn) =>
        $"(upper(left(encode(sha256(convert_to({graphColumn}, 'UTF8')), 'hex'), 32)) = {hashColumn})";

    /// <summary>A report named by its timestamp and victim pid, which every read already shows (#4005): what a
    /// read returns in place of the hash of a row <see cref="RawGraphHashSql"/> is true for, and what an analysis
    /// finding stored before #4005 names its exemplar by, since its stored hash may be one. The detail read finds
    /// the report by it whichever build stored the row.</summary>
    public static string ReportIdentity(DateTime occurredAt, int victimPid) =>
        ReportIdentityPrefix + occurredAt.ToString("yyyyMMdd'T'HHmmss.ffffff", CultureInfo.InvariantCulture)
        + "-" + victimPid.ToString(CultureInfo.InvariantCulture);

    /// <summary>The report a <see cref="ReportIdentity"/> names.</summary>
    public static bool TryParseReportIdentity(string? identity, out DateTime occurredAt, out int victimPid)
    {
        occurredAt = default;
        victimPid = 0;
        var match = identity is null ? Match.Empty : s_reportIdentity.Match(identity.Trim());

        return match.Success
            && DateTime.TryParseExact(match.Groups["at"].Value, "yyyyMMdd'T'HHmmss.ffffff", CultureInfo.InvariantCulture, DateTimeStyles.None, out occurredAt)
            && int.TryParse(match.Groups["pid"].Value, NumberStyles.None, CultureInfo.InvariantCulture, out victimPid);
    }

    private const string ReportIdentityPrefix = "at-";

    private static readonly Regex s_reportIdentity = new(
        "^" + ReportIdentityPrefix + @"(?<at>[0-9]{8}T[0-9]{6}\.[0-9]{6})-(?<pid>[0-9]{1,10})$",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// A deadlock report's DETAIL with each participant's query normalized (#4005), as
    /// <see cref="PgLogTextRedactor.RedactDetail"/> reads a stored log event (#3944). <paramref name="complete"/> is
    /// the entry's proof the DETAIL is whole. A stored graph carries none and is read fail-closed, which a graph
    /// this build wrote reads the same under. Null in, null out. Idempotent.
    /// </summary>
    public static string? NormalizeGraph(string? graph, bool complete = false) =>
        PgLogTextRedactor.RedactDetail(graph, complete);

    /// <summary>
    /// How much of a stored statement or graph a read needs to normalize it (#4005): one character past the longest
    /// SQL-bearing field the lexer reads. A longer one is withheld whole, and cutting before normalizing withholds
    /// a statement whose cut landed inside a literal.
    /// </summary>
    public const int NormalizeReadCap = PgLogTextRedactor.MaxSqlFieldLength + 1;

    /// <summary>
    /// A stored victim statement normalized as <see cref="NormalizeGraph"/> does inside the graph (#4005): withheld
    /// when it cannot be read to its end or is too long. Null in, null out. Idempotent.
    /// </summary>
    public static string? NormalizeStatement(string? statement) =>
        string.IsNullOrEmpty(statement) ? statement : PgLogTextRedactor.MaskQuery(statement);

    /// <summary>
    /// The victim's statement as a normalized graph carries it (#4005): what the collector stores for a live report
    /// (<see cref="FromEntry"/>) and what a read shows for an older row. Never the stored statement normalized
    /// alone: a statement cut inside a literal holding a line shaped like <c>Process N:</c> keeps words of that
    /// literal, where the graph, read fail-closed, withholds it. Null when there is no pid or no statement under it.
    /// </summary>
    public static string? VictimStatementOf(string? normalizedGraph, int? victimPid)
    {
        if (normalizedGraph is null || victimPid is not { } pid)
        {
            return null;
        }

        return ParseStatements(normalizedGraph).TryGetValue(pid, out var statement) ? statement : null;
    }
}
