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
using System.Text;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Turns PostgreSQL <c>stderr</c> server log into <see cref="PgLogEntry"/> records (#3601). An entry is a primary line
/// plus companions (DETAIL, HINT, STATEMENT, CONTEXT, QUERY, LOCATION) with tab-led continuations.
/// <para>Both prefix families are alternatives in one pattern: <c>%m [%p] </c> ends the zone at a space,
/// <c>%t:%r:%u@%d:[%p]:</c> at a colon, and a union would misread IPv6 <c>%r</c>. <c>%Q</c> glues the query id to the
/// label, so the label is found LAZILY (#4041).</para>
/// <para>Verbose (#12065, #12075): SQLSTATE follows the severity and a <c>LOCATION:</c> companion appears. Then the
/// message loses its five-character front into <see cref="PgLogEntry.SqlState"/>.</para>
/// <para>Only <c>stderr</c> format: csvlog or jsonlog reads as quiet.</para>
/// <para>#2993: a non-zero-offset zone throws <see cref="PgLogTimezoneUnsupportedException"/>, since the line would
/// land in the wrong hour. Unless the caller's <c>log_timezone</c> says UTC (#4046): then other-zone lines are skipped
/// and counted, because <c>%u</c> and <c>%d</c> let any client forge a line through a failed login.</para>
/// <para>Cut head and a final unterminated line are dropped. An entry cut before a companion is stored as read and a
/// later read stores it whole (#3009).</para>
/// </summary>
public static class PgLogEntryAssembler
{
    /// <summary>Field labels PostgreSQL 18's catalogues write without the two spaces after the colon (#3996): Turkish
    /// <c>AYRINTI:</c>, <c>İPUCU:</c>, <c>SORGU:</c> and <c>ORTAM:</c>, Korean <c>쿼리:</c> and French <c>PILE D'APPEL :</c>.
    /// Each ends a label whatever follows its colon. PgLogCatalogueShapeTests fails when the bundled runtime's catalogues
    /// write another.</summary>
    public static readonly IReadOnlyList<string> UnpaddedLabels =
        ["AYRINTI:", "İPUCU:", "SORGU:", "ORTAM:", "쿼리:", "PILE D'APPEL :"];

    /* The prefix line: stamp, zone-and-pid in either family, whatever else the prefix carried, then the
       label. `rest` is lazy so the label is the FIRST `LABEL:  ` after the pid, which is what %Q's glued
       query id requires. The companion labels are in the same alternation as the severities because a
       companion line carries the same prefix and is told apart only by its label.

       `rest` never runs past a label of ANY language (#3996's review). Under a translated lc_messages the
       line's own label is one this does not know (`SENTENCIA:  `, `ANWEISUNG:  `), and a lazy run past it found
       `ERROR:  ` inside the statement's literal and started a new event from the middle of it. So `rest` stops at
       what a label ends with in every catalogue PostgreSQL 18 ships: a colon and two spaces, one of the labels a
       catalogue writes without them (UnpaddedLabels) whatever follows its colon, or a colon straight after a
       non-ASCII letter or three capitals and before text. A prefix's own colons pass: a time's, `]:` before the
       label, `: ` separators, an IPv6 client, pgAdmin's `DB:postgres`. A label glued to capitals (`PG_CATALOG:`)
       is not one. A line whose label is not this reader's opens nothing: fail closed. The managed family's `mid`
       is held to the same run, because it is lazy too: refused at the real pid, it slid on to a `[1]` inside the
       statement's literal and read that as the pid.

       The unpadded labels are named because their text need not start with a letter (#3996's round-2 review):
       PL/pgSQL's QUERY companion is the function's body, which opens with a space after `AS $$ BEGIN`, so
       `SORGU: BEGIN ... 'ERROR:  ...'` passed the shape rule, the run crossed it, and the ERROR inside the body
       opened an event carrying the body's password. The one thing after a named label's colon that does not make
       it a label is a pid in brackets: the managed family writes `%u@%d:[%p]:`, and a database or role whose name
       ends in one (`검색쿼리`) would otherwise lose every line.

       A THIRD alternative (#4041): the space family with fields between the zone and the pid, as
       '%m %u@%d [%p] ' renders them (`UTC app@db [5555] ERROR:  `). Its gap is s_prefixRun's step with '[' taken
       out of the class, so it holds to both rules at once. It cannot cross a label, by the run's own boundaries, so
       it never leaves the line's prefix for its text, which is where a forged bracket or label has to live. And it
       cannot consume a bracket but the exact text '[local]' (#7182: %r and %h render it for a Unix-socket
       session, so '%m %r [%p] ' writes `UTC [local] [5555] ERROR:  `), so the pid is the FIRST bracket after the
       zone's space that is not '[local]' and nothing can backtrack past it to a later one (plan capture's #4008
       rule). '[local]' is not '[digits]', so it can never stand in for the real pid bracket. `rest` after it is the unchanged run, so from the zone to
       the label the whole path crosses no label anywhere, and the label read is the line's first.

       Tried LAST, so a line the first two read is read exactly as before: the engine takes the first alternative
       that completes the line, and the old space family is this one with an empty gap.

       Its zone holds no colon and no bracket, so this alternative reads only lines whose first token is
       colon-free, and there that token is the zone. A first token with a colon in it belongs to the managed family.
       Allowed a colon, this zone ran over a managed line's prefix to its first space: tried first, it read a
       managed line whose database holds a space (`UTC:...:app@my db:[5555]:`) with the zone `UTC:...:app@my`; tried
       last, it still ran over a translated label (`UTC:...:[4503]:ANWEISUNG:`), the gap found `[1]` inside the
       statement, and either way the zone check refused every read of the target. A numeric zone with a colon
       (`+05:30`) under this prefix reads through the managed family instead, up to its first colon, with the same
       verdict; the deadlock parser's header argues that trade. */
    private static readonly string s_prefixRunStep =
        @"(?!:  )(?!(?<=" + string.Join('|', UnpaddedLabels.Select(l => Regex.Escape(l[..^1]))) + @"):(?!\[[0-9]+\]))"
        + @"(?!(?<=[\p{L}-[\x00-\x7F]]|[A-Z]{3}):[^0-9\[\s:])";

    private static readonly string s_prefixRun = @"(?:" + s_prefixRunStep + @"[^\n])*?";

    private static readonly string s_prefixGapBeforePid = @"(?:" + s_prefixRunStep + @"(?:[^\[\n]|\[local\]))*?";

    /// <summary>Every label this reader knows, the severities and the companion fields alike, as the same
    /// alternation <see cref="s_prefixLine"/>'s own label group uses. Shared with <see cref="IsForgedLabel"/>
    /// so the "is this a label" shape is written once.</summary>
    private const string LabelAlternation =
        "LOG|INFO|NOTICE|WARNING|ERROR|FATAL|PANIC|DEBUG[1-5]?|DETAIL|HINT|STATEMENT|CONTEXT|QUERY|LOCATION|BACKTRACE";

    private static readonly Regex s_prefixLine = new(
        @"^(?<stamp>\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d+)?) "
        + @"(?:(?<zone>[^ \n]+) \[(?<pid>\d+)\]|(?<zone>[^ :\n]+):(?<mid>" + s_prefixRun + @")\[(?<pid>\d+)\]"
        + @"|(?<zone>[^ :\[\n]+) (?<mid>" + s_prefixGapBeforePid + @")\[(?<pid>\d+)\])"
        + @"(?<rest>" + s_prefixRun + ")"
        + @"(?<![A-Z_])(?<label>" + LabelAlternation + @"):  (?<text>.*)$",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// Finds the NEXT known label anywhere in <c>text</c>, not only at its start, so a forged label can hide behind extra
    /// <c>application_name</c> characters before the real one (#4501). Used by <see cref="IsForgedLabel"/>.
    /// </summary>
    private static readonly Regex s_nextLabel = new(
        @"(?<![A-Z_])(?<label>" + LabelAlternation + @"):  ",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// Whether <paramref name="matchedLabel"/> is a forgery planted before the line's real label (#4501).
    /// Refuse iff ALL of:
    /// <list type="number">
    /// <item>the window up to the next label is at most 63 bytes (NAMEDATALEN-1) plus <paramref name="separator"/>;</item>
    /// <item>it is all printable ASCII 0x20-0x7E;</item>
    /// <item>it ends with <paramref name="separator"/> if given, so a client value cannot pose as prefix
    /// punctuation;</item>
    /// <item>the two labels disagree (differing and not both ERROR/FATAL/PANIC, as a real message can carry a libpq
    /// error).</item>
    /// </list>
    /// <paramref name="applyCheck"/> false skips it: no client field follows the pid. A refused line is dropped and ends
    /// the open entry.
    /// </summary>
    private static readonly HashSet<string> s_errorClass = new(StringComparer.Ordinal) { "ERROR", "FATAL", "PANIC" };

    private static bool LabelsAgree(string label1, string label2) =>
        string.Equals(label1, label2, StringComparison.Ordinal)
        || (s_errorClass.Contains(label1) && s_errorClass.Contains(label2));

    private static bool IsForgedLabel(string matchedLabel, string text, bool applyCheck, string? separator)
    {
        if (!applyCheck)
        {
            return false;
        }

        var m2 = s_nextLabel.Match(text);

        if (!m2.Success)
        {
            return false;
        }

        var beforeLabel = matchedLabel.Length + 3 /* ":  " */ + m2.Index;
        var sepLen = separator?.Length ?? 0;

        if (beforeLabel > 63 + sepLen)
        {
            return false;
        }

        for (var i = 0; i < m2.Index; i++)
        {
            if (text[i] < '\x20' || text[i] > '\x7E')
            {
                return false;
            }
        }

        if (separator is not null)
        {
            var window = matchedLabel + ":  " + text[..m2.Index];

            if (!window.EndsWith(separator, StringComparison.Ordinal))
            {
                return false;
            }
        }

        return !LabelsAgree(matchedLabel, m2.Groups["label"].Value);
    }


    /* %u@%d anywhere in the prefix's non-pid text, before the pid or after it. Both halves required: a background
       process renders `@` alone under that prefix and means neither. */
    private static readonly Regex s_userAtDatabase = new(
        @"(?<![\w@.-])(?<user>[A-Za-z_][\w$.-]*)@(?<db>[A-Za-z_][\w$.-]*)(?![\w@])",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* #4735 item 2: the pgBadger prefix ('%t [%p]: user=%u,db=%d,app=%a,client=%h ') spells the two fields as user= and
       db=, anywhere in the prefix, each running to the next comma or whitespace. Read ahead of user@db, which an
       application name can look like, and each on its own, so a half-filled pair keeps the half that is there.
       An empty value does not match (the
       value needs a character), so a background process, which renders nothing for %u and %d, stays null; so does the
       [unknown] a client backend renders before it has authenticated. The lookbehind keeps `superuser=` and `mydb=`
       from being read as the field. */
    private static readonly Regex s_userField = new(
        @"(?<![\w.-])user=(?<value>[^,\s]+)",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly Regex s_databaseField = new(
        @"(?<![\w.-])db=(?<value>[^,\s]+)",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* Matches an empty field too: a prefix that has the fields names its user and database there or nowhere. */
    private static readonly Regex s_userOrDatabaseField = new(
        @"(?<![\w.-])(?:user|(?<db>db))=",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* user@db as a whole user= value, with nothing but delimiters of the prefix after it (`user=%u@%d:`, `[user=%u@%d]`). A
       delimiter followed by more text can belong to a quoted name, and a cut name would be a wrong one. */
    private static readonly Regex s_pairInUserField = new(
        @"^(?<user>[A-Za-z_][\w$.-]*)@(?<db>[A-Za-z_][\w$.-]*)(?=[:;|/\])}>]*$)",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* user@db is read only without the fields, or from a user= field with no db= beside it. */
    private static (string? User, string? Database) UserAndDatabase(string prefixRest)
    {
        var pair = s_userAtDatabase.Match(prefixRest);
        var fields = s_userOrDatabaseField.Matches(prefixRest);

        if (fields.Count > 0)
        {
            var user = FieldValue(s_userField, prefixRest);
            var database = FieldValue(s_databaseField, prefixRest);

            pair = s_pairInUserField.Match(user ?? string.Empty);
            if (!pair.Success || fields.Any(field => field.Groups["db"].Success))
            {
                return (user, database);
            }
        }

        return pair.Success ? (pair.Groups["user"].Value, pair.Groups["db"].Value) : (null, null);
    }

    private static string? FieldValue(Regex field, string prefixRest)
    {
        var match = field.Match(prefixRest);
        return match.Success && match.Groups["value"].Value != "[unknown]" ? match.Groups["value"].Value : null;
    }

    /* %e: five characters, digits and capitals, at least one digit (every SQLSTATE class or subclass
       carries one), not glued to an identifier character. The digit requirement is what keeps a
       five-letter upper-case host name in %r from reading as an error code. Nor is it %r's port: %r renders
       `host(port)`, and a five-digit port in its parentheses read as the SQLSTATE of every event under the RDS
       default `%t:%r:%u@%d:[%p]:` (#4047 review), an ephemeral port often in classes 53-58 (resources, operator
       intervention, system errors). Nor is it the session line number of `[%l-1]`. A bare five-digit %l, %x or %v
       still reads as one when log_line_prefix is not known, or holds %e as well (#4046). */
    private static readonly Regex s_sqlState = new(
        @"(?<![A-Za-z0-9])(?!(?<=\()[0-9A-Z]{5}\))(?!(?<=\[)[0-9]{5}-)(?=[0-9A-Z]{0,4}\d)(?<state>[0-9A-Z]{5})(?![A-Za-z0-9])",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly Regex s_sqlStateEscape = new(
        "(?<!%)(?:%%)*%-?[0-9]*e", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* A prefix that is not known may hold %e. */
    private static bool MayHoldSqlState(string? logLinePrefix) => logLinePrefix is null || s_sqlStateEscape.IsMatch(logLinePrefix);

    private static readonly HashSet<string> s_primaryLabels = new(StringComparer.Ordinal)
    {
        "LOG", "INFO", "NOTICE", "WARNING", "ERROR", "FATAL", "PANIC",
        "DEBUG", "DEBUG1", "DEBUG2", "DEBUG3", "DEBUG4", "DEBUG5",
    };

    /// <summary>
    /// Every complete entry in the slab, in log order. With no <c>log_line_prefix</c> the forgery rule runs without the
    /// separator check (#4501), so it keeps less. Prefer <see cref="Assemble(string?, bool, string?, out int)"/> when
    /// known.
    /// </summary>
    /// <exception cref="PgLogTimezoneUnsupportedException">A primary line's zone is not zero-offset. Abandons every entry
    /// assembled so far (#2993).</exception>
    public static List<PgLogEntry> Assemble(string? logBody) => Assemble(logBody, logTimezoneIsUtc: false, out _);

    /// <summary>
    /// <see cref="Assemble(string?, bool, out int)"/> for a caller that also read the target's <c>log_line_prefix</c> in the
    /// statement that returned <paramref name="logBody"/> (#4501). Null <paramref name="logLinePrefix"/> means it was not
    /// collected: the forgery rule runs with no separator check. See <see cref="IsForgedLabel"/> and <see cref="ForgeryCheckFor"/>.
    /// </summary>
    public static List<PgLogEntry> Assemble(
        string? logBody, bool logTimezoneIsUtc, string? logLinePrefix, out int foreignZoneLines)
    {
        var (applyCheck, separator) = ForgeryCheckFor(logLinePrefix);
        return WithPrefixFields(
            Assemble(logBody, logTimezoneIsUtc, applyCheck, separator, zones: null, PgLogErrorVerbosity.Unknown, MayHoldSqlState(logLinePrefix), out foreignZoneLines), logLinePrefix);
    }

    /// <summary>
    /// <see cref="Assemble(string?, bool, string?, out int)"/> for a NAMED local <c>log_timezone</c> the server proved
    /// (#6866, <see cref="PgLogNamedZone"/>). Only lines <paramref name="zones"/> holds are kept, others are counted in
    /// <paramref name="foreignZoneLines"/> and end the open entry (#4046). Null <paramref name="zones"/> is that overload.
    /// </summary>
    public static List<PgLogEntry> Assemble(
        string? logBody, bool logTimezoneIsUtc, string? logLinePrefix, PgLogZoneMap? zones, out int foreignZoneLines)
        => Assemble(logBody, logTimezoneIsUtc, logLinePrefix, zones, PgLogErrorVerbosity.Unknown, out foreignZoneLines);

    /// <summary>
    /// <see cref="Assemble(string?, bool, string?, PgLogZoneMap?, out int)"/> with the target's
    /// <c>log_error_verbosity</c> (#12075, <see cref="PgLogFormatCapability.ErrorVerbosityAsync"/>).
    /// <see cref="PgLogErrorVerbosity.Verbose"/> moves the <c>SSSSS: </c> front into <see cref="PgLogEntry.SqlState"/>,
    /// Default and Terse never do, Unknown only for entries with a <c>LOCATION:</c> line.
    /// <para>The value is server-wide: a session-level override is read by the server's value.</para>
    /// </summary>
    public static List<PgLogEntry> Assemble(
        string? logBody, bool logTimezoneIsUtc, string? logLinePrefix, PgLogZoneMap? zones, PgLogErrorVerbosity verbosity, out int foreignZoneLines)
    {
        var (applyCheck, separator) = ForgeryCheckFor(logLinePrefix);
        return WithPrefixFields(
            Assemble(logBody, logTimezoneIsUtc, applyCheck, separator, zones, verbosity, MayHoldSqlState(logLinePrefix), out foreignZoneLines), logLinePrefix);
    }

    /// <summary>
    /// Whether the entries one read assembled under <paramref name="verbosity"/> (#12078) are in the other format than it
    /// names, so the cached setting is asked for again. <see cref="PgLogErrorVerbosity.Default"/> and
    /// <see cref="PgLogErrorVerbosity.Terse"/>: any entry with a <c>LOCATION:</c> line. <see cref="PgLogErrorVerbosity.Verbose"/>:
    /// at least one entry and none with one. <see cref="PgLogErrorVerbosity.Unknown"/>: never.
    /// </summary>
    public static bool SawTheOtherFormat(IReadOnlyList<PgLogEntry> entries, PgLogErrorVerbosity verbosity)
    {
        ArgumentNullException.ThrowIfNull(entries);

        switch (verbosity)
        {
            case PgLogErrorVerbosity.Default:
            case PgLogErrorVerbosity.Terse:
                return entries.Any(entry => entry.Location is not null);
            case PgLogErrorVerbosity.Verbose:
                return entries.Count > 0 && entries.All(entry => entry.Location is null);
            default:
                return false;
        }
    }

    /// <summary>
    /// What one line's prefix says, for a source that delivers a record's parts apart (#13228). Null when <see cref="Assemble(string?)"/>
    /// would not read the line as a prefix line either.
    /// </summary>
    internal static PgLogLineHead? HeadOf(string line, string? logLinePrefix)
    {
        var match = s_prefixLine.Match(line);
        var (applyCheck, separator) = ForgeryCheckFor(logLinePrefix);
        if (!match.Success || IsForgedLabel(match.Groups["label"].Value, match.Groups["text"].Value, applyCheck, separator))
        {
            return null;
        }

        var label = match.Groups["label"].Value;
        return new PgLogLineHead(match.Groups["stamp"].Value, match.Groups["pid"].Value, label, match.Groups["text"].Index, s_primaryLabels.Contains(label));
    }

    /// <summary>
    /// The distinct <c>(stamp, zone)</c> pairs of every prefix line in the slab, in first-seen order, for the server
    /// check of a named local zone (#6866). Only pairs the server can be asked about are returned
    /// (<see cref="PgLogNamedZone.IsAskable"/>). A forged-label line contributes its pair too, which costs the check a row.
    /// </summary>
    public static List<PgLogZonePair> ZonePairs(string? logBody)
    {
        var seen = new HashSet<PgLogZonePair>();
        var pairs = new List<PgLogZonePair>();

        if (string.IsNullOrEmpty(logBody))
        {
            return pairs;
        }

        foreach (var raw in logBody.Split('\n'))
        {
            var line = raw.TrimEnd('\r');

            if (line.Length == 0 || line[0] == '\t')
            {
                continue;
            }

            var match = s_prefixLine.Match(line);

            if (!match.Success)
            {
                continue;
            }

            var pair = new PgLogZonePair(match.Groups["stamp"].Value, match.Groups["zone"].Value);

            if (PgLogNamedZone.IsAskable(pair.Stamp) && seen.Add(pair))
            {
                pairs.Add(pair);
            }
        }

        return pairs;
    }

    /// <summary>
    /// Whether the forgery rule applies for a collected <c>log_line_prefix</c>, and its separator (#4501).
    /// <list type="bullet">
    /// <item>Null prefix: apply with no separator check.</item>
    /// <item>No client field (<c>%a</c>, <c>%u</c>, <c>%d</c>) between <c>%p</c> and the label: does not apply.</item>
    /// <item>Otherwise apply, with the literal text after the last escape as separator.</item>
    /// </list>
    /// <para>Unguarded: a padded field over 63 bytes, and a field rendered between the client field and the label.</para>
    /// </summary>
    internal static (bool ApplyCheck, string? Separator) ForgeryCheckFor(string? logLinePrefix)
    {
        if (logLinePrefix is null)
        {
            return (true, null);
        }

        /* %p is required for this reader to have a pid to anchor on at all; a prefix with no %p is not one
           this reader can reason about, so it is treated the same as "no client field after %p". The
           lookbehind keeps a literal %%p (an escaped percent followed by a literal 'p') from mis-anchoring
           here the way a plain IndexOf("%p") would. */
        var pidMatch = s_pidEscape.Match(logLinePrefix);

        if (!pidMatch.Success)
        {
            return (false, null);
        }

        var afterPid = logLinePrefix[(pidMatch.Index + pidMatch.Length)..];
        var fieldMatch = s_clientFieldEscape.Match(afterPid);

        if (!fieldMatch.Success)
        {
            return (false, null);
        }

        /* The prefix's own literal text after the LAST escape of any kind, up to the prefix's end — that is
           what actually renders right before the label on the wire. A prefix that glues the field straight
           to the label (no trailing literal) yields an empty separator, which IsForgedLabel treats as "no
           separator required", the correct reading: there is nothing there to check. */
        var lastEscape = s_anyEscape.Matches(afterPid).Cast<Match>().LastOrDefault();
        var tail = lastEscape is null ? afterPid : afterPid[(lastEscape.Index + lastEscape.Length)..];

        return (true, tail);
    }

    /* %p itself, %% excluded so a literal percent immediately before a literal 'p' is never read as the
       pid escape (#4501 round 2). */
    private static readonly Regex s_pidEscape = new("(?<!%)%(?!%)p", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* %a, %u, %d: the three client-controlled fields (#4501), PostgreSQL's own padded/unpadded forms
       allowed (%-10a, %10a) — a fixed width is a legitimate log_line_prefix escape, not a literal, and
       reading '%m [%p] %-20a ' as having no client field would turn this rule off on exactly the shape it
       exists to guard. %% (a literal percent) is excluded so it is never read as an escape of its own. */
    private static readonly Regex s_clientFieldEscape = new("(?<!%)%(?!%)-?\\d*[aud]", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /* Every log_line_prefix escape (%-something), used to find the LAST one so the separator is only the
       prefix's own trailing literal, not a literal that sits between two escapes earlier in the string.
       Padding allowed for the same reason s_clientFieldEscape allows it, and %% excluded so a literal
       percent is never mistaken for (and never anchors as) the prefix's last escape. */
    private static readonly Regex s_anyEscape = new("(?<!%)%(?!%)-?\\d*.", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// Every complete entry, for a caller that read <c>log_timezone</c> with <paramref name="logBody"/> (#4046).
    /// <para>If it renders UTC, a non-zero-offset line was planted through <c>%u</c> or <c>%d</c>: skipped, counted in
    /// <paramref name="foreignZoneLines"/>, and it ends the open entry.</para>
    /// <para>Otherwise as <see cref="Assemble(string?)"/>, refusal included, so no partial history is stored unmarked.</para>
    /// <para>No <c>log_line_prefix</c>, so no separator check (#4501).</para>
    /// </summary>
    /// <exception cref="PgLogTimezoneUnsupportedException">Only when <paramref name="logTimezoneIsUtc"/> is false: see
    /// <see cref="Assemble(string?)"/>.</exception>
    public static List<PgLogEntry> Assemble(string? logBody, bool logTimezoneIsUtc, out int foreignZoneLines) =>
        Assemble(logBody, logTimezoneIsUtc, applyForgeryCheck: true, separator: null, zones: null, PgLogErrorVerbosity.Unknown, mayHoldSqlState: true, out foreignZoneLines);

    /// <summary>
    /// Where the last entry of a slab begins: the start of its last primary line, or -1 when there is none (#7186). The end of
    /// a read can cut that entry between its primary line and a companion, so the consume-once RDS route
    /// (<c>RdsLogEventIngestor</c>) holds the text from this index until the next portion arrives.
    /// </summary>
    public static int UnfinishedTailStart(string? logBody)
    {
        if (string.IsNullOrEmpty(logBody))
        {
            return -1;
        }

        var start = -1;
        var lineStart = 0;

        while (lineStart < logBody.Length)
        {
            var newline = logBody.IndexOf('\n', lineStart);
            var lineEnd = newline < 0 ? logBody.Length : newline;

            if (logBody[lineStart] != '\t')
            {
                var line = logBody.Substring(lineStart, lineEnd - lineStart).TrimEnd('\r');
                var match = s_prefixLine.Match(line);

                if (match.Success && s_primaryLabels.Contains(match.Groups["label"].Value))
                {
                    start = lineStart;
                }
            }

            if (newline < 0)
            {
                break;
            }

            lineStart = newline + 1;
        }

        return start;
    }

    /* #12817: %a, %h and %r are read from each entry's primary line, ahead of the label the walk matched. A second label in the line
       could be the real one behind a planted one, so such a line gives neither. */
    private static List<PgLogEntry> WithPrefixFields(List<PgLogEntry> entries, string? logLinePrefix)
    {
        var application = PgLogApplicationName.PrefixPattern(logLinePrefix);
        var client = PgLogClientAddress.PrefixPattern(logLinePrefix);

        if (application is null && client is null)
        {
            return entries;
        }

        for (var i = 0; i < entries.Count; i++)
        {
            var raw = entries[i].RawText;
            var end = raw.IndexOf('\n');
            var match = s_prefixLine.Match(end < 0 ? raw : raw[..end]);

            if (match.Success && !s_nextLabel.IsMatch(match.Groups["text"].Value))
            {
                var prefix = raw[..match.Groups["label"].Index];
                entries[i] = entries[i] with
                {
                    ApplicationName = application is null ? null : PgLogApplicationName.FromPrefix(application, prefix),
                    ClientAddress = client is null ? null : PgLogClientAddress.FromPrefix(client, prefix),
                };
            }
        }

        return entries;
    }

    /// <summary>The walk itself, parameterised over the #4501 forgery rule (see <see cref="IsForgedLabel"/>)
    /// so both the pre-#4501-shaped overloads (a bare check, the store's default separator) and the
    /// prefix-aware overload above share one implementation.</summary>
    private static List<PgLogEntry> Assemble(
        string? logBody, bool logTimezoneIsUtc, bool applyForgeryCheck, string? separator, PgLogZoneMap? zones,
        PgLogErrorVerbosity verbosity, bool mayHoldSqlState, out int foreignZoneLines)
    {
        var entries = new List<PgLogEntry>();
        foreignZoneLines = 0;

        if (string.IsNullOrEmpty(logBody))
        {
            return entries;
        }

        /* A slab that does not end in a newline ends mid-line. That last fragment, and the entry it
           belongs to, are the cut tail and are not stored: see the type header. */
        var endsClean = logBody.EndsWith('\n');
        var lines = logBody.Split('\n');
        var lastIndex = lines.Length - 1;

        /* Split leaves one empty string after a trailing newline; treat that as the end rather than as an
           orphan line. */
        if (endsClean)
        {
            lastIndex--;
        }

        Builder? current = null;

        for (var i = 0; i <= lastIndex; i++)
        {
            var line = lines[i].TrimEnd('\r');

            if (line.Length > 0 && line[0] == '\t')
            {
                /* A continuation of whatever field is open. Before the first prefix line it is part of the
                   cut head and there is nothing to attach it to. */
                current?.Continue(line[1..]);
                continue;
            }

            var match = s_prefixLine.Match(line);

            /* #4501: the matched label is genuine only if it is not a forgery in front of the line's real
               label — see IsForgedLabel's doc for the bounded, severity-disagreement rule. Treated exactly
               as a line the prefix never matched: dropped, closing the open entry, opening none. */
            if (!match.Success
                || IsForgedLabel(match.Groups["label"].Value, match.Groups["text"].Value, applyForgeryCheck, separator))
            {
                /* Not a prefix line and not a continuation: the cut head, a line the server wrote to stderr
                   outside its own format (a loader's chatter, a crash dump), or a line whose label this reader
                   does not know, as under a translated lc_messages (#3996's review). Nothing to do with it, nor
                   with the tab lines under it, and it ends the open entry: a message's lines are written
                   together, so what follows belongs to this line's message, not the entry above (a German
                   `FEHLER:` line's untranslated `DETAIL:` would otherwise join the entry before it). */
                if (current is not null)
                {
                    entries.Add(current.Build());
                    current = null;
                }

                continue;
            }

            /* #4046: the setting says this zone is not the server's, so the line is not its own. Skipped and
               counted, and it ends the open entry like an unrecognised line above. */
            DateTime? provenUtc = null;

            if (zones is not null)
            {
                /* #6866: a named local zone. The server proved some (stamp, zone) pairs; a line outside them is
                   handled as a UTC target handles a line in another zone, skipped and counted. */
                if (zones.TryGet(match.Groups["stamp"].Value, match.Groups["zone"].Value, out var proven))
                {
                    provenUtc = proven;
                }
            }

            if (zones is not null
                ? provenUtc is null
                : logTimezoneIsUtc && !PgDeadlockLogParser.IsZeroOffsetLogZone(match.Groups["zone"].Value))
            {
                foreignZoneLines++;

                if (current is not null)
                {
                    entries.Add(current.Build());
                    current = null;
                }

                continue;
            }

            var label = match.Groups["label"].Value;

            if (s_primaryLabels.Contains(label))
            {
                if (current is not null)
                {
                    entries.Add(current.Build());
                }

                current = Builder.Start(match, line, provenUtc, verbosity, mayHoldSqlState);
                continue;
            }

            /* A companion line. It belongs to the open entry only if the same backend wrote it; interleaved
               output from another backend between a primary line and its DETAIL is rare but real, and
               attaching it would put one session's statement under another session's error. */
            if (current is not null && current.Pid == match.Groups["pid"].Value)
            {
                current.Companion(label, match.Groups["text"].Value, line);
            }
            else
            {
                /* ...and neither do the tab lines under that backend's line (#3944's review): they are the rest of
                   ITS field, another session's multi-line statement say, and the field open here would otherwise
                   take them in, now that the columns keep their prose as written. */
                current?.CloseField();
            }
        }

        if (current is not null && endsClean)
        {
            entries.Add(current.Build());
        }

        return entries;
    }

    /// <summary>The unfinished entry, accumulating companions and continuations until the next primary line.</summary>
    private sealed class Builder
    {
        private readonly string _stamp;
        private readonly string _zone;
        private readonly DateTime _occurredAtUtc;
        private readonly string _prefixRest;
        private readonly string _severity;
        private readonly StringBuilder _raw = new();
        private readonly StringBuilder _message = new();
        private StringBuilder? _detail;
        private StringBuilder? _hint;
        private StringBuilder? _statement;
        private StringBuilder? _context;
        private StringBuilder? _open;

        /* #12065: the first LOCATION companion line of the entry. log_error_verbosity = verbose writes one per
           entry, and writes the SQLSTATE and a colon ahead of the primary line's message; only an entry that
           carried the line is read that way, so a default server's text is never touched. */
        private bool _locationSeen;
        private string? _location;

        /* #12075: the target's log_error_verbosity, when the caller read it. It decides Build()'s strip. */
        private readonly PgLogErrorVerbosity _verbosity;
        private readonly bool _mayHoldSqlState;

        /* Whether the DETAIL is proven whole (#3996's review): another companion followed it, and nothing cut
           into its lines on the way. */
        private bool _detailFollowed;
        private bool _detailInterrupted;

        public string Pid { get; }

        private Builder(Match match, string line, DateTime? provenUtc, PgLogErrorVerbosity verbosity, bool mayHoldSqlState)
        {
            _verbosity = verbosity;
            _mayHoldSqlState = mayHoldSqlState;
            _stamp = match.Groups["stamp"].Value;
            _zone = match.Groups["zone"].Value;
            Pid = match.Groups["pid"].Value;
            _severity = match.Groups["label"].Value;
            /* The fields before the pid and after it, a space between so the two never glue into one token
               (`%u@%d[%p]%e` would read the database as `app_db28P01`). */
            _prefixRest = (match.Groups["mid"].Value + " " + match.Groups["rest"].Value).Trim();

            /* THROWN rather than skipped, and it is the one intolerant thing in the assembler — see the
               type header and PgDeadlockLogParser.FromReport for why a per-line skip is the silent-wrong
               outcome here. Under a UTC log_timezone the walk skips such a line before it gets here (#4046). */
            if (provenUtc is null && !PgDeadlockLogParser.IsZeroOffsetLogZone(_zone))
            {
                throw new PgLogTimezoneUnsupportedException(_zone);
            }

            if (provenUtc is not null)
            {
                /* #6866: the server rendered this instant back as exactly this line's text. */
                _occurredAtUtc = DateTime.SpecifyKind(provenUtc.Value, DateTimeKind.Utc);
            }
            else if (!PgLogEntry.TryParseStampUtc(_stamp, out _occurredAtUtc))
            {
                /* Unreachable through the pattern, which admits only digits in the stamp's shape; kept so a
                   future loosening of the pattern cannot store DateTime.MinValue as an occurrence. */
                _occurredAtUtc = DateTime.SpecifyKind(DateTime.MinValue, DateTimeKind.Utc);
            }

            _message.Append(match.Groups["text"].Value);
            _open = _message;
            _raw.Append(line).Append('\n');
        }

        public static Builder Start(Match match, string line, DateTime? provenUtc, PgLogErrorVerbosity verbosity, bool mayHoldSqlState) =>
            new(match, line, provenUtc, verbosity, mayHoldSqlState);

        public void Continue(string text)
        {
            _open?.Append('\n').Append(text);
            _raw.Append('\t').Append(text).Append('\n');
        }

        /// <summary>Stops tab-continuation lines from joining the field last opened: the line they continue was
        /// not this entry's. A DETAIL closed this way may have lost the rest of its lines.</summary>
        public void CloseField()
        {
            _detailInterrupted |= _open is not null && ReferenceEquals(_open, _detail);
            _open = null;
        }

        public void Companion(string label, string text, string line)
        {
            _raw.Append(line).Append('\n');
            _detailFollowed |= _detail is not null && label != "DETAIL";

            switch (label)
            {
                case "DETAIL":
                    _detail = Open(_detail, text);
                    break;
                case "HINT":
                    _hint = Open(_hint, text);
                    break;
                case "STATEMENT":
                    _statement = Open(_statement, text);
                    break;
                case "CONTEXT":
                    _context = Open(_context, text);
                    break;
                case "LOCATION":
                    /* #12065: the reporting function and source line, as csvlog's location column carries them.
                       The first one wins. */
                    if (!_locationSeen)
                    {
                        _locationSeen = true;
                        _location = text.Length > 0 ? text : null;
                    }

                    _open = null;
                    break;
                default:
                    /* QUERY and BACKTRACE: kept in RawText for identity, not as fields. QUERY is the internal
                       query of a PL function (literals and all), and has no column. */
                    _open = null;
                    break;
            }
        }

        private StringBuilder Open(StringBuilder? field, string text)
        {
            /* A second line with the same label is appended rather than replacing: PostgreSQL does not
               write two DETAILs for one message, but a parser downstream is better served by seeing both
               than by silently keeping one. */
            field ??= new StringBuilder();

            if (field.Length > 0)
            {
                field.Append('\n');
            }

            field.Append(text);
            _open = field;
            return field;
        }

        /* #12065: a verbose server writes `SSSSS: ` (five characters of [0-9A-Z], a colon, one space) between the
           severity and the message. #12075: the target's log_error_verbosity decides whether the front is the server's:
           verbose removes it, default and terse never do, and with the setting unread it is removed only from an entry
           that carried a LOCATION line, which only a verbose server writes. */
        private static string? StripSqlStateFront(string message, out string stripped)
        {
            stripped = message;

            if (message.Length < 7 || message[5] != ':' || message[6] != ' ')
            {
                return null;
            }

            for (var i = 0; i < 5; i++)
            {
                if (!char.IsAsciiDigit(message[i]) && !char.IsAsciiLetterUpper(message[i]))
                {
                    return null;
                }
            }

            stripped = message[7..];
            return message[..5];
        }

        public PgLogEntry Build()
        {
            var (userName, databaseName) = UserAndDatabase(_prefixRest);
            var stateMatch = _mayHoldSqlState ? s_sqlState.Match(_prefixRest) : Match.Empty;
            var message = _message.ToString();
            var sqlState = stateMatch.Success ? stateMatch.Groups["state"].Value : null;

            var strip = _verbosity switch
            {
                PgLogErrorVerbosity.Verbose => true,
                PgLogErrorVerbosity.Default or PgLogErrorVerbosity.Terse => false,
                _ => _locationSeen,
            };

            if (strip && StripSqlStateFront(message, out var stripped) is { } frontState)
            {
                /* The server wrote this one. The prefix value is a shape guess (a five-digit %x reads as one). */
                message = stripped;
                sqlState = frontState;
            }

            return new PgLogEntry(
                TimestampText: _stamp,
                ZoneText: _zone,
                OccurredAtUtc: _occurredAtUtc,
                Pid: int.TryParse(Pid, NumberStyles.Integer, CultureInfo.InvariantCulture, out var pid) ? pid : 0,
                PrefixRest: _prefixRest,
                Severity: _severity,
                Message: message,
                Detail: _detail?.ToString(),
                Hint: _hint?.ToString(),
                Statement: _statement?.ToString(),
                Context: _context?.ToString(),
                UserName: userName,
                DatabaseName: databaseName,
                SqlState: sqlState,
                RawText: _raw.ToString(),
                DetailComplete: _detailFollowed && !_detailInterrupted,
                Location: _location);
        }
    }
}

/// <summary>The prefix facts of one log line: its text starts at <paramref name="TextIndex"/>, and <paramref name="StartsRecord"/> is false for a companion label.</summary>
internal readonly record struct PgLogLineHead(string Stamp, string Pid, string Label, int TextIndex, bool StartsRecord);
