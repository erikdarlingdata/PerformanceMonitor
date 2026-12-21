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
/// Turns a slab of PostgreSQL <c>stderr</c>-format server log into <see cref="PgLogEntry"/> records (#3601).
///
/// <para>An entry is a PRIMARY line (<c>&lt;prefix&gt;SEVERITY:  text</c>) plus COMPANION lines (<c>DETAIL:</c>,
/// <c>HINT:</c>, <c>STATEMENT:</c>, <c>CONTEXT:</c>, <c>QUERY:</c>, <c>LOCATION:</c>), each of which may continue onto
/// tab-led lines. The entry ends at the next primary line.</para>
///
/// <para>Both prefix families are ALTERNATIVES in one pattern (see <see cref="PgDeadlockLogParser"/>): the default
/// <c>%m [%p] </c> runs the zone to a SPACE, the managed default <c>%t:%r:%u@%d:[%p]:</c> to a COLON. A union would read a
/// UTC server as non-UTC on an IPv6 <c>%r</c>. <c>%Q</c> glues the query id to the label (<c>[1549] 322048460535975151ERROR:</c>),
/// so the label is the first <c>LABEL:  </c> found by a LAZY run. The space family also reads fields between the zone
/// and the pid (#4041) through a gap that stops at the first bracket.</para>
///
/// <para><b>Verbose server (#12065).</b> <c>log_error_verbosity = verbose</c> writes the SQLSTATE and a colon after the
/// severity (<c>LOG:  00000: connection received</c>) and one <c>LOCATION:</c> companion per entry. An entry with a
/// <c>LOCATION:</c> line gets its text as <see cref="PgLogEntry.Location"/> and its message loses a leading five-character
/// <c>[0-9A-Z]</c> front, colon and space, which becomes <see cref="PgLogEntry.SqlState"/>. An entry without one is read
/// as written. The line counts only as a companion of the same backend, after the forged-label rule. A caller that knows
/// <c>log_error_verbosity</c> (#12075, <see cref="PgLogErrorVerbosity"/>) passes it and the setting decides instead.</para>
///
/// <para><b>Only <c>stderr</c> format.</b> A target whose <c>log_destination</c> is <c>csvlog</c> or <c>jsonlog</c> yields
/// no entries here and reads as quiet.</para>
///
/// <para><b>Timezone (#2993).</b> Every primary line's zone goes through <see cref="PgDeadlockLogParser.IsZeroOffsetLogZone"/>,
/// and a non-zero one throws <see cref="PgLogTimezoneUnsupportedException"/> out of the whole assembly, because a line under
/// a non-UTC prefix parses perfectly and lands in the wrong hour.</para>
///
/// <para><b>Unless the target's setting says the line is not the server's (#4046).</b> <c>%u</c> and <c>%d</c> let any client
/// write a whole line into the log with one failed login. A caller that read <c>log_timezone</c> in the same statement as
/// the text passes whether it renders UTC. If so, a line in another zone is skipped and counted, decided by the setting and
/// never by how many lines disagree.</para>
///
/// <para><b>Window edges.</b> Lines before the first recognisable prefix (the cut head) and a final line with no trailing
/// newline (a cut tail, dropped with its entry) are dropped. An entry cut BETWEEN its primary line and a companion is
/// stored as it arrived: the next overlapping self-hosted read stores it whole under a different
/// <see cref="PgLogEntry.RawText"/> hash, and the consume-once RDS route does not re-offer it (#3009).</para>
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
    /// Whether the matched label (<paramref name="matchedLabel"/>, the text consumed as label plus its trailing
    /// <c>":  "</c>) is a forgery planted in front of the line's REAL label, found by scanning <paramref name="text"/>
    /// for the next known label (#4501). The window runs from the forged label's start up to the real label M2. It sits
    /// inside a client-controlled field (<c>application_name</c>, <c>%u</c>, <c>%d</c>), which PostgreSQL caps at
    /// NAMEDATALEN-1 = 63 bytes of printable ASCII.
    ///
    /// <para>Refuse the line iff ALL of:</para>
    /// <list type="number">
    /// <item>the window is at most 63 bytes plus <paramref name="separator"/>'s length (63 when it is null);</item>
    /// <item>every character in the window is printable ASCII 0x20-0x7E;</item>
    /// <item>(only when <paramref name="separator"/> is not null) the window ends with it, the literal text the
    /// <c>log_line_prefix</c> renders before the label, so a client value cannot masquerade as the prefix's punctuation;</item>
    /// <item><paramref name="matchedLabel"/> and M2's label do not AGREE: not the same string, and not both of the
    /// error class (<c>ERROR</c>, <c>FATAL</c>, <c>PANIC</c>). A real message can carry a libpq error inside it
    /// (<c>ERROR:  could not connect to the publisher: FATAL:  password authentication failed</c>), and every member of
    /// that class is still an error (#4501).</item>
    /// </list>
    ///
    /// <para><paramref name="applyCheck"/> false skips the rule: the prefix puts no client-controlled field after the pid
    /// (the RDS default <c>%t:%r:%u@%d:[%p]:</c> and a bare <c>%m [%p] </c>).</para>
    ///
    /// <para>A refused match is treated as a line the prefix regex never matched: dropped, ending the open entry. A
    /// companion field as M2 never agrees, since it carries no severity.</para>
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
       db=, anywhere in the prefix, each running to the next comma or whitespace. Read only when no user@db was found,
       and each on its own, so a half-filled pair keeps the half that is there. An empty value does not match (the
       value needs a character), so a background process, which renders nothing for %u and %d, stays null; so does the
       [unknown] a client backend renders before it has authenticated. The lookbehind keeps `superuser=` and `mydb=`
       from being read as the field. */
    private static readonly Regex s_userField = new(
        @"(?<![\w.-])user=(?<value>[^,\s]+)",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly Regex s_databaseField = new(
        @"(?<![\w.-])db=(?<value>[^,\s]+)",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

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
       intervention, system errors). A bare five-digit %l, %x or %v still reads as one; only the target's own
       log_line_prefix could tell those from %e (#4046). */
    private static readonly Regex s_sqlState = new(
        @"(?<![A-Za-z0-9])(?!(?<=\()[0-9A-Z]{5}\))(?=[0-9A-Z]{0,4}\d)(?<state>[0-9A-Z]{5})(?![A-Za-z0-9])",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly HashSet<string> s_primaryLabels = new(StringComparer.Ordinal)
    {
        "LOG", "INFO", "NOTICE", "WARNING", "ERROR", "FATAL", "PANIC",
        "DEBUG", "DEBUG1", "DEBUG2", "DEBUG3", "DEBUG4", "DEBUG5",
    };

    /// <summary>
    /// Every complete entry in the slab, in log order. This overload takes no <c>log_line_prefix</c>, so the forgery rule
    /// (<see cref="IsForgedLabel"/>) runs with NO separator check (#4501): that shrinks what the rule KEEPS, since an unknown
    /// prefix could put anything before the label. Prefer <see cref="Assemble(string?, bool, string?, out int)"/> when the
    /// prefix is known.
    /// </summary>
    /// <exception cref="PgLogTimezoneUnsupportedException">A primary line's prefix zone is not a zero-offset
    /// one. Thrown from inside the walk, abandoning every entry assembled so far (#2993).</exception>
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
        return Assemble(logBody, logTimezoneIsUtc, applyCheck, separator, zones: null, PgLogErrorVerbosity.Unknown, out foreignZoneLines);
    }

    /// <summary>
    /// <see cref="Assemble(string?, bool, string?, out int)"/> for a target whose <c>log_timezone</c> is a NAMED local zone the
    /// server has proved the lines of (#6866, <see cref="PgLogNamedZone"/>). A line is kept only when
    /// <paramref name="zones"/> holds its stamp and zone text, and <see cref="PgLogEntry.OccurredAtUtc"/> is then the
    /// instant the server proved. Any other line is skipped, counted in <paramref name="foreignZoneLines"/> and ends the open
    /// entry, as for a UTC target (#4046). A null <paramref name="zones"/> is
    /// <see cref="Assemble(string?, bool, string?, out int)"/>, refusal included.
    /// </summary>
    public static List<PgLogEntry> Assemble(
        string? logBody, bool logTimezoneIsUtc, string? logLinePrefix, PgLogZoneMap? zones, out int foreignZoneLines)
        => Assemble(logBody, logTimezoneIsUtc, logLinePrefix, zones, PgLogErrorVerbosity.Unknown, out foreignZoneLines);

    /// <summary>
    /// <see cref="Assemble(string?, bool, string?, PgLogZoneMap?, out int)"/> for a caller that read the target's
    /// <c>log_error_verbosity</c> (#12075, <see cref="PgLogFormatCapability.ErrorVerbosityAsync"/>). The setting decides
    /// whether a message's <c>SSSSS: </c> front is the SQLSTATE a verbose server wrote:
    /// <see cref="PgLogErrorVerbosity.Verbose"/> takes it off every entry that has one and stores it as
    /// <see cref="PgLogEntry.SqlState"/> over any prefix value. <see cref="PgLogErrorVerbosity.Default"/> and
    /// <see cref="PgLogErrorVerbosity.Terse"/> take none off. <see cref="PgLogErrorVerbosity.Unknown"/> takes it off only
    /// from an entry that carried a <c>LOCATION:</c> line. <see cref="PgLogEntry.Location"/> is filled under all four.
    ///
    /// <para>The value is the server-wide one. A superuser can set <c>log_error_verbosity</c> for one session, role or
    /// database, and an entry from that session is read by the server's value.</para>
    /// </summary>
    public static List<PgLogEntry> Assemble(
        string? logBody, bool logTimezoneIsUtc, string? logLinePrefix, PgLogZoneMap? zones, PgLogErrorVerbosity verbosity, out int foreignZoneLines)
    {
        var (applyCheck, separator) = ForgeryCheckFor(logLinePrefix);
        return Assemble(logBody, logTimezoneIsUtc, applyCheck, separator, zones, verbosity, out foreignZoneLines);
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
    /// Decides, from a collected <c>log_line_prefix</c> (#4501), whether the forgery rule applies and what separator it requires.
    /// <list type="bullet">
    /// <item><paramref name="logLinePrefix"/> null (not collected): apply the rule with NO separator check.</item>
    /// <item>No client-controlled field (<c>%a</c>, <c>%u</c> or <c>%d</c>, padded or not, never <c>%%a</c>) between
    /// <c>%p</c> and the label: the rule does not apply, there is no forgery surface.</item>
    /// <item>Otherwise apply it, with the prefix's literal text after its last escape as the separator (a space for
    /// <c>'%m [%p] %a '</c>, empty for a field glued onto the label).</item>
    /// </list>
    ///
    /// <para>Two gaps are not guarded. A padded field wider than <see cref="IsForgedLabel"/>'s 63-byte allowance widens the
    /// window to that padding. A field rendered BETWEEN the client field and the label (<c>'%m [%p] %a %e '</c>) is not
    /// counted, since the separator is only the text after the LAST escape.</para>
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
    /// Every complete entry in the slab, in log order, for a caller that read the target's <c>log_timezone</c> in the
    /// statement that returned <paramref name="logBody"/> (#4046).
    ///
    /// <para>When that setting renders UTC (<see cref="PgDeadlockLogParser.IsUtcLogTimezoneSetting"/>), a line whose zone is
    /// not zero-offset is not the server's own (a client planted it through <c>%u</c> or <c>%d</c>). It is skipped, counted in
    /// <paramref name="foreignZoneLines"/> and ends the open entry, so neither it nor its tab lines join a genuine entry.</para>
    ///
    /// <para>Otherwise this is <see cref="Assemble(string?)"/>, refusal included: a per-line skip on a log that really is local
    /// time would store a partial history nothing marks as partial.</para>
    ///
    /// <para>No <c>log_line_prefix</c> here (#4501), so the forgery rule runs with NO separator check, as in
    /// <see cref="Assemble(string?)"/>.</para>
    /// </summary>
    /// <exception cref="PgLogTimezoneUnsupportedException">Only when <paramref name="logTimezoneIsUtc"/> is false: see
    /// <see cref="Assemble(string?)"/>.</exception>
    public static List<PgLogEntry> Assemble(string? logBody, bool logTimezoneIsUtc, out int foreignZoneLines) =>
        Assemble(logBody, logTimezoneIsUtc, applyForgeryCheck: true, separator: null, zones: null, PgLogErrorVerbosity.Unknown, out foreignZoneLines);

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

    /// <summary>The walk itself, parameterised over the #4501 forgery rule (see <see cref="IsForgedLabel"/>)
    /// so both the pre-#4501-shaped overloads (a bare check, the store's default separator) and the
    /// prefix-aware overload above share one implementation.</summary>
    private static List<PgLogEntry> Assemble(
        string? logBody, bool logTimezoneIsUtc, bool applyForgeryCheck, string? separator, PgLogZoneMap? zones,
        PgLogErrorVerbosity verbosity, out int foreignZoneLines)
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

                current = Builder.Start(match, line, provenUtc, verbosity);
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

        /* Whether the DETAIL is proven whole (#3996's review): another companion followed it, and nothing cut
           into its lines on the way. */
        private bool _detailFollowed;
        private bool _detailInterrupted;

        public string Pid { get; }

        private Builder(Match match, string line, DateTime? provenUtc, PgLogErrorVerbosity verbosity)
        {
            _verbosity = verbosity;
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

        public static Builder Start(Match match, string line, DateTime? provenUtc, PgLogErrorVerbosity verbosity) =>
            new(match, line, provenUtc, verbosity);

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
            var userMatch = s_userAtDatabase.Match(_prefixRest);
            var stateMatch = s_sqlState.Match(_prefixRest);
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
                UserName: userMatch.Success ? userMatch.Groups["user"].Value : FieldValue(s_userField, _prefixRest),
                DatabaseName: userMatch.Success ? userMatch.Groups["db"].Value : FieldValue(s_databaseField, _prefixRest),
                SqlState: sqlState,
                RawText: _raw.ToString(),
                DetailComplete: _detailFollowed && !_detailInterrupted,
                Location: _location);
        }
    }
}
