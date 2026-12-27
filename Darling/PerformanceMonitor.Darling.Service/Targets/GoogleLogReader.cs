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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>Which half of the log one read asks for: the auto_explain plans, or every other record.</summary>
internal enum GoogleLogPart
{
    Plans,
    Records,
}

/// <summary>
/// One read of a server's log from Google Cloud Logging. <paramref name="Entries"/> holds whole records in time order.
/// <paramref name="ReadTo"/> is the position to save after the rows are stored. <paramref name="SawAnyLine"/> is true when Google sent any
/// entry. <paramref name="Note"/> is a sentence when part of the window was not read, else null.
/// </summary>
internal sealed record GoogleLogRead(
    IReadOnlyList<PgLogEntry> Entries, DateTime ReadTo, int ForeignZoneLines, int UnreadablePlans, bool SawAnyLine, string? Note);

/// <summary>The settings of the server that decide how its log lines are read. <paramref name="ZoneCheck"/> asks the server about the
/// times of a named <c>log_timezone</c>, and is null for UTC.</summary>
internal sealed record GoogleLogFormat(
    bool LogTimezoneIsUtc, string? LogLinePrefix, PgLogErrorVerbosity Verbosity, PgLogZoneCheck? ZoneCheck = null);

/// <summary>
/// Reads the PostgreSQL log of a Cloud SQL or AlloyDB instance from Google Cloud Logging (#13228). Google stores each part of a record
/// (the message, DETAIL, STATEMENT and so on) as an entry of its own and a large plan in several, so the records are put together here.
/// </summary>
internal static class GoogleLogReader
{
    internal const string Service = "Google Cloud Logging";
    internal const string Url = GoogleCloudClient.LoggingHost + "/v2/entries:list?fields=nextPageToken,entries(timestamp,textPayload)";
    internal const int PlanPageSize = 200;
    internal const int RecordPageSize = 1000;
    internal const int MaxPages = 10;

    /// <summary>How far behind the clock a read ends, because entries arrive late.</summary>
    internal static readonly TimeSpan Lateness = TimeSpan.FromMinutes(2);

    /// <summary>How far past its end a read looks for the remaining parts of a record that began in time.</summary>
    internal static readonly TimeSpan Completion = TimeSpan.FromSeconds(10);

    internal static readonly TimeSpan FirstWindow = TimeSpan.FromHours(1);
    internal static readonly TimeSpan LongestWindow = TimeSpan.FromHours(24);

    private const string PlanFilter = "\"duration: [0-9.]+ ms  plan:\"";
    private const string PrefixFilter = "\"^[0-9]{4}-[0-9]{2}-[0-9]{2} \"";

    private static readonly Regex PlanMessage = new(@"^duration: [0-9.]+ ms  plan:\s*\z", RegexOptions.CultureInvariant);

    /// <summary>Under <c>log_error_verbosity = verbose</c> the SQLSTATE of a plan, behind AlloyDB's source mark.</summary>
    private const string PlanSqlState = "00000: ";

    /// <summary>AlloyDB writes the source file and line ahead of a message.</summary>
    private static readonly Regex SourceMark = new(@"^\[(?<file>[^\]\s:]+):[0-9]+\]  ", RegexOptions.CultureInvariant);

    /// <summary>The mark on each piece of a single line that was too long for one entry.</summary>
    private static readonly Regex SplitMark = new(@"^\((?<part>[0-9]+)/[0-9]+\) ", RegexOptions.CultureInvariant);

    /// <summary>The logins of Google's own agents, whose plans are left out.</summary>
    private static readonly HashSet<string> GoogleLogins = new(StringComparer.Ordinal) { "cloudsqladmin", "cloudsqlagent", "alloydbadmin" };

    internal static async Task<GoogleLogRead> ReadAsync(
        GoogleCloudClient client, string token, GoogleResourceName name, GoogleLogPart part, DateTime? position, DateTime now,
        GoogleLogFormat format, CancellationToken ct)
    {
        var to = WholeMicroseconds(Utc(now) - Lateness);
        var from = position is { } saved ? Utc(saved) : to - FirstWindow;
        if (from >= to)
        {
            return new GoogleLogRead([], from, 0, 0, false, null);
        }

        string? note = null;
        if (from < to - LongestWindow)
        {
            from = to - LongestWindow;
            note = $"The log before {GoogleCloudClient.Iso(from)} {PgServerLogTail.GoogleLogTooOldNoteWords} {LongestWindow.TotalHours:0} hours.";
        }

        var body = new JsonObject
        {
            ["resourceNames"] = new JsonArray("projects/" + name.Project),
            ["orderBy"] = "timestamp asc",
            ["filter"] = FilterOf(name, part, from, to + Completion),
        };
        var (pages, stopped) = await client.PostPagesAsync(
            token, Url, body, part == GoogleLogPart.Plans ? PlanPageSize : RecordPageSize, MaxPages, Service, GoogleCloudClient.LoggingRole, ct);
        var lines = pages.SelectMany(ParseEntries).ToList();

        var cut = to;
        if (stopped is not null)
        {
            /* An empty page can carry a page token, so a stopped read can hold no entry. It then keeps its position. */
            var inPart = false;
            cut = lines.Count == 0 ? from : StoppedAt(from, to, lines, format.LogLinePrefix, out inPart);
            note = (note is null ? "" : note + " ")
                + $"{PgServerLogTail.GoogleLogBehindNoteWords}, so the read is {(Utc(now) - cut).TotalMinutes:0} minutes behind. The next run goes on from there."
                + (inPart ? " One record filled the read, so its last parts can be missing." : "");
        }

        var zones = await PgLogNamedZone.ResolveBodyAsync(
            string.Join('\n', lines.Select(line => line.First)), format.LogTimezoneIsUtc, format.ZoneCheck?.Setting, format.ZoneCheck?.Resolver, ct);

        var foreignZoneLines = 0;
        var unreadable = 0;
        var entries = part == GoogleLogPart.Plans
            ? Plans(lines, cut, name.IsAlloyDb, format, zones, ref foreignZoneLines, ref unreadable)
            : Records(lines, cut, name.IsAlloyDb, format, zones, out foreignZoneLines);
        return new GoogleLogRead(entries, cut, foreignZoneLines, unreadable, lines.Count > 0, note);
    }

    internal static string FilterOf(GoogleResourceName name, GoogleLogPart part, DateTime from, DateTime until)
    {
        var log = $"logName=\"projects/{name.Project}/logs/";
        var source = name.IsAlloyDb
            ? log + "alloydb.googleapis.com%2Fpostgres.log\" AND resource.type=\"alloydb.googleapis.com/Instance\""
                + $" AND resource.labels.location=\"{name.Location}\" AND resource.labels.cluster_id=\"{name.Cluster}\" AND resource.labels.instance_id=\"{name.Instance}\""
            : log + "cloudsql.googleapis.com%2Fpostgres.log\" AND resource.type=\"cloudsql_database\""
                + $" AND resource.labels.database_id=\"{name.Project}:{name.Instance}\"";
        var kind = part == GoogleLogPart.Plans
            ? $" AND (textPayload =~ {PlanFilter} OR textPayload !~ {PrefixFilter})"
            : $" AND textPayload =~ {PrefixFilter} AND textPayload !~ {PlanFilter}";
        return source + kind + $" AND timestamp>\"{Exact(from)}\" AND timestamp<=\"{Exact(until)}\"";
    }

    /// <summary>Where a read that did not get every page ends: far enough before its last entry that the records are whole, else before the
    /// record that the missing page can continue. When that record is at the start of the read, all is taken, <paramref name="inPart"/> is
    /// true, and the next run moves on.</summary>
    private static DateTime StoppedAt(DateTime from, DateTime to, List<Line> lines, string? logLinePrefix, out bool inPart)
    {
        inPart = false;
        var cut = WholeMicroseconds(lines[^1].Time - Completion);
        if (cut <= from && LastRecordStart(lines, logLinePrefix) is { } start)
        {
            /* A read asks for what is later than its position, so the position is just before the record. */
            cut = WholeMicroseconds(start.AddTicks(-1));
            inPart = cut <= from;
        }

        if (cut <= from)
        {
            cut = WholeMicroseconds(lines[^1].Time);
        }

        if (cut <= from)
        {
            cut = from.AddMicroseconds(1);
        }

        return cut < to ? cut : to;
    }

    /// <summary>The first entry of the record that began last, or of the one the last entry belongs to when that is earlier: two processes can
    /// log at the same moment. Null when no entry has a prefix. The parts of a record have the same process and time.</summary>
    private static DateTime? LastRecordStart(List<Line> lines, string? logLinePrefix)
    {
        var starts = new Dictionary<(string Pid, string Stamp), DateTime>();
        DateTime? newest = null;
        DateTime? ofLastEntry = null;
        foreach (var line in lines)
        {
            if (PgLogEntryAssembler.HeadOf(line.First, logLinePrefix) is { } head)
            {
                if (starts.TryAdd((head.Pid, head.Stamp), line.Time))
                {
                    newest = line.Time;
                }

                ofLastEntry = starts[(head.Pid, head.Stamp)];
            }
        }

        return ofLastEntry < newest ? ofLastEntry : newest;
    }

    /// <summary>One entry of the log: when Google filed it, and its text.</summary>
    private readonly record struct Line(DateTime Time, string Text)
    {
        /// <summary>The first line of the text, which holds the prefix.</summary>
        public string First => Text.IndexOf('\n') is var end and >= 0 ? Text[..end].TrimEnd('\r') : Text;

        /// <summary>What follows the first line, without the line end between them.</summary>
        public string Rest => Text.IndexOf('\n') is var end and >= 0 ? Text[(end + 1)..] : "";
    }

    private static List<Line> ParseEntries(string json)
    {
        try
        {
            using var document = JsonDocument.Parse(json);
            var lines = new List<Line>();
            if (document.RootElement.TryGetProperty("entries", out var entries))
            {
                foreach (var entry in entries.EnumerateArray())
                {
                    if (entry.TryGetProperty("textPayload", out var text) && text.GetString() is { Length: > 0 } payload
                        && entry.TryGetProperty("timestamp", out var stamp)
                        && DateTime.TryParse(stamp.GetString(), CultureInfo.InvariantCulture,
                            DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var time))
                    {
                        lines.Add(new Line(time, payload));
                    }
                }
            }

            return lines;
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException)
        {
            /* No inner exception: its text can hold a piece of the answer. */
            throw new InvalidOperationException($"{Service} sent an answer that is not a log list. The next run retries.");
        }
    }

    private sealed record Part(Line Line, int Order, PgLogLineHead Head, long? Counter);

    private static List<PgLogEntry> Records(
        List<Line> lines, DateTime cut, bool isAlloyDb, GoogleLogFormat format, PgLogZoneMap? zones, out int foreignZoneLines)
    {
        var counter = CounterPattern(format.LogLinePrefix);
        var parts = new List<Part>();
        foreach (var line in lines)
        {
            var first = line.First;
            if (PgLogEntryAssembler.HeadOf(first, format.LogLinePrefix) is { } head)
            {
                long? count = counter?.Match(first) is { Success: true } match
                    && long.TryParse(match.Groups["count"].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var number) ? number : null;
                parts.Add(new Part(line, parts.Count, head, count));
            }
        }

        var records = new List<List<Part>>();
        foreach (var process in parts.GroupBy(part => part.Head.Pid, StringComparer.Ordinal))
        {
            var ordered = counter is null
                ? process.AsEnumerable()
                : process.OrderBy(part => part.Head.Stamp, StringComparer.Ordinal).ThenBy(part => part.Counter ?? 0).ThenBy(part => part.Order);
            List<Part>? open = null;
            foreach (var part in ordered)
            {
                if (part.Head.StartsRecord)
                {
                    records.Add(open = [part]);
                }
                else if (open is not null && Follows(open[^1], part))
                {
                    open.Add(part);
                }
                else
                {
                    /* Its record began before the window, or is a plan, which the other read takes. */
                    open = null;
                }
            }
        }

        var text = new StringBuilder();
        foreach (var record in records.Where(record => record[0].Line.Time <= cut)
            .OrderBy(record => record[0].Head.Stamp, StringComparer.Ordinal).ThenBy(record => record[0].Order))
        {
            foreach (var part in record)
            {
                text.Append(part.Head.StartsRecord && isAlloyDb ? WithoutSourceMark(part.Line.First, part.Head, out _) : part.Line.First).Append('\n');
                AppendContinuation(text, part.Line);
            }
        }

        return PgLogEntryAssembler.Assemble(
            text.ToString(), format.LogTimezoneIsUtc, format.LogLinePrefix, zones, format.Verbosity, out foreignZoneLines);
    }

    /// <summary>One record's parts have consecutive counters. Without counters they have the same time.</summary>
    private static bool Follows(Part before, Part part) => before.Counter is { } last && part.Counter is { } next
        ? next == last + 1
        : string.Equals(before.Head.Stamp, part.Head.Stamp, StringComparison.Ordinal);

    /// <summary>Google removes the tab that starts a continuation line, and the assembler knows the line by it.</summary>
    private static void AppendContinuation(StringBuilder text, Line line)
    {
        if (line.Rest.TrimEnd('\r', '\n') is { Length: > 0 } rest)
        {
            text.Append('\t').Append(rest.Replace("\n", "\n\t", StringComparison.Ordinal)).Append('\n');
        }
    }

    private static string WithoutSourceMark(string first, PgLogLineHead head, out string? file)
    {
        var mark = SourceMark.Match(first[head.TextIndex..]);
        file = mark.Success ? mark.Groups["file"].Value : null;
        return mark.Success ? first.Remove(head.TextIndex, mark.Length) : first;
    }

    /// <summary>The pattern that finds a line's <c>%l</c> under this <c>log_line_prefix</c>, or null when the prefix has none.</summary>
    private static Regex? CounterPattern(string? logLinePrefix)
    {
        var prefix = logLinePrefix ?? "%m [%p]%b: [%l-1]";
        var pattern = new StringBuilder("^");
        var from = 0;
        foreach (Match escape in Regex.Matches(prefix, "%-?[0-9]*(?<kind>.)", RegexOptions.CultureInvariant))
        {
            pattern.Append(Regex.Escape(prefix[from..escape.Index]));
            from = escape.Index + escape.Length;
            switch (escape.Groups["kind"].Value)
            {
                case "l":
                    return new Regex(pattern.Append(" *(?<count>[0-9]+)").ToString(), RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));
                case "%":
                    pattern.Append('%');
                    break;
                case "q":
                    break;
                case "p":
                    pattern.Append(" *[0-9]+ *");
                    break;
                default:
                    pattern.Append(".*?");
                    break;
            }
        }

        return null;
    }

    /// <summary>A plan whose first entry was read. <see cref="Mixed"/> is set when a piece could belong to another plan.</summary>
    private sealed class OpenPlan(DateTime time, string pid, string first, PgLogEntry entry, string json)
    {
        public DateTime Time { get; } = time;
        public string Pid { get; } = pid;
        public string First { get; } = first;
        public PgLogEntry Entry { get; } = entry;
        public StringBuilder Json { get; } = new(json);
        public bool Mixed { get; set; }
        public bool Whole { get; set; }

        /// <summary>Closes the plan when its text ends with the brace of its outermost object, which alone stands at the start of a line.</summary>
        public bool TryClose()
        {
            var end = Json.Length;
            while (end > 0 && char.IsWhiteSpace(Json[end - 1]))
            {
                end--;
            }

            if (end < 2 || Json[end - 1] != '}' || Json[end - 2] != '\n')
            {
                return false;
            }

            Json.Length = end;
            return Whole = true;
        }
    }

    private static List<PgLogEntry> Plans(
        List<Line> lines, DateTime cut, bool isAlloyDb, GoogleLogFormat format, PgLogZoneMap? zones, ref int foreignZoneLines, ref int unreadable)
    {
        var plans = new List<OpenPlan>();
        var open = new List<OpenPlan>();
        foreach (var line in lines)
        {
            /* A plan whose last piece never came must not take in the pieces of every later one. */
            open.RemoveAll(plan => line.Time - plan.Time > Completion);

            var first = line.First;
            if (PgLogEntryAssembler.HeadOf(first, format.LogLinePrefix) is not { } head)
            {
                AddPiece(open, line.Text);
                continue;
            }

            string? file = null;
            var header = isAlloyDb ? WithoutSourceMark(first, head, out file) : first;
            if (header.AsSpan(head.TextIndex).StartsWith(PlanSqlState, StringComparison.Ordinal))
            {
                header = header.Remove(head.TextIndex, PlanSqlState.Length);
            }

            if (head.Label != "LOG" || !PlanMessage.IsMatch(header[head.TextIndex..]) || (isAlloyDb && file != "auto_explain.c"))
            {
                continue;
            }

            /* The process is at its next plan, so it writes no more of the one before. */
            open.RemoveAll(plan => plan.Pid == head.Pid);

            /* Only the prefix line goes through the assembler: it knows the user, the database and the zone under any prefix. */
            var parsed = PgLogEntryAssembler.Assemble(
                header + "\n", format.LogTimezoneIsUtc, format.LogLinePrefix, zones, format.Verbosity, out var foreign);
            if (line.Time <= cut)
            {
                foreignZoneLines += foreign;
            }

            if (parsed.Count == 1)
            {
                var plan = new OpenPlan(line.Time, head.Pid, header, parsed[0], line.Rest);
                plans.Add(plan);
                /* A plan in another format than JSON has no end to wait for. */
                if (!plan.TryClose() && line.Rest.StartsWith('{'))
                {
                    open.Add(plan);
                }
            }
        }

        var entries = new List<PgLogEntry>();
        foreach (var plan in plans.Where(plan => plan.Time <= cut && !GoogleLogins.Contains(plan.Entry.UserName ?? "")))
        {
            if (!plan.Whole || plan.Mixed)
            {
                unreadable++;
                continue;
            }

            var json = plan.Json.ToString();
            entries.Add(plan.Entry with
            {
                Message = plan.Entry.Message.TrimEnd() + "\n" + json,
                RawText = plan.First + "\n\t" + json.Replace("\n", "\n\t", StringComparison.Ordinal),
            });
        }

        return entries.OrderBy(entry => entry.OccurredAtUtc).ToList();
    }

    private static void AddPiece(List<OpenPlan> open, string text)
    {
        if (open.Count == 0)
        {
            return;
        }

        if (open.Count > 1)
        {
            open.ForEach(plan => plan.Mixed = true);
        }

        var target = open[^1];
        var split = SplitMark.Match(text);
        if (!split.Success || split.Groups["part"].Value == "1")
        {
            target.Json.Append('\n');
        }

        target.Json.Append(text, split.Length, text.Length - split.Length);
        if (target.TryClose())
        {
            open.Remove(target);
        }
    }

    private static DateTime Utc(DateTime time)
        => time.Kind == DateTimeKind.Unspecified ? DateTime.SpecifyKind(time, DateTimeKind.Utc) : time.ToUniversalTime();

    /// <summary>The store keeps microseconds, so a saved position must hold no finer part.</summary>
    private static DateTime WholeMicroseconds(DateTime time) => time.AddTicks(-(time.Ticks % TimeSpan.TicksPerMicrosecond));

    private static string Exact(DateTime utc) => utc.ToString("yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'", CultureInfo.InvariantCulture);
}
