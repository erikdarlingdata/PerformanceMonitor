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
using System.Text;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Reads one line of an Azure Database for PostgreSQL server log file (#13238). A line is one whole record: the message with JSON escapes,
/// then the other fields as <c>","key": "text</c>, with no quote at the end of the line. A quote inside a text is always escaped.
/// </summary>
internal static class AzureLogText
{
    /* What a rewritten line's prefix is. It holds no client field, so the reader's forged-label rule does not apply to it. */
    private const string RewrittenPrefix = "%t [%p] ";
    private const string Border = "\",\"";
    private const string KeyEnd = "\": \"";

    /* The prefix Azure sets by default, %t-%c-, where %c is the session's start time and process id in hexadecimal. */
    private static readonly Regex s_defaultPrefix = new(
        @"^(?<stamp>\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d+)? [^ \-\[]+)-(?<session>[0-9a-f]+\.(?<pid>[0-9a-f]{1,8}))-(?=[A-Z]+[1-5]?:  )",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>True for the resource id of a flexible server. Azure HorizonDB has no log files, and a server without an id cannot be asked.</summary>
    public static bool HasLogFiles(string? resourceId) =>
        !string.IsNullOrWhiteSpace(resourceId) && !resourceId.Contains("/Microsoft.HorizonDB/", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The record in one line, or null for a line that is not a whole record. <paramref name="session"/> tells the sessions of one read
    /// apart. <paramref name="foreignZone"/> is true for a record that names another time zone than UTC.
    /// </summary>
    public static PgLogEntry? Read(string line, string? logLinePrefix, PgLogErrorVerbosity verbosity, out string session, out bool foreignZone)
    {
        session = string.Empty;
        foreignZone = false;
        if (TextOf(line, logLinePrefix, out var prefix, out session) is not { } text)
        {
            return null;
        }

        var entries = PgLogEntryAssembler.Assemble(text, logTimezoneIsUtc: true, prefix, zones: null, verbosity, out var foreign);
        foreignZone = foreign > 0;
        if (entries.Count != 1)
        {
            return null;
        }

        if (session.Length == 0)
        {
            session = entries[0].Pid.ToString(CultureInfo.InvariantCulture);
        }

        /* The whole record is in the line, so its DETAIL is whole too. */
        return entries[0] with { DetailComplete = entries[0].Detail is not null };
    }

    /// <summary>
    /// Whether a record shows that the server writes the SQLSTATE before each message while <paramref name="verbosity"/> says it does not.
    /// The file has no LOCATION line, which is the sign that <see cref="PgLogEntryAssembler.SawTheOtherFormat"/> looks for.
    /// </summary>
    public static bool ShowsVerbose(PgLogEntry entry, PgLogErrorVerbosity verbosity) =>
        verbosity is PgLogErrorVerbosity.Default or PgLogErrorVerbosity.Terse
        && entry.Severity == "LOG" && entry.Message.StartsWith("00000: ", StringComparison.Ordinal);

    /// <summary>The text PostgreSQL itself logs for the record in the line, or null when the line does not fit.</summary>
    internal static string? TextOf(string line, string? logLinePrefix, out string? prefix, out string session)
    {
        prefix = logLinePrefix;
        session = string.Empty;
        if (Fields(line) is not { } fields)
        {
            return null;
        }

        var main = fields[string.Empty];
        string head;
        var match = s_defaultPrefix.Match(main);
        if (match.Success)
        {
            if (!int.TryParse(match.Groups["pid"].Value, NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out var pid))
            {
                return null;
            }

            session = match.Groups["session"].Value;
            prefix = RewrittenPrefix;
            head = string.Create(CultureInfo.InvariantCulture, $"{match.Groups["stamp"].Value} [{pid}] ");
            main = head + main[match.Length..];
        }
        else
        {
            var end = main.IndexOf('\n', StringComparison.Ordinal);
            if (PgLogEntryAssembler.HeadOf(end < 0 ? main : main[..end], logLinePrefix) is not { StartsRecord: true } found)
            {
                return null;
            }

            head = main[..(found.TextIndex - found.Label.Length - ":  ".Length)];
        }

        var text = new StringBuilder(line.Length + 64);
        Append(text, main);
        /* detail_log is the server log's DETAIL. detail is the shorter one that the client got. */
        AppendField(text, head, "DETAIL", fields.GetValueOrDefault("detail_log") ?? fields.GetValueOrDefault("detail"));
        AppendField(text, head, "HINT", fields.GetValueOrDefault("hint"));
        AppendField(text, head, "CONTEXT", fields.GetValueOrDefault("context"));
        AppendField(text, head, "STATEMENT", fields.GetValueOrDefault("statement"));
        return text.ToString();
    }

    private static void AppendField(StringBuilder text, string head, string label, string? value)
    {
        if (value is not null)
        {
            Append(text, head + label + ":  " + value);
        }
    }

    private static void Append(StringBuilder text, string value) =>
        text.Append(value.Replace("\n", "\n\t", StringComparison.Ordinal)).Append('\n');

    /// <summary>The unescaped fields by key, the message under the empty key, or null when a border or an escape is broken.</summary>
    private static Dictionary<string, string>? Fields(string line)
    {
        var fields = new Dictionary<string, string>(StringComparer.Ordinal);
        var key = string.Empty;
        var text = new StringBuilder(line.Length);
        for (var i = 0; i < line.Length; i++)
        {
            if (line[i] == '\\')
            {
                if (!Unescape(line, ref i, text))
                {
                    return null;
                }
            }
            else if (line[i] == '"')
            {
                var keyStart = i + Border.Length;
                var keyEnd = string.CompareOrdinal(line, i, Border, 0, Border.Length) == 0 ? line.IndexOf(KeyEnd, keyStart, StringComparison.Ordinal) : -1;
                if (keyEnd <= keyStart || !fields.TryAdd(key, text.ToString()))
                {
                    return null;
                }

                key = line[keyStart..keyEnd];
                text.Clear();
                i = keyEnd + KeyEnd.Length - 1;
            }
            else
            {
                text.Append(line[i]);
            }
        }

        return fields.TryAdd(key, text.ToString()) ? fields : null;
    }

    private static bool Unescape(string line, ref int i, StringBuilder text)
    {
        if (++i >= line.Length)
        {
            return false;
        }

        switch (line[i])
        {
            case '"' or '\\' or '/':
                text.Append(line[i]);
                return true;
            case 'n':
                text.Append('\n');
                return true;
            case 't':
                text.Append('\t');
                return true;
            case 'r':
                text.Append('\r');
                return true;
            case 'b':
                text.Append('\b');
                return true;
            case 'f':
                text.Append('\f');
                return true;
            case 'u' when i + 4 < line.Length
                && ushort.TryParse(line.AsSpan(i + 1, 4), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out var code):
                text.Append((char)code);
                i += 4;
                return true;
            default:
                return false;
        }
    }
}
