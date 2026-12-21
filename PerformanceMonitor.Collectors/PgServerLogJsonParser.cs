/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Parses <c>jsonlog</c>-format PostgreSQL server log text (PostgreSQL 15+) into <see cref="PgLogEntry"/>
/// records (#4053).
/// <para>jsonlog writes one JSON object per line and JSON escaping turns any newline in a field into <c>\n</c>,
/// so every raw newline is a record boundary. No boundary walk is needed, unlike
/// <see cref="PgServerLogCsvParser"/>.</para>
/// <para>PostgreSQL omits a key when it has nothing to report (a pre-authentication line has no <c>user</c> or
/// <c>dbname</c>), so an absent key and an empty value both map to a null <see cref="PgLogEntry"/> field.</para>
/// <para>A tail read that starts mid-object is invalid JSON, so <see cref="JsonDocument.Parse(string, JsonDocumentOptions)"/>
/// throws and the line is discarded. A trailing partial line (no final newline) is never emitted or counted.</para>
/// </summary>
public static class PgServerLogJsonParser
{
    private static readonly Regex s_sessionId = new(
        @"^[0-9a-fA-F]+\.[0-9a-fA-F]+$",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// Every complete, well-formed record in <paramref name="body"/>, in log order.
    /// </summary>
    /// <param name="body">A slab of jsonlog text from the tail of a <c>.json</c> log file. It may start or end
    /// mid-record.</param>
    /// <param name="recordsDiscarded">Lines that failed to parse as one JSON object with a usable shape:
    /// malformed JSON (including a cut head), a bad <c>timestamp</c> or <c>pid</c>, or a <c>session_id</c> not shaped
    /// <c>hex.hex</c>. The trailing partial line is not counted. A non-empty body with no newline counts as one.</param>
    public static List<PgLogEntry> Parse(string body, out int recordsDiscarded)
    {
        var entries = new List<PgLogEntry>();
        recordsDiscarded = 0;

        if (string.IsNullOrEmpty(body))
        {
            return entries;
        }

        var lines = body.Split('\n');

        /* #4053 a2 review S2: a body with no newline at all is one record longer than the whole tail (a long
           logged statement can make one). Nothing in it can be emitted, but a silently empty cycle hides
           that, so it counts as one discard. A body that merely ENDS mid-record still drops its partial
           last line uncounted, as below. */
        if (lines.Length == 1)
        {
            recordsDiscarded = 1;
            return entries;
        }

        /* body.Split('\n') on "a\nb\n" yields ["a","b",""] — the trailing empty element after the final
           newline is not a line at all, and dropping the last element also drops it correctly. On "a\nb"
           (no trailing newline) the last element IS a genuine partial, and dropping the last element
           excludes it too. Either way the last element of the split is never a complete line to parse. */
        var lineCount = lines.Length - 1;

        for (var i = 0; i < lineCount; i++)
        {
            var line = lines[i];

            if (line.EndsWith('\r'))
            {
                line = line[..^1];
            }

            if (line.Length == 0)
            {
                continue;
            }

            if (TryParseRecord(line, out var entry))
            {
                entries.Add(entry);
            }
            else
            {
                recordsDiscarded++;
            }
        }

        return entries;
    }

    /// <summary>
    /// Parses one raw JSON line into a <see cref="PgLogEntry"/> when <c>timestamp</c> parses, <c>pid</c> is numeric
    /// and a present <c>session_id</c> is shaped <c>hex.hex</c>.
    /// </summary>
    private static bool TryParseRecord(string line, out PgLogEntry entry)
    {
        entry = default;

        JsonDocument doc;

        try
        {
            doc = JsonDocument.Parse(line);
        }
        catch (JsonException)
        {
            return false;
        }

        using (doc)
        {
            var root = doc.RootElement;

            if (root.ValueKind != JsonValueKind.Object)
            {
                return false;
            }

            if (!TryGetString(root, "timestamp", out var timestampText) ||
                !PgLogEntry.TryParseStampAndZone(timestampText!, out var occurredAtUtc, out var zoneText))
            {
                return false;
            }

            if (!root.TryGetProperty("pid", out var pidElement) ||
                pidElement.ValueKind != JsonValueKind.Number ||
                !pidElement.TryGetInt32(out var pid))
            {
                return false;
            }

            if (TryGetString(root, "session_id", out var sessionId) &&
                !s_sessionId.IsMatch(sessionId!))
            {
                return false;
            }

            TryGetString(root, "error_severity", out var severity);
            TryGetString(root, "message", out var message);
            TryGetString(root, "detail", out var detail);
            TryGetString(root, "hint", out var hint);
            TryGetString(root, "statement", out var statement);
            TryGetString(root, "context", out var context);
            TryGetString(root, "user", out var userName);
            TryGetString(root, "dbname", out var databaseName);
            TryGetString(root, "state_code", out var sqlState);
            /* jsonlog's own twin of csvlog's location column (#4058 item 2): the reporting function's
               own name, present only under log_error_verbosity = verbose. PostgreSQL omits the key
               entirely rather than writing it empty, exactly as it does for user/dbname on a
               pre-authentication line, so TryGetString's absent-key handling already reads it right. */
            TryGetString(root, "func_name", out var location);

            entry = new PgLogEntry(
                TimestampText: timestampText!,
                ZoneText: zoneText,
                OccurredAtUtc: occurredAtUtc,
                Pid: pid,
                PrefixRest: string.Empty,
                Severity: severity ?? string.Empty,
                Message: message ?? string.Empty,
                Detail: detail,
                Hint: hint,
                Statement: statement,
                Context: context,
                UserName: userName,
                DatabaseName: databaseName,
                SqlState: sqlState,
                RawText: line,
                DetailComplete: true,
                Location: location);

            return true;
        }
    }

    /// <summary>
    /// Reads a string property. An absent key, an empty string and a JSON <c>null</c> all come back as null.
    /// </summary>
    private static bool TryGetString(JsonElement root, string propertyName, out string? value)
    {
        if (!root.TryGetProperty(propertyName, out var element) ||
            element.ValueKind != JsonValueKind.String)
        {
            value = null;
            return false;
        }

        value = element.GetString();
        return !string.IsNullOrEmpty(value);
    }
}
