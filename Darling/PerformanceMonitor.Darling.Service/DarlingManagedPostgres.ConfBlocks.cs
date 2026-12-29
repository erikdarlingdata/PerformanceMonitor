/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using WindowsVacuumTick = PerformanceMonitor.Common.WindowsVacuumTick;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingManagedPostgres
{
    /* ===================== v9 session time zone ===================== */

    /// <summary>
    /// The v9 block: pin the cluster's session <c>timezone</c> to UTC (see <see cref="ConfMarkerV9"/>). Appended last, with no fingerprint line, so
    /// the v8 staleness check's invariant is untouched.
    /// </summary>
    public static string BuildTimeZoneConfAppend()
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV9).Append('\n');
        builder.Append("timezone = 'UTC'\n");
        return builder.ToString();
    }

    /* ===================== v10 message locale ===================== */

    /// <summary>
    /// The v10 block: pin <c>lc_messages</c> to <c>C</c> so the server and the severity label <see cref="StoreLogClassifier"/> anchors on are
    /// untranslated (see <see cref="ConfMarkerV10"/>). No fingerprint line, so the v8 staleness check is untouched.
    /// </summary>
    public static string BuildMessageLocaleConfAppend()
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV10).Append('\n');
        builder.Append("lc_messages = 'C'\n");
        return builder.ToString();
    }

    /* ===================== v11 job execution logging ===================== */

    /// <summary>
    /// The v11 block: turns <c>timescaledb.enable_job_execution_logging</c> on (see <see cref="ConfMarkerV11"/> for why it has its own
    /// marker). No fingerprint line, so the v8 staleness check is untouched.
    /// </summary>
    public static string BuildJobExecutionLoggingConfAppend()
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV11).Append('\n');
        builder.Append(StoreSelfMetrics.JobExecutionLoggingSetting).Append(" = on\n");
        return builder.ToString();
    }

    /* ===================== v13 statement statistics (#3899) ===================== */

    /// <summary>The library the v13 block adds to <c>shared_preload_libraries</c>.</summary>
    public const string StatementStatisticsLibrary = "pg_stat_statements";

    /// <summary>The library the v18 block adds to <c>shared_preload_libraries</c>, after
    /// <see cref="StatementStatisticsLibrary"/>. A contrib module with no <c>CREATE EXTENSION</c>: loading it
    /// is the whole install.</summary>
    public const string AutoExplainLibrary = "auto_explain";

    /// <summary>The library whose autoprewarm worker reads the buffered pages back after a restart (#13984). It needs no
    /// <c>CREATE EXTENSION</c>.</summary>
    internal const string PrewarmLibrary = "pg_prewarm";

    /// <summary>The library v1 preloads, and the base the v13 merge falls back to when the conf carries no
    /// active assignment. A managed conf always carries one by then, because v1 is appended first.</summary>
    internal const string TimescaleLibrary = "timescaledb";

    /// <summary>The list-valued setting the v13 block restates.</summary>
    internal const string PreloadSetting = "shared_preload_libraries";

    /// <summary>PostgreSQL's own cap on configuration-file nesting (<c>CONF_FILE_MAX_DEPTH</c>), so an include
    /// cycle ends where the server's own read of it would.</summary>
    internal const int MaxConfIncludeDepth = 10;

    /// <summary>
    /// The v13 block (#3899): <c>shared_preload_libraries</c> restated as the effective list plus <see cref="StatementStatisticsLibrary"/>, and
    /// <c>pg_stat_statements.track_utility = off</c> (see <see cref="ConfMarkerV13"/>). No fingerprint or stamp line, so neither every-start check reads it.
    /// </summary>
    public static string BuildStatementStatisticsConfAppend(string? effectivePreloadList)
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV13).Append('\n');
        builder.Append(PreloadSetting).Append(" = '")
            .Append(EscapeConfValue(MergePreloadLibraries(effectivePreloadList)))
            .Append("'\n");
        builder.Append(StatementStatisticsLibrary).Append(".track_utility = off\n");
        return builder.ToString();
    }

    /// <summary>
    /// The effective preload list plus <see cref="StatementStatisticsLibrary"/>, order and spelling kept, duplicates dropped, in conf-file form
    /// (<see cref="FormatPreloadList"/>). An absent or empty list merges from <see cref="TimescaleLibrary"/>: on a fresh cluster the only active
    /// assignment is v1's, and a merge that lost it would stop the store loading TimescaleDB.
    /// </summary>
    internal static string MergePreloadLibraries(string? effectivePreloadList) =>
        FormatPreloadList(MergePreloadLibraryNames(effectivePreloadList));

    /// <summary><see cref="MergePreloadLibraries(string?)"/> for an explicit set of required libraries: the
    /// v18 block asks for <see cref="StatementStatisticsLibrary"/> and <see cref="AutoExplainLibrary"/>.</summary>
    internal static string MergePreloadLibraries(string? effectivePreloadList, params string[] requiredLibraries) =>
        FormatPreloadList(MergePreloadLibraryNames(effectivePreloadList, requiredLibraries));

    /// <summary><see cref="MergePreloadLibraries"/>'s names, before they are written in either form: the
    /// effective list plus <see cref="StatementStatisticsLibrary"/>, the v13 merge.</summary>
    internal static List<string> MergePreloadLibraryNames(string? effectivePreloadList) =>
        MergePreloadLibraryNames(effectivePreloadList, StatementStatisticsLibrary);

    /// <summary>
    /// The one merge: the effective list plus each of <paramref name="requiredLibraries"/> not already in it (case-insensitive), appended in the
    /// order given. The list never shrinks, and order and spelling are kept.
    /// </summary>
    internal static List<string> MergePreloadLibraryNames(string? effectivePreloadList, params string[] requiredLibraries)
    {
        var libraries = ParsePreloadList(effectivePreloadList);
        if (libraries.Count == 0)
        {
            libraries.Add(TimescaleLibrary);
        }

        foreach (var required in requiredLibraries)
        {
            if (!libraries.Contains(required, StringComparer.OrdinalIgnoreCase))
            {
                libraries.Add(required);
            }
        }

        return libraries;
    }

    /// <summary>
    /// A <c>shared_preload_libraries</c> value as library names, read as PostgreSQL's <c>SplitDirectoriesString</c> does: comma-separated,
    /// unquoted names trimmed, a double-quoted name taken whole (<c>""</c> an escaped quote), no case folding. Blanks and case-insensitive
    /// duplicates are dropped. Commas inside quotes are not split, so the one-literal mistake
    /// (<c>'"timescaledb,pg_stat_statements"'</c>, one unloadable name) stays visible.
    /// </summary>
    internal static List<string> ParsePreloadList(string? preloadList)
    {
        var libraries = new List<string>();
        if (string.IsNullOrWhiteSpace(preloadList))
        {
            return libraries;
        }

        var i = 0;
        while (i < preloadList.Length)
        {
            while (i < preloadList.Length && char.IsWhiteSpace(preloadList[i]))
            {
                i++;
            }

            if (i >= preloadList.Length)
            {
                break;
            }

            string name;
            if (preloadList[i] == '"')
            {
                var quoted = new StringBuilder();
                i++;
                while (i < preloadList.Length)
                {
                    if (preloadList[i] == '"')
                    {
                        if (i + 1 < preloadList.Length && preloadList[i + 1] == '"')
                        {
                            quoted.Append('"');
                            i += 2;
                            continue;
                        }

                        i++;
                        break;
                    }

                    quoted.Append(preloadList[i]);
                    i++;
                }

                name = quoted.ToString();
                while (i < preloadList.Length && preloadList[i] != ',')
                {
                    i++;
                }
            }
            else
            {
                var start = i;
                while (i < preloadList.Length && preloadList[i] != ',')
                {
                    i++;
                }

                name = preloadList[start..i].Trim();
            }

            i++;
            if (name.Length > 0 && !libraries.Contains(name, StringComparer.OrdinalIgnoreCase))
            {
                libraries.Add(name);
            }
        }

        return libraries;
    }

    /// <summary>
    /// A value as the inside of a postgresql.conf single-quoted string: backslash and quote each escaped, the two characters the conf syntax treats
    /// specially (<c>DeescapeQuotedString</c> reads <c>\\</c> as one backslash). Otherwise <c>C:\libs\x</c> would come back as <c>C:libsx</c> (#3915).
    /// </summary>
    internal static string EscapeConfValue(string value) =>
        value.Replace("\\", "\\\\", StringComparison.Ordinal).Replace("'", "''", StringComparison.Ordinal);

    /// <summary>
    /// Whether PostgreSQL accepts <paramref name="preloadList"/> as a list, by <c>SplitDirectoriesString</c>'s rules: empty is valid, otherwise
    /// every element is a non-empty unquoted name or a closed double-quoted one. PostgreSQL loads nothing from a rejected list, TimescaleDB
    /// included (#3915).
    /// </summary>
    internal static bool IsValidPreloadList(string? preloadList)
    {
        if (string.IsNullOrWhiteSpace(preloadList))
        {
            return true;
        }

        var i = 0;
        while (i < preloadList.Length && char.IsWhiteSpace(preloadList[i]))
        {
            i++;
        }

        while (true)
        {
            if (i < preloadList.Length && preloadList[i] == '"')
            {
                i++;
                while (true)
                {
                    var close = preloadList.IndexOf('"', i);
                    if (close < 0)
                    {
                        return false;
                    }

                    if (close + 1 < preloadList.Length && preloadList[close + 1] == '"')
                    {
                        i = close + 2;
                        continue;
                    }

                    i = close + 1;
                    break;
                }
            }
            else
            {
                var start = i;
                var nameEnd = i;
                while (i < preloadList.Length && preloadList[i] != ',')
                {
                    if (!char.IsWhiteSpace(preloadList[i]))
                    {
                        nameEnd = i + 1;
                    }

                    i++;
                }

                if (nameEnd == start)
                {
                    return false;
                }
            }

            while (i < preloadList.Length && char.IsWhiteSpace(preloadList[i]))
            {
                i++;
            }

            if (i >= preloadList.Length)
            {
                return true;
            }

            if (preloadList[i] != ',')
            {
                return false;
            }

            i++;
            while (i < preloadList.Length && char.IsWhiteSpace(preloadList[i]))
            {
                i++;
            }
        }
    }

    /// <summary>Library names as a conf-file list value: comma-joined, a name double-quoted only when it has to
    /// be (a comma, a double quote, or edge whitespace in it), which <see cref="ParsePreloadList"/> reads back
    /// whole.</summary>
    internal static string FormatPreloadList(IEnumerable<string> libraries) =>
        string.Join(",", libraries.Select(library =>
            library.IndexOfAny([',', '"']) >= 0 || library.Trim().Length != library.Length
                ? "\"" + library.Replace("\"", "\"\"", StringComparison.Ordinal) + "\""
                : library));

    /// <summary>
    /// Library names as the right-hand side of <c>ALTER SYSTEM SET shared_preload_libraries = ...</c>: one single-quoted literal per library.
    /// The setting is <c>GUC_LIST_QUOTE</c>, so one literal holding the whole list is stored as one library name and the store will not
    /// start (#3904).
    /// </summary>
    internal static string FormatAlterSystemPreloadList(IEnumerable<string> libraries) =>
        string.Join(", ", libraries.Select(library => "'" + library.Replace("'", "''", StringComparison.Ordinal) + "'"));

    /// <summary>
    /// Every assignment line in postgresql.conf-format text, in order, as PostgreSQL reads it: 1-based line, name, value. Commented and blank
    /// lines are skipped, the <c>=</c> is optional, and a quoted value is de-escaped the server's way (<see cref="ParseConfValue"/>). Include
    /// directives come back as ordinary assignments (<see cref="ReadConfAssignments"/> follows them).
    /// </summary>
    internal static IEnumerable<(int Line, string Name, string Value)> ParseConfText(string? confText)
    {
        if (string.IsNullOrEmpty(confText))
        {
            yield break;
        }

        var lineNumber = 0;
        foreach (var raw in confText.Split('\n'))
        {
            lineNumber++;
            if (TryParseConfLine(raw, out var key, out var value))
            {
                yield return (lineNumber, key, value);
            }
        }
    }

    /// <summary>One active assignment of a setting: the file it is in (a full path), its 1-based line, and its
    /// value as PostgreSQL reads it.</summary>
    internal readonly record struct ConfAssignment(string File, int Line, string Value);

    /// <summary>
    /// Every active assignment of <paramref name="name"/> reachable from <paramref name="confPath"/>, in PostgreSQL's
    /// processing order: the last wins (before <c>postgresql.auto.conf</c>). Follows <c>include</c>,
    /// <c>include_if_exists</c> and <c>include_dir</c> (<c>*.conf</c> in name order) up to
    /// <see cref="MaxConfIncludeDepth"/>, and an unreadable file contributes nothing. Includes matter because the v13 block
    /// is appended after them and would silently replace a list set in one (#3904).
    /// </summary>
    internal static List<ConfAssignment> ReadConfAssignments(string confPath, string name)
    {
        var found = new List<ConfAssignment>();
        var filesRead = 0;
        CollectConfAssignments(Path.GetFullPath(confPath), name, found, depth: 0, ref filesRead);
        return found;
    }

    /// <summary>The most files one read of the conf chain opens. PostgreSQL refuses an include cycle once it
    /// nests past <see cref="MaxConfIncludeDepth"/>, but a cycle that fans out (a directory including itself
    /// twice) would be re-read exponentially before that depth; this runs on the start path, so it stops at a
    /// budget no real configuration comes near (#3915's review).</summary>
    internal const int MaxConfFilesRead = 64;

    private static void CollectConfAssignments(string path, string name, List<ConfAssignment> found, int depth, ref int filesRead)
    {
        if (depth > MaxConfIncludeDepth || filesRead >= MaxConfFilesRead)
        {
            return;
        }

        filesRead++;
        string text;
        try
        {
            text = File.ReadAllText(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return;
        }

        var directory = Path.GetDirectoryName(path) ?? string.Empty;
        foreach (var (lineNumber, key, value) in ParseConfText(text))
        {
            if (key.Equals("include", StringComparison.OrdinalIgnoreCase)
                || key.Equals("include_if_exists", StringComparison.OrdinalIgnoreCase))
            {
                if (TryResolveConfPath(directory, value, out var included))
                {
                    CollectConfAssignments(included, name, found, depth + 1, ref filesRead);
                }
            }
            else if (key.Equals("include_dir", StringComparison.OrdinalIgnoreCase))
            {
                if (!TryResolveConfPath(directory, value, out var includeDirectory))
                {
                    continue;
                }

                string[] files;
                try
                {
                    files = Directory.Exists(includeDirectory) ? Directory.GetFiles(includeDirectory) : [];
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    files = [];
                }

                foreach (var file in files
                    .Where(f => Path.GetFileName(f) is { } n && n.EndsWith(".conf", StringComparison.Ordinal) && !n.StartsWith('.'))
                    .OrderBy(f => Path.GetFileName(f), StringComparer.Ordinal))
                {
                    CollectConfAssignments(file, name, found, depth + 1, ref filesRead);
                }
            }
            else if (key.Equals(name, StringComparison.OrdinalIgnoreCase))
            {
                found.Add(new ConfAssignment(path, lineNumber, value));
            }
        }
    }

    /// <summary>An include directive's path, resolved against the including file's directory the way the
    /// server resolves it; false for an empty value, one that is not a path this platform can resolve, or a UNC
    /// path (the service would reach out to a network share as its own identity on the start path), each of
    /// which contributes nothing rather than throwing or leaving the machine.</summary>
    private static bool TryResolveConfPath(string directory, string value, out string fullPath)
    {
        fullPath = string.Empty;
        if (value.Length == 0)
        {
            return false;
        }

        try
        {
            fullPath = Path.GetFullPath(Path.Combine(directory, value));
            return !fullPath.StartsWith(@"\\", StringComparison.Ordinal);
        }
        catch (Exception ex) when (ex is ArgumentException or NotSupportedException or PathTooLongException)
        {
            return false;
        }
    }

    /// <summary>One postgresql.conf line as <c>name [=] value</c>, or false for a blank, a comment, or a line
    /// that is not an assignment. The name is PostgreSQL's identifier shape, dots included for a module's own
    /// settings.</summary>
    private static bool TryParseConfLine(string raw, out string key, out string value)
    {
        key = string.Empty;
        value = string.Empty;

        var line = raw.Trim();
        if (line.Length == 0 || line[0] == '#')
        {
            return false;
        }

        var end = 0;
        while (end < line.Length && (char.IsLetterOrDigit(line[end]) || line[end] is '_' or '.' || line[end] >= '\u0080'))
        {
            end++;
        }

        if (end == 0 || (end < line.Length && line[end] != '=' && !char.IsWhiteSpace(line[end])))
        {
            return false;
        }

        key = line[..end];
        var rest = line[end..].TrimStart();
        if (rest.StartsWith('='))
        {
            rest = rest[1..].TrimStart();
        }

        value = ParseConfValue(rest);
        return true;
    }

    /// <summary>
    /// One value as the conf lexer and <c>DeescapeQuotedString</c> read it: an unquoted value ends at whitespace or a comment, a quoted one at
    /// its closing quote, with <c>''</c> a quote and a backslash escaping the next character. A value ending in a backslash (an include
    /// directory) must not read <c>\\'</c> as an escaped quote (#3915).
    /// </summary>
    private static string ParseConfValue(string text)
    {
        if (!text.StartsWith('\''))
        {
            var end = 0;
            while (end < text.Length && !char.IsWhiteSpace(text[end]) && text[end] != '#')
            {
                end++;
            }

            return text[..end];
        }

        var builder = new StringBuilder();
        for (var i = 1; i < text.Length; i++)
        {
            var c = text[i];
            if (c == '\\' && i + 1 < text.Length)
            {
                var escaped = text[++i];
                switch (escaped)
                {
                    case 'b':
                        builder.Append('\b');
                        break;
                    case 'f':
                        builder.Append('\f');
                        break;
                    case 'n':
                        builder.Append('\n');
                        break;
                    case 'r':
                        builder.Append('\r');
                        break;
                    case 't':
                        builder.Append('\t');
                        break;
                    case >= '0' and <= '7':
                        var octal = escaped - '0';
                        for (var digits = 1; digits < 3 && i + 1 < text.Length && text[i + 1] is >= '0' and <= '7'; digits++)
                        {
                            octal = (octal * 8) + (text[++i] - '0');
                        }

                        builder.Append((char)(octal & 0xFF));
                        break;
                    default:
                        builder.Append(escaped);
                        break;
                }
            }
            else if (c == '\'')
            {
                if (i + 1 < text.Length && text[i + 1] == '\'')
                {
                    builder.Append('\'');
                    i++;
                }
                else
                {
                    break;
                }
            }
            else
            {
                builder.Append(c);
            }
        }

        return builder.ToString();
    }

    /// <summary>
    /// The v13 every-start check (#3899): which <c>shared_preload_libraries</c> assignment is in force across postgresql.conf,
    /// its includes and <c>postgresql.auto.conf</c> (an <c>ALTER SYSTEM</c> override wins), and whether it loads what it
    /// should. Edits neither file and never throws. Each outcome is logged with its fix:
    /// <list type="bullet">
    /// <item><description>A list PostgreSQL rejects (<see cref="IsValidPreloadList"/>) loads nothing, TimescaleDB included.
    /// An Error.</description></item>
    /// <item><description>A library name holding a comma (the one-literal <c>ALTER SYSTEM</c> mistake) stops the store
    /// starting. An Error, with a remedy that works on a down store.</description></item>
    /// <item><description>The list lacks <see cref="StatementStatisticsLibrary"/> or <see cref="AutoExplainLibrary"/>
    /// (#5097).</description></item>
    /// <item><description>A library from an earlier assignment is missing from the one in force, which replaces the whole
    /// list (#3904).</description></item>
    /// </list>
    /// </summary>
    internal void LogStatementStatisticsPreloadCoverage(string dataDirectory)
    {
        var autoConfPath = Path.GetFullPath(Path.Combine(dataDirectory, "postgresql.auto.conf"));
        var chain = ReadConfAssignments(Path.Combine(dataDirectory, "postgresql.conf"), PreloadSetting);
        chain.AddRange(ReadConfAssignments(autoConfPath, PreloadSetting));
        if (chain.Count == 0)
        {
            return;
        }

        var inForce = chain[^1];
        var inForceLibraries = ParsePreloadList(inForce.Value);
        var inAutoConf = string.Equals(inForce.File, autoConfPath, StringComparison.OrdinalIgnoreCase);

        if (!IsValidPreloadList(inForce.Value))
        {
            var repaired = MergePreloadLibraryNames(inForce.Value);
            _logger.LogError(
                "{File} line {Line} sets shared_preload_libraries = '{Value}', which is not a list PostgreSQL accepts (an empty element, an unclosed double quote, or text after a closing one): the server logs 'invalid list syntax' and loads NO library from it, TimescaleDB included. {Fix}",
                inForce.File, inForce.Line, inForce.Value,
                inAutoConf
                    ? $"Run ALTER SYSTEM SET shared_preload_libraries = {FormatAlterSystemPreloadList(repaired)} (one quoted literal per library) and restart the store."
                    : $"Edit that line to shared_preload_libraries = '{EscapeConfValue(FormatPreloadList(repaired))}' and restart the store.");
            return;
        }

        if (inForceLibraries.Any(library => library.Contains(',', StringComparison.Ordinal)))
        {
            var split = MergePreloadLibraryNames(string.Join(",", inForceLibraries));
            _logger.LogError(
                "{File} line {Line} sets shared_preload_libraries = '{Value}', which names ONE library holding commas: that is what ALTER SYSTEM stores when a whole list is passed as a single quoted literal. PostgreSQL cannot load it, so the store will not start (FATAL: could not access file). {Fix}",
                inForce.File, inForce.Line, inForce.Value,
                inAutoConf
                    ? $"The store cannot start to run ALTER SYSTEM, so delete that line from postgresql.auto.conf by hand and start the store; then, to keep the list, run ALTER SYSTEM SET shared_preload_libraries = {FormatAlterSystemPreloadList(split)} (one quoted literal per library) and restart it again."
                    : $"Edit that line to shared_preload_libraries = '{EscapeConfValue(FormatPreloadList(split))}' and start the store.");
            return;
        }

        var lacksStatementStatistics = !inForceLibraries.Contains(StatementStatisticsLibrary, StringComparer.OrdinalIgnoreCase);
        if (lacksStatementStatistics)
        {
            var suggested = MergePreloadLibraryNames(inForce.Value);
            if (inAutoConf)
            {
                _logger.LogWarning(
                    "postgresql.auto.conf sets shared_preload_libraries = '{Value}' (an ALTER SYSTEM override) without {Library}. PostgreSQL reads postgresql.auto.conf AFTER postgresql.conf, so the v13 block's preload is inert and the store records no statement statistics until the override includes it: ALTER SYSTEM SET shared_preload_libraries = {Suggested}, then restart the store. One quoted literal per library: a single literal holding the whole list is stored as one library name, and the store would not start. This service does not edit postgresql.auto.conf.",
                    inForce.Value, StatementStatisticsLibrary, FormatAlterSystemPreloadList(suggested));
            }
            else
            {
                _logger.LogWarning(
                    "{File} line {Line} sets shared_preload_libraries = '{Value}' without {Library}, and it is the assignment in force: it is read after the v13 block, and a later assignment replaces the whole list, so the store records no statement statistics until it names the library. Change that line to shared_preload_libraries = '{Suggested}' and restart the store.",
                    inForce.File, inForce.Line, inForce.Value, StatementStatisticsLibrary,
                    EscapeConfValue(FormatPreloadList(suggested)));
            }
        }

        /* v18: the same shape for the second required library. The pg_stat_statements message above is
           unchanged and comes first; a list lacking both gets both, each naming its own library. */
        foreach (var required in new[] { AutoExplainLibrary })
        {
            if (inForceLibraries.Contains(required, StringComparer.OrdinalIgnoreCase))
            {
                continue;
            }

            var suggested = MergePreloadLibraryNames(inForce.Value, StatementStatisticsLibrary, AutoExplainLibrary);
            if (inAutoConf)
            {
                _logger.LogWarning(
                    "postgresql.auto.conf sets shared_preload_libraries = '{Value}' (an ALTER SYSTEM override) without {Library}. PostgreSQL reads postgresql.auto.conf AFTER postgresql.conf, so the v18 block's preload is inert and a slow store statement leaves no plan in the store's log until the override includes it: ALTER SYSTEM SET shared_preload_libraries = {Suggested}, then restart the store. One quoted literal per library: a single literal holding the whole list is stored as one library name, and the store would not start. This service does not edit postgresql.auto.conf.",
                    inForce.Value, required, FormatAlterSystemPreloadList(suggested));
            }
            else
            {
                _logger.LogWarning(
                    "{File} line {Line} sets shared_preload_libraries = '{Value}' without {Library}, and it is the assignment in force: it is read after the v18 block, and a later assignment replaces the whole list, so a slow store statement leaves no plan in the store's log until it names the library. Change that line to shared_preload_libraries = '{Suggested}' and restart the store.",
                    inForce.File, inForce.Line, inForce.Value, required,
                    EscapeConfValue(FormatPreloadList(suggested)));
            }
        }

        if (lacksStatementStatistics)
        {
            return;
        }

        var overridden = new List<(string Library, ConfAssignment Where)>();
        foreach (var earlier in chain.Take(chain.Count - 1))
        {
            foreach (var library in ParsePreloadList(earlier.Value))
            {
                if (!inForceLibraries.Contains(library, StringComparer.OrdinalIgnoreCase)
                    && !overridden.Any(o => o.Library.Equals(library, StringComparison.OrdinalIgnoreCase)))
                {
                    overridden.Add((library, earlier));
                }
            }
        }

        foreach (var (library, where) in overridden)
        {
            _logger.LogWarning(
                "{Library} is named by the shared_preload_libraries assignment at {File} line {Line}, but the assignment in force is {InForceFile} line {InForceLine} ('{InForceValue}'), which replaces the whole list, so it is not loaded. Add it to that line if it should load, or remove it from the earlier one if it should not.",
                library, where.File, where.Line, inForce.File, inForce.Line, inForce.Value);
        }
    }

    /* ===================== v15 WAL compression (#4246) ===================== */

    /// <summary>
    /// The v15 block: <c>wal_compression = lz4</c> only (see <see cref="ConfMarkerV15"/>). No fingerprint or stamp line, so the v8 and v12 checks
    /// are untouched.
    /// </summary>
    public static string BuildWalVolumeConfAppend()
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV15).Append('\n');
        builder.Append("wal_compression = lz4\n");
        return builder.ToString();
    }

    /* ===================== v16 checkpoint interval (#4246) ===================== */

    /// <summary>
    /// The v16 block: <c>checkpoint_timeout = 15min</c> only (see <see cref="ConfMarkerV16"/>). No fingerprint or stamp line, so the v8 and v12
    /// checks are untouched.
    /// </summary>
    public static string BuildCheckpointIntervalConfAppend()
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV16).Append('\n');
        builder.Append("checkpoint_timeout = 15min\n");
        return builder.ToString();
    }

    /* ===================== v17 log line prefix ===================== */

    /// <summary>
    /// The v17 block: <c>log_line_prefix = '%m [%p] %a '</c> only (see <see cref="ConfMarkerV17"/>). No fingerprint or stamp line, so the v8 and v12
    /// checks are untouched.
    /// </summary>
    public static string BuildLogLinePrefixConfAppend()
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV17).Append('\n');
        builder.Append("log_line_prefix = '%m [%p] %a '\n");
        return builder.ToString();
    }

    /* ===================== planner page cost ===================== */

    /// <summary>The setting <see cref="BuildPlannerPageCostConfAppend"/> writes.</summary>
    internal const string RandomPageCostSetting = "random_page_cost";

    /// <summary>The value <see cref="BuildPlannerPageCostConfAppend"/> writes: <c>1.1</c>.</summary>
    internal const string RandomPageCostValue = "1.1";

    /// <summary>
    /// The planner page-cost block: <c>random_page_cost = 1.1</c>. <see cref="ManagedConfFile.RenderBody"/> renders it with
    /// no marker, and it reaches a legacy-conf store when that conf migrates (<see cref="ManagedConfFile.ManagedOnlyKeys"/>),
    /// reloaded once verified (#7446). An operator's own <c>random_page_cost</c> above the include makes the render leave the
    /// key out (<see cref="ManagedConfFile.FindOperatorLinesAboveInclude"/>).
    /// <para>At the default of 4 on SSD the planner priced BRIN lossy heap pages as random reads and chose a sequential scan.
    /// Not 1.0, as a value below <c>seq_page_cost</c> is not sensible. 1.1 is measured, not documented. <c>user</c>-context,
    /// so a reload applies it. <c>ALTER SYSTEM</c> wins over this file.</para>
    /// </summary>
    public static string BuildPlannerPageCostConfAppend()
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(RandomPageCostSetting).Append(" = ").Append(RandomPageCostValue).Append('\n');
        return builder.ToString();
    }

    /* ===================== lock-wait logging (#9267) ===================== */

    /// <summary>PostgreSQL's setting for logging a session that waits on a lock longer than <c>deadlock_timeout</c>.</summary>
    internal const string LogLockWaitsSetting = "log_lock_waits";

    /// <summary>The value <see cref="BuildLogLockWaitsConfAppend"/> writes: <c>on</c>.</summary>
    internal const string LogLockWaitsValue = "on";

    /// <summary>
    /// The lock-wait logging block (#9267): <c>log_lock_waits = on</c> only, rendered into <c>darling-managed.conf</c> with no marker
    /// (<see cref="ManagedConfFile.ManagedOnlyKeys"/>, <see cref="ManagedConfFile.FindOperatorLinesAboveInclude"/>). With the default off, a
    /// store write that runs for seconds cannot be told from an I/O wait. <c>superuser</c>-context, so a reload applies it.
    /// <c>ALTER SYSTEM</c> in <c>postgresql.auto.conf</c> wins.
    /// </summary>
    public static string BuildLogLockWaitsConfAppend()
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(LogLockWaitsSetting).Append(" = ").Append(LogLockWaitsValue).Append('\n');
        return builder.ToString();
    }

    /* ===================== warm buffers after a restart (#13984) ===================== */

    /// <summary>
    /// The preload list with <see cref="PrewarmLibrary"/> last (#13984), rendered into <c>darling-managed.conf</c> with no marker. When the
    /// runtime does not hold the library, the list is written without it: PostgreSQL does not start with a library it cannot load.
    /// </summary>
    internal static string BuildStorePrewarmConfAppend(string? effectivePreloadList, bool libraryPresent)
    {
        var libraries = MergePreloadLibraryNames(effectivePreloadList, StatementStatisticsLibrary, AutoExplainLibrary);
        if (!libraryPresent)
        {
            libraries.RemoveAll(IsRuntimePrewarmLibrary);
        }
        else if (!libraries.Exists(library => IsRuntimePrewarmLibrary(Path.GetFileName(library))))
        {
            libraries.Add(PrewarmLibrary);
        }

        return $"\n{PreloadSetting} = '{EscapeConfValue(FormatPreloadList(libraries))}'\n";
    }

    /// <summary>
    /// Whether a preload entry loads <see cref="PrewarmLibrary"/> from the runtime's own <c>lib</c>. PostgreSQL reads <c>pg_prewarm</c>,
    /// <c>pg_prewarm.dll</c> and <c>$libdir/pg_prewarm</c> (or a backslash on Windows) as the same file. An entry with another folder is an operator's own file.
    /// </summary>
    internal static bool IsRuntimePrewarmLibrary(string library)
    {
        const string libdir = "$libdir";
        var name = library.StartsWith(libdir + "/", StringComparison.Ordinal) || library.StartsWith(libdir + "\\", StringComparison.Ordinal)
            ? library[(libdir.Length + 1)..]
            : library;
        return name.Equals(PrewarmLibrary, StringComparison.OrdinalIgnoreCase)
            || name.Equals(PrewarmLibrary + ".dll", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>Where the runtime that owns <paramref name="binDirectory"/> keeps <see cref="PrewarmLibrary"/>.</summary>
    internal static string PrewarmLibraryPath(string binDirectory) =>
        Path.Combine(Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(binDirectory)) ?? binDirectory, "lib", PrewarmLibrary + ".dll");

    /* ===================== autovacuum throttle on Windows (#11520) ===================== */

    /// <summary>
    /// The autovacuum throttle block (#11520), written only for a Windows store
    /// (<see cref="ManagedConfFile.RenderInputs.IsWindowsHost"/>), with no marker. A vacuum cost delay below one Windows
    /// timer tick sleeps about a whole tick, throttling far harder than nominal. These values match the nominal rate a Linux
    /// store gets (<see cref="WindowsVacuumTick.CostLimitValue"/> says why the limit is not higher).
    /// <para><c>sighup</c>-context, so a reload applies it. <c>ALTER SYSTEM</c> wins. <c>TimescaleSupport</c>'s maintenance
    /// <c>VACUUM</c> sessions copy autovacuum's delay and limit, so they follow.</para>
    /// </summary>
    public static string BuildWindowsVacuumTickConfAppend()
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(WindowsVacuumTick.CostDelaySetting).Append(" = ").Append(WindowsVacuumTick.CostDelayValue).Append('\n');
        builder.Append(WindowsVacuumTick.CostLimitSetting).Append(" = ").Append(WindowsVacuumTick.CostLimitValue).Append('\n');
        return builder.ToString();
    }

    /* ===================== TimescaleDB telemetry (#7446) ===================== */

    /// <summary>TimescaleDB's usage-report setting. <c>basic</c> (the extension's default) sends a report to
    /// Timescale's server about once a day and checks for a newer version; <c>off</c> sends nothing.</summary>
    internal const string TelemetryLevelSetting = "timescaledb.telemetry_level";

    /// <summary>The value <see cref="BuildTelemetryLevelConfAppend"/> writes: <c>off</c>.</summary>
    internal const string TelemetryLevelValue = "off";

    /// <summary>
    /// The telemetry block (#7446): <c>timescaledb.telemetry_level = off</c> only, rendered into <c>darling-managed.conf</c> with no marker
    /// (<see cref="ManagedConfFile.ManagedOnlyKeys"/>). The bundled TimescaleDB defaults the level to <c>basic</c>, so an unmodified store
    /// phones home daily. <c>user</c>-context, so a reload applies it. <c>ALTER SYSTEM</c> in <c>postgresql.auto.conf</c> wins.
    /// </summary>
    public static string BuildTelemetryLevelConfAppend()
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(TelemetryLevelSetting).Append(" = ").Append(TelemetryLevelValue).Append('\n');
        return builder.ToString();
    }

    /// <summary>
    /// <c>pg_reload_conf()</c>, then waits up to five seconds for <c>pg_conf_load_time()</c> to move, because the reload signal is handled
    /// asynchronously. A failure is logged and never fails the start.
    /// </summary>
    internal async Task ReloadConfAndWaitAsync(string connectionString, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = PostgresTlsChainPolicy.CreateConnection(DarlingStoreConnection.PinSessionTimeZoneUtc(connectionString));
            await connection.OpenAsync(cancellationToken);
            await using var before = new NpgsqlCommand("SELECT pg_catalog.pg_conf_load_time()", connection)
            {
                CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds,
            };
            var loadedBefore = (DateTime)(await before.ExecuteScalarAsync(cancellationToken))!;

            await using var reload = new NpgsqlCommand("SELECT pg_catalog.pg_reload_conf()", connection)
            {
                CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds,
            };
            await reload.ExecuteScalarAsync(cancellationToken);

            for (var attempt = 0; attempt < 50; attempt++)
            {
                await Task.Delay(100, cancellationToken);
                var loadedNow = (DateTime)(await before.ExecuteScalarAsync(cancellationToken))!;
                if (loadedNow != loadedBefore)
                {
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Could not reload the store's settings after writing {File}; they take effect at the next start", ManagedConfFile.FileName);
        }
    }

    /// <summary>
    /// Sets the extension's <c>policy_telemetry</c> job to run only while the level is not <c>off</c> (#7446): with the level off the job
    /// still runs, returns false, and TimescaleDB records every run as Failed with no error text. The job is found by <c>proc_name</c>, so
    /// no row is a no-op, and only a row whose <c>scheduled</c> differs is altered. Reads the level in force, so it follows whichever
    /// file won. The worker reruns the pass after it creates the extension.
    /// </summary>
    internal const string TelemetryJobReconcileSql = @"
SELECT count(*)::int
FROM (

    SELECT alter_job(j.job_id, scheduled => (COALESCE(current_setting('timescaledb.telemetry_level', true), 'basic') <> 'off'))

    FROM timescaledb_information.jobs AS j

    WHERE j.proc_name = 'policy_telemetry'
      AND j.scheduled IS DISTINCT FROM (COALESCE(current_setting('timescaledb.telemetry_level', true), 'basic') <> 'off')
) AS altered";

    /// <summary>
    /// Runs <see cref="TelemetryJobReconcileSql"/> against the store database. A failure is logged and never
    /// fails the start. Returns the number of jobs changed, or -1 when the step did not run.
    /// </summary>
    internal async Task<int> ReconcileTelemetryJobAsync(string connectionString, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = PostgresTlsChainPolicy.CreateConnection(DarlingStoreConnection.PinSessionTimeZoneUtc(connectionString));
            await connection.OpenAsync(cancellationToken);

            await using (var probe = new NpgsqlCommand("SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb')", connection)
            {
                CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds,
            })
            {
                if (!(bool)(await probe.ExecuteScalarAsync(cancellationToken) ?? false))
                {
                    return 0;
                }
            }

            await using var command = new NpgsqlCommand(TelemetryJobReconcileSql, connection)
            {
                CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds,
            };
            var changed = (int)(await command.ExecuteScalarAsync(cancellationToken) ?? 0);
            if (changed > 0)
            {
                _logger.LogInformation(
                    "Set the TimescaleDB telemetry job to follow {Setting} ({Changed} job changed)", TelemetryLevelSetting, changed);
            }

            return changed;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Could not set the TimescaleDB telemetry job to follow {Setting}; the store start continues", TelemetryLevelSetting);
            return -1;
        }
    }
}
