/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Security.AccessControl;
using System.Text;
using System.Threading;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// File-based application logger writing to logs/ with daily rotation and buffered writes. Files older than
/// <see cref="RetentionDays"/> are swept at <see cref="Initialize"/>.
///
/// <para><see cref="IsEnabled"/> is the app's one level gate, and <see cref="AppLoggerAdapter{T}"/> defers to it, so a component
/// logging through <c>ILogger&lt;T&gt;</c> and one calling the static methods get the same answer. Lite has no logger factory
/// (every <c>ILogger&lt;T&gt;</c> is a directly-constructed <see cref="AppLoggerAdapter{T}"/>), so there is no
/// <c>LoggerFilterOptions</c> to filter on (#3104).</para>
/// </summary>
public static class AppLogger
{
    /// <summary>
    /// The level a line must reach to be written, absent a configured one. <see cref="LogLevel.Information"/> is a default .NET
    /// logging factory's level and Darling's gate (#3102), so both SKUs answer "does this line appear on a default install" alike.
    /// </summary>
    internal const LogLevel DefaultMinimumLevel = LogLevel.Information;

    /// <summary>
    /// The level in force, read on every call so it can be raised at startup from settings.json and lowered again without a restart.
    ///
    /// <para>Runtime, not conditional compilation: the shipped artifact is Release, so a <c>#if DEBUG</c> around a write is a gate no
    /// operator can reach and lowering the level onto it would be a deletion. It would also split the tests from the artifact.</para>
    /// </summary>
    private static volatile LogLevel s_minimumLevel = DefaultMinimumLevel;

    /// <summary>
    /// How long a rotated <c>lite_yyyyMMdd.log</c> is kept (#1652). Seven days matches <see cref="Helpers.QueryLogger"/> and
    /// <see cref="Helpers.MethodProfiler"/>, and covers reproducing a bug and sending the logs.
    /// </summary>
    internal const int RetentionDays = 7;

    /// <summary>
    /// #12590: the most lines kept for a retry while the log file cannot be written. The oldest go first, and the next
    /// write that succeeds says how many went.
    /// </summary>
    internal const int MaxHeldLines = 10_000;

    /// <summary>#12590: the tries of a flush that has no next flush, and the wait between them (75 ms of waiting at most).</summary>
    private const int ExitFlushAttempts = 4;
    private static readonly TimeSpan ExitFlushRetryDelay = TimeSpan.FromMilliseconds(25);

    private static readonly ConcurrentQueue<string> s_buffer = new();
    private static readonly Timer s_flushTimer;
    private static string s_logDirectory = "";
    private static bool s_initialized;
    private static readonly object s_flushLock = new();

    /* #12590: the lines of a failed write, older than anything in s_buffer, and how many were dropped from their front.
       Both are written under s_flushLock. */
    private static volatile List<string>? s_held;
    private static int s_droppedLines;

    static AppLogger()
    {
        s_flushTimer = new Timer(_ => Flush(), null, Timeout.Infinite, Timeout.Infinite);
    }

    /// <summary>The level currently in force. A line below it is not written.</summary>
    public static LogLevel MinimumLevel => s_minimumLevel;

    /// <summary>
    /// Raises or lowers the level. Called from startup once settings.json has been read, and safe to call
    /// at any time — the next call to <see cref="IsEnabled"/> sees it.
    /// </summary>
    public static void SetMinimumLevel(LogLevel level) => s_minimumLevel = level;

    /// <summary>
    /// Whether a line at <paramref name="level"/> would be written. The gate for the static methods and <see cref="AppLoggerAdapter{T}"/>.
    ///
    /// <para><see cref="LogLevel.None"/> is never enabled. It is the "log nothing" sentinel, and comparing it as a severity
    /// would make it the one level nothing can suppress.</para>
    /// </summary>
    public static bool IsEnabled(LogLevel level) =>
        level != LogLevel.None && level >= s_minimumLevel;

    /// <summary>
    /// A settings.json token as a level. False, with <paramref name="level"/> left at <see cref="DefaultMinimumLevel"/>,
    /// for anything that is not one of the seven NAMES, so a caller that ignores the result still gets a usable level.
    ///
    /// <para>Names only. <c>Enum.TryParse</c> accepts a NUMBER: an undefined one (<c>"999"</c>) becomes a minimum no real level
    /// reaches, which drops every line including <see cref="LogLevel.Error"/>, and a defined one (<c>"3"</c>) is undocumented vocabulary.
    /// The letter check reports both. <c>Enum.IsDefined</c> then holds the invariant whatever the spelling.</para>
    /// </summary>
    public static bool TryParseMinimumLevel(string? token, out LogLevel level)
    {
        level = DefaultMinimumLevel;

        if (string.IsNullOrWhiteSpace(token))
        {
            return false;
        }

        foreach (var c in token)
        {
            if (!char.IsAsciiLetter(c))
            {
                return false;
            }
        }

        if (!Enum.TryParse(token, ignoreCase: true, out LogLevel parsed) || !Enum.IsDefined(parsed))
        {
            return false;
        }

        level = parsed;
        return true;
    }

    public static void Initialize(string logDirectory)
    {
        s_logDirectory = logDirectory;
        if (!Directory.Exists(s_logDirectory))
        {
            Directory.CreateDirectory(s_logDirectory);
        }
        CleanOldLogs(s_logDirectory);
        s_initialized = true;
        s_flushTimer.Change(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5));

        Info("AppLogger", "Logging initialized");
    }

    /// <summary>
    /// Deletes <c>lite_*.log</c> files older than <see cref="RetentionDays"/>, mirroring <see cref="Helpers.QueryLogger"/>'s sweep
    /// (same file-age predicate and window). Takes the directory so a test can run it without initializing the process-wide logger.
    /// Best-effort and never throws: a locked file waits for the next sweep, and retention must not fail startup.
    /// </summary>
    internal static void CleanOldLogs(string logDirectory)
    {
        try
        {
            var cutoff = DateTime.Now.AddDays(-RetentionDays);
            foreach (var file in Directory.GetFiles(logDirectory, "lite_*.log"))
            {
                if (new FileInfo(file).CreationTime < cutoff)
                {
                    File.Delete(file);
                }
            }
        }
        catch
        {
            /* Retention is best-effort — never let it break logging or startup */
        }
    }

    public static void Info(string source, string message)
    {
        if (!IsEnabled(LogLevel.Information)) return;

        Log("INFO", source, message);
    }

    public static void Warn(string source, string message)
    {
        if (!IsEnabled(LogLevel.Warning)) return;

        Log("WARN", source, WithDuckDbOutOfMemoryHint(message, null));
    }

    public static void Error(string source, string message, Exception? ex = null) =>
        Error(LogLevel.Error, source, message, ex);

    /// <summary>
    /// The error sink, gated on the level the CALLER logged at, not on <see cref="LogLevel.Error"/>.
    ///
    /// <para><see cref="AppLoggerAdapter{T}"/> routes both <see cref="LogLevel.Error"/> and <see cref="LogLevel.Critical"/> here, so a
    /// fixed <c>IsEnabled(Error)</c> would drop a Critical line the adapter admitted at a minimum of <c>Critical</c>, making
    /// <c>Critical</c> silence the log like <c>None</c>. The <c>Trace</c>/<c>Debug</c> pair is safe because its sink is the higher level.</para>
    /// </summary>
    internal static void Error(LogLevel level, string source, string message, Exception? ex)
    {
        /* Gated once here rather than inside Log, so an exception's stack and its whole inner chain are
           admitted or dropped together — a half-written error is harder to read than none. */
        if (!IsEnabled(level)) return;

        if (ex != null)
        {
            /* The hint rides on the first line only, so a chain holding the DuckDB error at any depth gets it once. */
            Log("ERROR", source, WithDuckDbOutOfMemoryHint($"{message} | {ex.GetType().Name}: {ex.Message}", ex));
            Log("ERROR", source, $"Stack: {ex.StackTrace}");

            /* Log all inner exceptions recursively */
            var inner = ex.InnerException;
            var depth = 1;
            while (inner != null)
            {
                Log("ERROR", source, $"Inner[{depth}]: {inner.GetType().Name}: {inner.Message}");
                Log("ERROR", source, $"Inner[{depth}] Stack: {inner.StackTrace}");
                inner = inner.InnerException;
                depth++;
            }

            /* For AggregateException, log all inner exceptions */
            if (ex is AggregateException aggEx)
            {
                var idx = 0;
                foreach (var innerEx in aggEx.InnerExceptions)
                {
                    Log("ERROR", source, $"Aggregate[{idx}]: {innerEx.GetType().Name}: {innerEx.Message}");
                    Log("ERROR", source, $"Aggregate[{idx}] Stack: {innerEx.StackTrace}");
                    idx++;
                }
            }
        }
        else
        {
            Log("ERROR", source, WithDuckDbOutOfMemoryHint(message, null));
        }
    }

    /// <summary>
    /// DuckDB's exact out-of-memory prefix. Not <c>DuckDbMemoryLimitSetting.IsOutOfMemory</c>, which is broad on purpose for surfaces
    /// that show an error: a monitored SQL Server's own memory errors ("There is insufficient system memory ...") must not
    /// be told to raise a DuckDB setting (#5457).
    /// </summary>
    private const string DuckDbOutOfMemoryText = "Out of Memory Error:";

    /// <summary>
    /// Appends <see cref="DuckDbMemoryLimitSetting.OutOfMemoryHint"/> once to a WARN or ERROR line that is a DuckDB out-of-memory
    /// error, so the many catch blocks that only log the raw message still name the setting (#5457). A line already holding the hint
    /// (<see cref="DuckDbMemoryLimitSetting.Describe"/>'s own text) is left alone, and the hint does not contain DuckDB's prefix,
    /// so it cannot recurse. Never throws: logging must not be the reason a read fails.
    /// </summary>
    private static string WithDuckDbOutOfMemoryHint(string message, Exception? ex)
    {
        try
        {
            if (message == null || message.Contains(DuckDbMemoryLimitSetting.HintMarker, StringComparison.Ordinal))
            {
                return message!;
            }

            if (!message.Contains(DuckDbOutOfMemoryText, StringComparison.Ordinal) && !ChainHasDuckDbOutOfMemory(ex))
            {
                return message;
            }

            return $"{message} {DuckDbMemoryLimitSetting.OutOfMemoryHint(Database.DuckDbInitializer.ConfiguredMemoryLimitGb)}";
        }
        catch
        {
            return message;
        }
    }

    private static bool ChainHasDuckDbOutOfMemory(Exception? ex)
    {
        for (var e = ex; e != null; e = e.InnerException)
        {
            if (e.Message.Contains(DuckDbOutOfMemoryText, StringComparison.Ordinal))
            {
                return true;
            }

            if (e is AggregateException agg)
            {
                foreach (var inner in agg.InnerExceptions)
                {
                    if (ChainHasDuckDbOutOfMemory(inner))
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    public static void Debug(string source, string message)
    {
        if (!IsEnabled(LogLevel.Debug)) return;

        Log("DEBUG", source, message);
    }

    /// <summary>
    /// The one sink every static method here and every <see cref="AppLoggerAdapter{T}"/> line funnels through, an exception's
    /// <c>Stack:</c> and <c>Inner[...]</c> lines included. The assembled line is cleaned as Darling's file log does
    /// (<see cref="LogLineText.Clean"/>, #9768): continuation lines of a multi-line message are indented and other control
    /// characters are written as '.', so no text can start a forged entry.
    /// </summary>
    private static void Log(string level, string source, string message)
    {
        s_buffer.Enqueue(FormatLine(level, source, message));
    }

    private static string FormatLine(string level, string source, string message) =>
        LogLineText.Clean($"{DateTime.Now:yyyy-MM-dd HH:mm:ss.fff} [{level,-5}] [{source}] {message}");

    /// <summary>
    /// Removes and returns everything buffered but not yet written, so a test can observe whether the gate ADMITTED a call.
    /// <see cref="Initialize"/> is not usable from a test: it repoints the process's logging at the caller's directory and starts a
    /// timer (the constraint <c>AppLoggerRetentionTests</c> documents). The app never calls this, <see cref="Flush"/> owns the buffer.
    /// </summary>
    internal static List<string> DrainBufferedLines()
    {
        lock (s_flushLock)
        {
            var lines = TakePendingLines();
            s_held = null;
            s_droppedLines = 0;
            return lines;
        }
    }

    public static void Flush()
    {
        if (!s_initialized || (s_buffer.IsEmpty && s_held is null)) return;

        FlushTo(s_logDirectory);
    }

    /// <summary>
    /// <see cref="Flush"/> for a process that is about to exit: a failed write is tried again after a short wait, because
    /// there is no next flush (#12590).
    /// </summary>
    public static void FlushBeforeExit()
    {
        if (!s_initialized) return;

        FlushToBeforeExit(s_logDirectory);
    }

    /// <summary>The write half of <see cref="FlushBeforeExit"/>, also for a process that never ran <see cref="Initialize"/>.</summary>
    /// <param name="pause">Waits between tries. A test passes its own.</param>
    /// <returns>True when nothing is left to write.</returns>
    internal static bool FlushToBeforeExit(string logDirectory, Action<TimeSpan>? pause = null)
    {
        for (var attempt = 1; ; attempt++)
        {
            if (FlushTo(logDirectory)) return true;
            if (attempt == ExitFlushAttempts) return false;

            (pause ?? Thread.Sleep)(ExitFlushRetryDelay);
        }
    }

    /* The held lines of a failed write first, then what was buffered since. Call under s_flushLock. */
    private static List<string> TakePendingLines()
    {
        var lines = s_held ?? new List<string>();
        while (s_buffer.TryDequeue(out var line))
        {
            lines.Add(line);
        }

        return lines;
    }

    /// <summary>
    /// The write half of <see cref="Flush"/>, taking the directory so a test can drive a real write without
    /// <see cref="Initialize"/>, which repoints the process's logging and starts the 5s timer (as for <see cref="CleanOldLogs"/>
    /// and <see cref="DrainBufferedLines"/>, #4281). Never throws. A write that fails keeps the batch, in order, for the next
    /// call, up to <see cref="MaxHeldLines"/> lines (#12590).
    /// </summary>
    /// <returns>True when nothing is left to write.</returns>
    internal static bool FlushTo(string logDirectory)
    {
        /* Serialize flushes: the 5s timer and Shutdown() can call Flush concurrently, and the held batch is shared. */
        lock (s_flushLock)
        {
            var batch = TakePendingLines();
            if (batch.Count == 0) return true;

            try
            {
                var sb = new StringBuilder();
                if (s_droppedLines > 0)
                {
                    sb.AppendLine(FormatLine("WARN", "AppLogger",
                        $"{s_droppedLines} older log lines were dropped because the log file could not be written."));
                }

                foreach (var line in batch)
                {
                    sb.AppendLine(line);
                }

                /* #4281 review: a strict UTF-8 encoder throws on a lone surrogate, dropping the whole batch. */
                var bytes = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false).GetBytes(sb.ToString());
                var logFile = Path.Combine(logDirectory, $"lite_{DateTime.Now:yyyyMMdd}.log");
                using (var stream = OpenForAppend(logFile))
                {
                    stream.Write(bytes);
                }

                s_held = null;
                s_droppedLines = 0;
                return true;
            }
            catch
            {
                /* Don't let logging failures crash the app */
                var excess = batch.Count - MaxHeldLines;
                if (excess > 0)
                {
                    batch.RemoveRange(0, excess);
                    s_droppedLines += excess;
                }

                s_held = batch;
                return false;
            }
        }
    }

    /* #12590: two Lite processes write the same daily file. The handle asks for append access only, so Windows puts each
       write at the end of the file whatever the other process wrote since the open, and it lets the other one write too.
       A FileMode.Append FileStream tracks its own position, so two of those would overwrite each other. The buffer size of
       1 sends the batch to Windows as one write. */
    private static FileStream OpenForAppend(string path) =>
        new FileInfo(path).Create(
            FileMode.OpenOrCreate,
            FileSystemRights.AppendData | FileSystemRights.Synchronize,
            FileShare.ReadWrite,
            bufferSize: 1,
            FileOptions.None,
            fileSecurity: null);

    public static void Shutdown()
    {
        s_flushTimer.Change(Timeout.Infinite, Timeout.Infinite);
        FlushBeforeExit();
        s_flushTimer.Dispose();
    }

    public static string GetLogDirectory() => s_logDirectory;

    public static string GetCurrentLogFile() =>
        Path.Combine(s_logDirectory, $"lite_{DateTime.Now:yyyyMMdd}.log");
}
