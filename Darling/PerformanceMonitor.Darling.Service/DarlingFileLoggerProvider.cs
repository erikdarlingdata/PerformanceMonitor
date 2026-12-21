/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The service's rolling file log, an <see cref="ILoggerProvider"/> so every <c>ILogger</c> call site lands in a greppable
/// file. It is the service's primary diagnostic surface: the Windows Event Log provider is also wired, but its event source
/// can only be created by an elevated principal (the recommended <c>NT SERVICE</c> virtual account cannot), so the Event Log
/// receives nothing until the installer pre-creates the source. A headless service must not depend on that.
///
/// <para>Ported from the viewer's <c>ViewerLogger</c>: buffered writes on a 5-second flush timer (a log line never blocks a
/// collection sweep), one file per day, and never-throw (a full disk or an ACL surprise makes logging a no-op, never a crash).
/// Files older than <see cref="RetentionDays"/> are swept at startup and on the worker's daily maintenance tick (see
/// <see cref="SweepOldFiles(string)"/>), so a months-uptime service does not grow an unbounded log directory (#1652).</para>
///
/// <para>Directory: <c>%ProgramData%\PerformanceMonitorDarling\logs</c>. File: <c>darling-service_yyyyMMdd.log</c>.</para>
///
/// <para>This provider is not the level gate. <c>FileLogger.IsEnabled</c> accepts every level except
/// <see cref="LogLevel.None"/>, but <c>AddLogging</c> registers a default <c>LoggerFilterOptions.MinLevel</c> of
/// <see cref="LogLevel.Information"/>, so a <c>Debug</c> call is dropped by the factory before any provider. The permissive
/// test here is what lets <c>Debug</c> land in the file once configuration raises that minimum. Both halves are asserted in
/// <c>PerCycleTimingLogLevelTests</c>, and #3102 is the level decision that depends on them.</para>
/// </summary>
public sealed class DarlingFileLoggerProvider : ILoggerProvider
{
    internal const int RetentionDays = 14;

    private readonly ConcurrentQueue<string> _buffer = new();
    private readonly Timer _flushTimer;
    private readonly object _flushLock = new();
    private readonly string _logDirectory;
    private readonly bool _enabled;

    /// <summary>
    /// The always-available fallback channel used to surface a file-logging failure (#1581): the log directory could not be created
    /// at construction, or a flush write threw. Defaults to a best-effort single Windows Event Log Warning
    /// (<see cref="DefaultReportFailure"/>), and is injectable so a unit test can drive the once-only latch.
    /// </summary>
    private readonly Action<string> _reportFailure;

    /// <summary>
    /// Interlocked once-only latch (0 not yet surfaced, 1 surfaced): a persistently broken log, such as a flush that throws every
    /// 5s tick, emits one fallback event for the provider's lifetime. Shared by the constructor and flush failure paths.
    /// </summary>
    private int _failureReported;

    public DarlingFileLoggerProvider()
        : this(DefaultLogDirectory())
    {
    }

    /// <summary>Test seam: point the provider at any directory.</summary>
    internal DarlingFileLoggerProvider(string logDirectory)
        : this(logDirectory, DefaultReportFailure)
    {
    }

    /// <summary>
    /// Full test seam: also injects the failure-report sink (latched to at most one call) so a unit test can drive the once-only
    /// fallback without a real Event Log. Production uses the single-directory constructor, whose sink is <see cref="DefaultReportFailure"/>.
    /// </summary>
    internal DarlingFileLoggerProvider(string logDirectory, Action<string> reportFailure)
    {
        _logDirectory = logDirectory;
        _reportFailure = reportFailure;
        try
        {
            _logDirectory = ResolveLogDirectory(logDirectory);
            Directory.CreateDirectory(_logDirectory);
            RestrictLogDirectory(_logDirectory);
            SweepOldFiles();
            _enabled = true;
        }
        catch (Exception ex)
        {
            /* A log directory we cannot create must never take down the service — but it must not go SILENT
               either (#1581): surface it ONCE so an operator learns file logging is disabled instead of
               discovering it only when they tail an empty log directory. */
            _enabled = false;
            StartupFailure = $"File logging is disabled - cannot create or restrict log directory '{_logDirectory}': {ex.GetType().Name}: {ex.Message}";
            ReportFailureOnce(StartupFailure);
        }

        _flushTimer = new Timer(_ => Flush(), null, TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5));
    }

    /// <summary>
    /// Why file logging was turned off when the provider was built (the log folder could not be created, trusted or restricted),
    /// or null when it is on. The Event Log copy reaches nobody on a hand install with no registered event source, so the host
    /// also writes it to its console logger once that exists.
    /// </summary>
    internal string? StartupFailure { get; }

    /// <summary>
    /// The folder the log files are written to. A log folder whose parent is a junction or symbolic link counts as the store
    /// folder when that link is one <see cref="DarlingManagedPostgres.ResolveStoreFolder"/> accepts (a trusted owner, a folder
    /// above it closed to ordinary users, one hop to a directory with a trusted owner), so an install whose store folder is such a
    /// link keeps logging. The returned path is then the same name under the real folder, so the checks and writes that follow
    /// never go through the link. Any other link is left in the path for <see cref="DarlingFileSecurity.LogFolderProblem"/> to
    /// refuse, as is a log folder that is itself a link.
    /// </summary>
    /// <exception cref="InvalidOperationException">The parent is a link that may not be followed, with the reason.</exception>
    internal static string ResolveLogDirectory(string logDirectory)
    {
        if (!OperatingSystem.IsWindows())
        {
            return logDirectory;
        }

        var parent = Path.GetDirectoryName(Path.TrimEndingDirectorySeparator(Path.GetFullPath(logDirectory)));
        if (parent is null || !DarlingManagedPostgres.IsLink(parent))
        {
            return logDirectory;
        }

        if (DarlingManagedPostgres.ResolveStoreFolder(parent, null, out var real) is { } problem)
        {
            throw new InvalidOperationException(problem);
        }

        return Path.Join(real, Path.GetFileName(Path.TrimEndingDirectorySeparator(Path.GetFullPath(logDirectory))));
    }

    /// <summary>
    /// Limits the log folder to SYSTEM, Administrators and the service account on Windows, whatever the layout: the logs name
    /// hosts, logins and error text, and the folder otherwise inherits ordinary users' read from ProgramData. It does not depend
    /// on where <c>postgres.dataDirectory</c> points. The folder is locked only once it is known to be the service's own: it and
    /// the folder above it (once <see cref="ResolveLogDirectory"/> has followed an accepted store folder link) must not be a
    /// junction or symbolic link, and it must be owned by SYSTEM, Administrators, TrustedInstaller or the service account, since
    /// an owner can give itself access again and a lock by path follows a link. A folder that fails that is not written to, and the
    /// caller reports the throw once. A folder whose ACL cannot be set is the same, unless it is already closed to everyone else
    /// (an install whose Log On account changed is still owned by the previous account), and then logging continues.
    /// </summary>
    private static void RestrictLogDirectory(string logDirectory)
    {
        if (!OperatingSystem.IsWindows())
        {
            return;
        }

        if (DarlingFileSecurity.LogFolderProblem(logDirectory) is { } problem)
        {
            throw new InvalidOperationException(problem);
        }

        try
        {
            DarlingFileSecurity.HardenDirectory(logDirectory, allowInteractiveTraverse: false);
        }
        catch (Exception ex) when (ex is UnauthorizedAccessException or IOException or InvalidOperationException
            && !DarlingFileSecurity.IsReadableByOrdinaryUsers(logDirectory)
            && DarlingFileSecurity.StoreWriteAccessBeyondTrusted(logDirectory) is null)
        {
            /* Already as closed as the lock would make it. */
        }
    }

    /// <summary>%ProgramData%\PerformanceMonitorDarling\logs — the service's machine-level log directory.</summary>
    public static string DefaultLogDirectory() => Path.Combine(
        Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData),
        "PerformanceMonitorDarling",
        "logs");

    /// <summary>
    /// The log folder, resolved, created and locked down as this provider does at construction, for another file beside the
    /// service log (#10446: the MCP request timing log). A folder this provider would refuse is refused here too.
    /// </summary>
    /// <exception cref="InvalidOperationException">The folder or its parent is a link that may not be followed, or is not the service's own.</exception>
    internal static string PrepareLogDirectory(string logDirectory)
    {
        var resolved = ResolveLogDirectory(logDirectory);
        Directory.CreateDirectory(resolved);
        RestrictLogDirectory(resolved);
        return resolved;
    }

    /// <summary>Today's log file path (darling-service_yyyyMMdd.log under the log directory).</summary>
    public string CurrentLogFile() =>
        Path.Combine(_logDirectory, $"darling-service_{DateTime.Now:yyyyMMdd}.log");

    public ILogger CreateLogger(string categoryName) => new FileLogger(this, categoryName);

    public void Dispose()
    {
        _flushTimer.Change(Timeout.Infinite, Timeout.Infinite);
        Flush();
        _flushTimer.Dispose();
    }

    private void Enqueue(string line)
    {
        if (_enabled)
        {
            _buffer.Enqueue(line);
        }
    }

    /// <summary>Internal (not private) so a unit test can drive a flush deterministically instead of waiting on
    /// the 5-second timer — the once-only failure latch (#1581) is asserted by flushing a broken directory
    /// repeatedly and checking the fallback fired exactly once.</summary>
    internal void Flush()
    {
        if (!_enabled || _buffer.IsEmpty)
        {
            return;
        }

        lock (_flushLock)
        {
            try
            {
                var sb = new StringBuilder();
                while (_buffer.TryDequeue(out var line))
                {
                    sb.AppendLine(line);
                }

                if (sb.Length > 0)
                {
                    // #4281: the no-arg overload uses a strict UTF-8 encoder that throws EncoderFallbackException on a lone surrogate and writes
                    // zero bytes, dropping every other line already dequeued into the batch. A permissive encoding (U+FFFD) keeps one malformed
                    // line from costing its batch-mates. Still BOM-less.
                    File.AppendAllText(
                        CurrentLogFile(), sb.ToString(), new UTF8Encoding(encoderShouldEmitUTF8Identifier: false));
                }
            }
            catch (Exception ex)
            {
                /* Never let a logging failure crash the service — but surface it ONCE (#1581) so a log
                   directory that turned unwritable mid-run (the field box's ACL artifact) does not silently
                   swallow every flush until someone notices the log stopped growing. The dequeued lines are
                   already gone; the fallback event is the only remaining signal. */
                ReportFailureOnce(
                    $"File logging is disabled - cannot write '{CurrentLogFile()}': {ex.GetType().Name}: {ex.Message}");
            }
        }
    }

    /// <summary>
    /// Surfaces a file-logging failure through <see cref="_reportFailure"/> once for the provider's lifetime (#1581), so a log that
    /// throws on every 5s flush emits one event. Never-throw: the sink is wrapped so a failure to report (a missing Event Log
    /// source) cannot re-enter the logging path it reports on.
    /// </summary>
    private void ReportFailureOnce(string message)
    {
        if (Interlocked.Exchange(ref _failureReported, 1) != 0)
        {
            return;
        }

        try
        {
            _reportFailure(message);
        }
        catch
        {
            /* Logging-about-logging must never crash the service — a sink that throws is swallowed. */
        }
    }

    /// <summary>
    /// The default failure sink: a best-effort Windows Event Log Warning under the source Program.cs registers. Windows-guarded and
    /// swallowed, because a missing source (a <c>NT SERVICE</c> install cannot create it) or a non-Windows host must not make
    /// surfacing a failure throw. <see cref="ReportFailureOnce"/> owns the latch.
    /// </summary>
    private static void DefaultReportFailure(string message)
    {
        if (!OperatingSystem.IsWindows())
        {
            return;
        }

        try
        {
            System.Diagnostics.EventLog.WriteEntry(
                "PerformanceMonitor Darling", message, System.Diagnostics.EventLogEntryType.Warning);
        }
        catch
        {
            /* Best-effort: an unregistered source or an Event Log write failure must never crash the service
               just because file logging already failed. */
        }
    }

    private void SweepOldFiles() => SweepOldFiles(_logDirectory);

    /// <summary>
    /// Deletes <c>darling-service_*.log</c> files older than <see cref="RetentionDays"/> from <paramref name="logDirectory"/>.
    /// Static and directory-parameterized so the daily maintenance tick (DarlingWorker) can run it without the provider (#1652).
    /// Production always uses <see cref="DefaultLogDirectory"/>, so the tick sweeps the directory the provider writes to. Today's
    /// file is never in range, since the cutoff is 14 days of last-write time. Never throws.
    /// </summary>
    internal static void SweepOldFiles(string logDirectory)
    {
        try
        {
            var cutoff = DateTime.Now.AddDays(-RetentionDays);
            /* #10446: the MCP request timing log's daily files go by the same cutoff, whether or not the timing log is on now. */
            foreach (var file in Directory.EnumerateFiles(logDirectory, "darling-service_*.log")
                .Concat(Directory.EnumerateFiles(logDirectory, Mcp.McpRequestTimingLog.FilePattern))
                .Where(f => File.GetLastWriteTime(f) < cutoff))
            {
                File.Delete(file);
            }
        }
        catch
        {
            /* Retention is best-effort; a locked or undeletable file is tomorrow's problem. */
        }
    }

    private sealed class FileLogger : ILogger
    {
        private readonly DarlingFileLoggerProvider _provider;
        private readonly string _category;

        public FileLogger(DarlingFileLoggerProvider provider, string category)
        {
            _provider = provider;
            /* The short category name — "DarlingWorker", not the full namespace — keeps lines scannable. */
            var dot = category.LastIndexOf('.');
            _category = dot >= 0 && dot < category.Length - 1 ? category[(dot + 1)..] : category;
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel != LogLevel.None;

        public void Log<TState>(
            LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (!IsEnabled(logLevel))
            {
                return;
            }

            try
            {
                var line = $"{DateTime.Now:yyyy-MM-dd HH:mm:ss.fff} [{Abbreviate(logLevel)}] [{_category}] {formatter(state, exception)}";
                if (exception is not null)
                {
                    line += $" | {exception.GetType().Name}: {exception.Message}";
                }

                /* The cleaning rule is shared with Lite's file log (#9768): see LogLineText.Clean. */
                _provider.Enqueue(LogLineText.Clean(line));
            }
            catch
            {
                /* A formatter that throws must never take down the caller. */
            }
        }

        private static string Abbreviate(LogLevel level) => level switch
        {
            LogLevel.Trace => "TRACE",
            LogLevel.Debug => "DEBUG",
            LogLevel.Information => "INFO ",
            LogLevel.Warning => "WARN ",
            LogLevel.Error => "ERROR",
            LogLevel.Critical => "CRIT ",
            _ => "?????",
        };
    }
}
