/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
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

namespace PerformanceMonitor.Ui;

/// <summary>
/// The buffered append behind both apps' file logs, for a daily file that two processes may write at once (#12590). A write
/// that fails keeps its lines, in order, for the next call, up to <see cref="MaxHeldLines"/>.
/// </summary>
internal sealed class SharedLogFile
{
    /// <summary>The most lines kept while the file cannot be written. The oldest go first, and the next write says how many.</summary>
    internal const int MaxHeldLines = 10_000;

    /// <summary>The tries of a write that has no next write, and the wait between them (75 ms of waiting at most).</summary>
    private const int ExitAttempts = 4;
    private static readonly TimeSpan ExitRetryDelay = TimeSpan.FromMilliseconds(25);

    private readonly ConcurrentQueue<string> _buffer = new();
    private readonly object _writeLock = new();
    private readonly Func<string, string> _formatWarning;

    /* The lines of a failed write, older than anything in _buffer, and how many were dropped from their front.
       Both are written under _writeLock. */
    private volatile List<string>? _held;
    private int _droppedLines;

    /// <param name="formatWarning">Makes a log line of the owning logger from a warning's text.</param>
    internal SharedLogFile(Func<string, string> formatWarning) => _formatWarning = formatWarning;

    internal bool HasNothingToWrite => _buffer.IsEmpty && _held is null;

    internal void Enqueue(string line) => _buffer.Enqueue(line);

    /// <summary>Removes and returns everything not yet written.</summary>
    internal List<string> Drain()
    {
        lock (_writeLock)
        {
            var lines = TakePendingLines();
            _held = null;
            _droppedLines = 0;
            return lines;
        }
    }

    /// <summary>Appends everything pending to <paramref name="path"/> as one write. Never throws.</summary>
    /// <returns>True when nothing is left to write.</returns>
    internal bool Write(string path)
    {
        /* Serialized: a timer flush and a shutdown flush can run together, and the held batch is shared. */
        lock (_writeLock)
        {
            var batch = TakePendingLines();
            if (batch.Count == 0) return true;

            try
            {
                var sb = new StringBuilder();
                if (_droppedLines > 0)
                {
                    sb.AppendLine(_formatWarning(
                        $"{_droppedLines} older log lines were dropped because the log file could not be written."));
                }

                foreach (var line in batch)
                {
                    sb.AppendLine(line);
                }

                /* #4281 review: a strict UTF-8 encoder throws on a lone surrogate, dropping the whole batch. */
                var bytes = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false).GetBytes(sb.ToString());
                using (var stream = OpenForAppend(path))
                {
                    stream.Write(bytes);
                }

                _held = null;
                _droppedLines = 0;
                return true;
            }
            catch
            {
                /* Don't let logging failures crash the app */
                var excess = batch.Count - MaxHeldLines;
                if (excess > 0)
                {
                    batch.RemoveRange(0, excess);
                    _droppedLines += excess;
                }

                _held = batch;
                return false;
            }
        }
    }

    /// <summary><see cref="Write"/> for a process about to exit: a failed write is tried again after a short wait.</summary>
    /// <param name="path">The file to append to.</param>
    /// <param name="pause">Waits between tries. A test passes its own.</param>
    /// <returns>True when nothing is left to write.</returns>
    internal bool WriteBeforeExit(string path, Action<TimeSpan>? pause = null)
    {
        for (var attempt = 1; ; attempt++)
        {
            if (Write(path)) return true;
            if (attempt == ExitAttempts) return false;

            (pause ?? Thread.Sleep)(ExitRetryDelay);
        }
    }

    /* The held lines of a failed write first, then what was buffered since. Call under _writeLock. */
    private List<string> TakePendingLines()
    {
        var lines = _held ?? new List<string>();
        while (_buffer.TryDequeue(out var line))
        {
            lines.Add(line);
        }

        return lines;
    }

    /* Append access only, so Windows puts each write at the end of the file and the other process can write too. A
       FileMode.Append FileStream tracks its own position, so two would overwrite each other. Buffer size 1 is one write. */
    private static FileStream OpenForAppend(string path) =>
        new FileInfo(path).Create(
            FileMode.OpenOrCreate,
            FileSystemRights.AppendData | FileSystemRights.Synchronize,
            FileShare.ReadWrite,
            bufferSize: 1,
            FileOptions.None,
            fileSecurity: null);
}
