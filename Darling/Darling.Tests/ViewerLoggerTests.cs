/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Security.AccessControl;
using System.Text;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4286/#4281 review parity: <see cref="ViewerLogger"/>'s <c>Flush</c> used the no-arg
/// <c>File.AppendAllText</c> overload, whose strict UTF-8 encoder throws <c>EncoderFallbackException</c> on a
/// lone surrogate and writes ZERO bytes — dropping every OTHER line already dequeued into that batch, not
/// just the offending one. Mirrors <c>DarlingFileLoggerProviderTests.Flush_ALoneSurrogateInOneLine_StillWritesTheBatchsOtherLines</c>.
///
/// <para><c>[Collection("viewer-logger-statics")]</c>: like <c>ViewerLogger</c> itself, this is a process-wide
/// static singleton, so this is the named place a class touching it joins.
/// <see cref="ViewerLogger.Shutdown"/> stops logging until the next <see cref="ViewerLogger.Initialize"/>,
/// so each test initializes the logger first.</para>
/// </summary>
[Collection("viewer-logger-statics")]
public sealed class ViewerLoggerTests : IDisposable
{
    private readonly string _logDir =
        Path.Combine(Path.GetTempPath(), "darling-viewerlog-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try
        {
            ViewerLogger.Shutdown();
        }
        catch
        {
            /* Best-effort: Shutdown never throws today, but this is test cleanup, not the pin. */
        }

        try
        {
            if (Directory.Exists(_logDir))
            {
                Directory.Delete(_logDir, recursive: true);
            }
        }
        catch
        {
            /* Best-effort test cleanup. */
        }
    }

    [Fact]
    public void Flush_ALoneSurrogateInOneLine_StillWritesTheBatchsOtherLines()
    {
        /* Tagged so a concurrently-running test elsewhere in the process cannot be mistaken for this one's
           line. Initialize() also enqueues its own "Logging initialized" line -- assert on the tag, not on
           how many lines the file holds. */
        var tag = Guid.NewGuid().ToString("N");

        ViewerLogger.Initialize(_logDir);

        ViewerLogger.Info("Test", $"bad line {new string('a', 255)}\uD83D");
        ViewerLogger.Info("Test", $"the other line in the same batch {tag}");
        ViewerLogger.Flush();

        var logFile = ViewerLogger.GetCurrentLogFile();
        Assert.True(File.Exists(logFile), "the batch's surviving line never reached disk");
        var written = File.ReadAllText(logFile);
        Assert.Contains($"the other line in the same batch {tag}", written, StringComparison.Ordinal);
    }

    [Fact]
    public void ATwoLineMessage_IsOneEntry_WhoseSecondLineStartsWithTheIndent_AndAControlCharacterIsADot()
    {
        /* #9768: the viewer's log cleans each line the way Lite's AppLogger and Darling's file log do. A server's text with a
           line feed writes its second line indented, never in column 0 where a reader looks for the next entry's timestamp, and
           a lone carriage return or other control character is written as '.'. */
        var tag = Guid.NewGuid().ToString("N");

        ViewerLogger.Initialize(_logDir);

        ViewerLogger.Info("Test", $"first {tag}\n2026-01-01 00:00:00.000 [ERROR] [Forged] second\ra\u0007b");
        ViewerLogger.Flush();

        var lines = File.ReadAllLines(ViewerLogger.GetCurrentLogFile());
        var at = Array.FindIndex(lines, l => l.EndsWith($"first {tag}", StringComparison.Ordinal));
        Assert.True(at >= 0, "the entry never reached disk");
        Assert.True(at + 1 < lines.Length, "the continuation line never reached disk");
        Assert.Equal($"{LogLineText.ContinuationIndent}2026-01-01 00:00:00.000 [ERROR] [Forged] second.a.b", lines[at + 1]);
    }

    [Fact]
    public void Flush_WhileAnotherProcessHoldsTheFileForAppend_KeepsBothBatches()
    {
        /* #12590: a second Viewer writes the same daily file, so this handle stands in for it. */
        var tag = Guid.NewGuid().ToString("N");
        ViewerLogger.Initialize(_logDir);

        using (var other = new FileInfo(ViewerLogger.GetCurrentLogFile()).Create(
            FileMode.OpenOrCreate, FileSystemRights.AppendData | FileSystemRights.Synchronize, FileShare.ReadWrite,
            bufferSize: 1, FileOptions.None, fileSecurity: null))
        {
            ViewerLogger.Info("Test", $"ours {tag}");
            ViewerLogger.Flush();
            other.Write(Encoding.UTF8.GetBytes($"theirs {tag}{Environment.NewLine}"));
        }

        var written = AllLogLines();
        Assert.Single(written, l => l.EndsWith($"ours {tag}", StringComparison.Ordinal));
        Assert.Single(written, l => l.EndsWith($"theirs {tag}", StringComparison.Ordinal));
    }

    [Fact]
    public void AFailedWrite_IsKeptInOrder_AndALaterFlushWritesItOnce()
    {
        var tag = Guid.NewGuid().ToString("N");
        ViewerLogger.Initialize(_logDir);

        using (new FileStream(ViewerLogger.GetCurrentLogFile(), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None))
        {
            ViewerLogger.Info("Test", $"one {tag}");
            ViewerLogger.Flush();
        }

        ViewerLogger.Info("Test", $"two {tag}");
        ViewerLogger.Flush();
        ViewerLogger.Flush();

        Assert.Collection(
            AllLogLines().Where(l => l.EndsWith(tag, StringComparison.Ordinal)),
            l => Assert.EndsWith($"one {tag}", l, StringComparison.Ordinal),
            l => Assert.EndsWith($"two {tag}", l, StringComparison.Ordinal));
    }

    /* Every day's file, oldest first: a run that crosses midnight writes two. */
    private string[] AllLogLines() =>
        Directory.GetFiles(_logDir, "*.log").Order(StringComparer.Ordinal).SelectMany(File.ReadAllLines).ToArray();
}
