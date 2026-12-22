/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Security.AccessControl;
using System.Text;
using System.Threading;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12590: two Lite processes append to the same daily log file. A second handle, opened the way another Lite holds the
/// file while it writes, stands in for the other process. A failed write keeps its batch for the next flush.
/// </summary>
[Collection("app-logger-statics")]
public sealed class AppLoggerSharedFileTests : IDisposable
{
    private readonly string _logDir =
        Path.Combine(Path.GetTempPath(), "lite-applog-shared-tests", Guid.NewGuid().ToString("N"));

    /* Tags this test's lines: other tests log into the same process-wide buffer. */
    private readonly string _tag = Guid.NewGuid().ToString("N");

    /* AppLogger takes the same day, so a run that crosses midnight reads the file it wrote. */
    private readonly DateTime _day = DateTime.Now;

    private string LogFile => Path.Combine(_logDir, $"lite_{_day:yyyyMMdd}.log");

    public AppLoggerSharedFileTests()
    {
        Directory.CreateDirectory(_logDir);
        AppLogger.DrainBufferedLines();
    }

    public void Dispose()
    {
        AppLogger.DrainBufferedLines();
        try
        {
            Directory.Delete(_logDir, recursive: true);
        }
        catch
        {
            /* Best-effort test cleanup. */
        }
    }

    [Fact]
    public void FlushTo_WhileAnotherProcessHoldsTheFileForAppend_KeepsBothBatches()
    {
        using (var other = OpenAsAnotherProcess())
        {
            WriteLine(other, "other-before");
            Log("ours");
            AppLogger.FlushTo(_logDir, _day);
            WriteLine(other, "other-after");
        }

        Assert.Equal(["other-before", "ours", "other-after"], TaggedLines());
    }

    [Fact]
    public void FlushTo_WhileAnotherProcessAppends_KeepsEveryLineFromBoth()
    {
        const int rounds = 300;
        using (var other = OpenAsAnotherProcess())
        {
            var writer = new Thread(() =>
            {
                for (var i = 0; i < rounds; i++)
                    WriteLine(other, $"other-{i}");
            });
            writer.Start();
            for (var i = 0; i < rounds; i++)
            {
                Log($"ours-{i}");
                AppLogger.FlushTo(_logDir, _day);
            }

            writer.Join();
        }

        var written = TaggedLines().ToHashSet(StringComparer.Ordinal);
        for (var i = 0; i < rounds; i++)
        {
            Assert.Contains($"ours-{i}", written);
            Assert.Contains($"other-{i}", written);
        }
    }

    [Fact]
    public void AFailedWrite_KeepsTheBatchInOrder_AndALaterFlushWritesItOnce()
    {
        Log("one");
        Log("two");
        using (HoldExclusively())
        {
            AppLogger.FlushTo(_logDir, _day);
            Log("three");
            AppLogger.FlushTo(_logDir, _day);
        }

        Log("four");
        AppLogger.FlushTo(_logDir, _day);
        AppLogger.FlushTo(_logDir, _day);

        Assert.Equal(["one", "two", "three", "four"], TaggedLines());
    }

    [Fact]
    public void AFileThatStaysUnwritable_KeepsOnlyTheNewestLines_AndSaysSoOnce()
    {
        const int lines = AppLogger.MaxHeldLines + 5;
        for (var i = 0; i < lines; i++)
            Log($"line-{i}");

        using (HoldExclusively())
            AppLogger.FlushTo(_logDir, _day);

        AppLogger.FlushTo(_logDir, _day);

        var written = TaggedLines();
        Assert.DoesNotContain("line-0", written);
        Assert.Equal($"line-{lines - 1}", written[^1]);
        Assert.Single(File.ReadAllLines(LogFile), l => l.Contains("older log lines were dropped", StringComparison.Ordinal));
    }

    [Fact]
    public void TheFlushBeforeExit_TriesAgain_WhenTheFirstWriteFails()
    {
        Log("last");
        var holder = HoldExclusively();
        var pauses = 0;

        var written = AppLogger.FlushToBeforeExit(_logDir, _ =>
        {
            pauses++;
            holder.Dispose();
        }, _day);

        Assert.True(written);
        Assert.Equal(1, pauses);
        Assert.Equal(["last"], TaggedLines());
    }

    private void Log(string text) => AppLogger.Info("Test", $"{_tag} {text}");

    /* This test's lines only, without the timestamp, level, source and tag. */
    private string[] TaggedLines() =>
        File.ReadAllLines(LogFile)
            .Where(l => l.Contains(_tag, StringComparison.Ordinal))
            .Select(l => l[(l.IndexOf(_tag, StringComparison.Ordinal) + _tag.Length + 1)..])
            .ToArray();

    private FileStream HoldExclusively() => new(LogFile, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);

    private FileStream OpenAsAnotherProcess() =>
        new FileInfo(LogFile).Create(
            FileMode.OpenOrCreate,
            FileSystemRights.AppendData | FileSystemRights.Synchronize,
            FileShare.ReadWrite,
            bufferSize: 1,
            FileOptions.None,
            fileSecurity: null);

    private void WriteLine(FileStream stream, string text) =>
        stream.Write(Encoding.UTF8.GetBytes($"{_tag} {text}{Environment.NewLine}"));
}
