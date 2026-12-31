/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13956: when the read behind "Show CPU by database" starts, stops and goes on, and what the panel shows meanwhile.</summary>
public sealed class OpenPanelReadTests
{
    private readonly List<(TaskCompletionSource<string> Answer, CancellationToken Stop)> _reads = [];
    private readonly OpenPanelRead<string> _panel;
    private string? _shown;

    public OpenPanelReadTests() => _panel = new((answer, text) => _shown = answer ?? text, _ => { });

    private Task<string> Read(CancellationToken stop)
    {
        _reads.Add((new(), stop));
        return _reads[^1].Answer.Task;
    }

    [Fact]
    public async Task ARunningRead_StopsForThePagesRead_AndOffScreen_AndThenGoesOn()
    {
        _ = _panel.SetOpen(true);
        _ = _panel.Renew("week", Read);

        var (older, newer) = (_panel.WaitForPage(), _panel.WaitForPage());
        Assert.True(_reads[0].Stop.IsCancellationRequested);
        older.Dispose();
        Assert.Single(_reads);
        newer.Dispose();
        Assert.Equal(2, _reads.Count);

        using (_panel.WaitForPage())
        {
            _ = _panel.Renew("day", Read);
            Assert.Equal(3, _reads.Count);
        }

        Assert.False(_reads[2].Stop.IsCancellationRequested);
        _ = _panel.SetOnScreen(false);
        Assert.True(_reads[2].Stop.IsCancellationRequested);
        var back = _panel.SetOnScreen(true);
        _reads[3].Answer.SetResult("day's bars");
        await back;
        Assert.Equal((4, "day's bars"), (_reads.Count, _shown));
    }

    [Fact]
    public async Task TheSameChoice_KeepsItsBarsUntilTheAnswer_AnotherOneDoesNot()
    {
        _ = _panel.SetOpen(true);
        var first = _panel.Renew("day", Read);
        _reads[0].Answer.SetResult("bars");
        await first;

        var refresh = _panel.Renew("day", Read);
        Assert.Equal("bars", _shown);
        _reads[1].Answer.SetResult("newer bars");
        await refresh;
        Assert.Equal("newer bars", _shown);

        _ = _panel.Renew("week", Read);
        Assert.Equal(EmptyState.LoadingText, _shown);
    }
}
