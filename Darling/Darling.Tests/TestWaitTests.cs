/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Xunit;
using Xunit.Sdk;

namespace Darling.Tests;

/// <summary>#10075: <see cref="TestWait.UntilAsync(Func{bool}, string, TimeSpan, System.Threading.CancellationToken)"/> returns when the condition comes true, and a condition that never does fails naming what was waited for.</summary>
public sealed class TestWaitTests
{
    [Fact]
    public async Task UntilAsync_ReturnsOnceTheConditionComesTrue()
    {
        var polls = 0;
        await TestWait.UntilAsync(() => ++polls == 3, "the third poll", TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        Assert.Equal(3, polls);

        var asyncPolls = 0;
        await TestWait.UntilAsync(async () => { await Task.Yield(); return ++asyncPolls == 2; }, "the second awaited poll", TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        Assert.Equal(2, asyncPolls);
    }

    [Fact]
    public async Task UntilAsync_ForAConditionThatNeverComesTrue_FailsNamingWhatItWaitedFor()
    {
        var failure = await Assert.ThrowsAsync<FailException>(() =>
            TestWait.UntilAsync(() => false, "the export to start", TimeSpan.FromMilliseconds(50), TestContext.Current.CancellationToken));

        Assert.StartsWith("Timed out after ", failure.Message, StringComparison.Ordinal);
        Assert.EndsWith(" ms waiting for the export to start", failure.Message, StringComparison.Ordinal);
    }
}
