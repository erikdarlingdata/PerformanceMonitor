// Copyright (c) 2026 Darling Data, LLC. All rights reserved.
using System;
using System.Threading.Tasks;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12630: the long-event route pages once per long wait. It is not opened by the count, and it does not let a later
/// short block page on its own.
/// </summary>
public sealed class BlockingPageRepeatTests
{
    private static readonly DateTime T0 = new(2026, 7, 1, 11, 30, 0, DateTimeKind.Utc);

    private static AlertEngineTests.Harness NewHarness()
    {
        var h = new AlertEngineTests.Harness();
        h.Settings.BlockingEnabled = true;
        h.Settings.BlockingCountThreshold = 3;
        h.Settings.BlockingWaitSecondsThreshold = 60;
        return h;
    }

    [Fact]
    public async Task ALongBlockPagesOnce_AndALaterShortBlockOrARestartDoesNot()
    {
        var h = NewHarness();
        var engine = h.Build();

        h.Adapter.Blocking.AddRange(BlockingWaitCountTests.OneWait(102, 100, T0, 13));
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* The same block goes on, then a short one arrives after the cooldown. */
        h.Adapter.Blocking.Clear();
        h.Adapter.Blocking.AddRange(BlockingWaitCountTests.OneWait(102, 100, T0, 40));
        h.Adapter.Blocking.AddRange(BlockingWaitCountTests.OneWait(103, 100, T0.AddMinutes(10), 1));
        h.Now = h.Now.AddMinutes(10);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        await h.Build().EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task ASecondLongBlockPagesWhenTheCooldownElapses()
    {
        var h = NewHarness();
        var engine = h.Build();

        h.Adapter.Blocking.AddRange(BlockingWaitCountTests.OneWait(102, 100, T0, 13));
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());

        h.Adapter.Blocking.AddRange(BlockingWaitCountTests.OneWait(104, 100, T0.AddMinutes(2), 13));
        h.Now = h.Now.AddMinutes(1);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(5);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task ALongBlockPages_WhenTheCountIsUnderTheSavedWatermark()
    {
        var h = NewHarness();
        h.Settings.BlockingCountThreshold = 100;
        var engine = h.Build();

        /* Six short waits page nothing at a count bar of 100, so lower it to page them and leave a watermark of 6. */
        for (var i = 0; i < 6; i++)
        {
            h.Adapter.Blocking.AddRange(BlockingWaitCountTests.OneWait(200 + i, 100, T0.AddMinutes(i), 3));
        }

        h.Settings.BlockingCountThreshold = 3;
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Single(h.Deliverer.Outcomes);

        /* Older waits left the hour and one long one arrived: the count fell and the long wait still pages. */
        h.Adapter.Blocking.RemoveAll(r => r.BlockedSpid < 203);
        h.Adapter.Blocking.AddRange(BlockingWaitCountTests.OneWait(300, 100, T0.AddMinutes(20), 33));
        h.Now = h.Now.AddMinutes(10);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot());
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }
}
