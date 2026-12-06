// Copyright (c) 2026 Darling Data, LLC. Licensed under the MIT License. See LICENSE in the repository root.

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Xunit;
using static Darling.Tests.ComposeStampLiveSupport;

namespace Darling.Tests;

/// <summary>
/// #10575: the compose live tests whose row trigger or writer guard reads the store's own clock fail when the clock passes the top of the hour
/// mid-test. <see cref="RunAcrossAnHourTurnAsync"/> runs such a test once more when it failed and the hour changed. A real hour turn cannot be
/// waited for, so these drive the helper's hour source: an attempt that turns the hour runs again with the new hour, and a failure with no turn
/// is thrown at once.
/// </summary>
public sealed class ComposeStampHourTurnTests
{
    private static readonly DateTime Ten = new(2026, 12, 6, 10, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task AnAttemptThatFailsAfterTheHourTurned_RunsOnceMore_WithTheNewHour()
    {
        var hour = Ten;
        var seen = new List<DateTime>();

        await RunAcrossAnHourTurnAsync(
            started =>
            {
                seen.Add(started);
                if (seen.Count == 1)
                {
                    hour = hour.AddHours(1);
                    throw new InvalidOperationException("the row was marked after the hour ended");
                }

                return Task.CompletedTask;
            },
            () => hour);

        Assert.Equal([Ten, Ten.AddHours(1)], seen);
    }

    [Fact]
    public async Task AFailureWithNoHourTurn_IsThrownAtOnce_AndRunsOnce()
    {
        var runs = 0;

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => RunAcrossAnHourTurnAsync(
            _ =>
            {
                runs++;
                throw new InvalidOperationException("a real failure");
            },
            () => Ten));

        Assert.Equal("a real failure", ex.Message);
        Assert.Equal(1, runs);
    }

    [Fact]
    public async Task AFailureOfTheSecondAttempt_IsThrown_AndTheAttemptRunsTwiceAtMost()
    {
        var hour = Ten;
        var runs = 0;

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => RunAcrossAnHourTurnAsync(
            _ =>
            {
                runs++;
                hour = hour.AddHours(1);
                throw new InvalidOperationException("failed again, run " + runs);
            },
            () => hour));

        Assert.Equal("failed again, run 2", ex.Message);
        Assert.Equal(2, runs);
    }

    [Fact]
    public async Task AnAttemptThatPassesAcrossTheTurn_RunsOnce()
    {
        var hour = Ten;
        var runs = 0;

        await RunAcrossAnHourTurnAsync(
            _ =>
            {
                runs++;
                hour = hour.AddHours(1);
                return Task.CompletedTask;
            },
            () => hour);

        Assert.Equal(1, runs);
    }
}
