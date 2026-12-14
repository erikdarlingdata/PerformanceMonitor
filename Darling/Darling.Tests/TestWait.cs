/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;

namespace Darling.Tests;

/// <summary>
/// The async wait for a test that needs a condition to become true (#10075), next to the synchronous
/// <see cref="WaitUntil"/> in TestTimeHelpers.cs. A test waits with this, never with a fixed delay before a check, and
/// <c>what</c> names what never came true, so a timeout says which wait it was instead of ending in the hang guard.
/// Linked into Lite.Tests (see <c>Lite.Tests.csproj</c> and <c>lite_linked_shard</c> in <c>.github/lite-paths-filter.yml</c>).
/// </summary>
internal static partial class TestWait
{
    /// <summary>
    /// Polls <paramref name="condition"/> every few milliseconds until it is true. Fails the test with
    /// <c>Timed out after N ms waiting for &lt;what&gt;</c> when <paramref name="timeout"/> passes first. The condition is
    /// checked once more at the timeout. Cancelling <paramref name="ct"/> throws the cancellation, as the delay does.
    /// </summary>
    internal static Task UntilAsync(Func<bool> condition, string what, TimeSpan timeout, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(condition);
        return UntilAsync(() => Task.FromResult(condition()), what, timeout, ct);
    }

    /// <summary><see cref="UntilAsync(Func{bool}, string, TimeSpan, CancellationToken)"/> for a condition that awaits (a store read).</summary>
    internal static async Task UntilAsync(Func<Task<bool>> condition, string what, TimeSpan timeout, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(condition);
        var started = TimeProvider.System.GetTimestamp();
        while (!await condition())
        {
            var elapsed = TimeProvider.System.GetElapsedTime(started);
            var remaining = timeout - elapsed;
            if (remaining <= TimeSpan.Zero)
            {
                Xunit.Assert.Fail($"Timed out after {elapsed.TotalMilliseconds:F0} ms waiting for {what}");
            }

            await Task.Delay(remaining < s_defaultPoll ? remaining : s_defaultPoll, ct);
        }
    }
}
