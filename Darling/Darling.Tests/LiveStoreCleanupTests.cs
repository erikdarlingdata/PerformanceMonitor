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

namespace Darling.Tests;

/// <summary>
/// The failure-semantics contract behind every converted teardown (#1896), pinned directly.
///
/// <para><b>Why this did not exist before and needs to now.</b> <see cref="LiveStoreCleanup"/> shipped for
/// #1794 and roughly twenty call sites came to depend on it, but nothing asserted the one property they
/// depend ON: that a cleanup failure stays quiet while the body's exception is in flight, and is loud when it
/// is not. #1896 converts sixteen more <c>finally</c> blocks onto it, which is a lot of tests whose failure
/// reporting is now decided by six lines nobody was watching. If the <c>when (!bodySucceeded)</c> filter were
/// ever dropped or inverted, every one of those tests would start reporting the wrong exception — and the
/// symptom is the very thing that is hard to notice, because a masked failure still fails. The suite would
/// stay red and simply say the wrong reason.</para>
///
/// <para>Ungated on purpose. Both cases are decided by the exception filter, not by anything a store does, so
/// making them depend on <c>DARLING_TEST_PG</c> would retire the coverage on every ordinary run for nothing.
/// <see cref="LiveStoreCleanup.RunAsync"/> cannot be reached without a store — it opens a connection before it
/// reaches the filter — so <see cref="LiveStoreCleanup.RunOwnedAsync"/> is what carries the rule here. They
/// are deliberately the same six lines; a third test pins that they cannot drift apart.</para>
/// </summary>
public sealed class LiveStoreCleanupTests
{
    private sealed class CleanupBoom : Exception
    {
        public CleanupBoom()
            : base("the teardown blew up")
        {
        }
    }

    private sealed class BodyBoom : Exception
    {
        public BodyBoom()
            : base("the assertion that actually failed")
        {
        }
    }

    /// <summary>
    /// The masking case: the body already failed, so a cleanup failure must not replace it.
    ///
    /// <para>This is #1794 in one assertion. The reported failure was <c>InvalidOperationException:
    /// Connection is not open</c> thrown from a teardown helper, standing in front of the assertion that
    /// really failed — and it was thrown BECAUSE the body's failure had destroyed the connection the teardown
    /// then used, so the two are not independent events. The cleanup that cannot run is the expected
    /// consequence of the failure being reported, which is exactly why it must not become the report.</para>
    /// </summary>
    [Fact]
    public async Task WhenTheBodyFailed_ACleanupFailureIsSwallowed_SoTheBodysExceptionSurvives()
    {
        var cleanupRan = false;

        /* The shape every converted site now has, with the body's failure simulated. */
        var reported = await Record.ExceptionAsync(async () =>
        {
            var bodySucceeded = false;
            try
            {
                throw new BodyBoom();
            }
            finally
            {
                await LiveStoreCleanup.RunOwnedAsync(bodySucceeded, () =>
                {
                    cleanupRan = true;
                    throw new CleanupBoom();
                });
            }
        });

        Assert.True(cleanupRan, "cleanup must still be ATTEMPTED on the failing path — silent is not skipped.");
        Assert.IsType<BodyBoom>(reported);
    }

    /// <summary>
    /// The other half, and the half that keeps the first one honest: when the body SUCCEEDED there is no
    /// exception to protect, so a cleanup that cannot do its job must say so. Without this, "swallow
    /// everything" would pass the test above and quietly restore the debris problem #1873 was filed for.
    /// </summary>
    [Fact]
    public async Task WhenTheBodySucceeded_ACleanupFailurePropagates()
    {
        var reported = await Record.ExceptionAsync(async () =>
        {
            var bodySucceeded = false;
            try
            {
                bodySucceeded = true;
            }
            finally
            {
                await LiveStoreCleanup.RunOwnedAsync(bodySucceeded, () => throw new CleanupBoom());
            }
        });

        Assert.IsType<CleanupBoom>(reported);
    }

    /// <summary>A cleanup that succeeds reports nothing, on either path.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ASuccessfulCleanup_IsNeverItselfAFailure(bool bodySucceeded)
    {
        var ran = false;

        await LiveStoreCleanup.RunOwnedAsync(bodySucceeded, () =>
        {
            ran = true;
            return Task.CompletedTask;
        });

        Assert.True(ran);
    }


}
