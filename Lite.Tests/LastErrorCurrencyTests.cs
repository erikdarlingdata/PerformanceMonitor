/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Lite's half of #3010. The defect was measured on a Darling fleet, but the SHAPE is Lite's too: the same
/// single retained <c>last_error</c> slot, read by a <c>get_collection_health</c> tool of the same name,
/// with the same absent timestamp. #3010 says so explicitly — "the same treatment belongs on the Lite side,
/// which has the same single-slot shape".
///
/// <para>Parity matters here for a specific reason rather than as a habit: a caller who learns to check
/// <c>denied_since_last_success</c> on one SKU must not silently find it missing on the other, because the
/// absence reads as "no denial" rather than as "this SKU cannot tell you".</para>
/// </summary>
public sealed class LastErrorCurrencyTests
{
    /// <summary>
    /// The row an operator reads: the fossil shape says not-current, the counterfactual says current, and
    /// the band is identical across both — this is a reporting fix, not a banding change.
    /// </summary>
    [Fact]
    public void TheFossilReadsAsNotCurrent_TheCounterfactualReadsAsCurrent_AndTheBandIsUnchanged()
    {
        CollectorHealthRow Row(DateTime denied, DateTime success) => new()
        {
            CollectorName = "deadlocks",
            TotalRuns = 99_841,
            SuccessCount = 83_956,
            ErrorCount = 0,
            PermissionDeniedCount = 15_885,
            LastError = "The user does not have permission to perform this action.",
            LastDeniedTime = denied,
            LastErrorTime = denied,
            LastSuccessTime = success,
            LastRunTime = DateTime.UtcNow.AddMinutes(-1),
        };

        var fossil = Row(DateTime.UtcNow.AddDays(-6), DateTime.UtcNow.AddMinutes(-1));
        var current = Row(DateTime.UtcNow.AddMinutes(-1), DateTime.UtcNow.AddMinutes(-30));

        Assert.False(fossil.DeniedSinceLastSuccess, "every denial in the window predates a later success");
        Assert.True(current.DeniedSinceLastSuccess);

        /* Opposite verdicts on currency, identical band: #3010 is a reporting defect and the banding chain
           is deliberately untouched. A 15.9% denial share would have banded both. */
        Assert.Equal(CollectorHealthClassifier.Healthy, fossil.HealthStatus);
        Assert.Equal(CollectorHealthClassifier.Healthy, current.HealthStatus);

        /* And the fossil stays readable. The point was never to hide it, it is to date it. */
        Assert.NotNull(fossil.LastError);
        Assert.True(fossil.LastSuccessTime > fossil.LastDeniedTime);
    }


}
