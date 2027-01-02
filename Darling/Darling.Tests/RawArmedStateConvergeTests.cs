/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4299: the read of a raw retention job's armed verdict. The writes are covered by <see cref="RawRetentionJobConfigRowsLiveTests"/>.
/// </summary>
public sealed class RawArmedStateConvergeTests
{
    /// <summary>The read expression is fail-closed: a missing <c>darling_armed</c> key reads as
    /// <c>false</c> (held), not armed. RED before <see cref="TimescaleSupport.RawArmedReadExpression"/>
    /// existed — there was no expression at all to assert this of, which is why this is a NEW pin rather
    /// than a modification of an existing one.</summary>
    [Fact]
    public void RawArmedReadExpression_MissingKeyReadsHeld()
    {
        Assert.Contains("COALESCE(", TimescaleSupport.RawArmedReadExpression, StringComparison.Ordinal);
        Assert.Contains("'darling_armed'", TimescaleSupport.RawArmedReadExpression, StringComparison.Ordinal);
        Assert.EndsWith(", false)", TimescaleSupport.RawArmedReadExpression, StringComparison.Ordinal);
    }
}
