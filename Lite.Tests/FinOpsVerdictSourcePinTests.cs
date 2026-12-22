/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #2246, Lite's half: the retired memory ratio stays out of the Lite FinOps reads. Total over target server memory has a
/// median of 1.0000 on real servers, so testing it against 0.95 made every server UNDER_PROVISIONED.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class FinOpsVerdictSourcePinTests
{
    private const string Utilization = "Lite/Services/LocalDataService.FinOps.Utilization.cs";
    private const string Inventory = "Lite/Services/LocalDataService.FinOps.ServerProperties.cs";

    /// <summary>
    /// The retired threshold itself, gone from every Lite FinOps read.
    ///
    /// <para>0.95 and 0.5 were the two ratio comparisons that produced the bug. Pinning the NUMBER rather
    /// than the expression is deliberate: the defect survived being copied six times precisely because each
    /// copy was spelled slightly differently, and a literal is what a copy carries unchanged.</para>
    /// </summary>
    [Theory]
    [InlineData(Utilization)]
    [InlineData(Inventory)]
    public void TheRetiredMemoryRatioThresholdIsGone(string path)
    {
        var source = ParitySource.ReadFile(path);

        Assert.DoesNotContain("> 0.95", source, StringComparison.Ordinal);
        Assert.DoesNotContain("0.95m", source, StringComparison.Ordinal);
        Assert.DoesNotContain("< 0.5 ", source, StringComparison.Ordinal);
        Assert.DoesNotContain("0.5m)", source, StringComparison.Ordinal);
    }
}
