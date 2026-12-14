/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Every confirmation shown before a captured query is re-run for its actual plan says where the text came
/// from: the monitored server, where any user may have written it, so the operator reads it before allowing
/// the run. The sentence lives once in <see cref="QueryModificationDetector.CapturedQueryNotice"/>; these pins
/// hold its wording and that each prompt (the Darling viewer's, Lite's, and the shared plan navigation both
/// apps' history windows use) appends it. The prompts are WPF message boxes, so the prompt side is read from
/// source, anchored on the one-line reference.
/// </summary>
public sealed class ActualPlanConsentNoticeTests
{
    [Fact]
    public void Notice_SaysTheTextCameFromTheMonitoredServerAndAnyUserMayHaveWrittenIt()
    {
        var notice = QueryModificationDetector.CapturedQueryNotice;
        Assert.Contains("captured from the monitored server", notice, StringComparison.Ordinal);
        Assert.Contains("any user of that server may have written it", notice, StringComparison.Ordinal);
        Assert.Contains("read it before you allow the run", notice, StringComparison.Ordinal);
    }


}
