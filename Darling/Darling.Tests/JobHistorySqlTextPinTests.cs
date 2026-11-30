/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The job-history statement moved from the viewer into Darling.Storage. An empty filter changes nothing. The end-instant bound is held
/// by <c>JobHistoryJobStatsSeekLiveTests.UntilUtc_DropsARunAfterTheEnd_AndTheStatsIgnoreASuccessAfterIt</c>, against a store. The saved copies of the viewer's no-filter statement are gone: #8549 replaced the whole-table <c>svr</c> step with a
/// per-server descent, so the saved text no longer matched by design, and <c>JobHistoryJobStatsSeekLiveTests</c> and
/// <c>JobHistoryLatestOffsetLiveTests</c> hold the rows to the old statement's.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class JobHistorySqlTextPinTests
{
    [Fact]
    public void AnEmptyFilter_ChangesNothing() =>
        Assert.Equal(DarlingJobHistoryReader.BuildJobHistorySql(false, null), DarlingJobHistoryReader.BuildJobHistorySql(false, new JobHistoryFilter()));

}
